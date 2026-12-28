/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.hadoop.hbase.replication.regionserver;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

import java.io.IOException;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;
import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.CellUtil;
import org.apache.hadoop.hbase.HBaseClassTestRule;
import org.apache.hadoop.hbase.HBaseTestingUtility;
import org.apache.hadoop.hbase.HConstants;
import org.apache.hadoop.hbase.MetaTableAccessor;
import org.apache.hadoop.hbase.PrivateCellUtil;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.Admin;
import org.apache.hadoop.hbase.client.ColumnFamilyDescriptorBuilder;
import org.apache.hadoop.hbase.client.Get;
import org.apache.hadoop.hbase.client.Put;
import org.apache.hadoop.hbase.client.RegionInfo;
import org.apache.hadoop.hbase.client.Table;
import org.apache.hadoop.hbase.client.TableDescriptorBuilder;
import org.apache.hadoop.hbase.logging.Log4jUtils;
import org.apache.hadoop.hbase.regionserver.HRegion;
import org.apache.hadoop.hbase.regionserver.HRegionServer;
import org.apache.hadoop.hbase.regionserver.HStore;
import org.apache.hadoop.hbase.regionserver.HStoreFile;
import org.apache.hadoop.hbase.regionserver.StoreFileReader;
import org.apache.hadoop.hbase.replication.BaseReplicationEndpoint;
import org.apache.hadoop.hbase.replication.ReplicationPeerConfig;
import org.apache.hadoop.hbase.testclassification.LargeTests;
import org.apache.hadoop.hbase.testclassification.ReplicationTests;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.hadoop.hbase.util.Threads;
import org.apache.hadoop.hbase.wal.WAL.Entry;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.ClassRule;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Reproduces a serial replication stall that ends when hbase:meta's rep_barrier store compacts.
 * <p>
 * The ROWCOL bloom filter on meta's rep_barrier family indexes its chunks with the plain byte
 * comparator, but meta files are sorted with the meta comparator. A Get for a meta row whose bytes
 * sort before the file's first row (for example a start key whose first byte is below ',' when the
 * file starts at the table's empty-start-key row) is told the row is not in that file. If the file
 * that skips is the one holding ReplicationBarrierCleaner's delete of a removed split parent, the
 * parent's old barriers come back while its last pushed sequence id is gone, so its daughters wait
 * on an unfinished parent until compaction drops the barriers.
 */
@Category({ ReplicationTests.class, LargeTests.class })
public class TestSerialReplicationBarrierBloomStall {

  private static final Logger LOG =
    LoggerFactory.getLogger(TestSerialReplicationBarrierBloomStall.class);

  @ClassRule
  public static final HBaseClassTestRule CLASS_RULE =
    HBaseClassTestRule.forClass(TestSerialReplicationBarrierBloomStall.class);

  private static final HBaseTestingUtility UTIL = new HBaseTestingUtility();

  private static final String PEER_ID = "1";

  private static final byte[] CF = Bytes.toBytes("cf");

  private static final byte[] CQ = Bytes.toBytes("q");

  private static final TableName TABLE = TableName.valueOf("ttt_stall");

  private static final byte[] LOW_KEY = new byte[] { 0x10 };

  private static final byte[] HIGH_KEY = new byte[] { (byte) 0x80 };

  private static final byte[] LOW_SPLIT = new byte[] { 0x08 };

  private static final byte[] MID_SPLIT = new byte[] { 0x40 };

  private static final Map<String, AtomicLong> REPLICATED = new ConcurrentHashMap<>();

  public static final class RecordingEndpoint extends BaseReplicationEndpoint {

    private static final UUID PEER_UUID = UUID.randomUUID();

    @Override
    public UUID getPeerUUID() {
      return PEER_UUID;
    }

    @Override
    public boolean replicate(ReplicateContext context) {
      for (Entry entry : context.getEntries()) {
        if (entry.getKey().getTableName().equals(TABLE) && !entry.getEdit().isEmpty()) {
          REPLICATED.computeIfAbsent(Bytes.toString(entry.getKey().getEncodedRegionName()),
            k -> new AtomicLong()).addAndGet(entry.getEdit().size());
        }
      }
      return true;
    }

    @Override
    public void start() {
      startAsync();
    }

    @Override
    public void stop() {
      stopAsync();
    }

    @Override
    protected void doStart() {
      notifyStarted();
    }

    @Override
    protected void doStop() {
      notifyStopped();
    }

    @Override
    public boolean canReplicateToSameCluster() {
      return true;
    }
  }

  @BeforeClass
  public static void setUpBeforeClass() throws Exception {
    UTIL.getConfiguration().setLong("hbase.serial.replication.waiting.ms", 500);
    UTIL.getConfiguration().setInt("replication.source.sleepforretries", 100);
    UTIL.getConfiguration().setInt("replication.source.maxretriesmultiplier", 1);
    UTIL.startMiniCluster(2);
    UTIL.getAdmin().balancerSwitch(false, true);
    Log4jUtils.setLogLevel(SerialReplicationChecker.class.getName(), "DEBUG");
  }

  @AfterClass
  public static void tearDownAfterClass() throws Exception {
    UTIL.shutdownMiniCluster();
  }

  @Test
  public void testDaughtersOfByteLowParentStallUntilMetaCompaction() throws Exception {
    Admin admin = UTIL.getAdmin();
    createTable(TABLE, LOW_KEY, HIGH_KEY);
    HRegionServer stallRs = UTIL.getMiniHBaseCluster().getRegionServer(0);
    HRegionServer otherRs = UTIL.getMiniHBaseCluster().getRegionServer(1);
    RegionInfo first = regionStartingAt(HConstants.EMPTY_START_ROW);
    RegionInfo low = regionStartingAt(LOW_KEY);
    move(low, stallRs);
    move(first, otherRs);
    move(regionStartingAt(HIGH_KEY), otherRs);
    UTIL.flush(TableName.META_TABLE_NAME);

    admin.addReplicationPeer(PEER_ID,
      ReplicationPeerConfig.newBuilder().setClusterKey("127.0.0.1:2181:/hbase")
        .setReplicationEndpointImpl(RecordingEndpoint.class.getName()).setSerial(true).build());
    writeAllRanges(0);
    waitReplicated(first, low);

    admin.splitRegionAsync(first.getRegionName(), LOW_SPLIT).get();
    UTIL.waitUntilNoRegionsInTransition();
    UTIL.flush(TableName.META_TABLE_NAME);
    admin.splitRegionAsync(low.getRegionName(), MID_SPLIT).get();
    UTIL.waitUntilNoRegionsInTransition();
    UTIL.flush(TableName.META_TABLE_NAME);
    List<RegionInfo> daughters = admin.getRegions(TABLE).stream()
      .filter(r -> !Bytes.equals(r.getStartKey(), HIGH_KEY)).collect(Collectors.toList());
    assertEquals(4, daughters.size());
    writeAllRanges(1);
    waitReplicated(daughters.toArray(new RegionInfo[0]));

    clearReferences();
    UTIL.waitFor(60000, () -> {
      admin.runCatalogJanitor();
      return !inMeta(first) && !inMeta(low);
    });
    UTIL.flush(TableName.META_TABLE_NAME);
    logBarriers("before cleaner", first, low);
    assertTrue(
      MetaTableAccessor.getReplicationBarrier(UTIL.getConnection(), low.getRegionName()).length
          > 0);

    UTIL.getMiniHBaseCluster().getMaster().runReplicationBarrierCleaner();
    logBarriers("cleaner deletes in memstore", first, low);
    assertBarriers(first);
    assertBarriers(low);

    UTIL.flush(TableName.META_TABLE_NAME);
    logBloom(first, low);
    logBarriers("cleaner deletes flushed", first, low);

    Map<String, Long> before = snapshot();
    UTIL.flush(TABLE);
    writeAllRanges(2);
    Thread.sleep(10_000);
    Map<String, Long> afterFlush = snapshot();
    LOG.info("Replicated edits per region before={} after={}", before, afterFlush);
    Threads.printThreadInfo(System.out, "after flush of cleaner deletes");

    UTIL.compact(TableName.META_TABLE_NAME, true);
    logBarriers("after meta compaction", first, low);
    Thread.sleep(5_000);
    Map<String, Long> afterCompaction = snapshot();
    LOG.info("Replicated edits per region after meta compaction={}", afterCompaction);

    for (RegionInfo daughter : daughters) {
      String name = daughter.getEncodedName();
      boolean childOfLow = Bytes.compareTo(daughter.getStartKey(), LOW_KEY) >= 0;
      LOG.info("RESULT daughter={} childOfLow={} before={} afterFlush={} afterCompaction={}",
        Bytes.toStringBinary(daughter.getStartKey()), childOfLow, before.get(name),
        afterFlush.get(name), afterCompaction.get(name));
    }
    assertBarriers(low);
    for (RegionInfo daughter : daughters) {
      assertTrue(
        afterCompaction.get(daughter.getEncodedName()) > before.get(daughter.getEncodedName()));
    }
    for (RegionInfo daughter : daughters) {
      boolean childOfLow = Bytes.compareTo(daughter.getStartKey(), LOW_KEY) >= 0;
      assertEquals(
        "daughter " + Bytes.toStringBinary(daughter.getStartKey())
          + " progressed while its parent's deleted barriers were visible",
        !childOfLow,
        afterFlush.get(daughter.getEncodedName()) > before.get(daughter.getEncodedName()));
    }
  }

  private static void createTable(TableName name, byte[]... splitKeys) throws Exception {
    UTIL.getAdmin()
      .createTable(
        TableDescriptorBuilder.newBuilder(name).setColumnFamily(ColumnFamilyDescriptorBuilder
          .newBuilder(CF).setScope(HConstants.REPLICATION_SCOPE_GLOBAL).build()).build(),
        splitKeys);
    UTIL.waitTableAvailable(name);
  }

  private static void clearReferences() throws IOException {
    for (HRegion region : UTIL.getMiniHBaseCluster().getRegions(TABLE)) {
      for (HStore store : region.getStores()) {
        while (store.hasReferences()) {
          region.compact(true);
          store.closeAndArchiveCompactedFiles();
        }
      }
    }
  }

  private static RegionInfo regionStartingAt(byte[] startKey) throws IOException {
    return UTIL.getAdmin().getRegions(TABLE).stream()
      .filter(r -> Bytes.equals(r.getStartKey(), startKey)).findFirst().get();
  }

  private static void move(RegionInfo region, HRegionServer rs) throws Exception {
    UTIL.getAdmin().move(region.getEncodedNameAsBytes(), rs.getServerName());
    UTIL.waitFor(30000, () -> rs.getRegion(region.getEncodedName()) != null);
  }

  private static void writeAllRanges(int round) throws IOException {
    try (Table table = UTIL.getConnection().getTable(TABLE)) {
      for (int b = 0; b < 256; b += 2) {
        for (int i = 0; i < 5; i++) {
          byte[] row = new byte[] { (byte) b, (byte) round, (byte) i };
          table.put(new Put(row).addColumn(CF, CQ, row));
        }
      }
    }
  }

  private static void waitReplicated(RegionInfo... regions) throws Exception {
    UTIL.waitFor(60000, () -> Arrays.stream(regions)
      .allMatch(r -> REPLICATED.getOrDefault(r.getEncodedName(), new AtomicLong()).get() > 0));
    Thread.sleep(3000);
  }

  private static Map<String, Long> snapshot() throws IOException {
    return UTIL.getAdmin().getRegions(TABLE).stream()
      .collect(Collectors.toMap(RegionInfo::getEncodedName,
        r -> REPLICATED.getOrDefault(r.getEncodedName(), new AtomicLong()).get()));
  }

  private static boolean inMeta(RegionInfo region) throws IOException {
    try (Table meta = UTIL.getConnection().getTable(TableName.META_TABLE_NAME)) {
      return meta.exists(new Get(region.getRegionName()).addFamily(HConstants.CATALOG_FAMILY));
    }
  }

  private static void assertBarriers(RegionInfo region, long... expected) throws IOException {
    assertArrayEquals("barriers of " + Bytes.toStringBinary(region.getRegionName()), expected,
      MetaTableAccessor.getReplicationBarrier(UTIL.getConnection(), region.getRegionName()));
  }

  private static void logBarriers(String phase, RegionInfo... regions) throws IOException {
    for (RegionInfo region : regions) {
      LOG.info("BARRIERS {}: {} -> {}", phase, Bytes.toStringBinary(region.getRegionName()),
        Arrays.toString(
          MetaTableAccessor.getReplicationBarrier(UTIL.getConnection(), region.getRegionName())));
    }
  }

  private static void logBloom(RegionInfo... regions) {
    HRegion meta = UTIL.getMiniHBaseCluster().getRegions(TableName.META_TABLE_NAME).get(0);
    for (HStoreFile sf : meta.getStore(HConstants.REPLICATION_BARRIER_FAMILY).getStorefiles()) {
      StoreFileReader reader = sf.getReader();
      StringBuilder sb = new StringBuilder();
      for (RegionInfo region : regions) {
        Cell key = PrivateCellUtil.createFirstOnRow(region.getRegionName(),
          HConstants.EMPTY_BYTE_ARRAY, HConstants.SEQNUM_QUALIFIER);
        sb.append(Bytes.toStringBinary(region.getStartKey())).append('=')
          .append(reader.passesGeneralRowColBloomFilter(key)).append(' ');
      }
      LOG.info("BLOOM file={} entries={} deleteFamilyCnt={} firstRow={} passes: {}",
        sf.getPath().getName(), reader.getEntries(), reader.getDeleteFamilyCnt(),
        reader.getFirstKey().map(c -> Bytes.toStringBinary(CellUtil.cloneRow(c))).orElse(null), sb);
    }
  }
}
