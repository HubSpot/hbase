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
package org.apache.hadoop.hbase.replication;

import static org.junit.Assume.assumeTrue;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.HBaseClassTestRule;
import org.apache.hadoop.hbase.HBaseTestingUtility;
import org.apache.hadoop.hbase.HConstants;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.ColumnFamilyDescriptorBuilder;
import org.apache.hadoop.hbase.client.Put;
import org.apache.hadoop.hbase.client.Table;
import org.apache.hadoop.hbase.client.TableDescriptorBuilder;
import org.apache.hadoop.hbase.replication.regionserver.MetricsSource;
import org.apache.hadoop.hbase.testclassification.LargeTests;
import org.apache.hadoop.hbase.testclassification.ReplicationTests;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.hadoop.hbase.util.EnvironmentEdgeManager;
import org.apache.hadoop.hbase.wal.WAL.Entry;
import org.apache.hadoop.hbase.zookeeper.ZkProxy;
import org.apache.zookeeper.ZooDefs.OpCode;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.ClassRule;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.hbase.thirdparty.com.google.common.util.concurrent.RateLimiter;

/**
 * Manual benchmark: a serial peer with a no-op endpoint on one RegionServer, with every ZooKeeper
 * request delayed by {@link ZkProxy}. Sweeps the delay and the batch size (which sets regions per
 * batch) at a fixed write rate and logs a table. Skipped unless {@code -Dserial.zk.benchmark=true}.
 */
@Category({ ReplicationTests.class, LargeTests.class })
public class TestSerialReplicationZKLatencyBenchmark {

  @ClassRule
  public static final HBaseClassTestRule CLASS_RULE =
    HBaseClassTestRule.forClass(TestSerialReplicationZKLatencyBenchmark.class);

  private static final Logger LOG =
    LoggerFactory.getLogger(TestSerialReplicationZKLatencyBenchmark.class);

  private static final String PREFIX = "serial.zk.benchmark";
  private static final int REGIONS = Integer.getInteger(PREFIX + ".regions", 200);
  private static final int WRITES_PER_SECOND = Integer.getInteger(PREFIX + ".writesPerSecond", 500);
  private static final int WARMUP_SECONDS = Integer.getInteger(PREFIX + ".warmupSeconds", 5);
  private static final int MEASURE_SECONDS = Integer.getInteger(PREFIX + ".measureSeconds", 20);
  private static final List<Long> DELAYS_MS =
    longs(System.getProperty(PREFIX + ".delaysMs", "0,1,2,3"));
  private static final List<Long> BATCH_ENTRIES =
    longs(System.getProperty(PREFIX + ".batchEntries", "8,32"));
  private static final int WRITER_THREADS = 8;

  private static final HBaseTestingUtility UTIL = new HBaseTestingUtility();
  private static final TableName TABLE = TableName.valueOf("serialZKLatencyBenchmark");
  private static final byte[] CF = Bytes.toBytes("CF");
  private static final AtomicLong PUTS = new AtomicLong();

  private static ZkProxy PROXY;

  public static final class NoopSerialEndpoint extends BaseReplicationEndpoint {

    private static final UUID PEER_UUID = UUID.randomUUID();
    static final AtomicLong BATCHES = new AtomicLong();
    static final AtomicLong ENTRIES = new AtomicLong();
    static final AtomicLong REGIONS_IN_BATCHES = new AtomicLong();
    static volatile long lastShippedWriteTime;

    @Override
    public UUID getPeerUUID() {
      return PEER_UUID;
    }

    @Override
    public boolean replicate(ReplicateContext context) {
      List<Entry> entries = context.getEntries();
      BATCHES.incrementAndGet();
      ENTRIES.addAndGet(entries.size());
      REGIONS_IN_BATCHES.addAndGet(entries.stream()
        .map(e -> Bytes.toString(e.getKey().getEncodedRegionName())).distinct().count());
      if (!entries.isEmpty()) {
        lastShippedWriteTime = entries.get(entries.size() - 1).getKey().getWriteTime();
      }
      return true;
    }

    @Override
    public boolean canReplicateToSameCluster() {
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
  }

  @BeforeClass
  public static void setUpBeforeClass() throws Exception {
    assumeTrue("Pass -D" + PREFIX + "=true to run", Boolean.getBoolean(PREFIX));
    UTIL.startMiniZKCluster();
    PROXY = new ZkProxy("localhost", UTIL.getZkCluster().getClientPort());
    Configuration conf = UTIL.getConfiguration();
    conf.set(HConstants.ZOOKEEPER_QUORUM, "127.0.0.1");
    conf.setInt(HConstants.ZOOKEEPER_CLIENT_PORT, PROXY.getPort());
    UTIL.startMiniCluster(1);
    UTIL.getAdmin().balancerSwitch(false, true);
    byte[][] splits = new byte[REGIONS - 1][];
    for (int i = 1; i < REGIONS; i++) {
      splits[i - 1] = Bytes.toBytes(String.format("%04d", i));
    }
    UTIL.getAdmin().createTable(
      TableDescriptorBuilder.newBuilder(TABLE).setColumnFamily(ColumnFamilyDescriptorBuilder
        .newBuilder(CF).setScope(HConstants.REPLICATION_SCOPE_GLOBAL).build()).build(),
      splits);
    UTIL.waitTableAvailable(TABLE);
  }

  @AfterClass
  public static void tearDownAfterClass() throws Exception {
    if (PROXY != null) {
      UTIL.shutdownMiniCluster();
      PROXY.close();
    }
  }

  @Test
  public void testSweepZKDelayAndRegionsPerBatch() throws Exception {
    List<String> rows = new ArrayList<>();
    for (long batchEntries : BATCH_ENTRIES) {
      String peerId = "bench" + batchEntries;
      // A new peer starts at the head of the current WAL; roll so it does not replay old edits.
      UTIL.getAdmin().rollWALWriter(UTIL.getMiniHBaseCluster().getRegionServer(0).getServerName());
      UTIL.getAdmin().addReplicationPeer(peerId,
        ReplicationPeerConfig.newBuilder().setClusterKey(UTIL.getClusterKey())
          .setReplicationEndpointImpl(NoopSerialEndpoint.class.getName()).setSerial(true)
          .putConfiguration("replication.source.nb.capacity", Long.toString(batchEntries)).build());
      for (long delayMs : DELAYS_MS) {
        rows.add(measure(peerId, batchEntries, delayMs));
      }
      UTIL.getAdmin().removeReplicationPeer(peerId);
    }
    String table = String.join("\n", rows);
    LOG.info("Serial replication ZK latency benchmark, regions={}, target writes/s={}\n{}\n{}",
      REGIONS, WRITES_PER_SECOND, header(), table);
    System.out.println(header() + "\n" + table);
  }

  private String measure(String peerId, long batchEntries, long delayMs) throws Exception {
    PROXY.setDelay(delayMs, TimeUnit.MILLISECONDS);
    AtomicBoolean stop = new AtomicBoolean();
    ExecutorService writers = startWriters(stop);
    try {
      Thread.sleep(TimeUnit.SECONDS.toMillis(WARMUP_SECONDS));
      Snapshot start = new Snapshot();
      Thread.sleep(TimeUnit.SECONDS.toMillis(MEASURE_SECONDS));
      Snapshot end = new Snapshot();
      return row(batchEntries, delayMs, start, end, probeRoundTripMs(), sourceMetrics(peerId));
    } finally {
      stop.set(true);
      writers.shutdown();
      writers.awaitTermination(1, TimeUnit.MINUTES);
      PROXY.setDelay(0, TimeUnit.MILLISECONDS);
      UTIL.waitFor(TimeUnit.MINUTES.toMillis(5), 500,
        () -> NoopSerialEndpoint.ENTRIES.get() >= PUTS.get());
    }
  }

  private static ExecutorService startWriters(AtomicBoolean stop) {
    RateLimiter limiter = RateLimiter.create(WRITES_PER_SECOND);
    ExecutorService writers = Executors.newFixedThreadPool(WRITER_THREADS);
    for (int t = 0; t < WRITER_THREADS; t++) {
      writers.execute(() -> {
        try (Table table = UTIL.getConnection().getTable(TABLE)) {
          while (!stop.get()) {
            limiter.acquire();
            int region = ThreadLocalRandom.current().nextInt(REGIONS);
            byte[] row = Bytes.toBytes(String.format("%04d-%d", region, PUTS.get()));
            table.put(new Put(row).addColumn(CF, CF, row));
            PUTS.incrementAndGet();
          }
        } catch (IOException e) {
          LOG.error("Writer failed", e);
        }
      });
    }
    return writers;
  }

  private static double probeRoundTripMs() throws Exception {
    int probes = 20;
    long start = System.nanoTime();
    for (int i = 0; i < probes; i++) {
      UTIL.getZooKeeperWatcher().getRecoverableZooKeeper().exists("/hbase", false);
    }
    return (System.nanoTime() - start) / 1e6 / probes;
  }

  private static MetricsSource sourceMetrics(String peerId) {
    return UTIL.getMiniHBaseCluster().getRegionServer(0).getReplicationSourceService()
      .getReplicationManager().getSource(peerId).getSourceMetrics();
  }

  private static final class Snapshot {
    final long nanos = System.nanoTime();
    final long puts = PUTS.get();
    final long batches = NoopSerialEndpoint.BATCHES.get();
    final long entries = NoopSerialEndpoint.ENTRIES.get();
    final long regionsInBatches = NoopSerialEndpoint.REGIONS_IN_BATCHES.get();
    final long getData = PROXY.getCount(OpCode.getData);
    final long multiReads = PROXY.getCount(OpCode.multiRead);
    final long zkRequests = PROXY.getTotalCount();
    final long lagMs = NoopSerialEndpoint.lastShippedWriteTime == 0
      ? -1
      : EnvironmentEdgeManager.currentTime() - NoopSerialEndpoint.lastShippedWriteTime;
  }

  private static String header() {
    return String.format("%7s %8s %7s %9s %10s %9s %9s %10s %12s %7s %9s %9s %9s %9s", "delayMs",
      "batchCap", "puts/s", "batches/s", "regs/batch", "entries/s", "zk/batch", "getData/s",
      "multiRead/s", "rttMs", "capB/s", "lag0Ms", "lag1Ms", "ageLastOp");
  }

  private static String row(long batchEntries, long delayMs, Snapshot s, Snapshot e, double rttMs,
    MetricsSource metrics) {
    double seconds = (e.nanos - s.nanos) / 1e9;
    long batches = e.batches - s.batches;
    double regionsPerBatch =
      batches == 0 ? 0 : (double) (e.regionsInBatches - s.regionsInBatches) / batches;
    double zkPerBatch = batches == 0 ? 0 : (double) (e.zkRequests - s.zkRequests) / batches;
    String cap = zkPerBatch == 0 ? "-" : String.format("%.1f", 1000.0 / (zkPerBatch * rttMs));
    return String.format(
      "%7d %8d %7.0f %9.1f %10.2f %9.0f %9.2f %10.0f %12.0f %7.2f %9s %9s %9s %9d", delayMs,
      batchEntries, (e.puts - s.puts) / seconds, batches / seconds, regionsPerBatch,
      (e.entries - s.entries) / seconds, zkPerBatch, (e.getData - s.getData) / seconds,
      (e.multiReads - s.multiReads) / seconds, rttMs, cap, lag(s.lagMs), lag(e.lagMs),
      metrics.getAgeOfLastShippedOp());
  }

  private static String lag(long lagMs) {
    return lagMs < 0 ? "-" : Long.toString(lagMs);
  }

  private static List<Long> longs(String csv) {
    return Arrays.stream(csv.split(",")).map(String::trim).map(Long::valueOf)
      .collect(Collectors.toList());
  }
}
