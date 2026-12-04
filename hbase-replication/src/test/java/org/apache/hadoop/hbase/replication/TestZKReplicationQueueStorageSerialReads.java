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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.HBaseClassTestRule;
import org.apache.hadoop.hbase.HBaseZKTestingUtility;
import org.apache.hadoop.hbase.HConstants;
import org.apache.hadoop.hbase.ServerName;
import org.apache.hadoop.hbase.testclassification.MediumTests;
import org.apache.hadoop.hbase.testclassification.ReplicationTests;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.hadoop.hbase.util.MD5Hash;
import org.apache.hadoop.hbase.zookeeper.ZKWatcher;
import org.apache.hadoop.hbase.zookeeper.ZkProxy;
import org.apache.zookeeper.KeeperException;
import org.apache.zookeeper.ZooDefs;
import org.apache.zookeeper.ZooDefs.OpCode;
import org.apache.zookeeper.data.ACL;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.ClassRule;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;
import org.junit.runners.Parameterized.Parameter;
import org.junit.runners.Parameterized.Parameters;

import org.apache.hbase.thirdparty.com.google.common.collect.ImmutableMap;

/**
 * Serial {@code setWALPosition}'s ZooKeeper requests, counted by a {@link ZkProxy} in front of the
 * storage, and its safety against the other writers of the last pushed sequence id znodes, played
 * by a second storage on a direct connection.
 */
@RunWith(Parameterized.class)
@Category({ ReplicationTests.class, MediumTests.class })
public class TestZKReplicationQueueStorageSerialReads {

  @ClassRule
  public static final HBaseClassTestRule CLASS_RULE =
    HBaseClassTestRule.forClass(TestZKReplicationQueueStorageSerialReads.class);

  private static final HBaseZKTestingUtility UTIL = new HBaseZKTestingUtility();
  private static final ServerName SERVER = ServerName.valueOf("127.0.0.1", 8000, 10000);
  private static final String PEER_ID = "1";
  private static final AtomicInteger WAL_COUNTER = new AtomicInteger();

  private static ZkProxy PROXY;
  private static Configuration PROXIED_CONF;
  private static ZKWatcher PROXIED_ZK;
  private static ZKWatcher DIRECT_ZK;
  private static ZKReplicationQueueStorage STORAGE;
  private static ZKReplicationQueueStorage OTHER_WRITER;

  @Parameter
  public int regionCount;

  @Parameters(name = "{index}: regions={0}")
  public static List<Object[]> params() {
    return Arrays.asList(new Object[][] { { 1 }, { 8 }, { 50 } });
  }

  private List<String> regions;
  private String wal;

  @BeforeClass
  public static void setUpBeforeClass() throws Exception {
    UTIL.startMiniZKCluster();
    PROXY = new ZkProxy("localhost", UTIL.getZkCluster().getClientPort());
    PROXIED_CONF = new Configuration(UTIL.getConfiguration());
    PROXIED_CONF.set(HConstants.ZOOKEEPER_QUORUM, "127.0.0.1");
    PROXIED_CONF.setInt(HConstants.ZOOKEEPER_CLIENT_PORT, PROXY.getPort());
    PROXIED_CONF.setInt("zookeeper.recovery.retry.intervalmill", 100);
    PROXIED_CONF.setBoolean(ZKReplicationQueueStorage.SERIAL_REPLICATION_ZK_MULTI_READ_KEY, true);
    PROXIED_ZK = new ZKWatcher(PROXIED_CONF, "proxied", null);
    STORAGE = new ZKReplicationQueueStorage(PROXIED_ZK, PROXIED_CONF);
    DIRECT_ZK = new ZKWatcher(UTIL.getConfiguration(), "direct", null);
    OTHER_WRITER = new ZKReplicationQueueStorage(DIRECT_ZK, UTIL.getConfiguration());
  }

  @AfterClass
  public static void tearDownAfterClass() throws Exception {
    PROXIED_ZK.close();
    DIRECT_ZK.close();
    PROXY.close();
    UTIL.shutdownMiniZKCluster();
  }

  @Before
  public void setUp() throws Exception {
    regions = new ArrayList<>();
    for (int i = 0; i < regionCount; i++) {
      regions.add(MD5Hash.getMD5AsHex(Bytes.toBytes("region-" + i)));
    }
    wal = "wal." + WAL_COUNTER.incrementAndGet();
    STORAGE.addWAL(SERVER, PEER_ID, wal);
    PROXY.resetCounts();
  }

  @After
  public void tearDown() throws Exception {
    PROXY.reset();
    OTHER_WRITER.removeQueue(SERVER, PEER_ID);
    OTHER_WRITER.removeLastSequenceIds(PEER_ID);
  }

  @Test
  public void testOneMultiReadForAllRegionsThenOneMulti() throws Exception {
    ship(STORAGE, 100, 10);
    PROXY.resetCounts();

    ship(STORAGE, 200, 20);

    assertRequests(0, 1, 1);
    assertEquals(0, PROXY.getCount(OpCode.create));
    assertStored(200, withFirst(20, 20));

    PROXY.resetCounts();
    STORAGE.setWALPosition(SERVER, PEER_ID, wal, 300, Collections.emptyMap());
    assertRequests(0, 0, 1);
  }

  @Test
  public void testFirstWriteOfARegionAlsoCreatesItsParentZNode() throws Exception {
    ship(STORAGE, 100, 10);

    assertRequests(0, 1, 1);
    assertTrue(PROXY.getCount(OpCode.create) >= regionCount);
    assertStored(100, withFirst(10, 10));
  }

  @Test
  public void testFlagOffReadsEachRegionWithItsOwnGetData() throws Exception {
    Configuration conf = new Configuration(PROXIED_CONF);
    conf.setBoolean(ZKReplicationQueueStorage.SERIAL_REPLICATION_ZK_MULTI_READ_KEY, false);
    ZKReplicationQueueStorage storage = new ZKReplicationQueueStorage(PROXIED_ZK, conf);
    ship(storage, 100, 10);
    PROXY.resetCounts();

    ship(storage, 200, 20);

    assertRequests(regionCount, 0, 1);
    assertStored(200, withFirst(20, 20));
  }

  @Test
  public void testOtherWriterBetweenReadAndMultiIsRereadInOneMultiReadAndNotOverwritten()
    throws Exception {
    ship(STORAGE, 100, 10);
    PROXY.runBeforeNext(OpCode.multi, () -> {
      try {
        OTHER_WRITER.setLastSequenceIds(PEER_ID, ImmutableMap.of(regions.get(0), 50L));
      } catch (ReplicationException e) {
        throw new IllegalStateException(e);
      }
    });
    PROXY.resetCounts();

    ship(STORAGE, 200, 20);

    assertRequests(0, 2, 2);
    assertStored(200, withFirst(50, 20));
  }

  @Test
  public void testZNodeRemovedBetweenCallsIsRecreated() throws Exception {
    ship(STORAGE, 100, 10);
    OTHER_WRITER.removeLastSequenceIds(PEER_ID, Collections.singletonList(regions.get(0)));

    ship(STORAGE, 200, 20);

    assertStored(200, withFirst(20, 20));
  }

  @Test
  public void testMultiReadLostBeforeReachingServerIsRetried() throws Exception {
    ship(STORAGE, 100, 10);
    PROXY.runBeforeNext(OpCode.multiRead, PROXY::resetConnections);
    PROXY.resetCounts();

    ship(STORAGE, 200, 20);

    assertTrue(PROXY.getCount(OpCode.multiRead) >= 2);
    assertStored(200, withFirst(20, 20));
  }

  @Test
  public void testReadErrorOtherThanNoNodeFailsTheCall() throws Exception {
    ship(STORAGE, 100, 10);
    DIRECT_ZK.getRecoverableZooKeeper().setAcl(
      OTHER_WRITER.getSerialReplicationRegionPeerNode(regions.get(0), PEER_ID),
      Collections.singletonList(
        new ACL(ZooDefs.Perms.ALL & ~ZooDefs.Perms.READ, ZooDefs.Ids.ANYONE_ID_UNSAFE)),
      -1);

    ReplicationException e = assertThrows(ReplicationException.class, () -> ship(STORAGE, 200, 20));

    assertTrue(e.getCause() instanceof KeeperException.NoAuthException);
  }

  private void ship(ZKReplicationQueueStorage storage, long position, long seqId)
    throws ReplicationException {
    storage.setWALPosition(SERVER, PEER_ID, wal, position, withFirst(seqId, seqId));
  }

  private Map<String, Long> withFirst(long first, long others) {
    Map<String, Long> seqIds = new LinkedHashMap<>();
    regions.forEach(r -> seqIds.put(r, others));
    seqIds.put(regions.get(0), first);
    return seqIds;
  }

  private static void assertRequests(long getData, long multiRead, long multi) {
    assertEquals("getData", getData, PROXY.getCount(OpCode.getData));
    assertEquals("multiRead", multiRead, PROXY.getCount(OpCode.multiRead));
    assertEquals("multi", multi, PROXY.getCount(OpCode.multi));
  }

  private void assertStored(long position, Map<String, Long> lastSeqIds)
    throws ReplicationException {
    assertEquals(position, OTHER_WRITER.getWALPosition(SERVER, PEER_ID, wal));
    for (Map.Entry<String, Long> e : lastSeqIds.entrySet()) {
      assertEquals(e.getKey(), e.getValue().longValue(),
        OTHER_WRITER.getLastSequenceId(e.getKey(), PEER_ID));
    }
  }
}
