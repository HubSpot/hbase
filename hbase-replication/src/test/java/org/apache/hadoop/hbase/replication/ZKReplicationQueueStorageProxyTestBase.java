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

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.HBaseZKTestingUtility;
import org.apache.hadoop.hbase.HConstants;
import org.apache.hadoop.hbase.ServerName;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.hadoop.hbase.util.MD5Hash;
import org.apache.hadoop.hbase.zookeeper.ZKWatcher;
import org.apache.hadoop.hbase.zookeeper.ZkProxy;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.BeforeClass;

/**
 * A {@link ZKReplicationQueueStorage} whose ZooKeeper traffic goes through a {@link ZkProxy}, as a
 * replication source sees it, plus a second storage on a direct connection that plays the other
 * writers of the last pushed sequence id znodes (peer procedures, the barrier cleaner, hbck).
 */
public abstract class ZKReplicationQueueStorageProxyTestBase {

  protected static final HBaseZKTestingUtility UTIL = new HBaseZKTestingUtility();

  protected static final ServerName SERVER = ServerName.valueOf("127.0.0.1", 8000, 10000);

  // A normal (not recovered) queue id is the peer id.
  protected static final String PEER_ID = "1";

  private static final AtomicInteger WAL_COUNTER = new AtomicInteger();

  protected static ZkProxy PROXY;

  protected static Configuration PROXIED_CONF;

  protected static ZKWatcher PROXIED_ZK;

  private static ZKWatcher DIRECT_ZK;

  protected static ZKReplicationQueueStorage STORAGE;

  protected static ZKReplicationQueueStorage OTHER_WRITER;

  @BeforeClass
  public static void setUpBeforeClass() throws Exception {
    UTIL.startMiniZKCluster();
    PROXY = new ZkProxy("localhost", UTIL.getZkCluster().getClientPort());
    Configuration conf = new Configuration(UTIL.getConfiguration());
    conf.set(HConstants.ZOOKEEPER_QUORUM, "127.0.0.1");
    conf.setInt(HConstants.ZOOKEEPER_CLIENT_PORT, PROXY.getPort());
    conf.setInt("zookeeper.recovery.retry.intervalmill", 100);
    PROXIED_CONF = conf;
    PROXIED_ZK = new ZKWatcher(conf, "proxied", null);
    STORAGE = new ZKReplicationQueueStorage(PROXIED_ZK, conf);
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

  @After
  public void tearDown() throws Exception {
    PROXY.reset();
    OTHER_WRITER.removeQueue(SERVER, PEER_ID);
    OTHER_WRITER.removeLastSequenceIds(PEER_ID);
  }

  protected static List<String> regions(int count) {
    List<String> regions = new ArrayList<>(count);
    for (int i = 0; i < count; i++) {
      regions.add(MD5Hash.getMD5AsHex(Bytes.toBytes("region-" + i)));
    }
    return regions;
  }

  protected static Map<String, Long> seqIds(List<String> regions, long seqId) {
    Map<String, Long> seqIds = new LinkedHashMap<>();
    regions.forEach(r -> seqIds.put(r, seqId));
    return seqIds;
  }

  protected static String newWAL() throws ReplicationException {
    String wal = "wal." + WAL_COUNTER.incrementAndGet();
    STORAGE.addWAL(SERVER, PEER_ID, wal);
    return wal;
  }

  protected static void assertStored(String wal, long position, Map<String, Long> lastSeqIds)
    throws ReplicationException {
    assertEquals(position, OTHER_WRITER.getWALPosition(SERVER, PEER_ID, wal));
    for (Map.Entry<String, Long> e : lastSeqIds.entrySet()) {
      assertEquals("last pushed seq id of " + e.getKey(), e.getValue().longValue(),
        OTHER_WRITER.getLastSequenceId(e.getKey(), PEER_ID));
    }
  }

  @FunctionalInterface
  protected interface StorageAction {
    void run() throws ReplicationException;
  }

  /** For {@link ZkProxy#runBeforeNext}, which takes a plain {@link Runnable}. */
  protected static Runnable unchecked(StorageAction action) {
    return () -> {
      try {
        action.run();
      } catch (ReplicationException e) {
        throw new IllegalStateException(e);
      }
    };
  }
}
