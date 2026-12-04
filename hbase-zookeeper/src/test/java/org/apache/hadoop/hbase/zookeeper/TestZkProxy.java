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
package org.apache.hadoop.hbase.zookeeper;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.util.Collections;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.hadoop.hbase.HBaseClassTestRule;
import org.apache.hadoop.hbase.HBaseZKTestingUtility;
import org.apache.hadoop.hbase.testclassification.MediumTests;
import org.apache.hadoop.hbase.testclassification.ZKTests;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.zookeeper.CreateMode;
import org.apache.zookeeper.KeeperException;
import org.apache.zookeeper.Op;
import org.apache.zookeeper.Watcher.Event.KeeperState;
import org.apache.zookeeper.ZooDefs;
import org.apache.zookeeper.ZooDefs.OpCode;
import org.apache.zookeeper.ZooKeeper;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.ClassRule;
import org.junit.Rule;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.rules.TestName;

@Category({ ZKTests.class, MediumTests.class })
public class TestZkProxy {

  @ClassRule
  public static final HBaseClassTestRule CLASS_RULE =
    HBaseClassTestRule.forClass(TestZkProxy.class);

  private static final HBaseZKTestingUtility UTIL = new HBaseZKTestingUtility();

  private static ZkProxy PROXY;

  @Rule
  public final TestName name = new TestName();

  private final AtomicInteger disconnects = new AtomicInteger();

  private ZooKeeper zk;

  private String path;

  @BeforeClass
  public static void setUpBeforeClass() throws Exception {
    UTIL.startMiniZKCluster();
    PROXY = new ZkProxy("localhost", UTIL.getZkCluster().getClientPort());
  }

  @AfterClass
  public static void tearDownAfterClass() throws Exception {
    PROXY.close();
    UTIL.shutdownMiniZKCluster();
  }

  @Before
  public void setUp() throws Exception {
    CountDownLatch connected = new CountDownLatch(1);
    zk = new ZooKeeper("127.0.0.1:" + PROXY.getPort(), 30000, event -> {
      if (event.getState() == KeeperState.SyncConnected) {
        connected.countDown();
      } else if (event.getState() == KeeperState.Disconnected) {
        disconnects.incrementAndGet();
      }
    });
    assertTrue(connected.await(30, TimeUnit.SECONDS));
    path = "/" + name.getMethodName();
    zk.create(path, Bytes.toBytes("v0"), ZooDefs.Ids.OPEN_ACL_UNSAFE, CreateMode.PERSISTENT);
    PROXY.resetCounts();
  }

  @After
  public void tearDown() throws Exception {
    PROXY.setDelay(0, TimeUnit.MILLISECONDS);
    zk.close();
  }

  @Test
  public void testCountsRequestsByOpCode() throws Exception {
    for (int i = 0; i < 3; i++) {
      zk.getData(path, false, null);
    }
    zk.setData(path, Bytes.toBytes("v1"), -1);
    assertEquals(3, PROXY.getCount(OpCode.getData));
    assertEquals(1, PROXY.getCount(OpCode.setData));
    assertEquals(0, PROXY.getCount(OpCode.multi));
    PROXY.resetCounts();
    assertEquals(0, PROXY.getCount(OpCode.getData));
  }

  @Test
  public void testDelayAddsLatencyToEachRequest() throws Exception {
    PROXY.setDelay(50, TimeUnit.MILLISECONDS);
    long start = System.nanoTime();
    zk.getData(path, false, null);
    zk.getData(path, false, null);
    assertTrue(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start) >= 100);
  }

  @Test
  public void testDroppedMultiReplyIsAppliedButClientSeesConnectionLoss() throws Exception {
    long sessionId = zk.getSessionId();
    PROXY.dropNextMultiReply();
    assertThrows(KeeperException.ConnectionLossException.class,
      () -> zk.multi(Collections.singletonList(Op.setData(path, Bytes.toBytes("v1"), 0))));
    assertArrayEquals(Bytes.toBytes("v1"), getDataWhenReconnected());
    assertEquals(sessionId, zk.getSessionId());
  }

  @Test
  public void testResetConnectionsKeepsSession() throws Exception {
    long sessionId = zk.getSessionId();
    PROXY.resetConnections();
    assertArrayEquals(Bytes.toBytes("v0"), getDataWhenReconnected());
    assertEquals(sessionId, zk.getSessionId());
    assertTrue(disconnects.get() >= 1);
  }

  private byte[] getDataWhenReconnected() throws Exception {
    byte[][] data = new byte[1][];
    UTIL.waitFor(30000, () -> {
      try {
        data[0] = zk.getData(path, false, null);
        return true;
      } catch (KeeperException.ConnectionLossException e) {
        return false;
      }
    });
    return data[0];
  }
}
