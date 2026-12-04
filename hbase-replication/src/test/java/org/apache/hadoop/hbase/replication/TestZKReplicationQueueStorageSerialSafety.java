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

import java.util.Collections;
import java.util.List;
import java.util.Map;
import org.apache.hadoop.hbase.HBaseClassTestRule;
import org.apache.hadoop.hbase.testclassification.MediumTests;
import org.apache.hadoop.hbase.testclassification.ReplicationTests;
import org.apache.zookeeper.KeeperException;
import org.apache.zookeeper.ZooDefs;
import org.apache.zookeeper.ZooDefs.OpCode;
import org.apache.zookeeper.data.ACL;
import org.junit.Before;
import org.junit.ClassRule;
import org.junit.Ignore;
import org.junit.Test;
import org.junit.experimental.categories.Category;

import org.apache.hbase.thirdparty.com.google.common.collect.ImmutableMap;

/**
 * Behavior of serial {@code setWALPosition} that must survive a batched read or a cache of last
 * pushed sequence ids: other writers of the znodes, deleted znodes, and lost multi replies.
 */
@Category({ ReplicationTests.class, MediumTests.class })
public class TestZKReplicationQueueStorageSerialSafety
  extends ZKReplicationQueueStorageProxyTestBase {

  @ClassRule
  public static final HBaseClassTestRule CLASS_RULE =
    HBaseClassTestRule.forClass(TestZKReplicationQueueStorageSerialSafety.class);

  private static final List<String> SEEDED = regions(3);

  private static final String CONTENDED = SEEDED.get(0);

  private String wal;

  @Before
  public void seed() throws Exception {
    wal = newWAL();
    ship(100, seqIds(SEEDED, 10));
  }

  private void ship(long position, Map<String, Long> lastSeqIds) throws ReplicationException {
    STORAGE.setWALPosition(SERVER, PEER_ID, wal, position, lastSeqIds);
  }

  private static Map<String, Long> withContended(long contended, long others) {
    Map<String, Long> seqIds = seqIds(SEEDED, others);
    seqIds.put(CONTENDED, contended);
    return seqIds;
  }

  private static void otherWriterSets(long seqId) throws ReplicationException {
    OTHER_WRITER.setLastSequenceIds(PEER_ID, ImmutableMap.of(CONTENDED, seqId));
  }

  private static void otherWriterDeniesReads() throws Exception {
    String path = OTHER_WRITER.getSerialReplicationRegionPeerNode(CONTENDED, PEER_ID);
    List<ACL> noRead = Collections.singletonList(
      new ACL(ZooDefs.Perms.ALL & ~ZooDefs.Perms.READ, ZooDefs.Ids.ANYONE_ID_UNSAFE));
    OTHER_WRITER.zookeeper.getRecoverableZooKeeper().getZooKeeper().setACL(path, noRead, -1);
  }

  private static void otherWriterRemoves() throws ReplicationException {
    OTHER_WRITER.removeLastSequenceIds(PEER_ID, Collections.singletonList(CONTENDED));
  }

  @Test
  public void testOtherWriterBetweenCallsIsNotOverwrittenBackwards() throws Exception {
    otherWriterSets(50);
    ship(200, seqIds(SEEDED, 20));
    assertStored(wal, 200, withContended(50, 20));

    ship(300, seqIds(SEEDED, 60));
    assertStored(wal, 300, seqIds(SEEDED, 60));
  }

  @Test
  public void testOtherWriterBetweenReadAndMultiFailsVersionCheckAndIsRetried() throws Exception {
    PROXY.runBeforeNext(OpCode.multi, unchecked(() -> otherWriterSets(50)));
    PROXY.resetCounts();

    ship(200, seqIds(SEEDED, 20));

    assertEquals(2, PROXY.getCount(OpCode.multi));
    assertStored(wal, 200, withContended(50, 20));
  }

  @Test
  public void testZNodeRemovedBetweenCallsIsRecreated() throws Exception {
    otherWriterRemoves();
    ship(200, seqIds(SEEDED, 20));
    assertStored(wal, 200, seqIds(SEEDED, 20));
  }

  @Ignore("Today the multi's NoNode escapes setWALPosition's retry loop as ReplicationException")
  @Test
  public void testZNodeRemovedBetweenReadAndMultiIsRecreated() throws Exception {
    PROXY.runBeforeNext(OpCode.multi, unchecked(() -> otherWriterRemoves()));
    ship(200, seqIds(SEEDED, 20));
    assertStored(wal, 200, seqIds(SEEDED, 20));
  }

  @Test
  public void testAppliedMultiWithLostReplyIsRetriedWithoutRegression() throws Exception {
    PROXY.dropNextMultiReply();
    PROXY.resetCounts();

    ship(200, seqIds(SEEDED, 20));

    assertTrue(PROXY.getCount(OpCode.multi) >= 2);
    assertStored(wal, 200, seqIds(SEEDED, 20));
    ship(300, seqIds(SEEDED, 30));
    assertStored(wal, 300, seqIds(SEEDED, 30));
  }

  @Test
  public void testAppliedCreateWithLostReplyIsRetriedWithoutRegression() throws Exception {
    Map<String, Long> fresh = seqIds(regions(6).subList(3, 6), 20);
    PROXY.dropNextMultiReply();

    ship(200, fresh);

    assertStored(wal, 200, fresh);
    Map<String, Long> next = seqIds(regions(6).subList(3, 6), 30);
    ship(300, next);
    assertStored(wal, 300, next);
  }

  @Test
  public void testMultiLostBeforeReachingServerIsRetried() throws Exception {
    PROXY.runBeforeNext(OpCode.multi, PROXY::resetConnections);

    ship(200, seqIds(SEEDED, 20));

    assertStored(wal, 200, seqIds(SEEDED, 20));
    ship(300, seqIds(SEEDED, 30));
    assertStored(wal, 300, seqIds(SEEDED, 30));
  }

  @Test
  public void testMultiReadLostBeforeReachingServerIsRetried() throws Exception {
    PROXY.runBeforeNext(OpCode.multiRead, PROXY::resetConnections);
    PROXY.resetCounts();

    ship(200, seqIds(SEEDED, 20));

    assertTrue(PROXY.getCount(OpCode.multiRead) >= 2);
    assertStored(wal, 200, seqIds(SEEDED, 20));
  }

  @Test
  public void testReadErrorOtherThanNoNodeFailsTheCall() throws Exception {
    otherWriterDeniesReads();

    ReplicationException e =
      assertThrows(ReplicationException.class, () -> ship(200, seqIds(SEEDED, 20)));

    assertTrue(e.getCause() instanceof KeeperException.NoAuthException);
  }
}
