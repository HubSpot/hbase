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
import static org.junit.Assert.assertTrue;
import static org.junit.Assume.assumeTrue;

import java.util.Arrays;
import java.util.List;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.HBaseClassTestRule;
import org.apache.hadoop.hbase.testclassification.MediumTests;
import org.apache.hadoop.hbase.testclassification.ReplicationTests;
import org.apache.zookeeper.ZooDefs.OpCode;
import org.junit.ClassRule;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;
import org.junit.runners.Parameterized.Parameter;
import org.junit.runners.Parameterized.Parameters;

import org.apache.hbase.thirdparty.com.google.common.collect.ImmutableMap;

/**
 * Pins how many ZooKeeper round-trips one {@code setWALPosition} costs: one multi-read for all
 * regions' last pushed sequence ids, then one multi. An empty map is what a non-serial peer passes,
 * and it costs no read at all.
 */
@RunWith(Parameterized.class)
@Category({ ReplicationTests.class, MediumTests.class })
public class TestZKReplicationQueueStorageCallCounts
  extends ZKReplicationQueueStorageProxyTestBase {

  @ClassRule
  public static final HBaseClassTestRule CLASS_RULE =
    HBaseClassTestRule.forClass(TestZKReplicationQueueStorageCallCounts.class);

  @Parameter
  public int regionCount;

  @Parameters(name = "{index}: regions={0}")
  public static List<Object[]> params() {
    return Arrays.asList(new Object[][] { { 0 }, { 1 }, { 8 }, { 50 } });
  }

  @Test
  public void testOneMultiReadForAllRegionsThenOneMulti() throws Exception {
    List<String> regions = regions(regionCount);
    String wal = newWAL();
    STORAGE.setWALPosition(SERVER, PEER_ID, wal, 100, seqIds(regions, 10));
    PROXY.resetCounts();

    STORAGE.setWALPosition(SERVER, PEER_ID, wal, 200, seqIds(regions, 20));

    assertEquals(0, PROXY.getCount(OpCode.getData));
    assertEquals(expectedMultiReads(), PROXY.getCount(OpCode.multiRead));
    assertEquals(1, PROXY.getCount(OpCode.multi));
    assertEquals(0, PROXY.getCount(OpCode.create));
    assertStored(wal, 200, seqIds(regions, 20));
  }

  @Test
  public void testFirstWriteOfARegionAlsoCreatesItsParentZNode() throws Exception {
    List<String> regions = regions(regionCount);
    String wal = newWAL();
    PROXY.resetCounts();

    STORAGE.setWALPosition(SERVER, PEER_ID, wal, 100, seqIds(regions, 10));

    assertEquals(expectedMultiReads(), PROXY.getCount(OpCode.multiRead));
    assertEquals(1, PROXY.getCount(OpCode.multi));
    assertTrue(PROXY.getCount(OpCode.create) >= regionCount);
    assertStored(wal, 100, seqIds(regions, 10));
  }

  @Test
  public void testBadVersionRetryRereadsEveryRegionInOneMultiRead() throws Exception {
    assumeTrue(regionCount > 0);
    List<String> regions = regions(regionCount);
    String wal = newWAL();
    STORAGE.setWALPosition(SERVER, PEER_ID, wal, 100, seqIds(regions, 10));
    PROXY.runBeforeNext(OpCode.multi, unchecked(
      () -> OTHER_WRITER.setLastSequenceIds(PEER_ID, ImmutableMap.of(regions.get(0), 15L))));
    PROXY.resetCounts();

    STORAGE.setWALPosition(SERVER, PEER_ID, wal, 200, seqIds(regions, 20));

    assertEquals(0, PROXY.getCount(OpCode.getData));
    assertEquals(2, PROXY.getCount(OpCode.multiRead));
    assertEquals(2, PROXY.getCount(OpCode.multi));
    assertStored(wal, 200, seqIds(regions, 20));
  }

  @Test
  public void testFlagOffReadsEachRegionWithItsOwnGetData() throws Exception {
    Configuration conf = new Configuration(PROXIED_CONF);
    conf.setBoolean(ZKReplicationQueueStorage.SERIAL_REPLICATION_ZK_MULTI_READ_KEY, false);
    ZKReplicationQueueStorage storage = new ZKReplicationQueueStorage(PROXIED_ZK, conf);
    List<String> regions = regions(regionCount);
    String wal = newWAL();
    storage.setWALPosition(SERVER, PEER_ID, wal, 100, seqIds(regions, 10));
    PROXY.resetCounts();

    storage.setWALPosition(SERVER, PEER_ID, wal, 200, seqIds(regions, 20));

    assertEquals(regionCount, PROXY.getCount(OpCode.getData));
    assertEquals(0, PROXY.getCount(OpCode.multiRead));
    assertEquals(1, PROXY.getCount(OpCode.multi));
    assertStored(wal, 200, seqIds(regions, 20));
  }

  private long expectedMultiReads() {
    return regionCount == 0 ? 0 : 1;
  }
}
