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
import static org.junit.Assert.assertFalse;

import java.io.IOException;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import org.apache.hadoop.hbase.HBaseClassTestRule;
import org.apache.hadoop.hbase.HBaseTestingUtility;
import org.apache.hadoop.hbase.HConstants;
import org.apache.hadoop.hbase.MetaTableAccessor;
import org.apache.hadoop.hbase.MetaTableAccessor.ReplicationBarrierResult;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.Delete;
import org.apache.hadoop.hbase.client.Get;
import org.apache.hadoop.hbase.client.Put;
import org.apache.hadoop.hbase.client.RegionInfo;
import org.apache.hadoop.hbase.client.RegionInfoBuilder;
import org.apache.hadoop.hbase.client.Table;
import org.apache.hadoop.hbase.master.RegionState;
import org.apache.hadoop.hbase.regionserver.HRegion;
import org.apache.hadoop.hbase.testclassification.MediumTests;
import org.apache.hadoop.hbase.testclassification.ReplicationTests;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.hadoop.hbase.util.EnvironmentEdgeManager;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.ClassRule;
import org.junit.Rule;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.rules.TestName;

/**
 * Checks that replication barriers removed by ReplicationBarrierCleaner stay invisible to the meta
 * reads SerialReplicationChecker makes, whether the delete is in the memstore, in its own flushed
 * file, or compacted away. If a deleted parent's barriers came back, the parent would look
 * unfinished, because the cleaner also removes its last pushed sequence id.
 */
@Category({ ReplicationTests.class, MediumTests.class })
public class TestReplicationBarrierVisibility {

  @ClassRule
  public static final HBaseClassTestRule CLASS_RULE =
    HBaseClassTestRule.forClass(TestReplicationBarrierVisibility.class);

  private static final HBaseTestingUtility UTIL = new HBaseTestingUtility();

  @Rule
  public final TestName name = new TestName();

  private TableName tableName;

  @BeforeClass
  public static void setUpBeforeClass() throws Exception {
    UTIL.startMiniCluster(1);
  }

  @AfterClass
  public static void tearDownAfterClass() throws Exception {
    UTIL.shutdownMiniCluster();
  }

  @Before
  public void setUp() throws IOException {
    tableName = TableName.valueOf(name.getMethodName());
    UTIL.compact(TableName.META_TABLE_NAME, true);
  }

  @Test
  public void testRemovedSplitParentStaysRemoved() throws IOException {
    long now = EnvironmentEdgeManager.currentTime();
    RegionInfo parent = RegionInfoBuilder.newBuilder(tableName).setRegionId(now - 10_000).build();
    RegionInfo daughterA = RegionInfoBuilder.newBuilder(tableName).setEndKey(Bytes.toBytes("m"))
      .setRegionId(now).build();
    RegionInfo daughterB = RegionInfoBuilder.newBuilder(tableName).setStartKey(Bytes.toBytes("m"))
      .setRegionId(now).build();

    addRegion(parent, now - 3, 10);
    flushMeta();
    addBarriers(parent, now - 2, 50);
    flushMeta();
    for (RegionInfo daughter : Arrays.asList(daughterA, daughterB)) {
      addRegion(daughter, now - 1, 100);
      addParents(daughter, Collections.singletonList(parent));
    }
    flushMeta();
    assertBarriers("before removal", parent, 10, 50);

    deleteFromMeta(new Delete(parent.getRegionName()).addFamily(HConstants.CATALOG_FAMILY));
    flushMeta();
    cleanRemovedRegion(parent);
    assertRemovedParent("delete in memstore", parent, daughterA, daughterB);

    int filesBeforeDeleteFlush = barrierStoreFileCount();
    flushMeta();
    assertEquals("the barrier delete should be in its own file", filesBeforeDeleteFlush + 1,
      barrierStoreFileCount());
    assertRemovedParent("delete flushed to its own file", parent, daughterA, daughterB);
    assertRemovedParent("delete flushed, read again from cache", parent, daughterA, daughterB);

    UTIL.compact(TableName.META_TABLE_NAME, true);
    assertEquals(1, barrierStoreFileCount());
    assertRemovedParent("after major compaction", parent, daughterA, daughterB);
  }

  @Test
  public void testTrimmedBarriersStayTrimmed() throws IOException {
    long now = EnvironmentEdgeManager.currentTime();
    RegionInfo region = RegionInfoBuilder.newBuilder(tableName).setRegionId(now - 10_000).build();
    addRegion(region, now - 3, 10);
    flushMeta();
    addBarriers(region, now - 2, 50);
    flushMeta();
    addBarriers(region, now - 1, 100);
    flushMeta();

    deleteFromMeta(
      new Delete(region.getRegionName()).addFamily(HConstants.REPLICATION_BARRIER_FAMILY, now - 2));
    assertBarriers("trim in memstore", region, 100);
    flushMeta();
    assertBarriers("trim flushed to its own file", region, 100);
    UTIL.compact(TableName.META_TABLE_NAME, true);
    assertBarriers("after major compaction", region, 100);
  }

  private void assertRemovedParent(String phase, RegionInfo parent, RegionInfo... daughters)
    throws IOException {
    assertBarriers(phase, parent);
    for (RegionInfo daughter : daughters) {
      ReplicationBarrierResult result = MetaTableAccessor.getReplicationBarrierResult(
        UTIL.getConnection(), tableName, daughter.getStartKey(), daughter.getEncodedNameAsBytes());
      assertArrayEquals(phase + ": daughter barriers", new long[] { 100 }, result.getBarriers());
      List<byte[]> parents = result.getParentRegionNames();
      assertEquals(phase + ": daughter parents", 1, parents.size());
      assertArrayEquals(phase + ": parent barriers through the daughter's parent reference",
        new long[0], MetaTableAccessor.getReplicationBarrier(UTIL.getConnection(), parents.get(0)));
    }
  }

  private void assertBarriers(String phase, RegionInfo region, long... expected)
    throws IOException {
    assertArrayEquals(phase + ": barriers of " + region.getEncodedName(), expected,
      MetaTableAccessor.getReplicationBarrier(UTIL.getConnection(), region.getRegionName()));
  }

  private void cleanRemovedRegion(RegionInfo region) throws IOException {
    try (Table meta = UTIL.getConnection().getTable(TableName.META_TABLE_NAME)) {
      assertFalse(
        meta.exists(new Get(region.getRegionName()).addFamily(HConstants.CATALOG_FAMILY)));
      meta.delete(
        new Delete(region.getRegionName()).addFamily(HConstants.REPLICATION_BARRIER_FAMILY));
    }
  }

  private void addRegion(RegionInfo region, long ts, long barrier) throws IOException {
    Put put = MetaTableAccessor.makePutFromRegionInfo(region, ts);
    put.addColumn(HConstants.CATALOG_FAMILY, HConstants.STATE_QUALIFIER, ts,
      Bytes.toBytes(RegionState.State.OPEN.name()));
    put.addColumn(HConstants.REPLICATION_BARRIER_FAMILY, HConstants.SEQNUM_QUALIFIER, ts,
      Bytes.toBytes(barrier));
    putToMeta(put);
  }

  private void addBarriers(RegionInfo region, long ts, long barrier) throws IOException {
    putToMeta(new Put(region.getRegionName()).addColumn(HConstants.REPLICATION_BARRIER_FAMILY,
      HConstants.SEQNUM_QUALIFIER, ts, Bytes.toBytes(barrier)));
  }

  private void addParents(RegionInfo region, List<RegionInfo> parents) throws IOException {
    putToMeta(new Put(region.getRegionName()).addColumn(HConstants.REPLICATION_BARRIER_FAMILY,
      MetaTableAccessor.REPLICATION_PARENT_QUALIFIER, MetaTableAccessor.getParentsBytes(parents)));
  }

  private void putToMeta(Put put) throws IOException {
    try (Table meta = UTIL.getConnection().getTable(TableName.META_TABLE_NAME)) {
      meta.put(put);
    }
  }

  private void deleteFromMeta(Delete delete) throws IOException {
    try (Table meta = UTIL.getConnection().getTable(TableName.META_TABLE_NAME)) {
      meta.delete(delete);
    }
  }

  private void flushMeta() throws IOException {
    UTIL.flush(TableName.META_TABLE_NAME);
  }

  private int barrierStoreFileCount() {
    HRegion meta = UTIL.getMiniHBaseCluster().getRegions(TableName.META_TABLE_NAME).get(0);
    return meta.getStore(HConstants.REPLICATION_BARRIER_FAMILY).getStorefilesCount();
  }
}
