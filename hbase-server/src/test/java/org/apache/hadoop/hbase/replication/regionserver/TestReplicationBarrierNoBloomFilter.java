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

import java.io.IOException;
import org.apache.hadoop.hbase.HBaseClassTestRule;
import org.apache.hadoop.hbase.HBaseTestingUtility;
import org.apache.hadoop.hbase.HConstants;
import org.apache.hadoop.hbase.MetaTableAccessor;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.ColumnFamilyDescriptorBuilder;
import org.apache.hadoop.hbase.client.Delete;
import org.apache.hadoop.hbase.client.Put;
import org.apache.hadoop.hbase.client.RegionInfo;
import org.apache.hadoop.hbase.client.RegionInfoBuilder;
import org.apache.hadoop.hbase.client.Table;
import org.apache.hadoop.hbase.regionserver.BloomType;
import org.apache.hadoop.hbase.testclassification.MediumTests;
import org.apache.hadoop.hbase.testclassification.ReplicationTests;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.hadoop.hbase.util.EnvironmentEdgeManager;
import org.apache.hadoop.hbase.util.FSTableDescriptors;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.ClassRule;
import org.junit.Rule;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.rules.TestName;

/**
 * hbase:meta's rep_barrier family has a ROWCOL bloom filter whose chunk index is searched with the
 * plain byte comparator, while meta files are sorted with the meta comparator. A meta row whose
 * bytes sort before a file's first row, such as a region whose start key begins with a byte below
 * ',' in a file that starts at the table's empty-start-key row, fails the bloom check for that
 * file, so the single-column Get in MetaTableAccessor.getReplicationBarrier skips the file. Both
 * tests assert the correct result.
 */
@Category({ ReplicationTests.class, MediumTests.class })
public class TestReplicationBarrierNoBloomFilter {

  @ClassRule
  public static final HBaseClassTestRule CLASS_RULE =
    HBaseClassTestRule.forClass(TestReplicationBarrierNoBloomFilter.class);

  private static final HBaseTestingUtility UTIL = new HBaseTestingUtility();

  private static final byte[] LOW_BYTE_START_KEY = new byte[] { 0x10 };

  @Rule
  public final TestName name = new TestName();

  private RegionInfo first;

  private RegionInfo lowByte;

  @BeforeClass
  public static void setUpBeforeClass() throws Exception {
    UTIL.startMiniCluster(1);
    UTIL.getAdmin().modifyColumnFamily(TableName.META_TABLE_NAME,
      ColumnFamilyDescriptorBuilder.newBuilder(FSTableDescriptors.getReplBarrierFamilyDescForMeta())
        .setBloomFilterType(BloomType.NONE).build());
    UTIL.compact(TableName.META_TABLE_NAME, true);
  }

  @AfterClass
  public static void tearDownAfterClass() throws Exception {
    UTIL.shutdownMiniCluster();
  }

  @Before
  public void setUp() throws IOException {
    TableName tableName = TableName.valueOf(name.getMethodName());
    long now = EnvironmentEdgeManager.currentTime();
    first = RegionInfoBuilder.newBuilder(tableName).setEndKey(LOW_BYTE_START_KEY).setRegionId(now)
      .build();
    lowByte = RegionInfoBuilder.newBuilder(tableName).setStartKey(LOW_BYTE_START_KEY)
      .setRegionId(now).build();
    UTIL.compact(TableName.META_TABLE_NAME, true);
  }

  @Test
  public void testBarrierInFileStartingAtEmptyStartKeyRowIsVisible() throws IOException {
    addBarrier(first, 10);
    addBarrier(lowByte, 20);
    flushMeta();
    assertBarriers(first, 10);
    assertBarriers(lowByte, 20);
  }

  @Test
  public void testBarrierDeleteInFileStartingAtEmptyStartKeyRowIsVisible() throws IOException {
    addBarrier(lowByte, 20);
    flushMeta();
    assertBarriers(lowByte, 20);
    deleteBarriers(first);
    deleteBarriers(lowByte);
    assertBarriers(lowByte);
    flushMeta();
    assertBarriers(lowByte);
    UTIL.compact(TableName.META_TABLE_NAME, true);
    assertBarriers(lowByte);
  }

  private void assertBarriers(RegionInfo region, long... expected) throws IOException {
    assertArrayEquals("barriers of " + Bytes.toStringBinary(region.getRegionName()), expected,
      MetaTableAccessor.getReplicationBarrier(UTIL.getConnection(), region.getRegionName()));
  }

  private void addBarrier(RegionInfo region, long barrier) throws IOException {
    try (Table meta = UTIL.getConnection().getTable(TableName.META_TABLE_NAME)) {
      meta.put(new Put(region.getRegionName()).addColumn(HConstants.REPLICATION_BARRIER_FAMILY,
        HConstants.SEQNUM_QUALIFIER, Bytes.toBytes(barrier)));
    }
  }

  private void deleteBarriers(RegionInfo region) throws IOException {
    try (Table meta = UTIL.getConnection().getTable(TableName.META_TABLE_NAME)) {
      meta.delete(
        new Delete(region.getRegionName()).addFamily(HConstants.REPLICATION_BARRIER_FAMILY));
    }
  }

  private void flushMeta() throws IOException {
    UTIL.flush(TableName.META_TABLE_NAME);
  }
}
