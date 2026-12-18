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
package org.apache.hadoop.hbase.quotas;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Collections;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.HBaseConfiguration;
import org.apache.hadoop.hbase.NamespaceDescriptor;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.testclassification.RegionServerTests;
import org.apache.hadoop.hbase.testclassification.SmallTests;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import org.apache.hadoop.hbase.shaded.protobuf.ProtobufUtil;
import org.apache.hadoop.hbase.shaded.protobuf.generated.HBaseProtos;
import org.apache.hadoop.hbase.shaded.protobuf.generated.QuotaProtos.Quotas;
import org.apache.hadoop.hbase.shaded.protobuf.generated.QuotaProtos.Throttle;
import org.apache.hadoop.hbase.shaded.protobuf.generated.QuotaProtos.TimedQuota;

@Tag(RegionServerTests.TAG)
@Tag(SmallTests.TAG)
public class TestQuotaUtil {

  private static final Configuration CONF = HBaseConfiguration.create();
  private static final long DEFAULT_READ_NUM = 1000;
  private static final long DEFAULT_WRITE_NUM = 2000;
  private static final long GLOBAL_READ_NUM = 5000;
  private static final long NAMESPACE_READ_NUM = 6000;
  private static final long WRITE_NUM = 4242;
  private static final long REQUEST_NUM = 4343;
  private static final long REQUEST_SIZE = 4444;
  private static final long NO_LIMIT = Long.MAX_VALUE;
  private static final TableName TABLE = TableName.valueOf("ns", "table");
  private static final TableName OTHER_TABLE = TableName.valueOf("other");
  private static final String NAMESPACE = TABLE.getNamespaceAsString();
  private static final Throttle DEFAULT_THROTTLE = Throttle.newBuilder()
    .setReadNum(timedQuota(DEFAULT_READ_NUM)).setWriteNum(timedQuota(DEFAULT_WRITE_NUM)).build();

  static Stream<Arguments> userQuotaScopes() {
    Quotas globalRead = quotas(Throttle.newBuilder().setReadNum(timedQuota(GLOBAL_READ_NUM)));
    Quotas namespaceRead = quotas(Throttle.newBuilder().setReadNum(timedQuota(NAMESPACE_READ_NUM)));
    Quotas write = quotas(Throttle.newBuilder().setWriteNum(timedQuota(WRITE_NUM)));
    Quotas bypass = Quotas.newBuilder().setBypassGlobals(true).build();
    Quotas bypassRead = globalRead.toBuilder().setBypassGlobals(true).build();
    Map<String, Quotas> none = Collections.emptyMap();
    Map<TableName, Quotas> noTables = Collections.emptyMap();
    Map<TableName, Quotas> tableWrite = Map.of(TABLE, write);
    Map<String, Quotas> defaultNamespaceRead =
      Map.of(NamespaceDescriptor.DEFAULT_NAMESPACE_NAME_STR, namespaceRead);
    Quotas noQuotas = Quotas.getDefaultInstance();
    Throttle noDefaults = Throttle.getDefaultInstance();
    return Stream.of(
      Arguments.of("global write keeps read default", DEFAULT_THROTTLE, write, none, noTables,
        OTHER_TABLE, DEFAULT_READ_NUM, WRITE_NUM),
      Arguments.of("global request number keeps read and write defaults", DEFAULT_THROTTLE,
        quotas(Throttle.newBuilder().setReqNum(timedQuota(REQUEST_NUM))), none, noTables,
        OTHER_TABLE, DEFAULT_READ_NUM, DEFAULT_WRITE_NUM),
      Arguments.of("table-only user gets defaults on other tables", DEFAULT_THROTTLE, noQuotas,
        none, tableWrite, OTHER_TABLE, DEFAULT_READ_NUM, DEFAULT_WRITE_NUM),
      Arguments.of("table takes global read", DEFAULT_THROTTLE, globalRead, none, tableWrite, TABLE,
        GLOBAL_READ_NUM, WRITE_NUM),
      Arguments.of("table takes namespace read", DEFAULT_THROTTLE, noQuotas,
        Map.of(NAMESPACE, namespaceRead), tableWrite, TABLE, NAMESPACE_READ_NUM, WRITE_NUM),
      Arguments.of("table takes nearest of namespace and global read", DEFAULT_THROTTLE, globalRead,
        Map.of(NAMESPACE, namespaceRead), tableWrite, TABLE, NAMESPACE_READ_NUM, WRITE_NUM),
      Arguments.of("namespace takes global read", DEFAULT_THROTTLE, globalRead,
        Map.of(NAMESPACE, write), noTables, TABLE, GLOBAL_READ_NUM, WRITE_NUM),
      Arguments.of("default namespace applies to unqualified table", DEFAULT_THROTTLE, noQuotas,
        defaultNamespaceRead, noTables, OTHER_TABLE, NAMESPACE_READ_NUM, DEFAULT_WRITE_NUM),
      Arguments.of("unqualified table takes default namespace read", DEFAULT_THROTTLE, noQuotas,
        defaultNamespaceRead, Map.of(OTHER_TABLE, write), OTHER_TABLE, NAMESPACE_READ_NUM,
        WRITE_NUM),
      Arguments.of("bypass user gets no defaults", DEFAULT_THROTTLE, bypass, none, noTables,
        OTHER_TABLE, NO_LIMIT, NO_LIMIT),
      Arguments.of("bypass user keeps only explicit global read", DEFAULT_THROTTLE, bypassRead,
        none, noTables, OTHER_TABLE, GLOBAL_READ_NUM, NO_LIMIT),
      Arguments.of("bypass user's table does not take global read", DEFAULT_THROTTLE, bypassRead,
        none, tableWrite, TABLE, NO_LIMIT, WRITE_NUM),
      Arguments.of("no defaults: table does not take global read", noDefaults, globalRead, none,
        tableWrite, TABLE, NO_LIMIT, WRITE_NUM),
      Arguments.of("no defaults: other tables keep only global read", noDefaults, globalRead, none,
        tableWrite, OTHER_TABLE, GLOBAL_READ_NUM, NO_LIMIT));
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("userQuotaScopes")
  public void testUserQuotaScopes(String scenario, Throttle defaults, Quotas global,
    Map<String, Quotas> namespaces, Map<TableName, Quotas> tables, TableName lookup, long readNum,
    long writeNum) {
    QuotaLimiter limiter = QuotaUtil
      .buildUserQuotaState(CONF, global, namespaces, tables, defaults, Collections.emptyMap(), 1)
      .getTableLimiter(lookup);
    assertEquals(readNum, limiter.getReadNumLimit());
    assertEquals(writeNum, limiter.getWriteNumLimit());
  }

  @Test
  public void testTypesWithoutDefaultsAreNotCopiedBetweenScopes() {
    UserQuotaState state = QuotaUtil.buildUserQuotaState(CONF,
      quotas(Throttle.newBuilder().setReqSize(timedQuota(REQUEST_SIZE))), Collections.emptyMap(),
      Map.of(TABLE, quotas(Throttle.newBuilder().setWriteNum(timedQuota(WRITE_NUM)))),
      DEFAULT_THROTTLE, Collections.emptyMap(), 1);
    assertEquals(NO_LIMIT, state.getTableLimiter(TABLE).getReadLimit());
    assertEquals(REQUEST_SIZE, state.getTableLimiter(OTHER_TABLE).getReadLimit());
  }

  @Test
  public void testClusterScopeQuotasUseTheirOwnScopeFactor() {
    Quotas clusterRead =
      quotas(Throttle.newBuilder().setReadNum(clusterTimedQuota(GLOBAL_READ_NUM)));
    Quotas clusterWrite = quotas(Throttle.newBuilder().setWriteNum(clusterTimedQuota(WRITE_NUM)));
    UserQuotaState state = QuotaUtil.buildUserQuotaState(CONF, clusterRead, Collections.emptyMap(),
      Map.of(TABLE, clusterWrite), DEFAULT_THROTTLE, Map.of(TABLE, 0.25), 0.5);

    QuotaLimiter tableLimiter = state.getTableLimiter(TABLE);
    assertEquals(GLOBAL_READ_NUM / 2, tableLimiter.getReadNumLimit());
    assertEquals(WRITE_NUM / 4, tableLimiter.getWriteNumLimit());
    assertEquals(DEFAULT_WRITE_NUM, state.getTableLimiter(OTHER_TABLE).getWriteNumLimit());
  }

  @Test
  public void testExplicitTimedQuotaReplacesDefaultWhole() {
    TimedQuota explicitReadNum =
      TimedQuota.newBuilder().setTimeUnit(HBaseProtos.TimeUnit.MINUTES).setShare(0.5f).build();
    Quotas explicit = Quotas.newBuilder().setBypassGlobals(true)
      .setThrottle(Throttle.newBuilder().setReadNum(explicitReadNum)).build();

    Quotas merged = QuotaUtil.withDefaultThrottle(explicit, DEFAULT_THROTTLE);

    assertEquals(explicitReadNum, merged.getThrottle().getReadNum());
    assertEquals(DEFAULT_THROTTLE.getWriteNum(), merged.getThrottle().getWriteNum());
    assertTrue(merged.getBypassGlobals());
  }

  @Test
  public void testNoDefaultsLeavesQuotasUnchanged() {
    Quotas explicit = quotas(Throttle.newBuilder().setReadNum(timedQuota(5)));

    assertEquals(explicit, QuotaUtil.withDefaultThrottle(explicit, Throttle.getDefaultInstance()));
    assertEquals(Quotas.getDefaultInstance(),
      QuotaUtil.withDefaultThrottle(Quotas.getDefaultInstance(), Throttle.getDefaultInstance()));
  }

  private static Quotas quotas(Throttle.Builder throttle) {
    return Quotas.newBuilder().setThrottle(throttle).build();
  }

  private static TimedQuota timedQuota(long limit) {
    return ProtobufUtil.toTimedQuota(limit, TimeUnit.SECONDS, QuotaScope.MACHINE);
  }

  private static TimedQuota clusterTimedQuota(long limit) {
    return ProtobufUtil.toTimedQuota(limit, TimeUnit.SECONDS, QuotaScope.CLUSTER);
  }
}
