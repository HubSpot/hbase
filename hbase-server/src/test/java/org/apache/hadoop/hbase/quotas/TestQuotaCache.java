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

import java.io.IOException;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;
import org.apache.hadoop.hbase.HBaseTestingUtil;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.Admin;
import org.apache.hadoop.hbase.testclassification.MediumTests;
import org.apache.hadoop.hbase.testclassification.RegionServerTests;
import org.apache.hadoop.hbase.util.EnvironmentEdgeManager;
import org.apache.hadoop.security.UserGroupInformation;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

@Tag(RegionServerTests.TAG)
@Tag(MediumTests.TAG)
public class TestQuotaCache {

  private static final HBaseTestingUtil TEST_UTIL = new HBaseTestingUtil();
  private static final int REFRESH_TIME_MS = 1000;
  private static final int DEFAULT_READ_NUM = 1000;
  private static final int DEFAULT_WRITE_NUM = 2000;
  private static final int EXPLICIT_LIMIT = 3737;
  private static final String SCOPED_USER = "scoped_user";
  private static final TableName SCOPED_TABLE = TableName.valueOf("my_namespace", "my_table");
  private static final TableName OTHER_TABLE = TableName.valueOf("my_table2");

  @AfterEach
  public void tearDown() throws Exception {
    ThrottleQuotaTestUtil.clearQuotaCache(TEST_UTIL);
    EnvironmentEdgeManager.reset();
    TEST_UTIL.shutdownMiniCluster();
  }

  @BeforeEach
  public void setUp() throws Exception {
    TEST_UTIL.getConfiguration().setBoolean(QuotaUtil.QUOTA_CONF_KEY, true);
    TEST_UTIL.getConfiguration().setInt(QuotaCache.REFRESH_CONF_KEY, REFRESH_TIME_MS);
    TEST_UTIL.getConfiguration().setInt(QuotaUtil.QUOTA_DEFAULT_USER_MACHINE_READ_NUM,
      DEFAULT_READ_NUM);
    TEST_UTIL.getConfiguration().setInt(QuotaUtil.QUOTA_DEFAULT_USER_MACHINE_WRITE_NUM,
      DEFAULT_WRITE_NUM);

    TEST_UTIL.startMiniCluster(1);
    TEST_UTIL.waitTableAvailable(QuotaTableUtil.QUOTA_TABLE_NAME);
  }

  @Test
  public void testUserQuotaLookup() throws Exception {
    QuotaCache quotaCache = getQuotaCache();
    final Admin admin = TEST_UTIL.getAdmin();
    admin.setQuota(QuotaSettingsFactory.throttleUser("my_user", ThrottleType.READ_NUMBER, 3737,
      TimeUnit.MINUTES));

    // Setting a quota and then looking it up from the cache should work, even if the cache has not
    // refreshed
    UserGroupInformation ugi = UserGroupInformation.createRemoteUser("my_user");
    QuotaLimiter quotaLimiter = quotaCache.getUserLimiter(ugi, TableName.valueOf("my_table"));
    assertEquals(3737, quotaLimiter.getReadNumLimit());

    // if no specific user quota, fall back to default
    ugi = UserGroupInformation.createRemoteUser("my_user2");
    quotaLimiter = quotaCache.getUserLimiter(ugi, TableName.valueOf("my_table"));
    assertEquals(1000, quotaLimiter.getReadNumLimit());

    // still works after refresh
    quotaCache.forceSynchronousCacheRefresh();
    ugi = UserGroupInformation.createRemoteUser("my_user");
    quotaLimiter = quotaCache.getUserLimiter(ugi, TableName.valueOf("my_table"));
    assertEquals(3737, quotaLimiter.getReadNumLimit());

    ugi = UserGroupInformation.createRemoteUser("my_user2");
    quotaLimiter = quotaCache.getUserLimiter(ugi, TableName.valueOf("my_table"));
    assertEquals(1000, quotaLimiter.getReadNumLimit());
  }

  static Stream<Arguments> explicitUserReadNumQuotas() {
    return Stream.of(Arguments.of(globalQuota(ThrottleType.READ_NUMBER), EXPLICIT_LIMIT),
      Arguments.of(tableQuota(ThrottleType.READ_NUMBER), DEFAULT_READ_NUM));
  }

  @ParameterizedTest
  @MethodSource("explicitUserReadNumQuotas")
  public void testExplicitUserQuotaKeepsDefaultsOnOtherTypes(QuotaSettings explicitQuota,
    long otherTableReadNum) throws Exception {
    QuotaCache quotaCache = applyQuotaSettings(List.of(explicitQuota));

    QuotaLimiter scopedLimiter = userLimiter(quotaCache, SCOPED_TABLE);
    assertEquals(EXPLICIT_LIMIT, scopedLimiter.getReadNumLimit());
    assertEquals(DEFAULT_WRITE_NUM, scopedLimiter.getWriteNumLimit());

    QuotaLimiter otherLimiter = userLimiter(quotaCache, OTHER_TABLE);
    assertEquals(otherTableReadNum, otherLimiter.getReadNumLimit());
    assertEquals(DEFAULT_WRITE_NUM, otherLimiter.getWriteNumLimit());
  }

  @Test
  public void testDefaultAppliesAfterExplicitTypeIsRemoved() throws Exception {
    QuotaCache quotaCache = applyQuotaSettings(
      List.of(globalQuota(ThrottleType.READ_NUMBER), globalQuota(ThrottleType.REQUEST_NUMBER)));
    assertEquals(EXPLICIT_LIMIT, userLimiter(quotaCache, OTHER_TABLE).getReadNumLimit());

    applyQuotaSettings(List.of(
      QuotaSettingsFactory.unthrottleUserByThrottleType(SCOPED_USER, ThrottleType.READ_NUMBER)));
    assertEquals(DEFAULT_READ_NUM, userLimiter(quotaCache, OTHER_TABLE).getReadNumLimit());
  }

  @Test
  public void testTableQuotaLookup() throws Exception {
    QuotaCache quotaCache = getQuotaCache();
    final Admin admin = TEST_UTIL.getAdmin();
    admin.setQuota(QuotaSettingsFactory.throttleTable(TableName.valueOf("my_table"),
      ThrottleType.READ_NUMBER, 3737, TimeUnit.MINUTES));

    // Setting a quota and then looking it up from the cache should work, even if the cache has not
    // refreshed
    QuotaLimiter quotaLimiter = quotaCache.getTableLimiter(TableName.valueOf("my_table"));
    assertEquals(3737, quotaLimiter.getReadNumLimit());

    // if no specific table quota, fall back to default
    quotaLimiter = quotaCache.getTableLimiter(TableName.valueOf("my_table2"));
    assertEquals(Long.MAX_VALUE, quotaLimiter.getReadNumLimit());

    // still works after refresh
    quotaCache.forceSynchronousCacheRefresh();
    quotaLimiter = quotaCache.getTableLimiter(TableName.valueOf("my_table"));
    assertEquals(3737, quotaLimiter.getReadNumLimit());

    quotaLimiter = quotaCache.getTableLimiter(TableName.valueOf("my_table2"));
    assertEquals(Long.MAX_VALUE, quotaLimiter.getReadNumLimit());
  }

  @Test
  public void testNamespaceQuotaLookup() throws Exception {
    QuotaCache quotaCache = getQuotaCache();
    final Admin admin = TEST_UTIL.getAdmin();
    admin.setQuota(QuotaSettingsFactory.throttleNamespace("my_namespace", ThrottleType.READ_NUMBER,
      3737, TimeUnit.MINUTES));

    // Setting a quota and then looking it up from the cache should work, even if the cache has not
    // refreshed
    QuotaLimiter quotaLimiter = quotaCache.getNamespaceLimiter("my_namespace");
    assertEquals(3737, quotaLimiter.getReadNumLimit());

    // if no specific namespace quota, fall back to default
    quotaLimiter = quotaCache.getNamespaceLimiter("my_namespace2");
    assertEquals(Long.MAX_VALUE, quotaLimiter.getReadNumLimit());

    // still works after refresh
    quotaCache.forceSynchronousCacheRefresh();
    quotaLimiter = quotaCache.getNamespaceLimiter("my_namespace");
    assertEquals(3737, quotaLimiter.getReadNumLimit());

    quotaLimiter = quotaCache.getNamespaceLimiter("my_namespace2");
    assertEquals(Long.MAX_VALUE, quotaLimiter.getReadNumLimit());
  }

  @Test
  public void testRegionServerQuotaLookup() throws Exception {
    QuotaCache quotaCache = getQuotaCache();
    final Admin admin = TEST_UTIL.getAdmin();
    admin.setQuota(QuotaSettingsFactory.throttleRegionServer("my_region_server",
      ThrottleType.READ_NUMBER, 3737, TimeUnit.MINUTES));

    // Setting a quota and then looking it up from the cache should work, even if the cache has not
    // refreshed
    QuotaLimiter quotaLimiter = quotaCache.getRegionServerQuotaLimiter("my_region_server");
    assertEquals(3737, quotaLimiter.getReadNumLimit());

    // if no specific server quota, fall back to default
    quotaLimiter = quotaCache.getRegionServerQuotaLimiter("my_region_server2");
    assertEquals(Long.MAX_VALUE, quotaLimiter.getReadNumLimit());

    // still works after refresh
    quotaCache.forceSynchronousCacheRefresh();
    quotaLimiter = quotaCache.getRegionServerQuotaLimiter("my_region_server");
    assertEquals(3737, quotaLimiter.getReadNumLimit());

    quotaLimiter = quotaCache.getRegionServerQuotaLimiter("my_region_server2");
    assertEquals(Long.MAX_VALUE, quotaLimiter.getReadNumLimit());
  }

  private static QuotaCache getQuotaCache() {
    return ThrottleQuotaTestUtil.getQuotaCaches(TEST_UTIL).stream().findAny().get();
  }

  private static QuotaCache applyQuotaSettings(List<QuotaSettings> quotas) throws IOException {
    for (QuotaSettings quota : quotas) {
      TEST_UTIL.getAdmin().setQuota(quota);
    }
    QuotaCache quotaCache = getQuotaCache();
    quotaCache.forceSynchronousCacheRefresh();
    return quotaCache;
  }

  private static QuotaLimiter userLimiter(QuotaCache quotaCache, TableName table) {
    return quotaCache.getUserLimiter(UserGroupInformation.createRemoteUser(SCOPED_USER), table);
  }

  private static QuotaSettings globalQuota(ThrottleType type) {
    return QuotaSettingsFactory.throttleUser(SCOPED_USER, type, EXPLICIT_LIMIT, TimeUnit.MINUTES);
  }

  private static QuotaSettings tableQuota(ThrottleType type) {
    return QuotaSettingsFactory.throttleUser(SCOPED_USER, SCOPED_TABLE, type, EXPLICIT_LIMIT,
      TimeUnit.MINUTES);
  }
}
