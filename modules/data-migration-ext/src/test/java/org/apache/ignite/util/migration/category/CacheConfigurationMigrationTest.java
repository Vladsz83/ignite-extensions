/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.ignite.util.migration.category;

import java.io.File;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import javax.cache.Cache;
import javax.cache.configuration.FactoryBuilder;
import org.apache.ignite.IgniteCache;
import org.apache.ignite.IgniteException;
import org.apache.ignite.Ignition;
import org.apache.ignite.cache.CacheAtomicityMode;
import org.apache.ignite.cache.CacheExistsException;
import org.apache.ignite.cache.CacheInterceptorAdapter;
import org.apache.ignite.cache.CacheMode;
import org.apache.ignite.cache.CacheRebalanceMode;
import org.apache.ignite.cache.CacheWriteSynchronizationMode;
import org.apache.ignite.cache.PartitionLossPolicy;
import org.apache.ignite.cache.QueryEntity;
import org.apache.ignite.cache.QueryIndex;
import org.apache.ignite.cache.QueryIndexType;
import org.apache.ignite.cache.affinity.rendezvous.RendezvousAffinityFunction;
import org.apache.ignite.cache.eviction.EvictionFilter;
import org.apache.ignite.cache.eviction.lru.LruEvictionPolicyFactory;
import org.apache.ignite.cache.store.CacheStoreAdapter;
import org.apache.ignite.cache.store.CacheStoreSession;
import org.apache.ignite.cache.store.CacheStoreSessionListener;
import org.apache.ignite.configuration.CacheConfiguration;
import org.apache.ignite.internal.processors.query.QueryEntityEx;
import org.apache.ignite.lang.IgniteCallable;
import org.apache.ignite.testframework.ListeningTestLogger;
import org.apache.ignite.testframework.LogListener;
import org.apache.ignite.util.migration.AbstractMigrationTest;
import org.apache.ignite.util.migration.IgniteMigrationConfiguration;
import org.apache.ignite.util.migration.IgniteToIgniteMigration;
import org.junit.Assume;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import static org.apache.ignite.internal.util.typedef.X.hasCause;
import static org.apache.ignite.testframework.GridTestUtils.assertThrows;
import static org.apache.ignite.testframework.GridTestUtils.cartesianProduct;

/** Cluster-to-cluster cache configuration migration tests. */
@RunWith(Parameterized.class)
public class CacheConfigurationMigrationTest extends AbstractMigrationTest {
    /** Whether to use a thick source endpoint. */
    @Parameterized.Parameter
    public boolean srcThick;

    /** Whether to use a thick destination endpoint. */
    @Parameterized.Parameter(1)
    public boolean destThick;

    /** Endpoint pairs. */
    @Parameterized.Parameters(name = "sourceThick={0}, destinationThick={1}")
    public static Collection<Object[]> endpoints() {
        return cartesianProduct(List.of(false, true), List.of(false, true));
    }

    /** Tests that separately serialized fields are restored before cache transformation and creation. */
    @Test
    public void testSeparatelySerializedCacheConfiguration() throws Exception {
        Assume.assumeTrue(srcThick);

        startClusters(1, 1);

        CacheConfiguration<Integer, String> srcCfg = smallCache("enriched");

        srcCfg.setCacheStoreFactory(FactoryBuilder.factoryOf(TestStore.class))
            .setCacheStoreSessionListenerFactories(FactoryBuilder.factoryOf(TestStoreListener.class))
            .setInterceptor(new CacheInterceptorAdapter<>())
            .setOnheapCacheEnabled(true)
            .setEvictionPolicyFactory(new LruEvictionPolicyFactory<>(100))
            .setEvictionFilter(new TestEvictionFilter());

        src.createCache(srcCfg);

        AtomicInteger transformed = new AtomicInteger();
        IgniteMigrationConfiguration cfg = new IgniteMigrationConfiguration();

        cfg.getCache().setCacheConfigurationTransformer(cacheCfg -> {
            assertTrue(hasSeparatelySerializedFields(cacheCfg));

            transformed.incrementAndGet();

            return cacheCfg;
        });

        LogListener warning = LogListener.matches("Thin destination supports only a subset of cache configuration properties").build();

        ListeningTestLogger testLog = new ListeningTestLogger(log, warning);

        IgniteToIgniteMigration.start(sourceEndpoint(true), destinationEndpoint(destThick), cfg, testLog);

        assertEquals(1, transformed.get());
        assertEquals(!destThick, warning.check());

        boolean fieldsPreserved = dest.compute(dest.cluster().forServers()).call((IgniteCallable<Boolean>)() -> {
            CacheConfiguration<?, ?> cacheCfg = Ignition.localIgnite().cache("enriched").getConfiguration(CacheConfiguration.class);

            return hasSeparatelySerializedFields(cacheCfg);
        });

        assertEquals(destThick, fieldsPreserved);
    }

    /** Checks fields serialized separately from the main cache configuration. */
    private static boolean hasSeparatelySerializedFields(CacheConfiguration<?, ?> cfg) {
        return cfg.getCacheStoreFactory() != null && cfg.getCacheStoreSessionListenerFactories() != null &&
            cfg.getCacheStoreSessionListenerFactories().length == 1 && cfg.getInterceptor() != null &&
            cfg.getEvictionPolicyFactory() != null && cfg.getEvictionFilter() != null;
    }

    /** Tests that skipping enrichment disables store operations and omits separately serialized fields. */
    @Test
    public void testSkipCacheConfigurationEnrichment() throws Exception {
        // Enrichment is available only on a thick source; verify both destination connection types.
        Assume.assumeTrue(srcThick);

        startClusters(1, 1);

        CacheConfiguration<Integer, String> srcCfg = smallCache("basic-config");

        srcCfg.setCacheStoreFactory(FactoryBuilder.factoryOf(TestStore.class))
            .setInterceptor(new CacheInterceptorAdapter<>())
            .setReadThrough(true)
            .setWriteThrough(true);

        src.createCache(srcCfg).put(1, "value");

        IgniteMigrationConfiguration cfg = migrationOptions("--cache-skip-enrichment", "--cache-data-skip-cdc-info");

        migrate(true, destinationEndpoint(destThick), cfg);

        assertEquals("value", dest.cache("basic-config").get(1));

        CacheConfiguration<?, ?> actual = dest.cache("basic-config").getConfiguration(CacheConfiguration.class);

        assertNull(actual.getCacheStoreFactory());
        assertNull(actual.getInterceptor());
        assertFalse(actual.isReadThrough());
        assertFalse(actual.isWriteThrough());
    }

    /** Tests that missing interceptor classes prevent migration unless enrichment is skipped. */
    @Test
    public void testMissingCacheConfigurationClass() throws Exception {
        // Enrichment is specific to thick sources; both destination types must support the reduced configuration.
        Assume.assumeTrue(srcThick);

        String clsName = "migration.unavailable.IsolatedInterceptor";

        assertThrows(log, () -> Class.forName(clsName), ClassNotFoundException.class, clsName);

        startClusters(1, 1);

        src.compute(src.cluster().forServers()).run(() -> {
            try {
                @SuppressWarnings("unchecked")
                CacheInterceptorAdapter<Integer, String> interceptor =
                    (CacheInterceptorAdapter<Integer, String>)Class.forName(clsName).getConstructor().newInstance();

                CacheConfiguration<Integer, String> cacheCfg = smallCache("isolated-interceptor");

                Ignition.localIgnite().getOrCreateCache(cacheCfg.setInterceptor(interceptor)).put(1, "value");
            }
            catch (ReflectiveOperationException e) {
                throw new IgniteException("Failed to create source interceptor.", e);
            }
        });

        IgniteMigrationConfiguration cfg = migrationOptions("--cache-data-skip-cdc-info");

        Throwable err = assertMigrationFails(srcThick, destinationEndpoint(destThick), cfg, IgniteException.class,
            "Failed to restore cache configuration");

        assertTrue("Expected the migration process to lack " + clsName, hasCause(err, clsName, ClassNotFoundException.class));
        assertNull(dest.cache("isolated-interceptor"));

        migrate(true, destinationEndpoint(destThick), migrationOptions("--cache-skip-enrichment", "--cache-data-skip-cdc-info"));

        assertEquals("value", dest.cache("isolated-interceptor").get(1));
        assertNull(dest.cache("isolated-interceptor").getConfiguration(CacheConfiguration.class).getInterceptor());
    }

    /** {@inheritDoc} */
    @Override protected String sourceServerClassPath() throws Exception {
        return new File(getClass().getResource("/migration/isolated/").toURI()).getAbsolutePath();
    }

    /** {@inheritDoc} */
    @Override protected boolean isMultiJvm() {
        return true;
    }

    /** Tests that filtered and unfiltered migrations reject existing caches before writing entries. */
    @Test
    public void testExistingCacheFails() throws Exception {
        // Use only the thick source to speed up the test; both destination APIs still check the existing-cache error.
        Assume.assumeTrue(srcThick);

        startClusters(1, 1);

        src.createCache(smallCache("selected").setGroupName("included")).put(1, "source");
        dest.createCache(smallCache("selected")).put(3, "retain");

        for (IgniteMigrationConfiguration cfg : List.of(migrationOptions("--cache-group-names", "included"), migrationOptions())) {
            assertMigrationFails(srcThick, destinationEndpoint(destThick), cfg, CacheExistsException.class,
                "Destination cache already exists");

            assertNull(dest.cache("selected").get(1));
            assertEquals("retain", dest.cache("selected").get(3));
        }
    }

    /** Tests that the filter selects cache groups and ungrouped caches by name. */
    @Test
    public void testCacheGroupFilter() throws Exception {
        startClusters(1, 1);

        src.createCache(smallCache("selected").setGroupName("included")).put(1, "included");
        src.createCache(smallCache("excluded").setGroupName("excluded")).put(2, "excluded");
        src.createCache(smallCache("standalone")).put(3, "standalone");

        CustomData custom = new CustomData("included", 7, "London");

        src.createCache(smallCache("custom").setGroupName("included")).put(4, custom);

        assertNull(dest.binary().type(CustomData.class.getName()));

        migrate(srcThick, destinationEndpoint(destThick), migrationOptions("--cache-group-names", "included,standalone"));

        assertEquals("included", dest.cache("selected").get(1));
        assertEquals("standalone", dest.cache("standalone").get(3));

        assertEquals(custom, dest.cache("custom").get(4));
        assertNotNull(dest.binary().type(CustomData.class.getName()));

        assertNull(dest.cache("excluded"));
    }

    /** Tests that both client types preserve supported cache settings, including affinity and query entities. */
    @Test
    public void testCacheConfigurationIsPreserved() throws Exception {
        // Keep two servers per cluster to exercise affinity and backup placement on different nodes.
        startClusters(2, 2);

        int parts = 37;

        // Thin migration only supports the standard Rendezvous affinity function.
        RendezvousAffinityFunction aff = srcThick && destThick
            ? new CustomAffinityFunction(parts)
            : new RendezvousAffinityFunction(true, parts);

        CacheConfiguration<Integer, Integer> srcCfg = new CacheConfiguration<Integer, Integer>("full-config")
            .setAtomicityMode(CacheAtomicityMode.TRANSACTIONAL)
            .setBackups(2)
            .setCacheMode(CacheMode.PARTITIONED)
            .setGroupName("full-config-group")
            .setEagerTtl(false)
            .setReadFromBackup(false)
            .setWriteSynchronizationMode(CacheWriteSynchronizationMode.FULL_SYNC)
            .setCopyOnRead(false)
            .setStatisticsEnabled(true)
            .setSqlEscapeAll(true)
            .setSqlSchema("MIGRATION")
            .setSqlIndexMaxInlineSize(73)
            .setPartitionLossPolicy(PartitionLossPolicy.READ_ONLY_SAFE)
            .setAffinity(aff)
            .setRebalanceMode(CacheRebalanceMode.SYNC)
            .setRebalanceOrder(5)
            .setMaxConcurrentAsyncOperations(8)
            .setMaxQueryIteratorsCount(7)
            .setOnheapCacheEnabled(true)
            .setQueryEntities(List.of(new QueryEntity()
                .setKeyType(Integer.class.getName())
                .setValueType(Integer.class.getName())));

        src.createCache(srcCfg);

        migrate(srcThick, destinationEndpoint(destThick), new IgniteMigrationConfiguration());

        CacheConfiguration<?, ?> destCfg = dest.cache("full-config").getConfiguration(CacheConfiguration.class);

        assertEquals(srcCfg.getAtomicityMode(), destCfg.getAtomicityMode());
        assertEquals(srcCfg.getBackups(), destCfg.getBackups());
        assertEquals(srcCfg.getCacheMode(), destCfg.getCacheMode());
        assertEquals(srcCfg.getGroupName(), destCfg.getGroupName());
        assertEquals(srcCfg.isEagerTtl(), destCfg.isEagerTtl());
        assertEquals(srcCfg.isReadFromBackup(), destCfg.isReadFromBackup());
        assertEquals(srcCfg.getWriteSynchronizationMode(), destCfg.getWriteSynchronizationMode());
        assertEquals(srcCfg.isCopyOnRead(), destCfg.isCopyOnRead());
        assertEquals(srcCfg.isStatisticsEnabled(), destCfg.isStatisticsEnabled());
        assertEquals(srcCfg.isSqlEscapeAll(), destCfg.isSqlEscapeAll());
        assertEquals(srcCfg.getSqlSchema(), destCfg.getSqlSchema());
        assertEquals(srcCfg.getSqlIndexMaxInlineSize(), destCfg.getSqlIndexMaxInlineSize());
        assertEquals(srcCfg.getPartitionLossPolicy(), destCfg.getPartitionLossPolicy());

        QueryEntity srcEntity = srcCfg.getQueryEntities().iterator().next();
        QueryEntity destEntity = destCfg.getQueryEntities().iterator().next();

        assertEquals(srcEntity.getKeyType(), destEntity.getKeyType());
        assertEquals(srcEntity.getValueType(), destEntity.getValueType());
        assertEquals(srcEntity.getTableName(), destEntity.getTableName());
        assertEquals(srcEntity.getFields(), destEntity.getFields());

        RendezvousAffinityFunction destAff = (RendezvousAffinityFunction)destCfg.getAffinity();

        assertEquals(aff.getClass(), destAff.getClass());
        assertEquals(aff.getPartitions(), destAff.getPartitions());
        assertEquals(aff.isExcludeNeighbors(), destAff.isExcludeNeighbors());

        if (aff instanceof CustomAffinityFunction custom)
            assertEquals(custom.marker, ((CustomAffinityFunction)destAff).marker);

        // Thin client cache configuration does not expose these cache settings.
        if (srcThick && destThick) {
            assertEquals(srcCfg.getRebalanceMode(), destCfg.getRebalanceMode());
            assertEquals(srcCfg.getRebalanceOrder(), destCfg.getRebalanceOrder());
            assertEquals(srcCfg.getMaxConcurrentAsyncOperations(), destCfg.getMaxConcurrentAsyncOperations());
            assertEquals(srcCfg.getMaxQueryIteratorsCount(), destCfg.getMaxQueryIteratorsCount());
            assertEquals(srcCfg.isOnheapCacheEnabled(), destCfg.isOnheapCacheEnabled());
        }
    }

    /** Tests that a transformer can skip caches, rename them and change affinity without losing source partitions. */
    @Test
    public void testCacheConfigurationTransformers() throws Exception {
        // Keep two servers per cluster to exercise redistribution from a replicated cache to a partitioned cache.
        startClusters(2, 2);

        int srcParts = 64;
        int destParts = srcParts / 2;
        int backups = 2;

        IgniteCache<Integer, String> cache = src.createCache(new CacheConfiguration<Integer, String>("replicated")
            .setCacheMode(CacheMode.REPLICATED)
            .setAffinity(new RendezvousAffinityFunction(false, srcParts)));

        // A scan scheduled with the transformed partition count would miss this key.
        int key = partitionKeys(cache, srcParts - 1, 1, 0).get(0);

        cache.put(key, "value");
        src.createCache(smallCache("ignored")).put(1, "ignored");

        AtomicInteger cacheSelections = new AtomicInteger();
        IgniteMigrationConfiguration mCfg = new IgniteMigrationConfiguration();

        mCfg.getCache().setCacheConfigurationTransformer(cfg -> {
            cacheSelections.incrementAndGet();

            if (cfg.getName().equals("ignored"))
                return null;

            return cfg.setName("partitioned")
                .setCacheMode(CacheMode.PARTITIONED)
                .setBackups(backups)
                .setAffinity(new RendezvousAffinityFunction(false, destParts));
        });

        migrate(srcThick, destinationEndpoint(destThick), mCfg);

        IgniteCache<Object, Object> copy = dest.cache("partitioned");

        assertEquals(2, cacheSelections.get());
        assertEquals(1, copy.size());
        assertEquals("value", copy.get(key));
        assertNull(dest.cache("replicated"));
        assertNull(dest.cache("ignored"));

        CacheConfiguration<?, ?> destCfg = copy.getConfiguration(CacheConfiguration.class);

        RendezvousAffinityFunction destAff = (RendezvousAffinityFunction)destCfg.getAffinity();

        assertEquals(CacheMode.PARTITIONED, destCfg.getCacheMode());
        assertEquals(backups, destCfg.getBackups());
        assertEquals(destParts, destAff.getPartitions());
        assertFalse(destAff.isExcludeNeighbors());
    }

    /** Tests that skipping creation reuses existing caches and leaves missing empty caches absent. */
    @Test
    public void testSkipCacheCreation() throws Exception {
        // Use only the thick source to speed up the test; both destination APIs still exercise disabled cache creation.
        Assume.assumeTrue(srcThick);

        startClusters(1, 1);

        src.createCache(smallCache("existing")).put(1, "source");
        src.createCache(smallCache("missing"));

        dest.createCache(smallCache("existing")).put(2, "retained");

        migrate(srcThick, destinationEndpoint(destThick), migrationOptions("--cache-skip-creation"));

        assertEquals("source", dest.cache("existing").get(1));
        assertEquals("retained", dest.cache("existing").get(2));

        assertNull(dest.cache("missing"));
    }

    /** Tests that writing to a missing cache fails when creation is disabled. */
    @Test
    public void testSkipCacheCreationWithMissingDestination() throws Exception {
        // Use only the thick source to speed up the test; the missing-cache write is checked with both destination APIs.
        Assume.assumeTrue(srcThick);

        startClusters(1, 1);

        src.createCache(smallCache("missing")).put(1, "value");

        assertMigrationFails(srcThick, destinationEndpoint(destThick), migrationOptions("--cache-skip-creation"),
            IgniteException.class, "Migration worker failed.");

        assertNull(dest.cache("missing"));
    }

    /** Tests that an existing destination cache retains entries absent from the source. */
    @Test
    public void testCreateCacheIfNotExists() throws Exception {
        // Use only the thick source to speed up the test; both destination APIs still check existing-cache handling.
        Assume.assumeTrue(srcThick);

        startClusters(1, 1);

        src.createCache(smallCache("existing")).put(1, "source");
        dest.createCache(smallCache("existing")).put(2, "retained");

        migrate(srcThick, destinationEndpoint(destThick), migrationOptions("--cache-create-if-not-exists"));

        assertEquals("source", dest.cache("existing").get(1));
        assertEquals("retained", dest.cache("existing").get(2));
    }

    /** Tests that duplicate transformed names fail before cache creation or data transfer. */
    @Test
    public void testDuplicateTransformedCacheNames() throws Exception {
        startClusters(1, 1);

        src.createCache(smallCache("first")).put(1, "first");
        src.createCache(smallCache("second")).put(2, "second");

        assertDuplicateCacheNamesRejected(new IgniteMigrationConfiguration());
        assertNull(dest.cache("duplicate"));

        dest.createCache(smallCache("duplicate")).put(3, "retained");

        assertDuplicateCacheNamesRejected(migrationOptions("--cache-create-if-not-exists"));
        assertDuplicateCacheNamesRejected(migrationOptions("--cache-skip-creation"));

        assertEquals("retained", dest.cache("duplicate").get(3));
        assertNull(dest.cache("duplicate").get(1));
        assertNull(dest.cache("duplicate").get(2));
    }

    /** Checks that the error identifies both source caches and their common destination. */
    private void assertDuplicateCacheNamesRejected(IgniteMigrationConfiguration cfg) throws Exception {
        cfg.getCache().setCacheConfigurationTransformer(cache -> cache.setName("duplicate"));

        Throwable err = assertMigrationFails(srcThick, destinationEndpoint(destThick), cfg, IgniteException.class,
            "Multiple source caches map to the same destination cache");

        String msg = err.getMessage();

        assertTrue(msg.contains("first"));
        assertTrue(msg.contains("second"));
        assertTrue(msg.contains("duplicate"));
    }

    /** Tests that SQL tables and their data remain queryable after migration. */
    @Test
    public void testSqlCacheMigration() throws Exception {
        startClusters(1, 1);

        sql(src, "CREATE TABLE SQL_CONFIG_TEST (ID INT PRIMARY KEY, VAL VARCHAR) WITH \"BACKUPS=0\"");
        sql(src, "INSERT INTO SQL_CONFIG_TEST VALUES (1, 'one'), (2, 'two')");

        migrate(srcThick, destinationEndpoint(destThick), new IgniteMigrationConfiguration());

        String qry = "SELECT ID, VAL FROM SQL_CONFIG_TEST ORDER BY ID";

        assertEquals(sql(src, qry), sql(dest, qry));

        assertTrue(dest.cacheNames().stream().filter(name -> name.contains("SQL_CONFIG_TEST"))
            .map(name -> dest.cache(name).getConfiguration(CacheConfiguration.class))
            .anyMatch(cacheCfg -> !cacheCfg.getQueryEntities().isEmpty()));
    }

    /** Tests that query fields, aliases and supported indexes are preserved. */
    @Test
    public void testQueryEntityMigration() throws Exception {
        startClusters(1, 1);

        LinkedHashMap<String, String> fields = new LinkedHashMap<>();

        fields.put("name", String.class.getName());
        fields.put("age", Integer.class.getName());
        fields.put("city", String.class.getName());

        LinkedHashMap<String, Boolean> idxFields = new LinkedHashMap<>();

        idxFields.put("age", true);
        idxFields.put("city", false);

        QueryEntity entity = new QueryEntity().setKeyType(Integer.class.getName()).setValueType(CustomData.class.getName())
            .setTableName("TEST_TABLE").setFields(fields)
            .setAliases(Map.of("name", "NAME", "age", "AGE", "city", "CITY"))
            .setIndexes(List.of(new QueryIndex(idxFields, QueryIndexType.SORTED).setName("QUERY_ENTITY_AGE_CITY_IDX")));

        CustomData val = new CustomData("query-entity", 7, "London");

        src.createCache(smallCache("query-entity-cache")
            .setSqlSchema("PUBLIC").setSqlEscapeAll(true).setQueryEntities(List.of(entity))).put(1, val);

        migrate(srcThick, destinationEndpoint(destThick), new IgniteMigrationConfiguration());

        assertEquals(val, dest.<Integer, CustomData>cache("query-entity-cache").get(1));

        QueryEntity migratedEntity = (QueryEntity)dest.cache("query-entity-cache")
            .getConfiguration(CacheConfiguration.class).getQueryEntities().iterator().next();

        assertEquals(entity.getFields(), migratedEntity.getFields());
        assertEquals(entity.getAliases(), migratedEntity.getAliases());

        // TODO: Remove this condition after https://issues.apache.org/jira/browse/IGNITE-29377
        if (srcThick && destThick)
            assertEquals(entity.getIndexes(), migratedEntity.getIndexes());
    }

    /** Tests that schema changes, indexes and dependent views survive migration and a subsequent rerun. */
    @Test
    public void testSqlSchema() throws Exception {
        // Thin migration does not transfer SQL views or distributed metastorage records.
        Assume.assumeTrue(srcThick && destThick);

        startClusters(1, 1);

        sql(src, "CREATE TABLE MIGRATION_TEST (ID INT PRIMARY KEY, NAME VARCHAR) WITH \"BACKUPS=0\"");
        sql(src, "ALTER TABLE MIGRATION_TEST ADD COLUMN AGE INT");
        sql(src, "CREATE INDEX MIGRATION_TEST_AGE ON MIGRATION_TEST (AGE)");
        sql(src, "INSERT INTO MIGRATION_TEST VALUES (1, 'Alice', 30)");
        sql(src, "CREATE VIEW MIGRATION_VIEW AS SELECT ID, AGE FROM MIGRATION_TEST");
        sql(src, "CREATE VIEW NESTED_VIEW AS SELECT ID FROM MIGRATION_VIEW");

        QueryEntity entity = new QueryEntity(Integer.class.getName(), String.class.getName()).setTableName("API_TABLE");

        src.createCache(smallCache("api-cache").setSqlSchema("PUBLIC").setQueryEntities(List.of(entity))).put(1, "api-value");

        sql(src, "CREATE VIEW API_VIEW AS SELECT _KEY, _VAL FROM API_TABLE");

        migrate(true, destinationEndpoint(true), new IgniteMigrationConfiguration());

        assertEquals(sql(src, "SELECT ID, NAME, AGE FROM MIGRATION_TEST"), sql(dest, "SELECT ID, NAME, AGE FROM MIGRATION_TEST"));
        assertEquals(sql(src, "SELECT * FROM MIGRATION_VIEW"), sql(dest, "SELECT * FROM MIGRATION_VIEW"));
        assertEquals(sql(src, "SELECT * FROM NESTED_VIEW"), sql(dest, "SELECT * FROM NESTED_VIEW"));
        assertEquals(sql(src, "SELECT * FROM API_VIEW"), sql(dest, "SELECT * FROM API_VIEW"));
        assertFalse(sql(dest, "SELECT INDEX_NAME FROM SYS.INDEXES WHERE INDEX_NAME = 'MIGRATION_TEST_AGE'").isEmpty());

        migrate(true, destinationEndpoint(true), migrationOptions("--cache-create-if-not-exists"));

        assertEquals(sql(src, "SELECT * FROM NESTED_VIEW"), sql(dest, "SELECT * FROM NESTED_VIEW"));
        assertEquals(sql(src, "SELECT * FROM API_VIEW"), sql(dest, "SELECT * FROM API_VIEW"));
    }

    /** Tests that DROP TABLE still works for a migrated SQL table and that API-created caches keep their origin. */
    @Test
    public void testCacheApiAndSqlCacheConfigurations() throws Exception {
        // Thin source configurations do not expose the cache descriptor's SQL-created flag.
        Assume.assumeTrue(srcThick && destThick);

        startClusters(1, 1);

        QueryEntity entity = new QueryEntity()
            .setKeyType(Integer.class.getName())
            .setValueType(Integer.class.getName());
        QueryEntityEx entityEx = new QueryEntityEx(entity).sql(false);

        src.createCache(smallCache("query-entity-cache").setQueryEntities(List.of(entity)));
        src.createCache(smallCache("query-entity-ex-cache").setQueryEntities(List.of(entityEx)));

        sql(src, "CREATE TABLE SQL_CREATED (ID INT PRIMARY KEY, VAL INT)");

        migrate(true, destinationEndpoint(true), new IgniteMigrationConfiguration());

        sql(dest, "DROP TABLE SQL_CREATED");

        assertNull(dest.cache("SQL_PUBLIC_SQL_CREATED"));
        assertFalse(dest.context().cache().cacheDescriptor("query-entity-cache").sql());
        assertFalse(dest.context().cache().cacheDescriptor("query-entity-ex-cache").sql());

        QueryEntity migratedEntity = (QueryEntity)dest.cache("query-entity-ex-cache")
            .getConfiguration(CacheConfiguration.class).getQueryEntities().iterator().next();

        assertTrue(migratedEntity instanceof QueryEntityEx);
        assertFalse(((QueryEntityEx)migratedEntity).sql());
    }

    /** Custom Rendezvous affinity implementation used to verify thick-client configuration preservation. */
    private static class CustomAffinityFunction extends RendezvousAffinityFunction {
        /** */
        private static final long serialVersionUID = 0L;

        /** Custom property preserved when the affinity function is migrated. */
        private final String marker;

        /** */
        private CustomAffinityFunction(int parts) {
            super(true, parts);

            marker = "custom-affinity";
        }
    }

    /** Store used to verify cache configuration transfer. */
    public static class TestStore extends CacheStoreAdapter<Integer, String> {
        /** {@inheritDoc} */
        @Override public String load(Integer key) {
            return null;
        }

        /** {@inheritDoc} */
        @Override public void write(Cache.Entry<? extends Integer, ? extends String> entry) {
            // No-op.
        }

        /** {@inheritDoc} */
        @Override public void delete(Object key) {
            // No-op.
        }
    }

    /** Store listener used to verify cache configuration transfer. */
    public static class TestStoreListener implements CacheStoreSessionListener {
        /** {@inheritDoc} */
        @Override public void onSessionStart(CacheStoreSession ses) {
            // No-op.
        }

        /** {@inheritDoc} */
        @Override public void onSessionEnd(CacheStoreSession ses, boolean commit) {
            // No-op.
        }
    }

    /** Eviction filter used to verify cache configuration transfer. */
    private static class TestEvictionFilter implements EvictionFilter<Integer, String> {
        /** */
        private static final long serialVersionUID = 0L;

        /** {@inheritDoc} */
        @Override public boolean evictAllowed(Cache.Entry<Integer, String> entry) {
            return true;
        }
    }
}
