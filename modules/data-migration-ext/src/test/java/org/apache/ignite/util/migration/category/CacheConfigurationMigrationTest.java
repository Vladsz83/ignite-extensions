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
import java.util.List;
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
import org.apache.ignite.cache.affinity.rendezvous.RendezvousAffinityFunction;
import org.apache.ignite.cache.eviction.EvictionFilter;
import org.apache.ignite.cache.eviction.lru.LruEvictionPolicyFactory;
import org.apache.ignite.cache.store.CacheStoreAdapter;
import org.apache.ignite.cache.store.CacheStoreSession;
import org.apache.ignite.cache.store.CacheStoreSessionListener;
import org.apache.ignite.configuration.CacheConfiguration;
import org.apache.ignite.internal.IgniteEx;
import org.apache.ignite.internal.processors.cache.DynamicCacheDescriptor;
import org.apache.ignite.internal.processors.query.QueryEntityEx;
import org.apache.ignite.lang.IgniteCallable;
import org.apache.ignite.testframework.ListeningTestLogger;
import org.apache.ignite.testframework.LogListener;
import org.apache.ignite.util.migration.AbstractMigrationTest;
import org.apache.ignite.util.migration.IgniteMigrationConfiguration;
import org.apache.ignite.util.migration.IgniteToIgniteMigration;
import org.apache.ignite.util.migration.category.metastorage.MetastorageMigrationConfiguration;
import org.apache.ignite.util.migration.category.metastorage.SqlViewsTransferrer;
import org.junit.Assume;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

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

        startClusters();

        CacheConfiguration<Integer, String> srcCfg = new CacheConfiguration<Integer, String>("enriched")
            .setCacheStoreFactory(FactoryBuilder.factoryOf(TestStore.class))
            .setCacheStoreSessionListenerFactories(FactoryBuilder.factoryOf(TestStoreListener.class))
            .setInterceptor(new CacheInterceptorAdapter<>())
            .setOnheapCacheEnabled(true)
            .setEvictionPolicyFactory(new LruEvictionPolicyFactory<>(100))
            .setEvictionFilter(new TestEvictionFilter());

        src.createCache(srcCfg);

        IgniteMigrationConfiguration cfg = new IgniteMigrationConfiguration();

        AtomicInteger transformed = new AtomicInteger();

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

        startClusters();

        CacheConfiguration<Integer, String> srcCfg = new CacheConfiguration<Integer, String>("basic-config")
            .setCacheStoreFactory(FactoryBuilder.factoryOf(TestStore.class))
            .setInterceptor(new CacheInterceptorAdapter<>())
            .setReadThrough(true)
            .setWriteThrough(true);

        src.createCache(srcCfg).put(1, "value");

        IgniteMigrationConfiguration cfg = migrationOptions("--cache-skip-enrichment", "--cache-data-skip-cdc-info");

        migrate(true, destThick, cfg);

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

        startClusters();

        src.compute(src.cluster().forServers()).run(() -> {
            try {
                @SuppressWarnings("unchecked")
                CacheInterceptorAdapter<Integer, String> interceptor =
                    (CacheInterceptorAdapter<Integer, String>)Class.forName("migration.unavailable.IsolatedInterceptor")
                        .getConstructor().newInstance();

                Ignition.localIgnite().getOrCreateCache(
                    new CacheConfiguration<Integer, String>("isolated-interceptor").setInterceptor(interceptor)).put(1, "value");
            }
            catch (ReflectiveOperationException e) {
                throw new IgniteException("Failed to create source interceptor.", e);
            }
        });

        IgniteMigrationConfiguration cfg = migrationOptions("--cache-data-skip-cdc-info");

        Throwable err = assertThrows(
            log,
            () -> {
                migrate(true, destThick, cfg);

                return null;
            },
            IgniteException.class,
            "Failed to restore cache configuration"
        );

        boolean missingCls = false;

        for (Throwable cause = err; cause != null; cause = cause.getCause()) {
            if (cause instanceof ClassNotFoundException && clsName.equals(cause.getMessage()))
                missingCls = true;
        }

        assertTrue("Expected the interceptor class to be unavailable to the migration process", missingCls);

        assertNull(dest.cache("isolated-interceptor"));

        migrate(true, destThick, migrationOptions("--cache-skip-enrichment", "--cache-data-skip-cdc-info"));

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

        startClusters();

        src.createCache(new CacheConfiguration<Integer, String>("selected").setGroupName("included")).put(1, "source");
        dest.createCache(new CacheConfiguration<Integer, String>("selected")).put(3, "retain");

        for (IgniteMigrationConfiguration cfg : List.of(migrationOptions("--cache-group-names", "included"), migrationOptions())) {
            assertThrows(
                log,
                () -> {
                    migrate(srcThick, destThick, cfg);

                    return null;
                },
                CacheExistsException.class,
                "Destination cache already exists"
            );

            assertNull(dest.cache("selected").get(1));
            assertEquals("retain", dest.cache("selected").get(3));
        }
    }

    /** Tests that the filter selects cache groups and ungrouped caches by name. */
    @Test
    public void testCacheGroupFilter() throws Exception {
        startClusters();

        src.createCache(new CacheConfiguration<Integer, String>("selected").setGroupName("included")).put(1, "included");
        src.createCache(new CacheConfiguration<Integer, String>("excluded").setGroupName("excluded")).put(2, "excluded");
        src.createCache(new CacheConfiguration<Integer, String>("standalone")).put(3, "standalone");

        CustomData custom = new CustomData("included", 7, "London");

        src.createCache(new CacheConfiguration<Integer, CustomData>("custom").setGroupName("included")).put(4, custom);

        assertNull(dest.binary().type(CustomData.class.getName()));

        IgniteMigrationConfiguration mCfg = migrationOptions("--cache-group-names", "included,standalone");

        migrate(srcThick, destThick, mCfg);

        assertEquals("included", dest.cache("selected").get(1));
        assertEquals("standalone", dest.cache("standalone").get(3));

        assertEquals(custom, dest.cache("custom").get(4));
        assertNotNull(dest.binary().type(CustomData.class.getName()));

        assertNull(dest.cache("excluded"));
    }

    /** Tests that both client types preserve supported cache settings, including affinity and query entities. */
    @Test
    public void testCacheConfigurationIsPreserved() throws Exception {
        startClusters();

        // Thin migration only supports the standard Rendezvous affinity function.
        RendezvousAffinityFunction aff = srcThick && destThick
            ? new CustomAffinityFunction()
            : new RendezvousAffinityFunction(true, 37);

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

        migrate(srcThick, destThick, new IgniteMigrationConfiguration());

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

        RendezvousAffinityFunction srcAff = (RendezvousAffinityFunction)srcCfg.getAffinity();
        RendezvousAffinityFunction destAff = (RendezvousAffinityFunction)destCfg.getAffinity();

        assertEquals(srcAff.getClass(), destAff.getClass());
        assertEquals(srcAff.getPartitions(), destAff.getPartitions());
        assertEquals(srcAff.isExcludeNeighbors(), destAff.isExcludeNeighbors());

        if (srcAff instanceof CustomAffinityFunction)
            assertEquals(((CustomAffinityFunction)srcAff).marker, ((CustomAffinityFunction)destAff).marker);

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
        startClusters();

        IgniteCache<Integer, String> cache = src.createCache(new CacheConfiguration<Integer, String>("replicated")
            .setCacheMode(CacheMode.REPLICATED)
            .setAffinity(new RendezvousAffinityFunction(false, 64)));

        // A scan scheduled with the transformed partition count would miss this key.
        int key = partitionKeys(cache, 63, 1, 0).get(0);

        cache.put(key, "value");
        src.createCache(new CacheConfiguration<Integer, String>("ignored")).put(1, "ignored");

        AtomicInteger cacheSelections = new AtomicInteger();
        IgniteMigrationConfiguration mCfg = new IgniteMigrationConfiguration();

        mCfg.getCache().setCacheConfigurationTransformer(cfg -> {
            cacheSelections.incrementAndGet();

            if (cfg.getName().equals("ignored"))
                return null;

            return cfg.setName("partitioned")
                .setCacheMode(CacheMode.PARTITIONED)
                .setBackups(2)
                .setAffinity(new RendezvousAffinityFunction(false, 32));
        });

        migrate(srcThick, destThick, mCfg);

        IgniteCache<Object, Object> copy = dest.cache("partitioned");

        assertEquals(2, cacheSelections.get());
        assertEquals(1, copy.size());
        assertEquals("value", copy.get(key));
        assertNull(dest.cache("replicated"));
        assertNull(dest.cache("ignored"));

        CacheConfiguration<?, ?> destCfg = copy.getConfiguration(CacheConfiguration.class);

        RendezvousAffinityFunction destAff = (RendezvousAffinityFunction)destCfg.getAffinity();

        assertEquals(CacheMode.PARTITIONED, destCfg.getCacheMode());
        assertEquals(2, destCfg.getBackups());
        assertEquals(32, destAff.getPartitions());
        assertFalse(destAff.isExcludeNeighbors());
    }

    /** Tests that skipping creation reuses existing caches and leaves missing empty caches absent. */
    @Test
    public void testSkipCacheCreation() throws Exception {
        // Use only the thick source to speed up the test; both destination APIs still exercise disabled cache creation.
        Assume.assumeTrue(srcThick);

        startClusters();

        src.createCache(new CacheConfiguration<Integer, String>("existing")).put(1, "source");
        src.createCache(new CacheConfiguration<>("missing"));

        dest.createCache(new CacheConfiguration<Integer, String>("existing")).put(2, "retained");

        migrate(srcThick, destThick, migrationOptions("--cache-skip-creation"));

        assertEquals("source", dest.cache("existing").get(1));
        assertEquals("retained", dest.cache("existing").get(2));

        assertNull(dest.cache("missing"));
    }

    /** Tests that writing to a missing cache fails when creation is disabled. */
    @Test
    public void testSkipCacheCreationWithMissingDestination() throws Exception {
        // Use only the thick source to speed up the test; the missing-cache write is checked with both destination APIs.
        Assume.assumeTrue(srcThick);

        startClusters();

        src.createCache(new CacheConfiguration<Integer, String>("missing")).put(1, "value");

        IgniteMigrationConfiguration cfg = migrationOptions("--cache-skip-creation");

        assertThrows(
            log,
            () -> {
                migrate(srcThick, destThick, cfg);

                return null;
            },
            IgniteException.class,
            "Migration worker failed."
        );

        assertNull(dest.cache("missing"));
    }

    /** Tests that an existing destination cache retains entries absent from the source. */
    @Test
    public void testCreateCacheIfNotExists() throws Exception {
        // Use only the thick source to speed up the test; both destination APIs still check existing-cache handling.
        Assume.assumeTrue(srcThick);

        startClusters();

        src.createCache(new CacheConfiguration<Integer, String>("existing")).put(1, "source");
        dest.createCache(new CacheConfiguration<Integer, String>("existing")).put(2, "retained");

        migrate(srcThick, destThick, migrationOptions("--cache-create-if-not-exists"));

        assertEquals("source", dest.cache("existing").get(1));
        assertEquals("retained", dest.cache("existing").get(2));
    }

    /** Tests that duplicate transformed names fail before cache creation or data transfer. */
    @Test
    public void testDuplicateTransformedCacheNames() throws Exception {
        startClusters();

        src.createCache(new CacheConfiguration<Integer, String>("first")).put(1, "first");
        src.createCache(new CacheConfiguration<Integer, String>("second")).put(2, "second");

        IgniteMigrationConfiguration cfg = new IgniteMigrationConfiguration();

        cfg.getCache().setCacheConfigurationTransformer(cache -> cache.setName("duplicate"));

        Throwable err = assertThrows(
            log,
            () -> {
                migrate(srcThick, destThick, cfg);

                return null;
            },
            IgniteException.class,
            "Multiple source caches map to the same destination cache"
        );

        assertTrue(err.getMessage().contains("first"));
        assertTrue(err.getMessage().contains("second"));
        assertTrue(err.getMessage().contains("duplicate"));
        assertNull(dest.cache("duplicate"));

        dest.createCache(new CacheConfiguration<Integer, String>("duplicate")).put(3, "retained");

        for (String opt : List.of("--cache-create-if-not-exists", "--cache-skip-creation")) {
            IgniteMigrationConfiguration reuse = migrationOptions(opt);

            reuse.getCache().setCacheConfigurationTransformer(cache -> cache.setName("duplicate"));

            assertThrows(
                log,
                () -> {
                    migrate(srcThick, destThick, reuse);

                    return null;
                },
                IgniteException.class,
                "Multiple source caches map to the same destination cache"
            );
        }

        assertEquals("retained", dest.cache("duplicate").get(3));
        assertNull(dest.cache("duplicate").get(1));
        assertNull(dest.cache("duplicate").get(2));
    }

    /** Tests that schema changes, indexes and dependent views survive migration and a subsequent rerun. */
    @Test
    public void testSqlSchema() throws Exception {
        // Thin migration does not transfer SQL views or distributed metastorage records.
        Assume.assumeTrue(srcThick && destThick);

        startClusters();

        sql(src, "CREATE TABLE MIGRATION_TEST (ID INT PRIMARY KEY, NAME VARCHAR) WITH \"BACKUPS=0\"");
        sql(src, "ALTER TABLE MIGRATION_TEST ADD COLUMN AGE INT");
        sql(src, "CREATE INDEX MIGRATION_TEST_AGE ON MIGRATION_TEST (AGE)");
        sql(src, "INSERT INTO MIGRATION_TEST VALUES (1, 'Alice', 30)");
        sql(src, "CREATE VIEW MIGRATION_VIEW AS SELECT ID, AGE FROM MIGRATION_TEST");
        sql(src, "CREATE VIEW NESTED_VIEW AS SELECT ID FROM MIGRATION_VIEW");

        QueryEntity entity = new QueryEntity(Integer.class.getName(), String.class.getName())
            .setTableName("API_TABLE");

        src.createCache(new CacheConfiguration<Integer, String>("api-cache")
            .setSqlSchema("PUBLIC")
            .setQueryEntities(List.of(entity))).put(1, "api-value");

        sql(src, "CREATE VIEW API_VIEW AS SELECT _KEY, _VAL FROM API_TABLE");

        migrate(true, true, new IgniteMigrationConfiguration());

        assertEquals(sql(src, "SELECT ID, NAME, AGE FROM MIGRATION_TEST"), sql(dest, "SELECT ID, NAME, AGE FROM MIGRATION_TEST"));
        assertEquals(sql(src, "SELECT * FROM MIGRATION_VIEW"), sql(dest, "SELECT * FROM MIGRATION_VIEW"));
        assertEquals(sql(src, "SELECT * FROM NESTED_VIEW"), sql(dest, "SELECT * FROM NESTED_VIEW"));
        assertEquals(sql(src, "SELECT * FROM API_VIEW"), sql(dest, "SELECT * FROM API_VIEW"));
        assertFalse(sql(dest, "SELECT INDEX_NAME FROM SYS.INDEXES WHERE INDEX_NAME = 'MIGRATION_TEST_AGE'").isEmpty());

        migrate(true, true, migrationOptions("--cache-create-if-not-exists"));

        assertEquals(sql(src, "SELECT * FROM NESTED_VIEW"), sql(dest, "SELECT * FROM NESTED_VIEW"));
        assertEquals(sql(src, "SELECT * FROM API_VIEW"), sql(dest, "SELECT * FROM API_VIEW"));
    }

    /** Tests that caches created by the cache API and SQL DDL retain their SQL-created flags. */
    @Test
    public void testCacheApiAndSqlCacheConfigurations() throws Exception {
        // Thin source configurations do not expose the cache descriptor's SQL-created flag.
        Assume.assumeTrue(srcThick && destThick);

        startClusters();

        QueryEntity entity = new QueryEntity()
            .setKeyType(Integer.class.getName())
            .setValueType(Integer.class.getName());
        QueryEntityEx entityEx = new QueryEntityEx(entity).sql(false);

        src.createCache(new CacheConfiguration<>("query-entity-cache").setQueryEntities(List.of(entity)));
        src.createCache(new CacheConfiguration<>("query-entity-ex-cache").setQueryEntities(List.of(entityEx)));

        sql(src, "CREATE TABLE SQL_CREATED (ID INT PRIMARY KEY, VAL INT)");

        migrate(true, true, new IgniteMigrationConfiguration());

        assertFalse(sqlCreated(src, "query-entity-cache"));
        assertFalse(sqlCreated(dest, "query-entity-cache"));
        assertFalse(sqlCreated(src, "query-entity-ex-cache"));
        assertFalse(sqlCreated(dest, "query-entity-ex-cache"));
        assertTrue(sqlCreated(src, "SQL_PUBLIC_SQL_CREATED"));
        assertTrue(sqlCreated(dest, "SQL_PUBLIC_SQL_CREATED"));

        QueryEntity migratedEntity = (QueryEntity)dest.cache("query-entity-ex-cache")
            .getConfiguration(CacheConfiguration.class).getQueryEntities().iterator().next();

        assertTrue(migratedEntity instanceof QueryEntityEx);
        assertFalse(((QueryEntityEx)migratedEntity).sql());
    }

    /** Tests that a missing dependency skips the affected SQL view without blocking unrelated views on H2 or Calcite. */
    @Test
    public void testPartialSqlMigration() throws Exception {
        // Thin migration does not transfer SQL views or distributed metastorage records.
        Assume.assumeTrue(srcThick && destThick);

        startClusters();

        if (Boolean.getBoolean("migration.calcite.tests")) {
            assertTrue(src.context().query().queryEngineConfigured("calcite"));
            assertTrue(dest.context().query().queryEngineConfigured("calcite"));
        }

        sql(src, "CREATE TABLE INCLUDED (ID INT PRIMARY KEY, VAL VARCHAR) WITH \"CACHE_GROUP=selected\"");
        sql(src, "CREATE TABLE EXCLUDED (ID INT PRIMARY KEY, VAL VARCHAR) WITH \"CACHE_GROUP=excluded\"");
        sql(src, "CREATE VIEW EXCLUDED_VIEW AS SELECT ID FROM EXCLUDED");
        sql(src, "CREATE VIEW INCLUDED_VIEW AS SELECT ID, VAL FROM INCLUDED");
        sql(src, "INSERT INTO INCLUDED VALUES (1, 'value')");

        migrate(true, true, migrationOptions("--cache-group-names", "selected"));

        assertEquals(List.of(List.of(1, "value")), sql(dest, "SELECT ID, VAL FROM INCLUDED_VIEW"));
        assertNull(dest.context().distributedMetastorage().read("ignite.internal.sql.view.PUBLIC.EXCLUDED_VIEW"));
    }

    /** Tests that a view is skipped when its backing table is excluded from migration. */
    @Test
    public void testViewWithoutSchemaSkipped() throws Exception {
        // Thin migration does not transfer SQL views or distributed metastorage records.
        Assume.assumeTrue(srcThick && destThick);

        startClusters();

        sql(src, "CREATE TABLE ORPHANED (ID INT PRIMARY KEY, VAL VARCHAR) WITH \"CACHE_GROUP=selected\"");
        sql(src, "CREATE VIEW ORPHANED_VIEW AS SELECT ID FROM ORPHANED");

        migrate(true, true, migrationOptions("--cache-group-names", "empty-group"));

        assertNull(dest.cache("SQL_PUBLIC_ORPHANED"));

        AtomicInteger views = new AtomicInteger();
        dest.context().distributedMetastorage().iterate("ignite.internal.sql.view.", (key, val) -> views.incrementAndGet());

        assertEquals(0, views.get());
    }

    /** Whether the cache descriptor was created from SQL DDL. */
    private static boolean sqlCreated(IgniteEx node, String cacheName) {
        DynamicCacheDescriptor desc = node.context().cache().cacheDescriptor(cacheName);

        assertNotNull("Cache descriptor not found: " + cacheName, desc);

        return desc.sql();
    }

    /** Custom Rendezvous affinity implementation used to verify thick-client configuration preservation. */
    private static class CustomAffinityFunction extends RendezvousAffinityFunction {
        /** */
        private static final long serialVersionUID = 0L;

        /** Custom property preserved when the affinity function is migrated. */
        private final String marker;

        /** */
        private CustomAffinityFunction() {
            super(true, 37);

            marker = "custom-affinity";
        }
    }

    /** Tests that migration preserves an existing destination view without overwriting its metastorage entry. */
    @Test
    public void testExistingSqlView() throws Exception {
        Assume.assumeTrue(srcThick && destThick);

        startClusters();

        sql(src, "CREATE TABLE SOURCE_TABLE (ID INT PRIMARY KEY, VAL INT)");
        sql(src, "INSERT INTO SOURCE_TABLE VALUES (1, 7)");
        sql(src, "CREATE VIEW EXISTING_VIEW AS SELECT ID FROM SOURCE_TABLE");
        sql(dest, "CREATE TABLE DEST_TABLE (ID INT PRIMARY KEY, VAL INT)");
        sql(dest, "INSERT INTO DEST_TABLE VALUES (42, 1)");
        sql(dest, "CREATE VIEW EXISTING_VIEW AS SELECT ID FROM DEST_TABLE");

        migrate(true, true, new IgniteMigrationConfiguration());

        assertEquals(List.of(List.of(42)), sql(dest, "SELECT * FROM EXISTING_VIEW"));
        assertEquals(List.of(List.of(1, 7)), sql(dest, "SELECT ID, VAL FROM SOURCE_TABLE"));

        MetastorageMigrationConfiguration metaCfg = migrationOptions("--metastorage-keys", "*").getMetastorage();

        TestConsumer consumer = new TestConsumer(dest, e -> fail("SQL views must not be written directly to metastorage."));

        new SqlViewsTransferrer(src, log, metaCfg).transfer(consumer);

        assertEquals(List.of(List.of(42)), sql(dest, "SELECT * FROM EXISTING_VIEW"));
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
