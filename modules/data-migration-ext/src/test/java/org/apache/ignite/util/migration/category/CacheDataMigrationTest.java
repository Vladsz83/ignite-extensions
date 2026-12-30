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

import java.net.URLClassLoader;
import java.util.Collection;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import javax.cache.expiry.CreatedExpiryPolicy;
import javax.cache.expiry.Duration;
import org.apache.ignite.IgniteCache;
import org.apache.ignite.IgniteException;
import org.apache.ignite.Ignition;
import org.apache.ignite.binary.BinaryObject;
import org.apache.ignite.binary.BinaryType;
import org.apache.ignite.cache.CacheAtomicityMode;
import org.apache.ignite.cache.QueryEntity;
import org.apache.ignite.cache.QueryIndex;
import org.apache.ignite.cache.QueryIndexType;
import org.apache.ignite.cache.affinity.rendezvous.RendezvousAffinityFunction;
import org.apache.ignite.cluster.ClusterNode;
import org.apache.ignite.cluster.ClusterState;
import org.apache.ignite.configuration.CacheConfiguration;
import org.apache.ignite.configuration.IgniteConfiguration;
import org.apache.ignite.events.CacheQueryReadEvent;
import org.apache.ignite.internal.IgniteEx;
import org.apache.ignite.internal.processors.cache.CacheConflictResolutionManager;
import org.apache.ignite.internal.processors.cache.CacheObjectValueContext;
import org.apache.ignite.internal.processors.cache.GridCacheManagerAdapter;
import org.apache.ignite.internal.processors.cache.version.CacheVersionConflictResolver;
import org.apache.ignite.internal.processors.cache.version.GridCacheVersion;
import org.apache.ignite.internal.processors.cache.version.GridCacheVersionConflictContext;
import org.apache.ignite.internal.processors.cache.version.GridCacheVersionedEntryEx;
import org.apache.ignite.internal.util.typedef.T2;
import org.apache.ignite.lang.IgniteCallable;
import org.apache.ignite.plugin.AbstractTestPluginProvider;
import org.apache.ignite.plugin.PluginContext;
import org.apache.ignite.util.migration.AbstractMigrationTest;
import org.apache.ignite.util.migration.IgniteMigrationConfiguration;
import org.apache.ignite.util.migration.category.cache.data.CacheDataTransferrer;
import org.apache.ignite.util.migration.category.cache.data.CacheMigrationEntry;
import org.apache.ignite.util.migration.category.cache.data.ThinClientCacheDataTransferrer;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import static org.apache.ignite.events.EventType.EVT_CACHE_QUERY_OBJECT_READ;
import static org.apache.ignite.internal.util.typedef.X.hasCause;
import static org.apache.ignite.testframework.GridTestUtils.assertThrows;
import static org.apache.ignite.testframework.GridTestUtils.cartesianProduct;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assume.assumeTrue;

/** Cluster-to-cluster cache data migration tests. */
@RunWith(Parameterized.class)
public class CacheDataMigrationTest extends AbstractMigrationTest {
    /** Whether to use a thick source endpoint. */
    @Parameterized.Parameter
    public boolean srcThick;

    /** Whether to use a thick destination endpoint. */
    @Parameterized.Parameter(1)
    public boolean destThick;

    /** Whether source cluster uses in-memory storage. */
    @Parameterized.Parameter(2)
    public boolean srcInMem;

    /** Whether destination cluster uses in-memory storage. */
    @Parameterized.Parameter(3)
    public boolean destInMem;

    /** Endpoint and storage pairs. */
    @Parameterized.Parameters(name = "sourceThick={0}, destinationThick={1}, sourceInMem={2}, destinationInMem={3}")
    public static Collection<Object[]> endpoints() {
        List<Boolean> modes = List.of(false, true);

        return cartesianProduct(modes, modes, modes, modes);
    }

    /** {@inheritDoc} */
    @Override protected boolean isMultiJvm() {
        return true;
    }

    /** Configures the selected source or destination storage mode. */
    @Override protected IgniteConfiguration getConfiguration(String name) throws Exception {
        IgniteConfiguration cfg = super.getConfiguration(name);

        boolean persistenceEnabled = name.startsWith(SRC) ? !srcInMem : !destInMem;

        cfg.getDataStorageConfiguration().getDefaultDataRegionConfiguration().setPersistenceEnabled(persistenceEnabled);

        return cfg;
    }

    /** Activates persistent clusters before migration endpoint connections open. */
    @Override protected void startClusters(int srcCnt, int destCnt) throws Exception {
        super.startClusters(srcCnt, destCnt);

        if (!srcInMem)
            src.cluster().state(ClusterState.ACTIVE);

        if (!destInMem)
            dest.cluster().state(ClusterState.ACTIVE);
    }

    /** Tests that a write failure stops the cache-data pipeline and preserves the cause. */
    @Test
    public void testWorkerFailureStopsMigration() throws Exception {
        RuntimeException failure = new RuntimeException("Simulated cache write failure");

        Throwable err = checkWorkerFailure(() -> {
            throw failure;
        });

        assertTrue(hasCause(err, "Simulated cache write failure", RuntimeException.class));
    }

    /** Tests that destroying the source cache during a scan stops the pipeline. */
    @Test
    public void testReadFailureStopsMigration() throws Exception {
        checkWorkerFailure(() -> src.destroyCache("worker-failure"));
    }

    /** Triggers the failure while two readers feed a single-slot queue. */
    private Throwable checkWorkerFailure(Runnable onEntry) throws Exception {
        // Fix the destination parameters to speed up the test: the test consumer replaces the destination.
        assumeTrue(destInMem && destThick);

        startClusters();

        IgniteCache<Integer, Integer> cache = src.createCache(smallCache("worker-failure"));

        for (int i = 0; i < 100; i++)
            cache.put(i, i);

        AtomicBoolean first = new AtomicBoolean(true);

        // Destroy the cache just once: a second destroy could fail in the writer and mask a reader failure.
        TestConsumer receiver = new TestConsumer(this, entity -> {
            if (entity instanceof CacheMigrationEntry && first.compareAndSet(true, false))
                onEntry.run();
        });

        IgniteMigrationConfiguration cfg = migrationOptions("--cache-data-read-threads", "2", "--cache-data-write-threads", "1",
            "--cache-data-queue-capacity", "1", "--cache-data-batch-size", "1");

        IgniteException err = assertThrows(IgniteException.class, () -> migrate(srcThick, receiver, cfg));

        assertFalse("The writer never received a cache entry", first.get());
        assertTrue(err.getMessage(), err.getMessage().contains("Migration worker failed."));

        return err;
    }

    /** Tests that both clusters expose the same primitive and custom values after migration. */
    @Test
    public void testSimpleMigration() throws Exception {
        // Run in memory to speed up the test: value conversion depends on the client pair, not persistence.
        // testBinaryMetadataExpiryAndVersions covers all storage modes.
        assumeTrue(srcInMem && destInMem);

        startClusters();

        IgniteCache<Integer, Object> mixed = src.createCache(smallCache("mixed"));

        mixed.put(1, 10);
        mixed.put(2, 20);

        CustomData person = new CustomData("Alice", 30, "London");

        mixed.put(3, person);

        UUID id = UUID.randomUUID();

        byte[] bytes = {1, 2, 3};

        mixed.put(4, id);
        mixed.put(5, bytes);

        IgniteCache<String, String> strings = src.createCache(smallCache("strings"));

        strings.put("first", "hello");
        strings.put("second", "world");

        migrate(srcThick, destThick, new IgniteMigrationConfiguration());

        IgniteCache<Integer, Object> mixedCopy = dest.cache("mixed");
        IgniteCache<String, String> stringsCopy = dest.cache("strings");

        assertEquals(5, mixedCopy.size());
        assertEquals(10, mixedCopy.get(1));
        assertEquals(20, mixedCopy.get(2));
        assertEquals(id, mixedCopy.get(4));
        assertArrayEquals(bytes, (byte[])mixedCopy.get(5));

        assertEquals(2, stringsCopy.size());
        assertEquals("hello", stringsCopy.get("first"));
        assertEquals("world", stringsCopy.get("second"));
        assertEquals(person, mixedCopy.get(3));
    }

    /** Tests that parallel workers flush partial batches for caches with different partition counts. */
    @Test
    public void testPartitionScanAcrossCachePartitionCounts() throws Exception {
        // Run in memory to speed up the test: partition scheduling depends on affinity and source client type, not persistence.
        assumeTrue(srcInMem && destInMem);

        // Keep two servers per cluster: a single server cannot exercise primary and backup placement.
        startClusters(2, 2);

        int thinChunkSize = ThinClientCacheDataTransferrer.PARTITION_TASK_CHUNK_SIZE;

        CacheConfiguration<Integer, Integer> cfg = new CacheConfiguration<Integer, Integer>("partition-scan")
            .setAffinity(new RendezvousAffinityFunction(false, thinChunkSize))
            .setBackups(1);

        IgniteCache<Integer, Integer> cache = src.createCache(cfg);

        // Put all sparse keys beyond the first chunk of both readers.
        int lastPart = Math.max(CacheDataTransferrer.PARTITION_TASK_CHUNK_SIZE, thinChunkSize);

        IgniteCache<Integer, Integer> sparse = src.createCache(new CacheConfiguration<Integer, Integer>("partition-sparse")
            .setAffinity(new RendezvousAffinityFunction(false, lastPart + 1))
            .setBackups(1));

        for (int i = 0; i < 500; i++)
            cache.put(i, i * 2);

        int batchSize = 16;
        List<Integer> sparseKeys = partitionKeys(sparse, lastPart, batchSize + 1, 0);

        for (int i : sparseKeys)
            sparse.put(i, i * 3);

        IgniteMigrationConfiguration migration = migrationOptions("--cache-data-read-threads", "4", "--cache-data-write-threads", "2",
            "--cache-data-batch-size", Integer.toString(batchSize), "--cache-data-queue-capacity", "1", "--cache-data-skip-cdc-info");

        migrate(srcThick, destThick, migration);

        IgniteCache<Integer, Integer> copy = dest.cache("partition-scan");

        assertEquals(500, copy.size());

        for (int i = 0; i < 500; i++)
            assertEquals(Integer.valueOf(i * 2), copy.get(i));

        IgniteCache<Integer, Integer> sparseCopy = dest.cache("partition-sparse");

        assertEquals(sparseKeys.size(), sparseCopy.size());

        for (int i : sparseKeys)
            assertEquals(Integer.valueOf(i * 3), sparseCopy.get(i));
    }

    /** Tests that binary schemas and available entry metadata survive migration across cache atomicity modes. */
    @Test
    public void testBinaryMetadataExpiryAndVersions() throws Exception {
        // Keep two servers per cluster to exercise metadata propagation to backups in every storage mode.
        startClusters(2, 2);

        for (CacheAtomicityMode mode : CacheAtomicityMode.values()) {
            String name = "records-" + mode;

            CacheConfiguration<Integer, CustomData> cacheCfg = new CacheConfiguration<Integer, CustomData>(name)
                .setAffinity(new RendezvousAffinityFunction(false, 32))
                .setAtomicityMode(mode)
                .setBackups(1)
                .setExpiryPolicyFactory(CreatedExpiryPolicy.factoryOf(new Duration(TimeUnit.MINUTES, 5)));

            IgniteCache<Integer, CustomData> cache = src.createCache(cacheCfg);

            for (int i = 0; i < 40; i++)
                cache.put(i, new CustomData("value-" + i, i, "London"));
        }

        migrate(srcThick, destThick, new IgniteMigrationConfiguration());

        for (CacheAtomicityMode mode : CacheAtomicityMode.values()) {
            String name = "records-" + mode;

            IgniteCache<Integer, CustomData> copy = dest.cache(name);

            assertEquals(40, copy.size());

            for (int i = 0; i < 40; i++) {
                assertEquals(new CustomData("value-" + i, i, "London"), copy.get(i));

                if (srcThick) {
                    T2<Long, GridCacheVersion> srcRow = row(src, name, i);
                    T2<Long, GridCacheVersion> destRow = row(dest, copy.getName(), i);

                    if (destThick)
                        assertEquals(srcRow.get1(), destRow.get1());
                    else {
                        long expiryDiff = Math.abs(srcRow.get1() - destRow.get1());

                        assertTrue("Thin destination expiry drifted [source=" + srcRow.get1() +
                            ", destination=" + destRow.get1() + ']',
                            expiryDiff < TimeUnit.SECONDS.toMillis(1));
                    }

                    // Transactional caches can store the source version directly rather than as a separate replication version.
                    assertEquals(srcRow.get2(), destRow.get2().conflictVersion());
                }
            }
        }

        BinaryType srcType = src.binary().type(CustomData.class.getName());
        BinaryType destType = dest.binary().type(CustomData.class.getName());

        assertNotNull(destType);
        assertEquals(srcType.typeId(), destType.typeId());
        assertEquals(srcType.fieldNames(), destType.fieldNames());

        assertEquals(src.context().cacheObjects().binaryContext().metadata0(srcType.typeId()).schemaIds(),
            dest.context().cacheObjects().binaryContext().metadata0(destType.typeId()).schemaIds());
    }

    /** Tests that rate limits throttle the transfer without dropping entries. */
    @Test
    public void testReadWriteRateLimits() throws Exception {
        // Run in memory to speed up the test and keep storage I/O from obscuring the rate limiters.
        assumeTrue(srcInMem && destInMem);

        startClusters();

        IgniteCache<Integer, String> cache = src.createCache(smallCache("rate-limited"));

        int entriesPerSec = 4;
        String limit = Integer.toString(entriesPerSec);

        for (int key = 0; key < entriesPerSec; key++)
            cache.put(key, "value-" + key);

        IgniteMigrationConfiguration mCfg = migrationOptions(
            "--cache-data-read-limit-in-sec", limit, "--cache-data-write-limit-in-sec", limit,
            "--cache-data-batch-size", "1", "--cache-data-skip-cdc-info"
        );

        long start = System.nanoTime();

        migrate(srcThick, destThick, mCfg);

        long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);

        // Transfer one second's worth of entries, allowing half a second for the initial burst.
        assertTrue("Rate limits should throttle the transfer [elapsedMs=" + elapsedMs + ']', elapsedMs >= TimeUnit.SECONDS.toMillis(1) / 2);
        assertEquals(entriesPerSec, dest.cache("rate-limited").size());
    }

    /** Tests that skipping entry metadata preserves the default expiry policy and assigns new destination versions. */
    @Test
    public void testSkipExpireTimeAndCdcInfo() throws Exception {
        // Run in memory to speed up the test: skip-expiry write paths depend on client types, not storage mode.
        assumeTrue(srcInMem && destInMem);

        startClusters();

        IgniteCache<Integer, String> cache = src.createCache(smallCache("skip-expiry"));

        cache = cache.withExpiryPolicy(new CreatedExpiryPolicy(new Duration(TimeUnit.MINUTES, 5)));

        for (int key = 0; key < 10; key++)
            cache.put(key, "value-" + key);

        IgniteMigrationConfiguration mCfg = migrationOptions("--cache-data-skip-cdc-info", "--cache-data-skip-expire-time");

        migrate(srcThick, destThick, mCfg);

        IgniteCache<Integer, String> migrated = dest.cache("skip-expiry");

        assertEquals(10, migrated.size());

        for (IgniteCache<Integer, String> c : List.of(cache, migrated)) {
            CacheConfiguration<?, ?> cfg = c.getConfiguration(CacheConfiguration.class);

            assertTrue(cfg.getExpiryPolicyFactory().create().getExpiryForCreation().isEternal());
        }

        for (int key = 0; key < 10; key++) {
            assertEquals("value-" + key, migrated.get(key));

            T2<Long, GridCacheVersion> srcRow = row(src, "skip-expiry", key);
            T2<Long, GridCacheVersion> destRow = row(dest, "skip-expiry", key);

            assertTrue("Source entry should have expiry [key=" + key + ']', srcRow.get1() > System.currentTimeMillis());
            assertEquals("Destination entry should have no expiry [key=" + key + ']', 0L, (long)destRow.get1());
            assertNull(destRow.get2().otherClusterVersion());
        }
    }

    /** Tests that skipping one metadata attribute preserves the other on both destination types. */
    @Test
    public void testIndependentMetadataFlags() throws Exception {
        // Run in memory to speed up the test: testBinaryMetadataExpiryAndVersions covers all storage modes.
        // Only thick sources expose both expiration times and conflict versions.
        assumeTrue(srcThick && srcInMem && destInMem);

        startClusters();

        // A thick destination uses putAllConflict to preserve expiry even when it generates a local version.
        setDataCenterId(src, dcId(SRC));

        for (boolean skipVer : List.of(true, false)) {
            String name = skipVer ? "preserve-expiry" : "preserve-version";
            String flag = skipVer ? "--cache-data-skip-cdc-info" : "--cache-data-skip-expire-time";

            src.createCache(smallCache(name)).withExpiryPolicy(new CreatedExpiryPolicy(new Duration(TimeUnit.MINUTES, 5))).put(1, "value");

            migrate(true, destThick, migrationOptions("--cache-group-names", name, flag));

            T2<Long, GridCacheVersion> from = row(src, name, 1);
            T2<Long, GridCacheVersion> to = row(dest, name, 1);

            GridCacheVersion ver = to.get2().conflictVersion();

            if (skipVer) {
                assertNotEquals(from.get2().dataCenterId(), ver.dataCenterId());
                assertTrue(Math.abs(from.get1() - to.get1()) < TimeUnit.SECONDS.toMillis(1));
            }
            else {
                assertEquals(from.get2(), ver);
                assertEquals(from.get2().dataCenterId(), ver.dataCenterId());
                assertEquals(0L, (long)to.get1());
            }
        }
    }

    /** Distinguishes versions even when clusters started in parallel generate identical counters. */
    private static void setDataCenterId(IgniteEx node, byte dcId) {
        node.compute(node.cluster().forServers()).broadcast(() ->
            ((IgniteEx)Ignition.localIgnite()).context().cache().context().versions().dataCenterId(dcId));
    }

    /** Tests that scans run on the primary nodes and distribute reads across source servers. */
    @Test
    public void testPrimaryScanRouting() throws Exception {
        // Run in memory to speed up the test: primary scan routing depends on affinity and client type, not persistence.
        assumeTrue(srcInMem && destInMem);

        // Use one destination server to speed up the test: only the source needs separate primary and backup nodes.
        startClusters(2, 1);

        IgniteCache<Integer, String> cache = src.createCache(new CacheConfiguration<Integer, String>("routing")
            .setAffinity(new RendezvousAffinityFunction(false, 32)).setBackups(1));

        for (int key = 0; key < 64; key++)
            cache.put(key, "value");

        Queue<Object> nonPrimary = new ConcurrentLinkedQueue<>();
        Map<UUID, AtomicInteger> reads = new ConcurrentHashMap<>();

        CountDownLatch readLatch = new CountDownLatch(64);

        UUID lsnrId = src.events().remoteListen(1, 0, false, (nodeId, evt) -> {
            CacheQueryReadEvent<?, ?> read = (CacheQueryReadEvent<?, ?>)evt;

            if ("routing".equals(read.cacheName())) {
                reads.computeIfAbsent(nodeId, id -> new AtomicInteger()).incrementAndGet();

                ClusterNode node = src.cluster().node(nodeId);

                if (node == null || !src.affinity("routing").isPrimary(node, read.key()))
                    nonPrimary.add(read.key());

                readLatch.countDown();
            }

            return true;
        }, null, EVT_CACHE_QUERY_OBJECT_READ);

        IgniteMigrationConfiguration mCfg = migrationOptions("--cache-data-skip-cdc-info");

        try {
            migrate(srcThick, destThick, mCfg);

            assertTrue("Timed out waiting for cache query read events", readLatch.await(10, TimeUnit.SECONDS));
        }
        finally {
            src.events().stopRemoteListen(lsnrId);
        }

        assertTrue(nonPrimary.toString(), nonPrimary.isEmpty());
        assertEquals(2, reads.size());
        assertEquals(64, reads.values().stream().mapToInt(AtomicInteger::get).sum());
    }

    /** Tests that SQL tables and their data remain queryable after migration. */
    @Test
    public void testSqlConfigurationMigration() throws Exception {
        // Run in memory to speed up the test: SQL configuration transfer depends on client APIs, not storage mode.
        assumeTrue(srcInMem && destInMem);

        startClusters();

        sql(src, "CREATE TABLE SQL_CONFIG_TEST (ID INT PRIMARY KEY, VAL VARCHAR) WITH \"BACKUPS=0\"");
        sql(src, "INSERT INTO SQL_CONFIG_TEST VALUES (1, 'one'), (2, 'two')");

        IgniteMigrationConfiguration mCfg = new IgniteMigrationConfiguration();

        migrate(srcThick, destThick, mCfg);

        assertEquals(
            new HashSet<>(sql(src, "SELECT ID, VAL FROM SQL_CONFIG_TEST")),
            new HashSet<>(sql(dest, "SELECT ID, VAL FROM SQL_CONFIG_TEST"))
        );

        assertTrue(dest.cacheNames().stream().filter(name -> name.contains("SQL_CONFIG_TEST"))
            .map(name -> dest.cache(name).getConfiguration(CacheConfiguration.class))
            .anyMatch(cacheCfg -> !cacheCfg.getQueryEntities().isEmpty()));
    }

    /** Tests that DataStreamer copies entries but rejects requests to preserve conflict versions. */
    @Test
    public void testDataStreamer() throws Exception {
        // Run in memory to speed up the test: DataStreamer API and metadata handling do not depend on storage mode.
        assumeTrue(srcInMem && destInMem);
        assumeTrue(destThick);

        // Use one source server to speed up the test: per-node streamer buffers are tested on both destination servers.
        startClusters(1, 2);

        IgniteCache<Integer, String> cache = src.createCache(smallCache("streamer"));

        for (int key = 0; key < 150; key++)
            cache.put(key, "value-" + key);

        IgniteMigrationConfiguration mCfg = srcThick
            ? migrationOptions("--cache-data-use-data-streamer", "--cache-data-skip-expire-time", "--cache-data-skip-cdc-info")
            : migrationOptions("--cache-data-use-data-streamer");

        migrate(srcThick, destThick, mCfg);

        assertEquals(150, dest.cache("streamer").size());

        for (int key = 0; key < 150; key++)
            assertEquals("value-" + key, dest.cache("streamer").get(key));

        if (srcThick) {
            src.createCache(smallCache("streamer-metadata").setGroupName("metadata")).put(1, "value");

            IgniteMigrationConfiguration rejectCfg = migrationOptions("--cache-data-use-data-streamer", "--cache-data-skip-expire-time",
                "--cache-group-names", "metadata");

            assertThrows(
                log,
                () -> {
                    migrate(true, true, rejectCfg);

                    return null;
                },
                IgniteException.class,
                "DataStreamer cannot preserve cache entry conflict versions"
            );

            assertEquals(0, dest.cache("streamer-metadata").size());
        }
    }

    /** Tests that DataStreamer can overwrite binary values without their Java classes on destination servers. */
    @Test
    public void testDataStreamerOverwriteWithoutValueClass() throws Exception {
        // Run in memory to speed up the test: binary handling does not depend on persistence. DataStreamer requires a thick destination.
        assumeTrue(srcInMem && destInMem && destThick);

        // Use one source server to speed up the test: class isolation is checked on both destination servers.
        startClusters(1, 2);

        String typeName = "migration.unavailable.Value";

        assertThrows(log, () -> Class.forName(typeName), ClassNotFoundException.class, typeName);

        CacheConfiguration<Integer, Object> cacheCfg = smallCache("streamer-binary");

        IgniteCache<Integer, Object> cache = src.createCache(cacheCfg);

        // Only this loader has the isolated test classes on its classpath.
        try (URLClassLoader ldr = new URLClassLoader(new java.net.URL[] {getClass().getResource("/migration/isolated/")}, null)) {
            Class<?> cls = ldr.loadClass(typeName);

            Object val = cls.getConstructor(String.class).newInstance("source");

            cache.put(1, val);
        }

        dest.createCache(new CacheConfiguration<>(cacheCfg)).put(1, "previous");

        IgniteMigrationConfiguration cfg = migrationOptions("--cache-create-if-not-exists", "--cache-data-use-data-streamer",
            "--cache-data-skip-expire-time", "--cache-data-skip-cdc-info", "--streamer-allow-overwrite");

        migrate(srcThick, true, cfg);

        Collection<Boolean> clsAvailable = dest.compute(dest.cluster().forServers()).broadcast((IgniteCallable<Boolean>)() -> {
            try {
                Class.forName(typeName);

                return true;
            }
            catch (ClassNotFoundException ignored) {
                return false;
            }
        });

        assertEquals(2, clsAvailable.size());
        assertFalse("Value class must be absent on every destination server", clsAvailable.contains(true));

        BinaryObject migrated = dest.cache("streamer-binary").<Integer, BinaryObject>withKeepBinary().get(1);

        assertEquals(typeName, migrated.type().typeName());
        assertEquals("source", migrated.field("value"));
    }

    /** Tests that a missing conflict resolver prevents writes to the destination. */
    @Test
    public void testMissingConflictResolver() throws Exception {
        // Run in memory to speed up the test: resolver configuration is independent of storage mode.
        assumeTrue(srcInMem && destInMem);
        // This validates the thick-client conflict-version write path.
        assumeTrue(srcThick && destThick);

        pluginProvider = null;

        startClusters();

        src.createCache(smallCache("versions")).put(1, "value");

        assertThrows(
            log,
            () -> {
                migrate(srcThick, destThick, new IgniteMigrationConfiguration());

                return null;
            },
            IgniteException.class,
            "Conflict resolution must be configured"
        );

        assertEquals(0, dest.cache("versions").size());
    }

    /** Tests that empty caches can migrate without a conflict resolver, with or without DataStreamer. */
    @Test
    public void testEmptyCacheWithoutConflictResolver() throws Exception {
        // Run in memory to speed up the test: resolver validation requires thick endpoints but does not depend on storage mode.
        assumeTrue(srcInMem && destInMem && srcThick && destThick);

        pluginProvider = null;

        startClusters();

        src.createCache(smallCache("empty-versions"));

        IgniteMigrationConfiguration cfg = new IgniteMigrationConfiguration();

        migrate(true, true, cfg);

        assertEquals(0, dest.cache("empty-versions").size());

        cfg = migrationOptions("--cache-create-if-not-exists", "--cache-data-use-data-streamer", "--cache-data-skip-expire-time");

        migrate(true, true, cfg);

        assertEquals(0, dest.cache("empty-versions").size());
    }

    /** Tests that DataStreamer rejects expiry preservation before creating destination caches. */
    @Test
    public void testDataStreamerExpiryValidation() throws Exception {
        // Run in memory to speed up the test: storage mode does not affect validation.
        // DataStreamer requires a thick destination, and only a thick source exposes expiration times.
        assumeTrue(srcInMem && destInMem && srcThick && destThick);

        startClusters();

        src.createCache(smallCache("expiry-validation"))
            .withExpiryPolicy(CreatedExpiryPolicy.factoryOf(new Duration(TimeUnit.MINUTES, 5)).create())
            .put(1, "value");

        IgniteMigrationConfiguration cfg = migrationOptions("--cache-data-use-data-streamer", "--cache-data-skip-cdc-info");

        assertThrows(
            log,
            () -> {
                migrate(true, true, cfg);

                return null;
            },
            IgniteException.class,
            "DataStreamer cannot preserve source expiration times"
        );

        assertNull(dest.cache("expiry-validation"));
    }

    /** Tests that query fields, aliases and supported indexes are preserved. */
    @Test
    public void testQueryEntityMigration() throws Exception {
        // Run in memory to speed up the test: query-entity conversion depends on client APIs, not storage mode.
        assumeTrue(srcInMem && destInMem);

        startClusters();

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

        IgniteMigrationConfiguration mCfg = new IgniteMigrationConfiguration();

        migrate(srcThick, destThick, mCfg);

        assertEquals(val, dest.<Integer, CustomData>cache("query-entity-cache").get(1));

        QueryEntity migratedEntity = (QueryEntity)dest.cache("query-entity-cache")
            .getConfiguration(CacheConfiguration.class).getQueryEntities().iterator().next();

        assertEquals(entity.getFields(), migratedEntity.getFields());
        assertEquals(entity.getAliases(), migratedEntity.getAliases());

        // TODO: Remove this condition after https://issues.apache.org/jira/browse/IGNITE-29377
        if (srcThick && destThick)
            assertEquals(entity.getIndexes(), migratedEntity.getIndexes());
    }

    /** Tests that a repeated migration applies the destination conflict resolver. */
    @Test
    public void testConflictResolverOnRepeatedMigration() throws Exception {
        // Run in memory to speed up the test: conflict resolution during writes does not require persistent storage.
        assumeTrue(srcInMem && destInMem);
        assumeTrue(srcThick && destThick);

        pluginProvider = TestConflictResolverPluginProvider::new;

        startClusters();

        // The resolver compares values only when the versions originate from different data centers.
        setDataCenterId(src, dcId(SRC));
        setDataCenterId(dest, dcId(DEST));

        IgniteCache<Integer, Integer> srcCache = src.createCache(smallCache("migration-conflict"));

        srcCache.put(1, 1);

        IgniteMigrationConfiguration cfg = migrationOptions("--cache-create-if-not-exists");

        migrate(srcThick, destThick, cfg);

        IgniteCache<Integer, Integer> destCache = dest.cache("migration-conflict");

        assertEquals(1, (int)destCache.get(1));

        srcCache.put(1, 2);
        destCache.put(1, 3);

        assertEquals(3, (int)destCache.get(1));

        migrate(srcThick, destThick, cfg);

        assertEquals(3, (int)destCache.get(1));
    }

    /** Returns the data center ID used by both the version manager and the conflict resolver. */
    private static byte dcId(String name) {
        return name.startsWith(SRC) ? (byte)1 : (byte)2;
    }

    /** Installs a conflict resolver with distinct source and destination data center IDs. */
    private static class TestConflictResolverPluginProvider extends AbstractTestPluginProvider {
        /** {@inheritDoc} */
        @Override public String name() {
            return "TestConflictResolver";
        }

        /** {@inheritDoc} */
        @SuppressWarnings("unchecked")
        @Override public <T> T createComponent(PluginContext ctx, Class<T> cls) {
            return cls == CacheConflictResolutionManager.class ? (T)new CdcConflictResolutionManager<>(dcId(ctx.grid().name())) : null;
        }
    }

    /** Provides a resolver which keeps the larger value for cross-cluster conflicts. */
    private static class CdcConflictResolutionManager<K, V> extends GridCacheManagerAdapter<K, V>
        implements CacheConflictResolutionManager<K, V>, CacheVersionConflictResolver {
        /** Local data center ID. */
        private final byte dcId;

        /** */
        private CdcConflictResolutionManager(byte dcId) {
            this.dcId = dcId;
        }

        /** {@inheritDoc} */
        @Override public CacheVersionConflictResolver conflictResolver() {
            return this;
        }

        /** {@inheritDoc} */
        @Override public <K1, V1> GridCacheVersionConflictContext<K1, V1> resolve(
            CacheObjectValueContext ctx,
            GridCacheVersionedEntryEx<K1, V1> oldEntry,
            GridCacheVersionedEntryEx<K1, V1> newEntry,
            boolean atomicVerComparator
        ) {
            GridCacheVersionConflictContext<K1, V1> res = new GridCacheVersionConflictContext<>(ctx, oldEntry, newEntry);

            boolean useNew = newEntry.dataCenterId() == dcId || oldEntry.isStartVersion() ||
                (oldEntry.dataCenterId() == newEntry.dataCenterId()
                    ? newEntry.version().compareTo(oldEntry.version()) > 0
                    : (Integer)newEntry.value(ctx) > (Integer)oldEntry.value(ctx));

            if (useNew)
                res.useNew();
            else
                res.useOld();

            return res;
        }
    }
}
