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

import org.apache.ignite.IgniteException;
import org.apache.ignite.IgniteLock;
import org.apache.ignite.IgniteQueue;
import org.apache.ignite.IgniteSemaphore;
import org.apache.ignite.IgniteSet;
import org.apache.ignite.configuration.CacheConfiguration;
import org.apache.ignite.configuration.CollectionConfiguration;
import org.apache.ignite.internal.processors.cache.CacheConflictResolutionManager;
import org.apache.ignite.internal.processors.cache.CacheType;
import org.apache.ignite.internal.processors.cache.DynamicCacheDescriptor;
import org.apache.ignite.internal.processors.cache.version.GridCacheVersion;
import org.apache.ignite.plugin.AbstractCachePluginProvider;
import org.apache.ignite.plugin.AbstractTestPluginProvider;
import org.apache.ignite.plugin.CachePluginContext;
import org.apache.ignite.plugin.CachePluginProvider;
import org.apache.ignite.util.migration.AbstractMigrationTest;
import org.apache.ignite.util.migration.IgniteMigrationConfiguration;
import org.junit.Test;

import static org.apache.ignite.testframework.GridTestUtils.assertThrows;

/** */
public class DataStructuresMigrationTest extends AbstractMigrationTest {
    /** Tests that preserving user-cache versions does not require a resolver for data-structure caches. */
    @Test
    public void testDataStructuresWithUserCacheConflictVersions() throws Exception {
        pluginProvider = UserCacheConflictPlugin::new;

        startClusters();

        src.createCache(new CacheConfiguration<Integer, String>("user-cache")).put(1, "value");
        src.atomicLong("counter", 42, true);

        GridCacheVersion srcVer = row(src, "user-cache", 1).get2();

        IgniteMigrationConfiguration cfg = new IgniteMigrationConfiguration();

        migrate(true, true, cfg);

        assertEquals("value", dest.cache("user-cache").get(1));
        assertEquals(srcVer, row(dest, "user-cache", 1).get2());
        assertTrue(dest.cachex("user-cache").context().conflictNeedResolve());
        assertEquals(42, dest.atomicLong("counter", 0, false).get());

        int dataStructureCaches = 0;

        for (DynamicCacheDescriptor desc : dest.context().cache().cacheDescriptors().values()) {
            if (desc.cacheType() == CacheType.DATA_STRUCTURES) {
                dataStructureCaches++;

                assertFalse(dest.context().cache().getOrStartCache(desc.cacheName()).context().conflictNeedResolve());
            }
        }

        assertTrue(dataStructureCaches > 0);
    }

    /** Tests that data structures retain their values and collection contents after migration. */
    @Test
    public void testDataStructures() throws Exception {
        checkDataStructures(false);
    }

    /** Tests that DataStreamer transfers data structures without a conflict resolver. */
    @Test
    public void testDataStructuresWithDataStreamer() throws Exception {
        checkDataStructures(true);
    }

    /** Tests that missing backing caches prevent migration when cache creation is disabled. */
    @Test
    public void testDataStructuresWithoutCacheMigration() throws Exception {
        startClusters();

        src.atomicLong("counter", 42, true);

        IgniteMigrationConfiguration cfg = migrationOptions("--cache-skip-creation", "--cache-group-names", "unrelated-user-group");

        assertThrows(log, () -> {
            migrate(true, true, cfg);

            return null;
        }, IgniteException.class, "cache creation is disabled");

        assertNull(dest.atomicLong("counter", 0, false));
    }

    /** Tests that different data structures can share an existing destination backing cache. */
    @Test
    public void testDistinctStructuresInExistingCache() throws Exception {
        startClusters();

        src.atomicLong("source", 42, true);
        dest.atomicLong("destination", 99, true);

        migrate(true, true, migrationOptions("--cache-skip-creation", "--cache-group-names", "unrelated-user-group"));

        assertEquals(42, dest.atomicLong("source", 0, false).get());
        assertEquals(99, dest.atomicLong("destination", 0, false).get());
    }

    /** Tests that existing named structures are overwritten only when explicitly requested. */
    @Test
    public void testExistingStructureOverwrite() throws Exception {
        startClusters();

        src.atomicLong("counter", 42, true);
        dest.atomicLong("counter", 99, true);

        src.createCache(new CacheConfiguration<Integer, String>("user-cache")).put(1, "source");
        dest.createCache(new CacheConfiguration<Integer, String>("user-cache")).put(1, "destination");

        IgniteMigrationConfiguration cfg = migrationOptions("--cache-create-if-not-exists", "--cache-data-skip-cdc-info");

        assertThrows(log, () -> {
            migrate(true, true, cfg);

            return null;
        }, IgniteException.class, "Destination data structure already exists");

        assertEquals(99, dest.atomicLong("counter", 0, false).get());
        assertEquals("destination", dest.cache("user-cache").get(1));

        migrate(true, true, migrationOptions("--cache-create-if-not-exists", "--cache-data-skip-cdc-info", "--overwrite-data-structures"));

        assertEquals(42, dest.atomicLong("counter", 0, false).get());
        assertEquals("source", dest.cache("user-cache").get(1));
    }

    /** Tests that replacing an existing queue requires explicit permission. */
    @Test
    public void testExistingQueue() throws Exception {
        checkExistingCollection(true, false);
    }

    /** Tests that replacing an existing set requires explicit permission. */
    @Test
    public void testExistingSet() throws Exception {
        checkExistingCollection(false, false);
    }

    /** Tests that DataStreamer replaces existing set contents when overwriting is enabled. */
    @Test
    public void testExistingSetWithDataStreamer() throws Exception {
        checkExistingCollection(false, true);
    }

    /** Tests that overwriting cannot change a data structure's type. */
    @Test
    public void testOverwriteDifferentStructureType() throws Exception {
        startClusters();

        src.<String>set("shared", new CollectionConfiguration()).add("source");
        dest.<String>queue("shared", 10, new CollectionConfiguration()).add("destination");

        assertThrows(log, () -> {
            migrate(true, true, migrationOptions("--overwrite-data-structures"));

            return null;
        }, IgniteException.class, "different type");

        assertEquals("destination", dest.<String>queue("shared", 0, null).peek());
    }

    /** Verifies collision detection for collection metadata and backing caches. */
    private void checkExistingCollection(boolean queue, boolean streamer) throws Exception {
        startClusters();

        CollectionConfiguration ccfg = new CollectionConfiguration();

        if (queue) {
            src.<String>queue("shared", 10, ccfg).add("source");
            dest.<String>queue("shared", 10, ccfg).add("destination");
        }
        else {
            src.<String>set("shared", ccfg).add("source");
            dest.<String>set("shared", ccfg).add("destination");
        }

        IgniteMigrationConfiguration cfg = new IgniteMigrationConfiguration();

        assertThrows(log, () -> {
            migrate(true, true, cfg);

            return null;
        }, IgniteException.class, "Destination data structure already exists");

        if (queue)
            assertEquals("destination", dest.<String>queue("shared", 0, null).peek());
        else {
            assertTrue(dest.<String>set("shared", null).contains("destination"));
            assertFalse(dest.<String>set("shared", null).contains("source"));
        }

        migrate(true, true, streamer
            ? migrationOptions("--overwrite-data-structures", "--cache-data-use-data-streamer", "--cache-data-skip-expire-time",
                "--streamer-allow-overwrite")
            : migrationOptions("--overwrite-data-structures"));

        if (queue)
            assertEquals("source", dest.<String>queue("shared", 0, null).peek());
        else {
            assertTrue(dest.<String>set("shared", null).contains("source"));
            assertFalse(dest.<String>set("shared", null).contains("destination"));
        }
    }

    /** Tests that the destination lock does not retain the source owner's state. */
    @Test
    public void testAcquiredLockIsReinitialized() throws Exception {
        startClusters();

        IgniteLock lock = src.reentrantLock("lock", true, true, true);

        lock.lock();

        migrate(true, true, new IgniteMigrationConfiguration());

        IgniteLock destLock = dest.reentrantLock("lock", true, true, false);

        assertTrue(destLock.tryLock());

        destLock.unlock();

        lock.unlock();
    }

    /** Checks data structure migration with or without DataStreamer. */
    private void checkDataStructures(boolean streamer) throws Exception {
        startClusters();

        src.atomicLong("counter", 42, true);
        src.atomicSequence("sequence", 100, true);
        src.atomicReference("reference", "value", true);
        src.atomicStamped("stamped", "value", 2, true);
        src.countDownLatch("latch", 3, false, true).countDown();

        IgniteSemaphore semaphore = src.semaphore("semaphore", 4, true, true);

        semaphore.acquire(2);

        src.reentrantLock("lock", true, true, true);

        IgniteSet<String> set = src.set("set", new CollectionConfiguration().setBackups(1));

        IgniteQueue<String> queue = src.queue("queue", 10, new CollectionConfiguration().setBackups(1));

        set.add("item");
        queue.add("first");
        queue.add("second");

        migrate(true, true, streamer
            ? migrationOptions("--cache-data-batch-size", "10", "--cache-data-skip-expire-time", "--cache-data-use-data-streamer",
                "--streamer-allow-overwrite")
            : migrationOptions("--cache-data-batch-size", "10", "--cache-data-skip-expire-time", "--cache-data-skip-cdc-info"));

        assertEquals(42, dest.atomicLong("counter", 0, false).get());
        assertTrue(dest.atomicSequence("sequence", 0, false).get() >= 100);
        assertEquals("value", dest.atomicReference("reference", null, false).get());
        assertEquals("value", dest.atomicStamped("stamped", null, null, false).value());
        assertEquals(2, dest.atomicStamped("stamped", null, null, false).stamp());
        assertEquals(2, dest.countDownLatch("latch", 0, false, false).count());
        assertEquals(3, dest.countDownLatch("latch", 0, false, false).initialCount());
        assertEquals(4, dest.semaphore("semaphore", 0, true, false).availablePermits());

        IgniteLock lock = dest.reentrantLock("lock", true, true, false);

        assertTrue(lock.tryLock());

        lock.unlock();

        assertTrue(dest.set("set", null).contains("item"));
        assertEquals("first", dest.queue("queue", 0, null).poll());
        assertEquals("second", dest.queue("queue", 0, null).poll());
    }

    /** Installs conflict resolution only on the user cache, as in a CDC configuration. */
    private static class UserCacheConflictPlugin extends AbstractTestPluginProvider {
        /** {@inheritDoc} */
        @Override public String name() {
            return "UserCacheConflictResolver";
        }

        /** {@inheritDoc} */
        @Override public CachePluginProvider createCacheProvider(CachePluginContext ctx) {
            if (!"user-cache".equals(ctx.igniteCacheConfiguration().getName()))
                return null;

            return new AbstractCachePluginProvider() {
                /** {@inheritDoc} */
                @Override public Object createComponent(Class cls) {
                    return cls == CacheConflictResolutionManager.class ? new TestConflictResolver<>() : null;
                }
            };
        }
    }
}
