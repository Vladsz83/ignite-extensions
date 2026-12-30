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

package org.apache.ignite.util.migration;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.apache.ignite.IgniteCache;
import org.apache.ignite.Ignition;
import org.apache.ignite.cache.affinity.rendezvous.RendezvousAffinityFunction;
import org.apache.ignite.cache.query.Query;
import org.apache.ignite.configuration.CacheConfiguration;
import org.apache.ignite.configuration.IgniteConfiguration;
import org.apache.ignite.events.CacheEvent;
import org.apache.ignite.events.CacheQueryReadEvent;
import org.apache.ignite.internal.IgniteEx;
import org.apache.ignite.internal.IgniteInternalFuture;
import org.apache.ignite.internal.TestRecordingCommunicationSpi;
import org.apache.ignite.internal.processors.cache.distributed.dht.atomic.GridNearAtomicAbstractUpdateRequest;
import org.apache.ignite.internal.processors.cache.query.GridCacheQueryRequest;
import org.apache.ignite.internal.util.typedef.internal.CU;
import org.apache.ignite.internal.util.typedef.internal.U;
import org.apache.ignite.testframework.GridTestUtils;
import org.apache.ignite.util.migration.endpoint.ThickClientIgniteMigrationEndpoint;
import org.junit.Test;

import static org.apache.ignite.events.EventType.EVT_CACHE_OBJECT_PUT;
import static org.apache.ignite.events.EventType.EVT_CACHE_QUERY_OBJECT_READ;

/** Migration behavior when a source or destination cluster topology changes mid-transfer. */
public class TopologyChangeMigrationTest extends AbstractMigrationTest {
    /** Cache whose data requests are paused during a topology change. */
    private static final String CACHE_NAME = "testCache";

    /** The reader leaves at least one batch for the next page. */
    private static final int BATCH_SIZE = 32;

    /** Additional local server, tracked from startup so a failed setup cannot leak it into the next test. */
    private IgniteEx extra;

    /** {@inheritDoc} */
    @Override protected boolean isMultiJvm() {
        return true;
    }

    /** Uses the same communication SPI on every node and observes access to the departing primary. */
    @Override protected IgniteConfiguration getConfiguration(String name) throws Exception {
        return super.getConfiguration(name)
            .setCommunicationSpi(new TestRecordingCommunicationSpi())
            .setIncludeEventTypes(EVT_CACHE_QUERY_OBJECT_READ, EVT_CACHE_OBJECT_PUT);
    }

    /** {@inheritDoc} */
    @Override protected void afterTest() throws Exception {
        U.close(extra, log);

        super.afterTest();
    }

    /** Tests that migration completes when a source node joins during a scan. */
    @Test
    public void testSourceNodeJoinsDuringMigration() throws Exception {
        checkTopologyChange(SRC, true);
    }

    /** Tests that migration completes when a destination node joins during transfer. */
    @Test
    public void testDestinationNodeJoinsDuringMigration() throws Exception {
        checkTopologyChange(DEST, true);
    }

    /** Tests that source partition scans continue after the primary leaves. */
    @Test
    public void testSourceNodeLeavesDuringMigration() throws Exception {
        checkTopologyChange(SRC, false);
    }

    /** Tests that destination writes continue after the primary leaves. */
    @Test
    public void testDestinationNodeLeavesDuringMigration() throws Exception {
        checkTopologyChange(DEST, false);
    }

    /** Pauses the opposite endpoint so that the topology change cannot race the end of the transfer. */
    private void checkTopologyChange(String clusterName, boolean join) throws Exception {
        // Keep two servers per cluster so each partition still has a primary and a backup after the extra server leaves.
        startClusters(2, 2);

        boolean srcChange = SRC.equals(clusterName);
        IgniteEx cluster = srcChange ? src : dest;

        if (!join)
            startExtraServer(clusterName, cluster);

        // Give the third server enough partitions to own a primary before it leaves.
        CacheConfiguration<Integer, Integer> cacheCfg = new CacheConfiguration<Integer, Integer>(CACHE_NAME)
            .setAffinity(new RendezvousAffinityFunction(false, 32))
            .setBackups(1);

        IgniteCache<Integer, Integer> cache = src.createCache(cacheCfg);
        IgniteCache<Integer, Integer> copy = dest.createCache(new CacheConfiguration<>(cacheCfg));
        Map<Integer, Integer> data = testData(cache, srcChange);

        cache.putAll(data);

        CountDownLatch accessed = new CountDownLatch(1);

        if (!join) {
            if (srcChange) {
                extra.events().localListen((CacheQueryReadEvent<?, ?> e) -> signalAccess(e.cacheName(), accessed),
                    EVT_CACHE_QUERY_OBJECT_READ);
            }
            else
                extra.events().localListen((CacheEvent e) -> signalAccess(e.cacheName(), accessed), EVT_CACHE_OBJECT_PUT);
        }

        IgniteConfiguration reader = getConfiguration(SRC + "-reader").setClientMode(true);
        IgniteConfiguration writer = getConfiguration(DEST + "-writer").setClientMode(true);

        // Blocking requests on the changing cluster itself could prevent its partition exchange from completing.
        TestRecordingCommunicationSpi spi = (TestRecordingCommunicationSpi)(srcChange ? writer : reader).getCommunicationSpi();

        if (srcChange) {
            int cacheId = CU.cacheId(CACHE_NAME);

            spi.blockMessages((node, msg) -> msg instanceof GridNearAtomicAbstractUpdateRequest req && req.cacheId() == cacheId);
        }
        else {
            // Only page requests omit the query type and retain the cache name. Let the initial scan through.
            spi.blockMessages((node, msg) -> msg instanceof GridCacheQueryRequest req && req.type() == null &&
                CACHE_NAME.equals(req.cacheName()));
        }

        // Use a single reader and writer so other workers cannot bypass the blocked request.
        IgniteMigrationConfiguration cfg = migrationOptions(
            "--cache-data-read-threads", "1", "--cache-data-write-threads", "1",
            "--cache-data-batch-size", Integer.toString(BATCH_SIZE), "--cache-data-queue-capacity", "1",
            "--cache-data-skip-cdc-info", "--cache-data-skip-expire-time", "--cache-create-if-not-exists"
        );

        IgniteInternalFuture<?> migration = GridTestUtils.runAsync(() -> {
            IgniteToIgniteMigration.start(ThickClientIgniteMigrationEndpoint.create(reader),
                ThickClientIgniteMigrationEndpoint.create(writer), cfg, log);

            return null;
        });

        try {
            assertTrue("Migration did not reach the transfer barrier",
                GridTestUtils.waitForCondition(() -> spi.hasBlockedMessages() || migration.isDone(), 30_000));

            if (migration.isDone()) {
                migration.get();

                fail("Migration completed without reaching the transfer barrier");
            }

            if (join) {
                if (!srcChange)
                    assertTrue("Destination writes did not start", GridTestUtils.waitForCondition(() -> copy.size() > 0, 20_000));

                startExtraServer(clusterName, cluster);
            }
            else {
                assertTrue("The departing primary was not accessed", accessed.await(20, TimeUnit.SECONDS));

                extra.close();
                extra = null;

                assertTrue("Server did not leave: " + clusterName, awaitServerCount(cluster, 2));
            }

            assertFalse("Migration finished before the topology change", migration.isDone());

            spi.stopBlock();
            migration.get(getTestTimeout(), TimeUnit.MILLISECONDS);

            assertEquals(data.size(), copy.size());
            assertEquals(data, copy.getAll(data.keySet()));
        }
        finally {
            if (!migration.isDone()) {
                spi.stopBlock();
                migration.cancel();
            }
        }
    }

    /** Keeps source partitions or a destination batch pending until the topology has changed. */
    private Map<Integer, Integer> testData(IgniteCache<Integer, Integer> cache, boolean srcChange) {
        Map<Integer, Integer> data = new HashMap<>();

        if (srcChange && extra == null) {
            // Spread reads across partitions so that scans remain pending when the source server joins.
            for (int key = 0; key < 256; key++)
                data.put(key, key);

            return data;
        }

        int part = 0;

        if (extra != null) {
            int[] parts = extra.affinity(CACHE_NAME).primaryPartitions(extra.localNode());

            assertTrue("No primary partitions on the departing server", parts.length > 0);

            part = parts[0];
        }

        // Only the departing source primary can supply the first batch. For destination changes the next page
        // request holds back the last batch while the first page is written.
        for (int key : partitionKeys(cache, part, Query.DFLT_PAGE_SIZE + BATCH_SIZE, 0))
            data.put(key, key);

        return data;
    }

    /** Stops listening after the first access to the test cache on the departing primary. */
    private static boolean signalAccess(String cache, CountDownLatch latch) {
        if (!CACHE_NAME.equals(cache))
            return true;

        latch.countDown();

        return false;
    }

    /** Starts another server in the requested cluster. */
    private void startExtraServer(String clusterName, IgniteEx cluster) throws Exception {
        extra = (IgniteEx)Ignition.start(getConfiguration(clusterName + "-topology-extra").setClientMode(false));

        assertTrue("Extra server did not join [cluster=" + clusterName + ']', awaitServerCount(cluster, 3));
    }
}
