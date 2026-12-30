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

package org.apache.ignite.util.migration.category.datastructures;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import org.apache.ignite.IgniteCheckedException;
import org.apache.ignite.IgniteException;
import org.apache.ignite.IgniteLogger;
import org.apache.ignite.cache.query.QueryCursor;
import org.apache.ignite.internal.IgniteEx;
import org.apache.ignite.internal.processors.cache.CacheType;
import org.apache.ignite.internal.processors.cache.GridCacheContext;
import org.apache.ignite.internal.processors.cache.IgniteInternalCache;
import org.apache.ignite.internal.processors.datastructures.AtomicDataStructureValue;
import org.apache.ignite.internal.processors.datastructures.GridCacheCountDownLatchValue;
import org.apache.ignite.internal.processors.datastructures.GridCacheInternalKey;
import org.apache.ignite.internal.processors.datastructures.GridCacheLockState;
import org.apache.ignite.internal.processors.datastructures.GridCacheQueueHeaderKey;
import org.apache.ignite.internal.processors.datastructures.GridCacheSemaphoreState;
import org.apache.ignite.internal.processors.datastructures.GridCacheSetHeaderKey;
import org.apache.ignite.util.migration.IgniteMigrationCategory;
import org.apache.ignite.util.migration.IgniteMigrationConsumer;
import org.apache.ignite.util.migration.category.AbstractCategoryTransferrer;
import org.apache.ignite.util.migration.category.cache.configuration.CacheConfigurationMigrationEntity;
import org.apache.ignite.util.migration.category.cache.configuration.CacheConfigurationsTransferrer;
import org.apache.ignite.util.migration.category.cache.data.CacheDataMigrationConfiguration;
import org.apache.ignite.util.migration.category.cache.data.CacheDataTransferrer;
import org.apache.ignite.util.migration.category.cache.data.CacheMigrationEntry;

/** Transfers values from existing data-structure backing caches. */
public class DataStructuresTransferrer extends AbstractCategoryTransferrer<IgniteEx, CacheMigrationEntry> {
    /** */
    private final CacheDataMigrationConfiguration mCfg;

    /** Whether creation of backing caches is disabled. */
    private final boolean skipCacheCreation;

    /** Whether existing data structures may be overwritten. */
    private final boolean overwrite;

    /** Source backing caches selected during preparation. */
    private List<CacheConfigurationMigrationEntity> caches;

    /** Existing destination collections to clear when transfer starts. */
    private List<Collection<?>> toClear;

    /**
     * @param src Connected source.
     * @param log Logger.
     * @param mCfg Cache data transfer settings.
     * @param skipCacheCreation Whether backing-cache creation is disabled.
     * @param overwrite Whether existing structures may be overwritten.
     */
    public DataStructuresTransferrer(
        IgniteEx src,
        IgniteLogger log,
        CacheDataMigrationConfiguration mCfg,
        boolean skipCacheCreation,
        boolean overwrite
    ) {
        super(src, IgniteMigrationCategory.CACHE_ENTRY, CacheMigrationEntry.class, log);

        this.mCfg = mCfg;
        this.skipCacheCreation = skipCacheCreation;
        this.overwrite = overwrite;
    }

    /**
     * Checks destination structures for conflicts and identifies collections to clear.
     *
     * @param dst Destination node.
     */
    public void prepare(IgniteEx dst) {
        List<CacheConfigurationMigrationEntity> srcCaches =
            CacheConfigurationsTransferrer.sourceCaches(origin, CacheType.DATA_STRUCTURES, null, log);

        toClear = DataTransferrer.prepareExistingStructures(origin, dst, srcCaches, skipCacheCreation, overwrite, log);
        caches = srcCaches;
    }

    /** Transfers backing-cache entries using the source cache names. */
    @Override protected void doTransfer(IgniteMigrationConsumer<?> dest) {
        if (caches == null)
            prepare((IgniteEx)dest.origin());

        if (!skipCacheCreation)
            dest.acceptAll(IgniteMigrationCategory.CACHE_CONFIGURATION, caches);

        new DataTransferrer(mCfg).transfer(dest);
    }

    /** Rebases cluster timestamps without transferring source node or thread ownership. */
    private static Object prepareDestinationValue(GridCacheContext<?, ?> ctx, CacheMigrationEntry entry) {
        long gridStartTime = ctx.discovery().gridStartTime();

        Object val = entry.value();

        if (val instanceof GridCacheCountDownLatchValue latch) {
            GridCacheCountDownLatchValue res = new GridCacheCountDownLatchValue(latch.initialCount(), latch.autoDelete(), gridStartTime);

            res.set(latch.get());

            return res;
        }

        if (val instanceof GridCacheSemaphoreState sem) {
            int permits = sem.getCount();

            if (sem.getWaiters() != null) {
                for (int permitsByNode : sem.getWaiters().values())
                    permits += permitsByNode;
            }

            return new GridCacheSemaphoreState(permits, new HashMap<>(), sem.isFailoverSafe(), gridStartTime);
        }

        if (val instanceof GridCacheLockState lock)
            return new GridCacheLockState(0, null, 0, lock.isFailoverSafe(), lock.isFair(), gridStartTime);

        return val;
    }

    /** Transfers entries using the shared cache-data reader and writer pipeline. */
    private final class DataTransferrer extends CacheDataTransferrer {
        /** @param cfg Data transfer settings. */
        private DataTransferrer(CacheDataMigrationConfiguration cfg) {
            super(DataStructuresTransferrer.this.origin, DataStructuresTransferrer.this.log, cfg, caches, CacheType.DATA_STRUCTURES);
        }

        /** Validates every streamer before clearing any existing collection. */
        @Override protected void beforeTransfer(IgniteMigrationConsumer<?> dest) {
            super.beforeTransfer(dest);

            if (toClear.isEmpty())
                return;

            if (DataStructuresTransferrer.this.mCfg.isUseDataStreamer()) {
                for (CacheConfigurationMigrationEntity cache : caches)
                    streamer((IgniteEx)dest.origin(), cache.configuration().getName());
            }

            log.warning("Clearing existing destination collections before transferring data structures [count=" + toClear.size() + "].");

            toClear.forEach(Collection::clear);
        }

        /** Checks named entries and collects existing collections to clear before transfer. */
        private static List<Collection<?>> prepareExistingStructures(
            IgniteEx src,
            IgniteEx dst,
            List<CacheConfigurationMigrationEntity> caches,
            boolean skipCacheCreation,
            boolean overwrite,
            IgniteLogger log
        ) {
            List<Collection<?>> toClear = new ArrayList<>();

            for (CacheConfigurationMigrationEntity cache : caches) {
                String name = cache.sourceName();

                if (dst.context().cache().cacheDescriptor(name) == null) {
                    if (skipCacheCreation) {
                        throw new IgniteException("Destination data-structure cache does not exist and cache creation is disabled " +
                            "[cache='" + name + "'].");
                    }

                    continue;
                }

                try {
                    IgniteInternalCache<Object, Object> dstCache = dst.context().cache().getOrStartCache(name);

                    int parts = src.affinity(name).partitions();

                    for (int part = 0; part < parts; part++) {
                        try (QueryCursor<CacheMigrationEntry> cursor = readCursor(src, name, part, true)) {
                            for (CacheMigrationEntry entry : cursor) {
                                if (entry == null)
                                    continue;

                                Object key = entry.key();

                                // Only named structures and collection headers need destination checks; skip collection items.
                                if (!(key instanceof GridCacheInternalKey || key instanceof GridCacheQueueHeaderKey ||
                                    key instanceof GridCacheSetHeaderKey))
                                    continue;

                                Object existing = dstCache.get(key);

                                if (existing == null)
                                    continue;

                                if (!overwrite) {
                                    throw new IgniteException("Destination data structure already exists [cache='" + name +
                                        "', key=" + key + "]. Use '--overwrite-data-structures' to overwrite it.");
                                }

                                if (log.isInfoEnabled()) {
                                    log.info("Existing destination data structure selected for overwrite [cache='" + name +
                                        "', key=" + key + "].");
                                }

                                if (key instanceof GridCacheInternalKey && entry.value() instanceof AtomicDataStructureValue srcVal) {
                                    if (!(existing instanceof AtomicDataStructureValue dstVal) || srcVal.type() != dstVal.type()) {
                                        throw new IgniteException("Cannot overwrite a data structure with a different type " +
                                            "[cache='" + name + "', key=" + key + "].");
                                    }
                                }

                                String grp = dstCache.context().group().name();

                                if (key instanceof GridCacheSetHeaderKey setKey)
                                    toClear.add(dst.context().dataStructures().set(setKey.name(), grp, null));
                                else if (key instanceof GridCacheQueueHeaderKey queueKey)
                                    toClear.add(dst.context().dataStructures().queue(queueKey.queueName(), grp, 0, null));
                            }
                        }
                    }
                }
                catch (IgniteCheckedException e) {
                    throw new IgniteException("Failed to open destination data-structure cache [cache='" + name + "'].", e);
                }
            }

            return toClear;
        }

        /** Data-structure entries use destination versions rather than user-cache CDC conflict versions. */
        @Override protected boolean preserveConflictVersions() {
            return false;
        }

        /** {@inheritDoc} */
        @Override protected Object destinationValue(GridCacheContext<?, ?> ctx, CacheMigrationEntry entry) {
            return prepareDestinationValue(ctx, entry);
        }
    }
}
