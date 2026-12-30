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

package org.apache.ignite.util.migration.category.cache.data;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import org.apache.ignite.IgniteException;
import org.apache.ignite.IgniteLogger;
import org.apache.ignite.binary.BinaryObject;
import org.apache.ignite.binary.BinaryType;
import org.apache.ignite.cache.query.ScanQuery;
import org.apache.ignite.client.IgniteClient;
import org.apache.ignite.internal.IgniteInterruptedCheckedException;
import org.apache.ignite.internal.binary.BinaryObjectEx;
import org.apache.ignite.internal.binary.BinaryTypeImpl;
import org.apache.ignite.internal.binary.BinaryUtils;
import org.apache.ignite.internal.processors.cache.CacheType;
import org.apache.ignite.internal.util.typedef.T2;
import org.apache.ignite.util.migration.IgniteMigrationCategory;
import org.apache.ignite.util.migration.IgniteMigrationConsumer;
import org.apache.ignite.util.migration.category.cache.configuration.ThinClientCacheConfigurationsTransferrer;
import org.apache.ignite.util.migration.category.type.TypeMappingMigrationEntity;
import org.jetbrains.annotations.Nullable;

import static org.apache.ignite.internal.MarshallerPlatformIds.JAVA_ID;

/** Transfers cache data using thin-client. */
public class ThinClientCacheDataTransferrer extends AbstractCacheDataTransferrer<IgniteClient> {
    /** Consecutive partition tasks per cache before rotating to the next cache. */
    public static final int PARTITION_TASK_CHUNK_SIZE = 32;

    /** Whether binary metadata creation is disabled. */
    private final boolean skipBinaryMeta;

    /** Whether type mapping registration is disabled. */
    private final boolean skipTypeMappings;

    /** Binary type IDs already known at the destination. */
    private final Set<Integer> registeredTypeIds = ConcurrentHashMap.newKeySet();

    /** Per-type registration locks. */
    private final Map<Integer, Object> metadataLocks = new ConcurrentHashMap<>();

    /** Lazy scan task scheduler. */
    private final ThinScanTaskScheduler scanScheduler;

    /**
     * @param src Connected source.
     * @param log Logger.
     * @param cfg Migration settings.
     * @param preparedCaches Selected caches and their original partition counts.
     * @param skipBinaryMeta Whether binary metadata creation is disabled.
     * @param skipTypeMappings Whether mapping registration is disabled.
     * @param transferredTypeIds Binary type IDs already registered at the destination by prior channels, or {@code null}.
     */
    public ThinClientCacheDataTransferrer(
        IgniteClient src,
        IgniteLogger log,
        CacheDataMigrationConfiguration cfg,
        ThinClientCacheConfigurationsTransferrer preparedCaches,
        boolean skipBinaryMeta,
        boolean skipTypeMappings,
        @Nullable Collection<Integer> transferredTypeIds
    ) {
        super(src, log, cfg, preparedCaches.cachesConfigurations(), CacheType.USER);

        this.skipBinaryMeta = skipBinaryMeta;
        this.skipTypeMappings = skipTypeMappings;

        if (transferredTypeIds != null)
            this.registeredTypeIds.addAll(transferredTypeIds);

        scanScheduler = new ThinScanTaskScheduler(sourceCacheNames(), preparedCaches, log);
    }

    /** {@inheritDoc} */
    @Override protected void beforeTransfer(IgniteMigrationConsumer<?> dest) {
        log.warning("Thin client source scans do not expose entry versions or expiry timestamps; source entry metadata " +
            "cannot be preserved.");

        info("Prepared thin-client scan tasks [tasks=" + scanScheduler.taskCnt + ", configuredReaders=" +
            configuration().getReadThreads() + "].");
    }

    /** {@inheritDoc} */
    @Override protected void read(IgniteMigrationConsumer<?> dest) throws InterruptedException, IgniteInterruptedCheckedException {
        Set<Object> visited = skipBinaryMeta && skipTypeMappings ? null : Collections.newSetFromMap(new IdentityHashMap<>());
        CacheMigrationBatch batch = null;
        String batchCache = null;
        T2<String, Integer> task;

        while ((task = scanScheduler.poll()) != null) {
            if (Thread.currentThread().isInterrupted())
                throw new InterruptedException();

            String cache = task.get1();

            if (!cache.equals(batchCache)) {
                enqueue(batch);

                batch = newBatch(cache);
                batchCache = cache;
            }

            batch = readCache(cache, task.get2(), dest, batch, visited);
        }

        enqueue(batch);
    }

    /** {@inheritDoc} */
    @Override protected boolean sourceProvidesEntryMetadata() {
        return false;
    }

    /** Scans one source partition, or the entire cache when its partition count is unavailable. */
    private CacheMigrationBatch readCache(
        String srcCache,
        int part,
        IgniteMigrationConsumer<?> dest,
        CacheMigrationBatch batch,
        @Nullable Set<Object> visited
    ) throws InterruptedException, IgniteInterruptedCheckedException {
        ScanQuery<Object, Object> qry = new ScanQuery<>();

        if (part >= 0)
            qry.setPartition(part);

        try {
            return readEntries(
                srcCache,
                part,
                scanScheduler.taskCnt,
                () -> origin.cache(srcCache).withKeepBinary().query(qry),
                batch,
                entry -> {
                    if (visited != null) {
                        visited.clear();
                        registerBinaryValue(dest, entry.getKey(), visited);
                        registerBinaryValue(dest, entry.getValue(), visited);
                    }

                    return new CacheMigrationEntry(entry.getKey(), entry.getValue(), null, null);
                }
            );
        }
        catch (IgniteException e) {
            throw new IgniteException("Failed to scan source cache [cache='" + srcCache + "', partition=" + part + "].", e);
        }
    }

    /**
     * Registers binary types discovered during a thin-client scan. Even a known outer type can contain new nested types.
     * Ignite's unwrapping utilities do not expose a visitor for nested binary objects, so we traverse fields and
     * containers explicitly to discover their types without deserializing user objects.
     */
    private void registerBinaryValue(IgniteMigrationConsumer<?> dest, Object val, Set<Object> visited) {
        if (val == null || !visited.add(val))
            return;

        // BinaryArray implements BinaryObject but exposes its elements through the raw array, not fields.
        if (val instanceof Object[] || BinaryUtils.isBinaryArray(val)) {
            for (Object item : BinaryUtils.rawArrayFromBinary(val))
                registerBinaryValue(dest, item, visited);
        }
        else if (val instanceof BinaryObject binary) {
            BinaryType type = binary instanceof BinaryObjectEx ex ? ex.rawType() : binary.type();

            if (type == null)
                return;

            if (type instanceof BinaryTypeImpl impl)
                registerBinaryType(dest, impl);

            for (String field : type.fieldNames())
                registerBinaryValue(dest, binary.field(field), visited);
        }
        else if (val instanceof Map<?, ?> map) {
            map.forEach((key, value) -> {
                registerBinaryValue(dest, key, visited);
                registerBinaryValue(dest, value, visited);
            });
        }
        else if (val instanceof Iterable<?> items)
            items.forEach(item -> registerBinaryValue(dest, item, visited));
    }

    /** Registers one type's binary schema and any Java class mapping available to the migration process. */
    private void registerBinaryType(IgniteMigrationConsumer<?> dest, BinaryTypeImpl type) {
        int typeId = type.metadata().typeId();

        if (registeredTypeIds.contains(typeId))
            return;

        Object mux = metadataLocks.computeIfAbsent(typeId, id -> new Object());

        synchronized (mux) {
            if (registeredTypeIds.contains(typeId))
                return;

            if (!skipBinaryMeta) {
                dest.accept(IgniteMigrationCategory.BINARY_METADATA, type.metadata());

                info("Transferred binary metadata [name='" + type.metadata().typeName() + "', typeId=" + typeId +
                    ", destination=" + dest.origin().getClass().getSimpleName() + "].");
            }

            TypeMappingMigrationEntity mapping = skipTypeMappings ? null : sourceTypeMapping(typeId, type.typeName());

            if (mapping != null) {
                dest.accept(IgniteMigrationCategory.TYPE_MAPPING, mapping);

                info("Transferred type mapping [name='" + mapping.typeName() + "', typeId=" + typeId +
                    ", platformId=" + mapping.platformId() + "].");
            }

            registeredTypeIds.add(typeId);
        }
    }

    /** Finds a Java class mapping available to the migration process. */
    private static TypeMappingMigrationEntity sourceTypeMapping(int typeId, String typeName) {
        try {
            Class.forName(typeName, false, Thread.currentThread().getContextClassLoader());

            return new TypeMappingMigrationEntity(JAVA_ID, typeId, typeName);
        }
        catch (ClassNotFoundException ignored) {
            // BinaryObject data can still be copied without a Java class mapping.
        }

        return null;
    }

    /** Produces bounded partition tasks while rotating between caches in chunks. */
    private static final class ThinScanTaskScheduler {
        /** Caches scanned as a whole. */
        private final List<T2<String, Integer>> wholeCaches = new ArrayList<>();

        /** Caches with a known partition count. */
        private final List<T2<String, Integer>> partitionedCaches = new ArrayList<>();

        /** Total number of tasks. */
        private final int taskCnt;

        /** Maximum partition count among caches. */
        private final int maxPartitions;

        /** Next whole-cache task. */
        private int wholeCacheIdx;

        /** First partition in the current partition chunk. */
        private int chunkStart;

        /** Next cache in the current partition chunk. */
        private int cacheIdx;

        /** Cache currently emitting a partition chunk. */
        private T2<String, Integer> currentCache;

        /** Next partition in the current cache chunk. */
        private int nextPart;

        /** Exclusive partition end for the current cache chunk. */
        private int endPart;

        /**
         * @param caches Selected caches.
         * @param src Source configuration reader with the original partition counts.
         * @param log Migration logger.
         */
        private ThinScanTaskScheduler(Set<String> caches, ThinClientCacheConfigurationsTransferrer src, IgniteLogger log) {
            int tasks = 0;
            int maxParts = 0;

            for (String cache : caches) {
                int parts = src.partitions(cache);

                if (parts <= 0) {
                    log.warning("Source partition count is unavailable; scanning the entire cache [cache='" + cache + "'].");

                    wholeCaches.add(new T2<>(cache, -1));
                    tasks++;
                }
                else {
                    partitionedCaches.add(new T2<>(cache, parts));
                    tasks += parts;
                    maxParts = Math.max(maxParts, parts);
                }
            }

            taskCnt = tasks;
            maxPartitions = maxParts;
        }

        /** @return Next scan task, or {@code null} when all tasks have been emitted. */
        private synchronized T2<String, Integer> poll() {
            if (wholeCacheIdx < wholeCaches.size())
                return wholeCaches.get(wholeCacheIdx++);

            while (chunkStart < maxPartitions) {
                if (currentCache != null && nextPart < endPart)
                    return new T2<>(currentCache.get1(), nextPart++);

                currentCache = null;

                if (cacheIdx >= partitionedCaches.size()) {
                    cacheIdx = 0;

                    chunkStart += PARTITION_TASK_CHUNK_SIZE;

                    continue;
                }

                currentCache = partitionedCaches.get(cacheIdx++);

                nextPart = chunkStart;

                endPart = (int)Math.min((long)chunkStart + PARTITION_TASK_CHUNK_SIZE, currentCache.get2());
            }

            return null;
        }
    }
}
