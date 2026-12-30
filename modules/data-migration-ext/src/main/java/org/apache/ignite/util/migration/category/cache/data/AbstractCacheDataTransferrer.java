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
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.function.Supplier;
import javax.cache.expiry.Duration;
import javax.cache.expiry.ModifiedExpiryPolicy;
import org.apache.ignite.IgniteCheckedException;
import org.apache.ignite.IgniteDataStreamer;
import org.apache.ignite.IgniteException;
import org.apache.ignite.IgniteLogger;
import org.apache.ignite.cache.query.QueryCursor;
import org.apache.ignite.client.ClientCache;
import org.apache.ignite.client.IgniteClient;
import org.apache.ignite.internal.IgniteEx;
import org.apache.ignite.internal.IgniteInterruptedCheckedException;
import org.apache.ignite.internal.client.thin.TcpClientCache;
import org.apache.ignite.internal.processors.cache.CacheObject;
import org.apache.ignite.internal.processors.cache.CacheType;
import org.apache.ignite.internal.processors.cache.GridCacheContext;
import org.apache.ignite.internal.processors.cache.IgniteInternalCache;
import org.apache.ignite.internal.processors.cache.KeyCacheObject;
import org.apache.ignite.internal.processors.cache.dr.GridCacheDrExpirationInfo;
import org.apache.ignite.internal.processors.cache.dr.GridCacheDrInfo;
import org.apache.ignite.internal.processors.cache.version.GridCacheVersion;
import org.apache.ignite.internal.thread.IgniteThreadFactory;
import org.apache.ignite.internal.util.BasicRateLimiter;
import org.apache.ignite.internal.util.typedef.T3;
import org.apache.ignite.internal.util.typedef.internal.U;
import org.apache.ignite.util.migration.IgniteMigrationCategory;
import org.apache.ignite.util.migration.IgniteMigrationConsumer;
import org.apache.ignite.util.migration.category.AbstractCategoryTransferrer;
import org.apache.ignite.util.migration.category.cache.configuration.CacheConfigurationMigrationEntity;
import org.jetbrains.annotations.Nullable;

/**
 * Shared reader/writer pipeline for cache-data transferrers.
 *
 * @param <SRC> Type of the source connection used to read from the source cluster.
 */
public abstract class AbstractCacheDataTransferrer<SRC> extends AbstractCategoryTransferrer<SRC, CacheMigrationEntry> {
    /** Migration configuration. */
    private final CacheDataMigrationConfiguration mCfg;

    /** Source cache name to destination cache name. */
    private final Map<String, String> cacheNameMap;

    /** Writer batches queue. */
    private final BlockingQueue<CacheMigrationBatch> batches;

    /** Active source query cursors. */
    private final Set<QueryCursor<?>> cursors = ConcurrentHashMap.newKeySet();

    /** Remaining reader workers. */
    private final AtomicInteger readers = new AtomicInteger();

    /** Completed partition or whole-cache scans across all reader threads. */
    private final AtomicInteger completed = new AtomicInteger();

    /** Read entry count. */
    private final AtomicLong read = new AtomicLong();

    /** Written entry count. */
    private final AtomicLong written = new AtomicLong();

    /** Read rate limiter. */
    private final BasicRateLimiter readLimiter;

    /** Write rate limiter. */
    private final BasicRateLimiter writeLimiter;

    /** Destination streamers. */
    private @Nullable Map<String, IgniteDataStreamer<Object, Object>> streamers;

    /** Whether streamer cleanup has started. */
    private boolean streamersClosed;

    /** Caches already reported as thin conflict-aware writes. */
    private final Set<String> thinConflictWarned = ConcurrentHashMap.newKeySet();

    /** First cache-data worker failure. */
    private final AtomicReference<Throwable> workerFailure = new AtomicReference<>();

    /**
     * @param src Connected source.
     * @param log Logger.
     * @param mCfg Data transfer settings.
     * @param preparedCaches Selected cache configurations.
     * @param cacheType Type of caches to transfer.
     */
    protected AbstractCacheDataTransferrer(
        SRC src,
        IgniteLogger log,
        CacheDataMigrationConfiguration mCfg,
        List<CacheConfigurationMigrationEntity> preparedCaches,
        CacheType cacheType
    ) {
        super(src, IgniteMigrationCategory.CACHE_ENTRY, CacheMigrationEntry.class, log);

        this.mCfg = mCfg;
        this.cacheNameMap = new HashMap<>(preparedCaches.size());

        for (CacheConfigurationMigrationEntity cache : preparedCaches) {
            if (cache.type() == cacheType)
                this.cacheNameMap.put(cache.sourceName(), cache.configuration().getName());
        }

        this.batches = new ArrayBlockingQueue<>(mCfg.getQueueCapacity());
        this.readLimiter = new BasicRateLimiter(mCfg.getReadLimitInSec());
        this.writeLimiter = new BasicRateLimiter(mCfg.getWriteLimitInSec());
    }

    /** {@inheritDoc} */
    @Override protected void doTransfer(IgniteMigrationConsumer<?> dest) {
        if (cacheNameMap.isEmpty()) {
            info("No caches selected for cache data transfer.");

            return;
        }

        if (!(dest.origin() instanceof IgniteEx) && !(dest.origin() instanceof IgniteClient)) {
            log.warning("Destination connection type is not recognized for optimized cache writes. Conflict versions, " +
                "expiration metadata and DataStreamer are not available.");
        }

        // Cap concurrent readers when throttling so low read limits do not open excessive scan cursors.
        int readThreads = mCfg.getReadThreads();
        int readLimit = mCfg.getReadLimitInSec();

        if (readLimit > 0)
            readThreads = Math.min(readThreads, readLimit);

        int workers = readThreads + mCfg.getWriteThreads();

        readers.set(readThreads);

        ExecutorService exec = Executors.newFixedThreadPool(workers, new IgniteThreadFactory(null, "cache-data-migration"));

        boolean success = false;

        try {
            beforeTransfer(dest);

            for (int i = 0; i < workers; i++)
                submitWorker(exec, dest, i < readThreads);

            // All tasks are submitted. Wait for the last worker and report progress without a separate timer thread.
            exec.shutdown();

            while (!exec.awaitTermination(30, TimeUnit.SECONDS))
                logProgress();

            if (workerFailure.get() != null)
                throw new IgniteException("Migration worker failed.", workerFailure.get());

            success = true;
        }
        catch (InterruptedException e) {
            Thread.currentThread().interrupt();

            throw new IgniteException("Migration interrupted.", e);
        }
        finally {
            if (!success)
                exec.shutdownNow();

            cursors.forEach(cursor -> U.close(cursor, log));
            closeStreamers(success);
        }

        logProgress();
    }

    /** Logs the number of records read and written. */
    private void logProgress() {
        if (log.isInfoEnabled())
            log.info("Migration records [read=" + read.get() + ", written=" + written.get() + "].");
    }

    /** The first failure interrupts workers blocked on a queue or a rate limiter. */
    private void submitWorker(ExecutorService pool, IgniteMigrationConsumer<?> dest, boolean reader) {
        try {
            pool.execute(() -> {
                try {
                    if (reader)
                        read(dest);
                    else
                        write(dest);
                }
                catch (Throwable e) {
                    if (e instanceof InterruptedException)
                        Thread.currentThread().interrupt();

                    if (workerFailure.compareAndSet(null, e))
                        pool.shutdownNow();
                }
                finally {
                    if (reader)
                        readers.decrementAndGet();
                }
            });
        }
        catch (RejectedExecutionException e) {
            if (workerFailure.get() == null)
                throw e;
        }
    }

    /** Hook run once before the workers start. */
    protected abstract void beforeTransfer(IgniteMigrationConsumer<?> dest);

    /** @return Whether the source scan provides entry versions and expiry timestamps. */
    protected abstract boolean sourceProvidesEntryMetadata();

    /** @return Whether this source supplies conflict versions that must be preserved. */
    protected boolean preserveConflictVersions() {
        return sourceProvidesEntryMetadata() && !mCfg.isSkipCdcInfo();
    }

    /** Reads assigned source scans into the bounded writer queue. */
    protected abstract void read(IgniteMigrationConsumer<?> dest) throws InterruptedException, IgniteInterruptedCheckedException;

    /** Consumes writer batches until every reader has finished. */
    private void write(IgniteMigrationConsumer<?> dest) throws InterruptedException, IgniteInterruptedCheckedException {
        while (readers.get() != 0 || !batches.isEmpty()) {
            CacheMigrationBatch batch = batches.poll(100, TimeUnit.MILLISECONDS);

            if (batch == null)
                continue;

            writeLimiter.acquire(batch.entries.size());
            writeBatch(dest, batch);
            written.addAndGet(batch.entries.size());
        }
    }

    /** Writes a batch using the best API exposed by the destination connection. */
    private void writeBatch(IgniteMigrationConsumer<?> dest, CacheMigrationBatch batch) {
        Object origin = dest.origin();

        if (origin instanceof IgniteEx ig)
            writeBatchWithThickClient(ig, batch);
        else if (origin instanceof IgniteClient client)
            writeBatchWithThinClient(client, batch);
        else
            dest.acceptAll(IgniteMigrationCategory.CACHE_ENTRY, batch.entries);
    }

    /** @return Source caches selected for this transfer. */
    protected final Set<String> sourceCacheNames() {
        return Collections.unmodifiableSet(cacheNameMap.keySet());
    }

    /** @return Reader settings. */
    protected final CacheDataMigrationConfiguration configuration() {
        return mCfg;
    }

    /** Creates a batch for the mapped destination cache. */
    protected final CacheMigrationBatch newBatch(String srcCache) {
        return new CacheMigrationBatch(cacheNameMap.get(srcCache), mCfg.getBatchSize());
    }

    /** Queues a pending batch if it contains entries. */
    protected final void enqueue(@Nullable CacheMigrationBatch batch) throws InterruptedException {
        if (batch != null && !batch.isEmpty())
            batches.put(batch);
    }

    /** Consumes one scan, keeping the cursor available for cancellation until it closes. */
    protected final <T> CacheMigrationBatch readEntries(
        String cache,
        int part,
        int total,
        Supplier<QueryCursor<T>> open,
        CacheMigrationBatch batch,
        Function<T, CacheMigrationEntry> convert
    ) throws InterruptedException, IgniteInterruptedCheckedException {
        boolean report = log.isInfoEnabled();
        long start = report ? System.nanoTime() : 0;
        long cnt = 0;

        if (report)
            log.info("Starting source scan [cache='" + cache + "', partition=" + (part < 0 ? "all" : part) + "].");

        QueryCursor<T> cursor = open.get();

        cursors.add(cursor);

        try (cursor) {
            for (T entry : cursor) {
                if (Thread.currentThread().isInterrupted())
                    throw new InterruptedException();

                if (entry == null)
                    continue;

                readLimiter.acquire(1);
                read.incrementAndGet();
                cnt++;
                batch.add(convert.apply(entry));

                if (batch.entries.size() == mCfg.getBatchSize()) {
                    batches.put(batch);
                    batch = new CacheMigrationBatch(batch.cacheName, mCfg.getBatchSize());
                }
            }
        }
        finally {
            cursors.remove(cursor);
        }

        int done = completed.incrementAndGet();

        if (report) {
            log.info("Finished source scan [cache='" + cache + "', partition=" + (part < 0 ? "all" : part) +
                ", elapsedMs=" + TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start) + ", entries=" + cnt +
                ", completed=" + done + ", total=" + total + "].");
        }

        return batch;
    }

    /** Flushes or discards DataStreamer buffers once every writer thread has finished. */
    private void closeStreamers(boolean flush) {
        IgniteException error = null;
        Collection<IgniteDataStreamer<Object, Object>> toClose;

        synchronized (this) {
            streamersClosed = true;

            toClose = streamers == null ? Collections.emptyList() : streamers.values();

            streamers = null;
        }

        for (IgniteDataStreamer<Object, Object> streamer : toClose) {
            try {
                streamer.close(!flush);
            }
            catch (Throwable e) {
                if (flush) {
                    if (error == null)
                        error = new IgniteException("Failed to flush DataStreamer migration buffers.", e);
                    else
                        error.addSuppressed(e);
                }
                else
                    log.warning("Failed to cancel DataStreamer after migration failure.", e);
            }
        }

        if (error != null)
            throw error;
    }

    /** Gets or creates the streamer for a destination cache. */
    protected synchronized IgniteDataStreamer<Object, Object> streamer(IgniteEx ig, String name) {
        if (streamersClosed)
            throw new IgniteException("Migration streamers are already closed.");

        if (streamers == null)
            streamers = new HashMap<>();

        return streamers.computeIfAbsent(name, key -> {
            IgniteDataStreamer<Object, Object> res = ig.dataStreamer(key);

            try {
                res.skipStore(true);

                mCfg.getStreamer().applyTo(res);

                return res;
            }
            catch (Throwable e) {
                res.close(true);

                throw e;
            }
        });
    }

    /** Writes a batch through a thick client using the configured streamer or cache API. */
    private void writeBatchWithThickClient(IgniteEx dest, CacheMigrationBatch entryBatch) {
        IgniteInternalCache<Object, Object> destCache = dest.cachex(entryBatch.cacheName);

        if (destCache == null) {
            try {
                // Open the existing cluster cache on this client; the null configuration does not create a cache.
                destCache = dest.context().cache().getOrStartCache(entryBatch.cacheName);
            }
            catch (IgniteCheckedException e) {
                throw new IgniteException("Failed to open destination cache [cache='" + entryBatch.cacheName + "'].", e);
            }
        }

        if (destCache == null)
            throw new IgniteException("Destination cache is not available [cache='" + entryBatch.cacheName + "'].");

        boolean keepVer = preserveConflictVersions();
        boolean keepMeta = keepVer || !mCfg.isSkipExpireTime() && entryBatch.hasExpireTime;

        if (mCfg.isUseDataStreamer()) {
            if (keepMeta) {
                throw new IgniteException("DataStreamer cannot preserve cache entry metadata. " +
                    "Use '--cache-data-skip-cdc-info' and '--cache-data-skip-expire-time', or disable DataStreamer.");
            }

            IgniteDataStreamer<Object, Object> streamer = streamer(dest, entryBatch.cacheName);

            for (CacheMigrationEntry entry : entryBatch.entries)
                streamer.addData(entry.key(), destinationValue(destCache.context(), entry));
        }
        else if (keepMeta)
            writeThickBatchWithMetadata(destCache, entryBatch, keepVer);
        else {
            if (!mCfg.isSkipExpireTime() && sourceProvidesEntryMetadata())
                destCache = destCache.withExpiryPolicy(new ModifiedExpiryPolicy(Duration.ETERNAL));

            try {
                if (entryBatch.entries.size() == 1) {
                    CacheMigrationEntry entry = entryBatch.entries.get(0);

                    destCache.put(entry.key(), destinationValue(destCache.context(), entry));
                }
                else {
                    Map<Object, Object> batch = new LinkedHashMap<>();

                    for (CacheMigrationEntry entry : entryBatch.entries)
                        batch.put(entry.key(), destinationValue(destCache.context(), entry));

                    destCache.putAll(batch);
                }
            }
            catch (IgniteCheckedException e) {
                throw new IgniteException("Failed to write batch [cache='" + entryBatch.cacheName + "'].", e);
            }
        }
    }

    /** Writes source versions or absolute expiration times through the thick client's conflict API. */
    private void writeThickBatchWithMetadata(IgniteInternalCache<Object, Object> cache, CacheMigrationBatch batch, boolean keepVer) {
        GridCacheContext<Object, Object> ctx = cache.context();

        if (keepVer && !ctx.conflictNeedResolve()) {
            throw new IgniteException("Conflict resolution must be configured on the destination servers " +
                "and client node to preserve conflict versions [cache='" + batch.cacheName + "']. " +
                "Use '--cache-data-skip-cdc-info' to ignore source versions.");
        }

        Map<KeyCacheObject, GridCacheDrInfo> entries = new LinkedHashMap<>();

        for (CacheMigrationEntry entry : batch.entries) {
            long expire = expireTime(entry);

            if (expire > 0 && expire <= System.currentTimeMillis())
                continue;

            // putAllConflict requires a version even when only the expiration time is preserved.
            GridCacheVersion ver = keepVer ? entry.version()
                : ctx.versions().next(ctx.affinity().affinityTopologyVersion().topologyVersion());

            if (ver == null)
                throw new IgniteException("Missing source conflict version [cache='" + batch.cacheName + "'].");

            KeyCacheObject key = ctx.toCacheKeyObject(entry.key());
            CacheObject val = ctx.toCacheObject(destinationValue(ctx, entry));

            ver = ver.conflictVersion();

            entries.put(key, expire == 0 ? new GridCacheDrInfo(val, ver) : new GridCacheDrExpirationInfo(val, ver, 0, expire));
        }

        if (entries.isEmpty())
            return;

        try {
            cache.putAllConflict(entries);
        }
        catch (IgniteCheckedException e) {
            throw new IgniteException("Failed to write conflict-aware batch [cache='" + batch.cacheName + "'].", e);
        }
    }

    /** Writes a batch through a thin client. */
    private void writeBatchWithThinClient(IgniteClient dest, CacheMigrationBatch entryBatch) {
        List<CacheMigrationEntry> entries = entryBatch.entries;
        ClientCache<Object, Object> cache = dest.cache(entryBatch.cacheName).withKeepBinary();

        if (preserveConflictVersions())
            writeThinBatchWithVersions(cache, entryBatch);
        else if (!mCfg.isSkipExpireTime() && entryBatch.hasExpireTime) {
            // Convert absolute expiry to remaining TTL immediately before each write.
            for (CacheMigrationEntry entry : entries) {
                long expire = expireTime(entry);
                long now = System.currentTimeMillis();

                if (expire > 0 && expire <= now)
                    continue;

                Duration ttl = expire == 0 ? Duration.ETERNAL : new Duration(TimeUnit.MILLISECONDS, expire - now);

                cache.withExpirePolicy(new ModifiedExpiryPolicy(ttl)).put(entry.key(), entry.value());
            }
        }
        else {
            if (!mCfg.isSkipExpireTime() && sourceProvidesEntryMetadata())
                cache = cache.withExpirePolicy(new ModifiedExpiryPolicy(Duration.ETERNAL));

            if (entries.size() == 1) {
                CacheMigrationEntry entry = entries.get(0);

                cache.put(entry.key(), entry.value());
            }
            else {
                Map<Object, Object> values = new LinkedHashMap<>();

                for (CacheMigrationEntry entry : entries)
                    values.put(entry.key(), entry.value());

                cache.putAll(values);
            }
        }
    }

    /** Uses the internal thin-client operation because the public cache API cannot preserve source versions. */
    private void writeThinBatchWithVersions(ClientCache<Object, Object> cache, CacheMigrationBatch batch) {
        if (thinConflictWarned.add(batch.cacheName)) {
            log.warning("Preserving source conflict versions through a thin destination uses Ignite's " +
                "internal conflict-aware client operation; the destination cluster must have conflict " +
                "resolution enabled [cache='" + batch.cacheName + "'].");
        }

        Map<Object, T3<Object, GridCacheVersion, Long>> entries = new LinkedHashMap<>();

        for (CacheMigrationEntry entry : batch.entries) {
            if (entry.version() == null)
                throw new IgniteException("Missing source conflict version [cache='" + batch.cacheName + "'].");

            long expire = expireTime(entry);

            if (expire > 0 && expire <= System.currentTimeMillis())
                continue;

            entries.put(entry.key(), new T3<>(entry.value(), entry.version().conflictVersion(), expire));
        }

        if (!entries.isEmpty())
            ((TcpClientCache<Object, Object>)cache).putAllConflict(entries);
    }

    /** @return Absolute expiration time to transfer, or zero for an eternal entry. */
    private long expireTime(CacheMigrationEntry entry) {
        return mCfg.isSkipExpireTime() || entry.expireTime() == null ? 0 : entry.expireTime();
    }

    /** Prepares an entry value for this transferrer's destination cache. */
    protected Object destinationValue(GridCacheContext<?, ?> ctx, CacheMigrationEntry entry) {
        return entry.value();
    }

    /** A batch of entries and their metadata flags, exclusively owned by one reader or writer. */
    protected static final class CacheMigrationBatch {
        /** Destination cache name. */
        private final String cacheName;

        /** Batch entries. */
        private final List<CacheMigrationEntry> entries;

        /** Whether any entry has an expiration timestamp. */
        private boolean hasExpireTime;

        /**
         * @param cacheName Destination cache.
         * @param capacity Initial entry capacity.
         */
        private CacheMigrationBatch(String cacheName, int capacity) {
            this.cacheName = cacheName;
            this.entries = new ArrayList<>(capacity);
        }

        /** Tracks expiry while building the batch so the writer can select the write API without another pass. */
        private void add(CacheMigrationEntry entry) {
            entry.cacheName(cacheName);
            entries.add(entry);
            hasExpireTime |= entry.expireTime() != null;
        }

        /** @return Whether the batch has no entries. */
        public boolean isEmpty() {
            return entries.isEmpty();
        }
    }
}
