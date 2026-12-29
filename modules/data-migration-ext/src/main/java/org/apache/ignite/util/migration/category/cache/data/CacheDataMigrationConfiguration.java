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

import java.util.Objects;
import java.util.function.Consumer;
import org.apache.ignite.IgniteDataStreamer;
import org.apache.ignite.IgniteException;
import org.apache.ignite.internal.management.api.Argument;

/** Cache data migration configuration. */
public class CacheDataMigrationConfiguration {
    /** Default maximum number of entries per batch. */
    public static final int DFLT_BATCH_SIZE = 1;

    /** Default number of queued batches. */
    public static final int DFLT_QUEUE_CAPACITY = 64;

    /** Default cache-data reader worker count. */
    public static final int DFLT_READ_THREADS = 1;

    /** Default cache-data writer worker count. */
    public static final int DFLT_WRITE_THREADS = 1;

    /** */
    @Argument(optional = true, description = "Entries per batch (" + DFLT_BATCH_SIZE + " by default)")
    private int batchSize = DFLT_BATCH_SIZE;

    /** */
    @Argument(optional = true, description = "Number of reader threads (" + DFLT_READ_THREADS + " by default)")
    private int readThreads = DFLT_READ_THREADS;

    /** */
    @Argument(optional = true, description = "Number of writer threads (" + DFLT_WRITE_THREADS + " by default)")
    private int writeThreads = DFLT_WRITE_THREADS;

    /** */
    @Argument(optional = true, description = "Maximum queued batches (" + DFLT_QUEUE_CAPACITY + " by default)")
    private int queueCapacity = DFLT_QUEUE_CAPACITY;

    /** */
    @Argument(optional = true, description = "Read limit in entries per second (0 by default, unlimited)")
    private int readLimitInSec;

    /** */
    @Argument(optional = true, description = "Write limit in entries per second (0 by default, unlimited)")
    private int writeLimitInSec;

    /** */
    @Argument(optional = true, description = "Skip source expiration times")
    private boolean skipExpireTime;

    /** */
    @Argument(optional = true, description = "Skip source conflict versions")
    private boolean skipCdcInfo;

    /** */
    @Argument(optional = true, description = "Load data through IgniteDataStreamer on a destination client node")
    private boolean useDataStreamer;

    /** */
    private Consumer<IgniteDataStreamer<Object, Object>> streamerCfg = streamer -> {};

    /** Creates default data transfer settings. */
    public CacheDataMigrationConfiguration() {
        // No-op.
    }

    /** @param cfg Settings to copy. */
    public CacheDataMigrationConfiguration(CacheDataMigrationConfiguration cfg) {
        batchSize = cfg.batchSize;
        readThreads = cfg.readThreads;
        writeThreads = cfg.writeThreads;
        queueCapacity = cfg.queueCapacity;
        readLimitInSec = cfg.readLimitInSec;
        writeLimitInSec = cfg.writeLimitInSec;
        skipExpireTime = cfg.skipExpireTime;
        skipCdcInfo = cfg.skipCdcInfo;
        useDataStreamer = cfg.useDataStreamer;
        streamerCfg = cfg.streamerCfg;
    }

    /**
     * Validates migration settings and, when known, source expiry capabilities.
     *
     * @param sourceProvidesExpiry Whether the source exposes entry expiry.
     */
    public void validate(boolean sourceProvidesExpiry) {
        positive(batchSize, "batch-size");
        positive(readThreads, "read-threads");
        positive(writeThreads, "write-threads");
        positive(queueCapacity, "queue-capacity");

        if (readLimitInSec < 0 || writeLimitInSec < 0)
            throw new IllegalArgumentException("Read and write rate limits must be non-negative.");

        if (sourceProvidesExpiry && useDataStreamer && !skipExpireTime) {
            throw new IgniteException("DataStreamer cannot preserve source expiration times. " +
                "Use '--cache-data-skip-expire-time' or disable DataStreamer.");
        }
    }

    /** @return Maximum entries per batch. */
    public int batchSize() {
        return batchSize;
    }

    /** @param val Maximum entries per batch. */
    public void setBatchSize(int val) {
        batchSize = val;
    }

    /** @return Reader worker count. */
    public int readThreads() {
        return readThreads;
    }

    /** @param val Reader worker count. */
    public void setReadThreads(int val) {
        positive(val, "read-threads");

        readThreads = val;
    }

    /** @return Writer worker count. */
    public int writeThreads() {
        return writeThreads;
    }

    /** @param val Writer worker count. */
    public void setWriteThreads(int val) {
        positive(val, "write-threads");

        writeThreads = val;
    }

    /** @return Maximum queued batches. */
    public int queueCapacity() {
        return queueCapacity;
    }

    /** @param val Maximum queued batches. */
    public void setQueueCapacity(int val) {
        queueCapacity = val;
    }

    /** @return Read entries per second, or zero. */
    public int readLimitInSec() {
        return readLimitInSec;
    }

    /** @param val Read rate in entries per second, or zero for unlimited. */
    public void setReadLimitInSec(int val) {
        readLimitInSec = val;
    }

    /** @return Write entries per second, or zero. */
    public int writeLimitInSec() {
        return writeLimitInSec;
    }

    /** @param val Write rate in entries per second, or zero for unlimited. */
    public void setWriteLimitInSec(int val) {
        writeLimitInSec = val;
    }

    /** @return Whether source expiry is ignored. */
    public boolean skipExpireTime() {
        return skipExpireTime;
    }

    /** @param val Whether source expiration timestamps are ignored. */
    public void setSkipExpireTime(boolean val) {
        skipExpireTime = val;
    }

    /** @return Whether source conflict versions are ignored. */
    public boolean skipCdcInfo() {
        return skipCdcInfo;
    }

    /** @param val Whether source conflict versions are ignored. */
    public void setSkipCdcInfo(boolean val) {
        skipCdcInfo = val;
    }

    /** @return Whether to load data using a data streamer. */
    public boolean useDataStreamer() {
        return useDataStreamer;
    }

    /** @param val Whether to load data using a data streamer. */
    public void setUseDataStreamer(boolean val) {
        useDataStreamer = val;
    }

    /** @return Data streamer configuration provider. */
    public Consumer<IgniteDataStreamer<Object, Object>> dataStreamerConfiguration() {
        return streamerCfg;
    }

    /** @param cfg Data streamer configuration provider. */
    public void setDataStreamerConfiguration(Consumer<IgniteDataStreamer<Object, Object>> cfg) {
        streamerCfg = Objects.requireNonNull(cfg);
    }

    /** */
    private static void positive(int val, String name) {
        if (val <= 0)
            throw new IllegalArgumentException("--cache-data-" + name + " must be positive.");
    }
}
