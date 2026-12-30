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

import org.apache.ignite.internal.management.api.Argument;
import org.apache.ignite.internal.util.typedef.internal.A;
import org.apache.ignite.util.migration.IgniteMigrationConfiguration.StreamerArguments;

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

    /** Streamer options shared by user caches and data structures. */
    private final StreamerArguments streamer;

    /** @param streamer Options from the sibling {@code --streamer-*} argument group. */
    public CacheDataMigrationConfiguration(StreamerArguments streamer) {
        this.streamer = streamer;
    }

    /** Checks batch size, worker counts, queue capacity and rate limits. */
    public void validate() {
        A.ensure(batchSize > 0, "--cache-data-batch-size must be positive.");
        A.ensure(readThreads > 0, "--cache-data-read-threads must be positive.");
        A.ensure(writeThreads > 0, "--cache-data-write-threads must be positive.");
        A.ensure(queueCapacity > 0, "--cache-data-queue-capacity must be positive.");
        A.ensure(readLimitInSec >= 0, "--cache-data-read-limit-in-sec must be non-negative.");
        A.ensure(writeLimitInSec >= 0, "--cache-data-write-limit-in-sec must be non-negative.");
    }

    /** @return Maximum entries per batch. */
    public int getBatchSize() {
        return batchSize;
    }

    /** @return Reader worker count. */
    public int getReadThreads() {
        return readThreads;
    }

    /** @return Writer worker count. */
    public int getWriteThreads() {
        return writeThreads;
    }

    /** @return Maximum queued batches. */
    public int getQueueCapacity() {
        return queueCapacity;
    }

    /** @return Read entries per second, or zero. */
    public int getReadLimitInSec() {
        return readLimitInSec;
    }

    /** @return Write entries per second, or zero. */
    public int getWriteLimitInSec() {
        return writeLimitInSec;
    }

    /** @return Whether source expiry is ignored. */
    public boolean isSkipExpireTime() {
        return skipExpireTime;
    }

    /** @return Whether source conflict versions are ignored. */
    public boolean isSkipCdcInfo() {
        return skipCdcInfo;
    }

    /** @return Whether to load data using a data streamer. */
    public boolean isUseDataStreamer() {
        return useDataStreamer;
    }

    /** @return Streamer settings shared by user caches and data structures. */
    public StreamerArguments getStreamer() {
        return streamer;
    }
}
