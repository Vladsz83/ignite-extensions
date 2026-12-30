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

import org.apache.ignite.IgniteDataStreamer;
import org.apache.ignite.internal.management.api.Argument;
import org.apache.ignite.internal.management.api.ArgumentGroup;
import org.apache.ignite.internal.management.api.NestedArguments;
import org.apache.ignite.internal.util.typedef.internal.A;
import org.apache.ignite.util.migration.category.cache.configuration.CacheMigrationConfiguration;
import org.apache.ignite.util.migration.category.cache.data.CacheDataMigrationConfiguration;
import org.apache.ignite.util.migration.category.metastorage.MetastorageMigrationConfiguration;

/** Migration settings and command-line options. */
@ArgumentGroup(value = {"srcClientNodeConfig", "srcThin", "srcThinConfig"}, optional = false, onlyOneOf = true)
@ArgumentGroup(value = {"destClientNodeConfig", "destThin", "destThinConfig", "destination"}, optional = false, onlyOneOf = true)
@ArgumentGroup(value = {"skipDataStructures", "overwriteDataStructures"}, optional = true, onlyOneOf = true)
public class IgniteMigrationConfiguration {
    /** Cache selection and creation settings. */
    @NestedArguments
    private final CacheMigrationConfiguration cache = new CacheMigrationConfiguration();

    /** DataStreamer settings use a separate CLI prefix. */
    @NestedArguments
    final StreamerArguments streamer = new StreamerArguments();

    /** Cache data transfer settings. */
    @NestedArguments
    final CacheDataMigrationConfiguration cacheData = new CacheDataMigrationConfiguration(streamer);

    /** Metastorage migration settings. */
    @NestedArguments
    private final MetastorageMigrationConfiguration metastorage = new MetastorageMigrationConfiguration();

    /** */
    @Argument(description = "Source IgniteConfiguration XML file", example = "file")
    String srcClientNodeConfig;

    /** */
    @Argument(description = "Source thin client addresses", example = "host:port[,host:port,...]")
    String srcThin;

    /** */
    @Argument(description = "Source ClientConfiguration XML file", example = "file")
    String srcThinConfig;

    /** */
    @Argument(description = "Destination IgniteConfiguration XML file", example = "file")
    String destClientNodeConfig;

    /** */
    @Argument(description = "Destination thin client addresses", example = "host:port[,host:port,...]")
    String destThin;

    /** */
    @Argument(description = "Destination ClientConfiguration XML file", example = "file")
    String destThinConfig;

    /** */
    @Argument(description = "Custom IgniteMigrationConsumer class name", example = "class")
    String destination;

    /** */
    @Argument(optional = true, description = "Cache configuration transformer class name", example = "class")
    String cacheConfigTransformer;

    /** */
    @Argument(optional = true, description = "Transformer parameters", example = "key=value[,key=value,...]")
    String cacheConfigTransformerParameters;

    /** */
    @Argument(optional = true, description = "Skip binary metadata registration")
    boolean skipBinaryMetadata;

    /** */
    @Argument(optional = true, description = "Skip type mapping registration")
    boolean skipMappings;

    /** */
    @Argument(description = "Skip data structure migration")
    boolean skipDataStructures;

    /** */
    @Argument(description = "Overwrite existing data structures on the destination")
    boolean overwriteDataStructures;

    /** @return Shared cache selection and name mapping. */
    public CacheMigrationConfiguration getCache() {
        return cache;
    }

    /** @return Metastorage transfer settings. */
    public MetastorageMigrationConfiguration getMetastorage() {
        return metastorage;
    }

    /** Command-line options applied to each new streamer. */
    public static final class StreamerArguments {
        /** */
        @Argument(optional = true, description = "Allow DataStreamer to overwrite existing entries")
        private boolean allowOverwrite;

        /** */
        @Argument(optional = true, description = "DataStreamer buffer size per node")
        private Integer perNodeBufferSize;

        /** */
        @Argument(optional = true, description = "Concurrent DataStreamer operations per node")
        private Integer perNodeParallelOperations;

        /** */
        @Argument(optional = true, description = "DataStreamer buffer size per thread")
        private Integer perThreadBufferSize;

        /** */
        @Argument(optional = true, description = "Positive DataStreamer timeout in milliseconds or -1 for unlimited")
        private Integer timeout;

        /** */
        @Argument(optional = true, description = "DataStreamer flush interval in milliseconds (0 disables automatic flush)")
        private Integer autoFlushFrequency;

        /** Rejects invalid options before any data is written. */
        void validate(boolean enabled, boolean overwriteDataStructures) {
            if (!enabled) {
                A.ensure(!allowOverwrite && perNodeBufferSize == null && perNodeParallelOperations == null &&
                    perThreadBufferSize == null && timeout == null && autoFlushFrequency == null,
                    "DataStreamer settings require '--cache-data-use-data-streamer'.");

                return;
            }

            A.ensure(!overwriteDataStructures || allowOverwrite,
                "Overwriting data structures with DataStreamer requires '--streamer-allow-overwrite'.");
            A.ensure(perNodeBufferSize == null || perNodeBufferSize > 0, "--streamer-per-node-buffer-size must be positive.");
            A.ensure(perNodeParallelOperations == null || perNodeParallelOperations > 0,
                "--streamer-per-node-parallel-operations must be positive.");
            A.ensure(perThreadBufferSize == null || perThreadBufferSize > 0, "--streamer-per-thread-buffer-size must be positive.");
            A.ensure(timeout == null || timeout == -1 || timeout > 0, "--streamer-timeout must be positive or -1.");
            A.ensure(autoFlushFrequency == null || autoFlushFrequency >= 0, "--streamer-auto-flush-frequency must be non-negative.");
        }

        /** @param streamer New destination streamer to configure. */
        public void applyTo(IgniteDataStreamer<?, ?> streamer) {
            if (allowOverwrite)
                streamer.allowOverwrite(true);

            if (perNodeBufferSize != null)
                streamer.perNodeBufferSize(perNodeBufferSize);

            if (perNodeParallelOperations != null)
                streamer.perNodeParallelOperations(perNodeParallelOperations);

            if (perThreadBufferSize != null)
                streamer.perThreadBufferSize(perThreadBufferSize);

            if (timeout != null)
                streamer.timeout(timeout);

            if (autoFlushFrequency != null)
                streamer.autoFlushFrequency(autoFlushFrequency);
        }
    }
}
