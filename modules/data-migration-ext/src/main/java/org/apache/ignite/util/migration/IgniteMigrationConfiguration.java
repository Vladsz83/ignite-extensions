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
    private final StreamerArguments streamer = new StreamerArguments();

    /** Cache data transfer settings. */
    @NestedArguments
    private final CacheDataMigrationConfiguration cacheData = new CacheDataMigrationConfiguration(streamer);

    /** Metastorage migration settings. */
    @NestedArguments
    private final MetastorageMigrationConfiguration metastorage = new MetastorageMigrationConfiguration();

    /** */
    @Argument(description = "Source IgniteConfiguration XML file", example = "file")
    private String srcClientNodeConfig;

    /** */
    @Argument(description = "Source thin client addresses", example = "host:port[,host:port,...]")
    private String srcThin;

    /** */
    @Argument(description = "Source ClientConfiguration XML file", example = "file")
    private String srcThinConfig;

    /** */
    @Argument(description = "Destination IgniteConfiguration XML file", example = "file")
    private String destClientNodeConfig;

    /** */
    @Argument(description = "Destination thin client addresses", example = "host:port[,host:port,...]")
    private String destThin;

    /** */
    @Argument(description = "Destination ClientConfiguration XML file", example = "file")
    private String destThinConfig;

    /** */
    @Argument(description = "Custom IgniteMigrationConsumer class name", example = "class")
    private String destination;

    /** */
    @Argument(optional = true, description = "Cache configuration transformer class name", example = "class")
    private String cacheConfigTransformer;

    /** */
    @Argument(optional = true, description = "Transformer parameters", example = "key=value[,key=value,...]")
    private String cacheConfigTransformerParameters;

    /** */
    @Argument(optional = true, description = "Skip binary metadata registration")
    private boolean skipBinaryMetadata;

    /** */
    @Argument(optional = true, description = "Skip type mapping registration")
    private boolean skipMappings;

    /** */
    @Argument(description = "Skip data structure migration")
    private boolean skipDataStructures;

    /** */
    @Argument(description = "Overwrite existing data structures on the destination")
    private boolean overwriteDataStructures;

    /** @return Cache selection and creation settings. */
    public CacheMigrationConfiguration getCache() {
        return cache;
    }

    /** @return DataStreamer settings. */
    public StreamerArguments getStreamer() {
        return streamer;
    }

    /** @return Cache data transfer settings. */
    public CacheDataMigrationConfiguration getCacheData() {
        return cacheData;
    }

    /** @return Metastorage selection and exclusion settings. */
    public MetastorageMigrationConfiguration getMetastorage() {
        return metastorage;
    }

    /** @return Path to the source client node XML configuration. */
    public String getSrcClientNodeConfig() {
        return srcClientNodeConfig;
    }

    /** @return Comma-separated source thin client addresses. */
    public String getSrcThin() {
        return srcThin;
    }

    /** @return Path to the source thin client XML configuration. */
    public String getSrcThinConfig() {
        return srcThinConfig;
    }

    /** @return Path to the destination client node XML configuration. */
    public String getDestClientNodeConfig() {
        return destClientNodeConfig;
    }

    /** @return Comma-separated destination thin client addresses. */
    public String getDestThin() {
        return destThin;
    }

    /** @return Path to the destination thin client XML configuration. */
    public String getDestThinConfig() {
        return destThinConfig;
    }

    /** @return Class name of the custom migration consumer. */
    public String getDestination() {
        return destination;
    }

    /** @return Cache configuration transformer class name. */
    public String getCacheConfigTransformer() {
        return cacheConfigTransformer;
    }

    /** @return Comma-separated transformer parameters. */
    public String getCacheConfigTransformerParameters() {
        return cacheConfigTransformerParameters;
    }

    /** @return Whether to skip binary metadata registration. */
    public boolean isSkipBinaryMetadata() {
        return skipBinaryMetadata;
    }

    /** @return Whether to skip type mapping registration. */
    public boolean isSkipMappings() {
        return skipMappings;
    }

    /** @return Whether to skip data structure migration. */
    public boolean isSkipDataStructures() {
        return skipDataStructures;
    }

    /** @return Whether to overwrite existing data structures on the destination. */
    public boolean isOverwriteDataStructures() {
        return overwriteDataStructures;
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

        /** @return Whether the streamer may overwrite existing entries. */
        public boolean isAllowOverwrite() {
            return allowOverwrite;
        }

        /** @return Buffer size per node, or {@code null} for the streamer default. */
        public Integer getPerNodeBufferSize() {
            return perNodeBufferSize;
        }

        /** @return Concurrent operations per node, or {@code null} for the streamer default. */
        public Integer getPerNodeParallelOperations() {
            return perNodeParallelOperations;
        }

        /** @return Buffer size per thread, or {@code null} for the streamer default. */
        public Integer getPerThreadBufferSize() {
            return perThreadBufferSize;
        }

        /** @return Timeout in milliseconds, {@code -1} for no limit, or {@code null} for the streamer default. */
        public Integer getTimeout() {
            return timeout;
        }

        /** @return Flush interval in milliseconds, {@code 0} to disable automatic flushing, or {@code null} for the streamer default. */
        public Integer getAutoFlushFrequency() {
            return autoFlushFrequency;
        }

        /** Checks streamer settings and their compatibility with data structure overwrites. */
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
