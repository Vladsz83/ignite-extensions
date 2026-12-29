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

import java.util.function.BiConsumer;
import java.util.function.Predicate;
import org.apache.ignite.IgniteDataStreamer;
import org.apache.ignite.internal.management.api.Argument;
import org.apache.ignite.internal.management.api.ArgumentGroup;
import org.apache.ignite.internal.management.api.NestedArguments;
import org.apache.ignite.util.migration.category.cache.configuration.CacheMigrationConfiguration;
import org.apache.ignite.util.migration.category.cache.data.CacheDataMigrationConfiguration;
import org.apache.ignite.util.migration.category.metastorage.MetastorageMigrationConfiguration;

import static org.springframework.util.Assert.isTrue;

/** Migration settings and command-line options. */
@ArgumentGroup(value = {"srcClientNodeConfig", "srcThin", "srcThinConfig"}, optional = false, onlyOneOf = true)
@ArgumentGroup(value = {"destClientNodeConfig", "destThin", "destThinConfig", "destination"}, optional = false, onlyOneOf = true)
public class IgniteMigrationConfiguration {
    /** Cache configuration settings also exposed in XML. */
    @NestedArguments
    final CacheMigrationConfiguration cacheCfg = new CacheMigrationConfiguration();

    /** Cache data settings also exposed in XML. */
    @NestedArguments
    final CacheDataMigrationConfiguration cacheData = new CacheDataMigrationConfiguration();

    /** Streamer overrides applied after the migration settings have been parsed. */
    @NestedArguments
    final StreamerArguments streamer = new StreamerArguments();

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
    @Argument(optional = true, description = "IgniteMigrationConfiguration XML file", example = "file")
    String config;

    /** */
    @Argument(optional = true, description = "Cache groups or ungrouped cache names", example = "group1[,group2,...]")
    String cacheGroupNames;

    /** */
    @Argument(optional = true, description = "Cache configuration transformer class name", example = "class")
    String cacheConfigTransformer;

    /** */
    @Argument(optional = true, description = "Transformer parameters", example = "key=value[,key=value,...]")
    String cacheConfigTransformerParameters;

    /** Metastorage migration settings. */
    private final MetastorageMigrationConfiguration metastorage = new MetastorageMigrationConfiguration();

    /** */
    @Argument(optional = true, description = "Skip binary metadata registration")
    private boolean noBinaryMetadataCreate;

    /** */
    @Argument(optional = true, description = "Skip type mapping registration")
    private boolean noMappingsCreate;

    /** */
    @Argument(optional = true, description = "Enable data structure migration if disabled in XML")
    private boolean moveDataStructures = true;

    /** */
    @Argument(optional = true, description = "Overwrite existing data structures on the destination")
    private boolean overwriteDataStructures;

    /** @return Whether existing data structures may be overwritten. */
    public boolean overwriteDataStructures() {
        return overwriteDataStructures;
    }

    /** @param val Whether existing data structures may be overwritten. */
    public void setOverwriteDataStructures(boolean val) {
        overwriteDataStructures = val;
    }

    /** Validates shared and all category settings before either connection is opened. */
    public void validate() {
        cacheCfg.validate();

        // The source type is not known until the connection is opened.
        cacheData.validate(false);
    }

    /** @return Whether explicit binary schema registration is disabled. */
    public boolean noBinaryMetadataCreate() {
        return noBinaryMetadataCreate;
    }

    /** @param val Whether to skip explicit binary metadata registration. */
    public void setNoBinaryMetadataCreate(boolean val) {
        noBinaryMetadataCreate = val;
    }

    /** @return Whether explicit mapping registration is disabled. */
    public boolean noMappingsCreate() {
        return noMappingsCreate;
    }

    /** @return Whether data structures are included. */
    public boolean moveDataStructures() {
        return moveDataStructures;
    }

    /** @param val Whether to include data structures. */
    public void setMoveDataStructures(boolean val) {
        moveDataStructures = val;
    }

    /** @return Shared cache selection and name mapping. */
    public CacheMigrationConfiguration getCache() {
        return cacheCfg;
    }

    /** @return Data transfer knobs. */
    public CacheDataMigrationConfiguration getCacheData() {
        return cacheData;
    }

    /** @return Metastorage transfer settings. */
    public MetastorageMigrationConfiguration getMetastorage() {
        return metastorage;
    }

    /** @param val Whether to skip explicit type mapping registration. */
    public void setNoMappingsCreate(boolean val) {
        noMappingsCreate = val;
    }

    /** Options applied to each streamer after its XML configuration. */
    static final class StreamerArguments {
        /** */
        @Argument(optional = true, description = "Allow DataStreamer to overwrite existing entries")
        private Boolean allowOverwrite;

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

        /** Validates supplied values before connecting and registers their setters for newly created streamers. */
        void applyTo(CacheDataMigrationConfiguration data) {
            set(data, allowOverwrite, "allow-overwrite", v -> true, IgniteDataStreamer::allowOverwrite);
            set(data, perNodeBufferSize, "per-node-buffer-size", v -> v > 0, IgniteDataStreamer::perNodeBufferSize);
            set(data, perNodeParallelOperations, "per-node-parallel-operations", v -> v > 0, IgniteDataStreamer::perNodeParallelOperations);
            set(data, perThreadBufferSize, "per-thread-buffer-size", v -> v > 0, IgniteDataStreamer::perThreadBufferSize);
            set(data, timeout, "timeout", v -> v == -1 || v > 0, IgniteDataStreamer::timeout);
            set(data, autoFlushFrequency, "auto-flush-frequency", v -> v >= 0, IgniteDataStreamer::autoFlushFrequency);
        }

        /** Leaves omitted options to the XML callback or streamer defaults. */
        private static <T> void set(
            CacheDataMigrationConfiguration data,
            T val,
            String name,
            Predicate<T> valid,
            BiConsumer<IgniteDataStreamer<?, ?>, T> setter
        ) {
            if (val == null)
                return;

            isTrue(data.useDataStreamer(), "DataStreamer settings require '--cache-data-use-data-streamer' or XML configuration.");
            isTrue(valid.test(val), "Invalid DataStreamer setting: '--streamer-" + name + "'.");

            data.setDataStreamerConfiguration(data.dataStreamerConfiguration().andThen(s -> setter.accept(s, val)));
        }
    }
}
