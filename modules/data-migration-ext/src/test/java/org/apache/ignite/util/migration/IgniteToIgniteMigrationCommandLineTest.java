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

import java.util.List;
import java.util.Map;
import java.util.function.BiFunction;
import java.util.function.Function;
import org.apache.ignite.IgniteDataStreamer;
import org.apache.ignite.configuration.CacheConfiguration;
import org.apache.ignite.configuration.IgniteConfiguration;
import org.apache.ignite.util.migration.category.cache.data.CacheDataMigrationConfiguration;
import org.apache.ignite.util.migration.endpoint.ThickClientIgniteMigrationEndpoint;
import org.junit.Test;

import static org.apache.ignite.util.migration.IgniteToIgniteMigrationCommandLine.parse;
import static org.junit.Assert.assertThrows;

/** */
public class IgniteToIgniteMigrationCommandLineTest extends AbstractMigrationTest {
    /** Destination provided by the custom CLI endpoint test. */
    private static IgniteMigrationConsumer<?> commandLineDestination;

    /** Checks that invalid options and conflicting connection settings are rejected before connecting. */
    @Test
    public void testInvalidOptions() {
        assertThrows(IllegalArgumentException.class, () -> parse());
        assertThrows(IllegalArgumentException.class, () -> parse("--src-client-node-config", "src.xml"));

        for (String opt : List.of("--cache-data-batch-size", "--cache-data-read-threads",
            "--cache-data-write-threads", "--cache-data-queue-capacity"))
            invalid(opt + " must be positive", opt, "0");

        invalid("non-negative", "--cache-data-read-limit-in-sec", "-1");
        invalid("non-negative", "--cache-data-write-limit-in-sec", "-1");
        invalid("Missing value", "--src-thin-config", "");
        invalid("Unexpected argument: --config", "--config", "settings.xml");
        invalid("Cache group names must not be empty", "--cache-group-names", "accounts,,reference");
        invalid("Metastorage keys and prefixes must not be empty", "--metastorage-prefixes", "app.,");
        invalid("Metastorage keys and prefixes must not be empty", "--metastorage-skip-keys", "a,,b");
        invalid("Unexpected argument: false", "--skip-data-structures", "false");
        invalid("Only one of", "--skip-data-structures", "--overwrite-data-structures");
        invalid("Transformer parameters require", "--cache-config-transformer-parameters", "backups=0");
        invalid("Only one of", "--src-thin", "127.0.0.1:10800");
        invalid("Only one of", "--dest-thin", "127.0.0.1:10801");

        String useStreamer = "--cache-data-use-data-streamer";

        invalid("require '" + useStreamer + "'", "--streamer-allow-overwrite");
        invalid("requires '--streamer-allow-overwrite'", useStreamer, "--overwrite-data-structures");
        invalid("--streamer-timeout", useStreamer, "--streamer-timeout", "-2");
        invalid("--streamer-auto-flush-frequency", useStreamer, "--streamer-auto-flush-frequency", "-1");

        for (String opt : List.of("--streamer-per-node-buffer-size", "--streamer-per-node-parallel-operations",
            "--streamer-per-thread-buffer-size", "--streamer-timeout"))
            invalid(opt, useStreamer, opt, "0");

        for (String destOpt : List.of("--dest-thin", "--dest-thin-config")) {
            IllegalArgumentException err = assertThrows(IllegalArgumentException.class,
                () -> parse("--src-thin", "localhost", destOpt, "destination", useStreamer));

            assertTrue(err.getMessage(), err.getMessage().contains("--dest-client-node-config"));
        }
    }

    /** Checks that help is available even when the other arguments are invalid. */
    @Test
    public void testHelp() {
        assertEquals(0, IgniteToIgniteMigrationCommandLine.run("--help"));
        assertEquals(0, IgniteToIgniteMigrationCommandLine.run("--src-thin", "invalid", "--help", "--unknown"));
    }

    /** Checks that only explicitly supplied options replace the migration defaults. */
    @Test
    public void testValidOptions() {
        IgniteMigrationConfiguration cfg = migrationOptions();

        assertEquals(1, cfg.cacheData.batchSize());
        assertEquals(1, cfg.cacheData.readThreads());
        assertEquals(1, cfg.cacheData.writeThreads());
        assertFalse(cfg.skipDataStructures);
        assertFalse(cfg.skipBinaryMetadata);
        assertFalse(cfg.skipMappings);
        assertFalse(cfg.cache.skipCacheCreation());
        assertEquals(CacheDataMigrationConfiguration.DFLT_QUEUE_CAPACITY, cfg.cacheData.queueCapacity());

        cfg = parse(
            "--src-thin", "127.0.0.1:10800,127.0.0.1:10801", "--dest-thin-config", "dest-thin.xml",
            "--skip-binary-metadata", "--skip-mappings", "--cache-data-skip-expire-time", "--cache-data-skip-cdc-info",
            "--skip-data-structures", "--cache-skip-creation", "--cache-skip-enrichment",
            "--cache-create-if-not-exists", "--cache-data-read-threads", "3"
        );

        assertTrue(cfg.skipBinaryMetadata);
        assertTrue(cfg.skipMappings);
        assertTrue(cfg.cacheData.skipExpireTime());
        assertTrue(cfg.cacheData.skipCdcInfo());
        assertTrue(cfg.skipDataStructures);
        assertTrue(cfg.cache.skipCacheCreation());
        assertTrue(cfg.cache.createCacheIfNotExists());
        assertTrue(cfg.cache.skipCacheConfigEnrichment());
        assertEquals(3, cfg.cacheData.readThreads());
    }

    /** Checks the DataStreamer settings applied to each new streamer. */
    @Test
    public void testDataStreamerSettings() throws Exception {
        startClusters();

        dest.createCache(new CacheConfiguration<>("streamer-settings"));

        IgniteMigrationConfiguration cfg = parse(
            "--src-thin", "src:10800", "--dest-client-node-config", "dest.xml", "--cache-data-use-data-streamer",
            "--streamer-allow-overwrite", "--streamer-per-node-buffer-size", "7", "--streamer-timeout", "5000",
            "--streamer-per-node-parallel-operations", "3", "--streamer-per-thread-buffer-size", "5",
            "--streamer-auto-flush-frequency", "200"
        );

        try (IgniteDataStreamer<Object, Object> streamer = dest.dataStreamer("streamer-settings")) {
            cfg.streamer.applyTo(streamer);

            assertEquals(7, streamer.perNodeBufferSize());
            assertEquals(3, streamer.perNodeParallelOperations());
            assertEquals(5, streamer.perThreadBufferSize());
            assertEquals(5000, streamer.timeout());
            assertEquals(200, streamer.autoFlushFrequency());
            assertTrue(streamer.allowOverwrite());
        }
    }

    /** Checks that CLI selection applies to metastorage and data structures alongside cache transformation. */
    @Test
    public void testMigrateSelectedData() throws Exception {
        startClusters();

        src.createCache(new CacheConfiguration<Integer, String>("selected")).put(1, "value");
        src.atomicLong("counter", 42, true);
        src.context().distributedMetastorage().write("app.key", "exact");
        src.context().distributedMetastorage().write("config.key", "prefix");
        src.context().distributedMetastorage().write("config.skip", "excluded");
        src.context().distributedMetastorage().write("config.private.key", "excluded");

        assertEquals(0, IgniteToIgniteMigrationCommandLine.run(
            "--src-client-node-config", "migration/source.xml",
            "--dest-client-node-config", "migration/destination.xml",
            "--cache-data-skip-cdc-info", "--skip-data-structures",
            "--metastorage-keys", "app.key", "--metastorage-prefixes", "config.",
            "--metastorage-skip-keys", "app.other,CONFIG.SKIP", "--metastorage-skip-prefixes", "secret.,CONFIG.PRIVATE.",
            "--cache-config-transformer", TestTransformer.class.getName(),
            "--cache-config-transformer-parameters", "prefix=copy-"));

        assertEquals("value", dest.cache("copy-selected").get(1));
        assertNull(dest.atomicLong("counter", 0, false));
        assertEquals("exact", dest.context().distributedMetastorage().read("app.key"));
        assertEquals("prefix", dest.context().distributedMetastorage().read("config.key"));
        assertNull(dest.context().distributedMetastorage().read("config.skip"));
        assertNull(dest.context().distributedMetastorage().read("config.private.key"));
    }

    /** Thick-client migration can use DataStreamer and a destination-aware cache transformer from the CLI. */
    @Test
    public void testMigrateWithDataStreamerAndRenamer() throws Exception {
        startClusters();

        src.createCache(new CacheConfiguration<Integer, String>("cli")).put(1, "value");

        assertEquals(0, IgniteToIgniteMigrationCommandLine.run(
            "--src-client-node-config", getClass().getResource("/migration/source.xml").toExternalForm(),
            "--dest-client-node-config", getClass().getResource("/migration/destination.xml").toExternalForm(),
            "--cache-data-skip-cdc-info", "--cache-data-skip-expire-time", "--cache-data-batch-size", "3",
            "--cache-data-use-data-streamer", "--streamer-allow-overwrite",
            "--cache-config-transformer", BiTestTransformer.class.getName(),
            "--cache-config-transformer-parameters", "prefix=copy-"));

        assertEquals("value", dest.cache("copy-cli").get(1));
    }

    /** A destination-aware transformer is supported with a thin destination. */
    @Test
    public void testBiCacheConfigurationTransformer() throws Exception {
        startClusters();

        src.createCache(new CacheConfiguration<Integer, String>("thin-bi-function")).put(1, "value");

        assertEquals(0, IgniteToIgniteMigrationCommandLine.run(
            "--src-thin", thinAddress(SRC + "-0"), "--dest-thin", thinAddress(DEST + "-0"),
            "--cache-data-batch-size", "3", "--cache-config-transformer", BiTestTransformer.class.getName(),
            "--cache-config-transformer-parameters", "prefix=thin-"));

        assertEquals("value", dest.cache("thin-thin-bi-function").get(1));
    }

    /** Checks that a custom destination can reuse a preallocated cache. */
    @Test
    public void testCustomDestination() throws Exception {
        startClusters();

        src.createCache(new CacheConfiguration<Integer, String>("custom-destination")
            .setGroupName("grp1")).put(1, "value");

        dest.createCache(new CacheConfiguration<Integer, String>("custom-destination")
            .setGroupName("grp1"));

        commandLineDestination = ThickClientIgniteMigrationEndpoint.create(getConfiguration(DEST + "-writer").setClientMode(true));

        try {
            assertEquals(0, IgniteToIgniteMigrationCommandLine.run(
                "--src-client-node-config", getClass().getResource("/migration/source.xml").toExternalForm(),
                "--destination", CustomConsumer.class.getName(),
                "--cache-group-names", "grp1", "--cache-skip-creation", "--cache-data-skip-cdc-info",
                "--skip-binary-metadata", "--skip-mappings", "--skip-data-structures"));
        }
        finally {
            commandLineDestination = null;
        }

        assertEquals("value", dest.cache("custom-destination").get(1));
    }

    /** */
    private static void invalid(String msg, String... args) {
        IllegalArgumentException err = assertThrows(IllegalArgumentException.class, () -> migrationOptions(args));

        assertTrue(err.getMessage(), err.getMessage().contains(msg));
    }

    /** Configurable destination-aware transformer used by the CLI test. */
    public static class BiTestTransformer
        implements BiFunction<IgniteConfiguration, CacheConfiguration<?, ?>, CacheConfiguration<?, ?>> {
        /** */
        private String prefix;

        /** */
        public void configure(Map<String, String> parameters) {
            prefix = parameters.get("prefix");
        }

        /** {@inheritDoc} */
        @Override public CacheConfiguration<?, ?> apply(IgniteConfiguration destCfg, CacheConfiguration<?, ?> cfg) {
            return cfg.setName(prefix + cfg.getName());
        }
    }

    /** Configurable Function transformer used by the CLI test. */
    public static class TestTransformer implements Function<CacheConfiguration<?, ?>, CacheConfiguration<?, ?>> {
        /** */
        private String prefix;

        /** */
        public void configure(Map<String, String> parameters) {
            prefix = parameters.get("prefix");
        }

        /** {@inheritDoc} */
        @Override public CacheConfiguration<?, ?> apply(CacheConfiguration<?, ?> cfg) {
            return cfg.setName(prefix + cfg.getName());
        }
    }

    /** Custom destination that delegates to the fixture's thick-client endpoint. */
    public static class CustomConsumer implements IgniteMigrationConsumer<Object> {
        /** Wrapped destination endpoint. */
        private final IgniteMigrationConsumer<?> delegate = commandLineDestination;

        /** {@inheritDoc} */
        @Override public Object origin() {
            return delegate.origin();
        }

        /** {@inheritDoc} */
        @Override public void connect() {
            delegate.connect();
        }

        /** {@inheritDoc} */
        @Override public void close() {
            delegate.close();
        }

        /** {@inheritDoc} */
        @Override public <E> void accept(IgniteMigrationCategory category, E entity) {
            delegate.accept(category, entity);
        }
    }
}
