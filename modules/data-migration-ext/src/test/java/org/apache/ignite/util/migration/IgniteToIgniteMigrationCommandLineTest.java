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
import org.apache.ignite.internal.commandline.argument.parser.CLIArgumentParser;
import org.apache.ignite.internal.util.typedef.F;
import org.apache.ignite.util.migration.category.cache.data.CacheDataMigrationConfiguration;
import org.apache.ignite.util.migration.endpoint.ThickClientIgniteMigrationEndpoint;
import org.junit.Test;
import org.springframework.context.support.GenericApplicationContext;

import static org.apache.ignite.util.migration.IgniteToIgniteMigrationCommandLine.applyArguments;
import static org.apache.ignite.util.migration.IgniteToIgniteMigrationCommandLine.context;
import static org.apache.ignite.util.migration.IgniteToIgniteMigrationCommandLine.parse;
import static org.junit.Assert.assertThrows;

/** */
public class IgniteToIgniteMigrationCommandLineTest extends AbstractMigrationTest {
    /** Default connection arguments for CLI tests. */
    private static final String[] DEFAULT_CONNECTION_ARGS = {
        "--src-client-node-config", "src.xml", "--dest-client-node-config", "dest.xml"
    };

    /** Destination provided by the custom CLI endpoint test. */
    private static IgniteMigrationConsumer<?> commandLineDestination;

    /** Checks that invalid options and conflicting connection settings are rejected before connecting. */
    @Test
    public void testInvalidOptions() {
        IgniteMigrationConfiguration cfg = new IgniteMigrationConfiguration();

        assertThrows(IllegalArgumentException.class, () -> applyArguments(parse(), cfg));
        assertThrows(IllegalArgumentException.class, () -> applyArguments(parse("--src-client-node-config", "src.xml"), cfg));

        for (String opt : List.of("--cache-data-batch-size", "--cache-data-read-threads",
            "--cache-data-write-threads", "--cache-data-queue-capacity"))
            invalid(opt + " must be positive", opt, "0");

        invalid("non-negative", "--cache-data-read-limit-in-sec", "-1");
        invalid("non-negative", "--cache-data-write-limit-in-sec", "-1");
        invalid("Missing value", "--src-thin-config", "");
        invalid("Cache group names must not be empty", "--cache-group-names", "accounts,,reference");
        invalid("Unexpected argument: false", "--move-data-structures", "false");
        invalid("Transformer parameters require", "--cache-config-transformer-parameters", "backups=0");
        invalid("Only one of", "--src-thin", "127.0.0.1:10800");
        invalid("Only one of", "--dest-thin", "127.0.0.1:10801");

        String useStreamer = "--cache-data-use-data-streamer";

        invalid("require '" + useStreamer + "'", "--streamer-allow-overwrite");
        invalid("Invalid DataStreamer setting", useStreamer, "--streamer-timeout", "-2");
        invalid("Invalid DataStreamer setting", useStreamer, "--streamer-auto-flush-frequency", "-1");

        for (String opt : List.of("--streamer-per-node-buffer-size", "--streamer-per-node-parallel-operations",
            "--streamer-per-thread-buffer-size", "--streamer-timeout"))
            invalid("Invalid DataStreamer setting: '" + opt + "'", useStreamer, opt, "0");

        for (String destOpt : List.of("--dest-thin", "--dest-thin-config")) {
            CLIArgumentParser opts = parse("--src-thin", "localhost", destOpt, "destination", useStreamer);

            assertEquals("DataStreamer requires '--dest-client-node-config'.",
                assertThrows(IllegalArgumentException.class, () -> applyArguments(opts, new IgniteMigrationConfiguration())).getMessage());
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
        IgniteMigrationConfiguration cfg = new IgniteMigrationConfiguration();

        applyArguments(parse(DEFAULT_CONNECTION_ARGS), cfg);

        assertEquals(1, cfg.getCacheData().batchSize());
        assertEquals(1, cfg.getCacheData().readThreads());
        assertEquals(1, cfg.getCacheData().writeThreads());
        assertTrue(cfg.moveDataStructures());
        assertFalse(cfg.getCache().noCacheCreate());
        assertEquals(CacheDataMigrationConfiguration.DFLT_QUEUE_CAPACITY, cfg.getCacheData().queueCapacity());

        cfg = new IgniteMigrationConfiguration();

        applyArguments(parse(
            "--src-thin", "127.0.0.1:10800,127.0.0.1:10801", "--dest-thin-config", "dest-thin.xml",
            "--no-binary-metadata-create", "--no-mappings-create", "--cache-data-skip-expire-time", "--cache-data-skip-cdc-info",
            "--overwrite-data-structures", "--cache-cfg-no-cache-create", "--cache-cfg-skip-enrichment",
            "--cache-cfg-create-cache-if-not-exists", "--cache-data-read-threads", "3"
        ), cfg);

        assertTrue(cfg.noBinaryMetadataCreate());
        assertTrue(cfg.noMappingsCreate());
        assertTrue(cfg.getCacheData().skipExpireTime());
        assertTrue(cfg.getCacheData().skipCdcInfo());
        assertTrue(cfg.overwriteDataStructures());
        assertTrue(cfg.getCache().noCacheCreate());
        assertTrue(cfg.getCache().createCacheIfNotExists());
        assertTrue(cfg.getCache().skipCacheConfigEnrichment());
        assertEquals(3, cfg.getCacheData().readThreads());
    }

    /** Checks that CLI options override only the specified XML settings and preserve nested configuration objects. */
    @Test
    public void testXmlConfigurationWithCliOverride() throws Exception {
        try (GenericApplicationContext ctx = context("migration/migration-cfg.xml")) {
            IgniteMigrationConfiguration cfg = ctx.getBean(IgniteMigrationConfiguration.class);

            applyArguments(parse(DEFAULT_CONNECTION_ARGS), cfg);

            assertFalse(cfg.moveDataStructures());

            TestTransformer transformer = new TestTransformer();

            cfg.getCache().setCacheConfigurationTransformer(transformer);

            applyArguments(parse(F.concat(DEFAULT_CONNECTION_ARGS, "--cache-data-batch-size", "512",
                "--cache-data-read-threads", "2", "--move-data-structures")), cfg);

            assertTrue(cfg.moveDataStructures());
            assertTrue(cfg.noBinaryMetadataCreate());
            assertTrue(cfg.getCache().skipCacheConfigEnrichment());
            assertTrue(cfg.getCacheData().skipCdcInfo());
            assertEquals(512, cfg.getCacheData().batchSize());
            assertEquals(2, cfg.getCacheData().readThreads());
            assertEquals(8, cfg.getCacheData().writeThreads());
            assertEquals(128, cfg.getCacheData().queueCapacity());

            assertEquals(1, cfg.getMetastorage().filters().size());
            assertEquals(List.of("migration.key"), cfg.getMetastorage().includedKeys());
            assertEquals(List.of("migration.prefix."), cfg.getMetastorage().includedPrefixes());

            assertSame(transformer, cfg.getCache().cacheConfigurationTransformer());
        }
    }

    /** Checks that CLI overrides preserve the configured DataStreamer receiver and binary mode. */
    @Test
    public void testDataStreamerXmlAndCliSettings() throws Exception {
        startClusters();

        dest.createCache(new CacheConfiguration<>("streamer-settings"));

        CLIArgumentParser opts = parse(
            "--src-thin", "src:10800", "--dest-client-node-config", "dest.xml", "--cache-data-use-data-streamer",
            "--streamer-allow-overwrite", "--streamer-per-node-buffer-size", "7", "--streamer-timeout", "5000",
            "--streamer-per-node-parallel-operations", "3", "--streamer-per-thread-buffer-size", "5",
            "--streamer-auto-flush-frequency", "200"
        );

        IgniteMigrationConfiguration cfg = new IgniteMigrationConfiguration();

        cfg.getCacheData().setDataStreamerConfiguration(s -> {
            s.receiver((cache, entries) -> entries.forEach(e -> cache.put(e.getKey(), "receiver-" + e.getValue())));
            s.keepBinary(true);
            s.perNodeBufferSize(33);
        });

        applyArguments(opts, cfg);

        try (IgniteDataStreamer<Object, Object> streamer = dest.dataStreamer("streamer-settings")) {
            cfg.getCacheData().dataStreamerConfiguration().accept(streamer);

            assertEquals(7, streamer.perNodeBufferSize());
            assertEquals(3, streamer.perNodeParallelOperations());
            assertEquals(5, streamer.perThreadBufferSize());
            assertEquals(5000, streamer.timeout());
            assertEquals(200, streamer.autoFlushFrequency());
            assertTrue(streamer.keepBinary());

            streamer.addData(1, "value");
        }

        assertEquals("receiver-value", dest.cache("streamer-settings").get(1));
    }

    /** CLI transformer and timeout apply when XML enables streaming. */
    @Test
    public void testMigrateWithXmlDataStreamerAndCliSettings() throws Exception {
        startClusters();

        src.createCache(new CacheConfiguration<Integer, String>("xml-streamer")).put(1, "value");

        assertEquals(0, IgniteToIgniteMigrationCommandLine.run(
            "--src-client-node-config", "migration/source.xml",
            "--dest-client-node-config", "migration/destination.xml",
            "--config", "migration/migration.xml", "--streamer-timeout", "5000",
            "--cache-config-transformer", TestTransformer.class.getName(),
            "--cache-config-transformer-parameters", "prefix=copy-"));

        assertEquals("value", dest.cache("copy-xml-streamer").get(1));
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

    /** A custom destination can be combined with Spring XML migration settings. */
    @Test
    public void testCustomDestinationWithXmlConfiguration() throws Exception {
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
                "--config", getClass().getResource("/migration/migration-cfg.xml").toExternalForm()));
        }
        finally {
            commandLineDestination = null;
        }

        assertEquals("value", dest.cache("custom-destination").get(1));
    }

    /** */
    private static void invalid(String msg, String... args) {
        IllegalArgumentException err = assertThrows(IllegalArgumentException.class,
            () -> applyArguments(parse(F.concat(DEFAULT_CONNECTION_ARGS, args)), new IgniteMigrationConfiguration()));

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
