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

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.util.List;
import java.util.Map;
import java.util.function.BiFunction;
import java.util.function.Function;
import org.apache.ignite.IgniteDataStreamer;
import org.apache.ignite.configuration.CacheConfiguration;
import org.apache.ignite.configuration.IgniteConfiguration;
import org.apache.ignite.util.migration.endpoint.ThickClientIgniteMigrationEndpoint;
import org.junit.Test;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.apache.ignite.testframework.GridTestUtils.readResource;
import static org.apache.ignite.util.migration.IgniteToIgniteMigrationCommandLine.parse;
import static org.apache.ignite.util.migration.category.cache.data.CacheDataMigrationConfiguration.DFLT_BATCH_SIZE;
import static org.apache.ignite.util.migration.category.cache.data.CacheDataMigrationConfiguration.DFLT_QUEUE_CAPACITY;
import static org.apache.ignite.util.migration.category.cache.data.CacheDataMigrationConfiguration.DFLT_READ_THREADS;
import static org.apache.ignite.util.migration.category.cache.data.CacheDataMigrationConfiguration.DFLT_WRITE_THREADS;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertThrows;

/** */
public class IgniteToIgniteMigrationCommandLineTest extends AbstractMigrationTest {
    /** Destination provided by the custom CLI endpoint test. */
    private static IgniteMigrationConsumer<?> commandLineDestination;

    /** Tests that invalid options and conflicting connection settings are rejected before connecting. */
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

    /** Tests that the full help text is printed even when other arguments are invalid. */
    @Test
    public void testHelp() throws IOException {
        byte[] template = readResource(getClass().getClassLoader(), "migration/ignite-to-ignite-help.output");
        String[] exp = new String(template, UTF_8).lines().toArray(String[]::new);

        assertArrayEquals(exp, helpOutput("--help"));
        assertArrayEquals(exp, helpOutput("--src-thin", "invalid", "--help", "--unknown"));
    }

    /** @return Help lines printed by a successful command. */
    private static String[] helpOutput(String... args) {
        PrintStream sysOut = System.out;
        ByteArrayOutputStream testOut = new ByteArrayOutputStream();

        try (PrintStream out = new PrintStream(testOut, true, UTF_8)) {
            System.setOut(out);

            assertEquals(0, IgniteToIgniteMigrationCommandLine.run(args));
        }
        finally {
            System.setOut(sysOut);
        }

        return testOut.toString(UTF_8).lines().toArray(String[]::new);
    }

    /** Tests that only explicitly supplied options replace the migration defaults. */
    @Test
    public void testValidOptions() {
        IgniteMigrationConfiguration cfg = migrationOptions();

        assertEquals(DFLT_BATCH_SIZE, cfg.getCacheData().getBatchSize());
        assertEquals(DFLT_READ_THREADS, cfg.getCacheData().getReadThreads());
        assertEquals(DFLT_WRITE_THREADS, cfg.getCacheData().getWriteThreads());
        assertEquals(DFLT_QUEUE_CAPACITY, cfg.getCacheData().getQueueCapacity());
        assertFalse(cfg.isSkipDataStructures());
        assertFalse(cfg.isSkipBinaryMetadata());
        assertFalse(cfg.isSkipMappings());
        assertFalse(cfg.getCache().isSkipCreation());

        int readThreads = DFLT_READ_THREADS + 1;

        cfg = parse(
            "--src-thin", "127.0.0.1:10800,127.0.0.1:10801", "--dest-thin-config", "dest-thin.xml",
            "--skip-binary-metadata", "--skip-mappings", "--cache-data-skip-expire-time", "--cache-data-skip-cdc-info",
            "--skip-data-structures", "--cache-skip-creation", "--cache-skip-enrichment",
            "--cache-create-if-not-exists", "--cache-data-read-threads", Integer.toString(readThreads)
        );

        assertTrue(cfg.isSkipBinaryMetadata());
        assertTrue(cfg.isSkipMappings());
        assertTrue(cfg.getCacheData().isSkipExpireTime());
        assertTrue(cfg.getCacheData().isSkipCdcInfo());
        assertTrue(cfg.isSkipDataStructures());
        assertTrue(cfg.getCache().isSkipCreation());
        assertTrue(cfg.getCache().isCreateIfNotExists());
        assertTrue(cfg.getCache().isSkipEnrichment());
        assertEquals(readThreads, cfg.getCacheData().getReadThreads());
    }

    /** Tests that a new streamer receives the configured buffer sizes, timeout and overwrite policy. */
    @Test
    public void testDataStreamerSettings() throws Exception {
        startClusters(1, 1);

        dest.createCache(smallCache("streamer-settings"));

        int nodeBufSize = 7;
        int parallelOps = 3;
        int threadBufSize = 5;
        int timeout = 5_000;
        int flushFreq = 200;

        IgniteMigrationConfiguration cfg = parse(
            "--src-thin", "src:10800", "--dest-client-node-config", "dest.xml", "--cache-data-use-data-streamer",
            "--streamer-allow-overwrite", "--streamer-per-node-buffer-size", Integer.toString(nodeBufSize),
            "--streamer-per-node-parallel-operations", Integer.toString(parallelOps),
            "--streamer-per-thread-buffer-size", Integer.toString(threadBufSize),
            "--streamer-timeout", Integer.toString(timeout), "--streamer-auto-flush-frequency", Integer.toString(flushFreq)
        );

        try (IgniteDataStreamer<Object, Object> streamer = dest.dataStreamer("streamer-settings")) {
            cfg.getStreamer().applyTo(streamer);

            assertEquals(nodeBufSize, streamer.perNodeBufferSize());
            assertEquals(parallelOps, streamer.perNodeParallelOperations());
            assertEquals(threadBufSize, streamer.perThreadBufferSize());
            assertEquals(timeout, streamer.timeout());
            assertEquals(flushFreq, streamer.autoFlushFrequency());
            assertTrue(streamer.allowOverwrite());
        }
    }

    /** Tests that cache renaming, metastorage filters and skipping data structures work together. */
    @Test
    public void testMigrateSelectedData() throws Exception {
        startClusters(1, 1);

        src.createCache(smallCache("selected")).put(1, "value");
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

    /** Tests that DataStreamer writes to the cache renamed by a destination-aware transformer. */
    @Test
    public void testMigrateWithDataStreamerAndRenamer() throws Exception {
        startClusters(1, 1);

        src.createCache(smallCache("cli")).put(1, "value");

        assertEquals(0, IgniteToIgniteMigrationCommandLine.run(
            "--src-client-node-config", getClass().getResource("/migration/source.xml").toExternalForm(),
            "--dest-client-node-config", getClass().getResource("/migration/destination.xml").toExternalForm(),
            "--cache-data-skip-cdc-info", "--cache-data-skip-expire-time", "--cache-data-batch-size", "3",
            "--cache-data-use-data-streamer", "--streamer-allow-overwrite",
            "--cache-config-transformer", BiTestTransformer.class.getName(),
            "--cache-config-transformer-parameters", "prefix=copy-"));

        assertEquals("value", dest.cache("copy-cli").get(1));
    }

    /** Tests that a destination-aware transformer works with a thin destination. */
    @Test
    public void testBiCacheConfigurationTransformer() throws Exception {
        startClusters(1, 1);

        src.createCache(smallCache("thin-bi-function")).put(1, "value");

        assertEquals(0, IgniteToIgniteMigrationCommandLine.run(
            "--src-thin", thinAddress(SRC + "-0"), "--dest-thin", thinAddress(DEST + "-0"),
            "--cache-data-batch-size", "3", "--cache-config-transformer", BiTestTransformer.class.getName(),
            "--cache-config-transformer-parameters", "prefix=thin-"));

        assertEquals("value", dest.cache("thin-thin-bi-function").get(1));
    }

    /** Tests that a custom destination can reuse an existing cache. */
    @Test
    public void testCustomDestination() throws Exception {
        startClusters(1, 1);

        CacheConfiguration<Object, Object> cfg = smallCache("custom-destination").setGroupName("grp1");

        src.createCache(cfg).put(1, "value");
        dest.createCache(new CacheConfiguration<>(cfg));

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
