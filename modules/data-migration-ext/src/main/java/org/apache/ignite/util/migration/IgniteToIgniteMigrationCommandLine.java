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

import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.function.BiFunction;
import java.util.function.Function;
import org.apache.ignite.IgniteLogger;
import org.apache.ignite.configuration.CacheConfiguration;
import org.apache.ignite.configuration.ClientConfiguration;
import org.apache.ignite.configuration.IgniteConfiguration;
import org.apache.ignite.internal.commandline.CommandHandler;
import org.apache.ignite.internal.commandline.argument.parser.CLIArgumentParser;
import org.apache.ignite.internal.util.typedef.X;
import org.apache.ignite.internal.util.typedef.internal.U;
import org.apache.ignite.util.migration.category.cache.data.CacheDataMigrationConfiguration;
import org.apache.ignite.util.migration.endpoint.ThickClientIgniteMigrationEndpoint;
import org.apache.ignite.util.migration.endpoint.ThinClientIgniteMigrationEndpoint;
import org.jetbrains.annotations.Nullable;
import org.springframework.context.support.GenericApplicationContext;
import org.springframework.context.support.GenericXmlApplicationContext;
import org.springframework.core.io.UrlResource;

import static org.apache.ignite.internal.commandline.ArgumentParser.createArgumentParser;
import static org.apache.ignite.internal.management.api.CommandUtils.fillArgument;
import static org.apache.ignite.internal.management.api.CommandUtils.toFormattedFieldName;
import static org.apache.ignite.startup.cmdline.CommandLineStartup.isHelp;
import static org.springframework.util.Assert.isTrue;

/** Command-line application entry point. */
public class IgniteToIgniteMigrationCommandLine {
    /** @param args Application arguments. */
    public static void main(String[] args) {
        // ignite.sh passes the migration arguments as a single string, one argument per line.
        if (args.length == 1 && args[0].startsWith("\n"))
            args = args[0].substring(1).split("\n", -1);

        System.exit(run(args));
    }

    /**
     * @param args Application arguments.
     * @return Result code.
     */
    static int run(String... args) {
        if (Arrays.asList(args).contains("--help") || args.length == 1 && isHelp(args[0])) {
            X.println("Specify one source and one destination. Command-line options override XML settings.",
                "--help displays this message.");

            CommandHandler.printArguments("ignite-to-ignite.sh", IgniteMigrationArguments.class, X::println);

            return 0;
        }

        try {
            migrate(parse(args));

            return 0;
        }
        catch (Exception e) {
            X.error("Ignite to Ignite migration failed: " + e);

            return 1;
        }
    }

    /** Opens both endpoint configurations and runs the migration while their Spring contexts are available. */
    private static void migrate(CLIArgumentParser parser) throws Exception {
        try (GenericApplicationContext cfgCtx = context(parser.get("--config"))) {
            IgniteMigrationConfiguration cfg = cfgCtx == null ? new IgniteMigrationConfiguration() :
                bean(cfgCtx, IgniteMigrationConfiguration.class, "migration configuration");

            IgniteMigrationArguments opts = configuration(parser, cfg);

            String srcPath = opts.srcClientNodeConfig != null ? opts.srcClientNodeConfig : opts.srcThinConfig;
            String destPath = opts.destClientNodeConfig != null ? opts.destClientNodeConfig : opts.destThinConfig;

            try (GenericApplicationContext srcCtx = context(srcPath); GenericApplicationContext destCtx = context(destPath)) {
                IgniteConfiguration srcCfg = opts.srcClientNodeConfig != null ? nodeConfiguration(srcCtx, "source") : null;
                IgniteConfiguration destCfg = opts.destClientNodeConfig != null ? nodeConfiguration(destCtx, "destination") : null;

                ClientConfiguration srcClientCfg = srcCfg == null ? thinConfiguration(opts.srcThin, "src", srcCtx) : null;
                ClientConfiguration destClientCfg = destCfg == null && opts.destination == null
                    ? thinConfiguration(opts.destThin, "dest", destCtx) : null;

                if (srcCfg != null)
                    U.initWorkDir(srcCfg);
                else if (srcClientCfg.getLogger() == null && destCfg != null)
                    U.initWorkDir(destCfg);

                IgniteConfiguration nodeCfg = srcCfg == null ? destCfg : srcCfg;
                IgniteLogger clientLog = srcClientCfg == null ? null : srcClientCfg.getLogger();

                if (clientLog == null && destClientCfg != null)
                    clientLog = destClientCfg.getLogger();

                IgniteLogger log = srcCfg != null || clientLog == null && nodeCfg != null
                    ? U.initLogger(nodeCfg, "data-migration")
                    : U.initLogger(clientLog, "data-migration", UUID.randomUUID(), U.defaultWorkDirectory());

                configureCacheConfigurationTransformer(opts, destCfg, log);

                IgniteMigrationOrigin<?> src = igniteEndpoint("Source", srcCfg, srcClientCfg, log);
                IgniteMigrationConsumer<?> dest = destinationEndpoint(opts.destination, destCfg, destClientCfg, log);

                IgniteToIgniteMigration.start(src, dest, cfg, log);
            }
        }
    }

    /** Creates an Ignite endpoint for either side of the migration. */
    private static IgniteMigrationConsumer<?> igniteEndpoint(
        String role,
        IgniteConfiguration nodeCfg,
        ClientConfiguration clientCfg,
        IgniteLogger log
    ) {
        if (nodeCfg != null) {
            if (log.isInfoEnabled())
                log.info("  ^-- " + role + ": client node [name=" + nodeCfg.getIgniteInstanceName() + ']');

            return ThickClientIgniteMigrationEndpoint.create(nodeCfg);
        }

        if (log.isInfoEnabled()) {
            String addrs = clientCfg.getAddressesFinder() == null ? Arrays.toString(clientCfg.getAddresses()) : "address finder";

            log.info("  ^-- " + role + ": thin client [addresses=" + addrs + ']');
        }

        return ThinClientIgniteMigrationEndpoint.create(clientCfg.setLogger(log));
    }

    /** Creates the destination client or a user-supplied consumer. */
    private static IgniteMigrationConsumer<?> destinationEndpoint(
        @Nullable String destCls,
        IgniteConfiguration nodeCfg,
        ClientConfiguration clientCfg,
        IgniteLogger log
    ) throws ReflectiveOperationException {
        if (destCls == null)
            return igniteEndpoint("Destination", nodeCfg, clientCfg, log);

        if (log.isInfoEnabled())
            log.info("  ^-- Destination: custom consumer [class=" + destCls + ']');

        return (IgniteMigrationConsumer<?>)Class.forName(destCls).getDeclaredConstructor().newInstance();
    }

    /** Parses the arguments before the optional migration XML is loaded. */
    static CLIArgumentParser parse(String... args) {
        List<String> params = Arrays.asList(args);

        isTrue(!params.contains(""), "Missing value for a command-line option.");

        CLIArgumentParser parser = createArgumentParser(IgniteMigrationArguments.class, List.of(), null);

        parser.parse(params.listIterator());

        return parser;
    }

    /** Applies only the supplied command-line options to the defaults or the existing Spring bean. */
    static IgniteMigrationArguments configuration(CLIArgumentParser parser, IgniteMigrationConfiguration cfg) {
        IgniteMigrationArguments opts = fillArgument(
            new IgniteMigrationArguments(cfg),
            (fld, pos) -> parser.get(pos),
            fld -> parser.get(toFormattedFieldName(fld))
        );

        isTrue(opts.cacheConfigTransformerParameters == null || opts.cacheConfigTransformer != null,
            "Transformer parameters require '--cache-config-transformer'.");

        if (opts.cacheGroupNames != null)
            cfg.getCache().setCacheGroupNames(Arrays.asList(opts.cacheGroupNames.split(",", -1)));

        CacheDataMigrationConfiguration data = cfg.getCacheData();

        if (data.useDataStreamer())
            isTrue(opts.destClientNodeConfig != null, "DataStreamer requires '--dest-client-node-config'.");

        opts.streamer.applyTo(data);

        cfg.validate();

        return opts;
    }

    /** Creates a thin-client connection configuration from addresses or a Spring XML bean. */
    static ClientConfiguration thinConfiguration(@Nullable String addrsStr, String prefix, GenericApplicationContext ctx) {
        if (addrsStr != null) {
            String[] addrs = Arrays.stream(addrsStr.split(",", -1)).map(String::trim).toArray(String[]::new);

            if (Arrays.stream(addrs).anyMatch(String::isEmpty))
                throw new IllegalArgumentException("Thin-client addresses must be non-empty and comma-separated.");

            return new ClientConfiguration().setAddresses(addrs);
        }

        return bean(ctx, ClientConfiguration.class, prefix + " thin-client configuration");
    }

    /** */
    static @Nullable GenericApplicationContext context(@Nullable String path) throws Exception {
        return path == null ? null : new GenericXmlApplicationContext(new UrlResource(U.resolveSpringUrl(path)));
    }

    /** */
    static IgniteConfiguration nodeConfiguration(GenericApplicationContext ctx, String role) {
        return new IgniteConfiguration(bean(ctx, IgniteConfiguration.class, role)).setClientMode(true)
            .setIgniteInstanceName("migration-" + role + '-' + UUID.randomUUID());
    }

    /** Configures a cache transformer Function or a destination-aware BiFunction. */
    @SuppressWarnings("unchecked")
    private static void configureCacheConfigurationTransformer(
        IgniteMigrationArguments opts,
        IgniteConfiguration destCfg,
        IgniteLogger log
    ) throws Exception {
        String cls = opts.cacheConfigTransformer;

        if (cls == null)
            return;

        Object transformer = Class.forName(cls).getDeclaredConstructor().newInstance();

        Map<String, String> params = new HashMap<>();

        String transformerParams = opts.cacheConfigTransformerParameters;

        if (transformerParams != null) {
            for (String param : transformerParams.split(",", -1)) {
                String[] pair = param.split("=", 2);

                if (pair.length != 2 || pair[0].isEmpty() || params.putIfAbsent(pair[0], pair[1]) != null)
                    throw new IllegalArgumentException("Invalid or duplicate transformer parameter: " + param + '.');
            }
        }

        if (!params.isEmpty())
            transformer.getClass().getMethod("configure", Map.class).invoke(transformer, params);

        if (transformer instanceof Function fn)
            opts.cfg.getCache().setCacheConfigurationTransformer(fn);
        else if (transformer instanceof BiFunction fn)
            opts.cfg.getCache().setCacheConfigurationTransformer(cacheCfg -> (CacheConfiguration<?, ?>)fn.apply(destCfg, cacheCfg));
        else
            throw new IllegalArgumentException("Cache transformer must implement Function or BiFunction.");

        if (log.isInfoEnabled())
            log.info("Configured cache configuration transformer [class=" + cls + ", parameters=" + params + "].");
    }

    /** */
    private static <T> T bean(GenericApplicationContext ctx, Class<T> type, String role) {
        Map<String, T> beans = ctx.getBeansOfType(type);

        if (beans.size() != 1)
            throw new IllegalArgumentException("Expected exactly one " + type.getSimpleName() + " bean for " + role + '.');

        return beans.values().iterator().next();
    }
}
