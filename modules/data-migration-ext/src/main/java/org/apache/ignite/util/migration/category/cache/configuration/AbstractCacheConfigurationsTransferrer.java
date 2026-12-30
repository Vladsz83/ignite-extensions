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

package org.apache.ignite.util.migration.category.cache.configuration;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.ignite.IgniteException;
import org.apache.ignite.IgniteLogger;
import org.apache.ignite.configuration.CacheConfiguration;
import org.apache.ignite.util.migration.IgniteMigrationCategory;
import org.apache.ignite.util.migration.IgniteMigrationConsumer;
import org.apache.ignite.util.migration.category.AbstractCategoryTransferrer;

/**
 * Base class for transferring cache configurations to the destination.
 *
 * @param <SRC> Type of the connection used to read from the source cluster.
 */
public abstract class AbstractCacheConfigurationsTransferrer<SRC>
    extends AbstractCategoryTransferrer<SRC, CacheConfigurationMigrationEntity> {
    /** Cache selection, transformation and creation settings. */
    protected final CacheMigrationConfiguration mCfg;

    /** Prepared user caches in transfer order. */
    private List<CacheConfigurationMigrationEntity> cacheCfgs = Collections.emptyList();

    /**
     * @param src Connected source.
     * @param mCfg Migration settings.
     * @param log Logger.
     */
    protected AbstractCacheConfigurationsTransferrer(SRC src, CacheMigrationConfiguration mCfg, IgniteLogger log) {
        super(src, IgniteMigrationCategory.CACHE_CONFIGURATION, CacheConfigurationMigrationEntity.class, log);

        this.mCfg = mCfg;
    }

    /** @return Cache definitions prepared by the cache-configuration transfer. */
    public List<CacheConfigurationMigrationEntity> cachesConfigurations() {
        return cacheCfgs;
    }

    /** @return Selected user cache definitions before transformation. */
    protected abstract Collection<CacheConfigurationMigrationEntity> sourceCaches();

    /** Prepares selected cache definitions and destination names without transferring them. */
    public void prepare() {
        cacheCfgs = new ArrayList<>();

        Map<String, String> dstNames = new HashMap<>();

        for (CacheConfigurationMigrationEntity item : sourceCaches()) {
            CacheConfiguration<?, ?> cacheCfg = mCfg.getCacheConfigurationTransformer().apply(item.configuration());

            if (cacheCfg == null) {
                info("Skipped cache [sourceName='" + item.sourceName() + "', reason='configuration transformer returned null'].");

                continue;
            }

            String dstName = cacheCfg.getName();

            String prevSrcName = dstNames.putIfAbsent(dstName, item.sourceName());

            if (prevSrcName != null) {
                throw new IgniteException("Multiple source caches map to the same destination cache [destinationName='" +
                    dstName + "', sourceNames=['" + prevSrcName + "', '" + item.sourceName() + "']].");
            }

            cacheCfgs.add(new CacheConfigurationMigrationEntity(
                item.sourceName(),
                cacheCfg,
                item.sql(),
                item.type(),
                mCfg.isCreateIfNotExists()
            ));
        }
    }

    /** {@inheritDoc} */
    @Override protected void doTransfer(IgniteMigrationConsumer<?> dest) {
        prepare();

        if (cacheCfgs.isEmpty()) {
            info("No caches selected for cache configuration migration.");

            return;
        }

        if (mCfg.isSkipCreation()) {
            info("Destination cache creation is disabled.");

            return;
        }

        dest.acceptAll(IgniteMigrationCategory.CACHE_CONFIGURATION, cacheCfgs);

        for (CacheConfigurationMigrationEntity cCfg : cacheCfgs) {
            info("Processed cache configuration [sourceName='" + cCfg.sourceName() + "', destinationName='" +
                cCfg.configuration().getName() + "', configuration=" + cCfg.configuration() + "].");
        }
    }
}
