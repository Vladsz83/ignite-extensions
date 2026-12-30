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

import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.function.Function;
import org.apache.ignite.configuration.CacheConfiguration;
import org.apache.ignite.internal.management.api.Argument;

/** Cache selection, transformation and creation options. */
public class CacheMigrationConfiguration {
    /** */
    @Argument(optional = true, description = "Cache groups or ungrouped cache names", example = "group1[,group2,...]")
    private String groupNames;

    /** */
    @Argument(optional = true, description = "Create missing caches and keep existing ones")
    private boolean createIfNotExists;

    /** */
    @Argument(optional = true, description = "Require the destination caches to exist")
    private boolean skipCreation;

    /** */
    @Argument(optional = true, description = "Skip separately serialized cache configuration fields")
    private boolean skipEnrichment;

    /** Selected source names, or an empty set for all user caches. */
    private Set<String> selected = Set.of();

    /** Transformer applied after source selection. */
    private Function<CacheConfiguration<?, ?>, CacheConfiguration<?, ?>> cacheCfgTransformer = Function.identity();

    /** @return Comma-separated cache group and ungrouped cache names. */
    public String getGroupNames() {
        return groupNames;
    }

    /** @return Whether to create missing caches and keep existing ones. */
    public boolean isCreateIfNotExists() {
        return createIfNotExists;
    }

    /** @return Whether destination cache creation is disabled. */
    public boolean isSkipCreation() {
        return skipCreation;
    }

    /** @return Whether to skip separately serialized cache configuration fields. */
    public boolean isSkipEnrichment() {
        return skipEnrichment;
    }

    /** @return Selected names after preparation, or an empty set for all user caches. */
    public Set<String> getSelected() {
        return selected;
    }

    /** Prepares the lookup set once, before reading source descriptors. */
    public void prepare() {
        if (groupNames == null)
            return;

        selected = Set.copyOf(List.of(groupNames.split(",", -1)));

        if (selected.contains(""))
            throw new IllegalArgumentException("Cache group names must not be empty.");
    }

    /** @return Whether the group or ungrouped cache is selected for migration. */
    boolean includes(String cacheName, String grpName) {
        return selected.isEmpty() || selected.contains(grpName == null ? cacheName : grpName);
    }

    /** @return Cache configuration transformer. */
    public Function<CacheConfiguration<?, ?>, CacheConfiguration<?, ?>> getCacheConfigurationTransformer() {
        return cacheCfgTransformer;
    }

    /** @param transformer Cache configuration transformer. */
    public void setCacheConfigurationTransformer(Function<CacheConfiguration<?, ?>, CacheConfiguration<?, ?>> transformer) {
        cacheCfgTransformer = Objects.requireNonNull(transformer);
    }
}
