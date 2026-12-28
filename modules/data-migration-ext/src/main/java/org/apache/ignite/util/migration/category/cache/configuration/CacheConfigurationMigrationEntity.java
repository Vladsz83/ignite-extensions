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

import org.apache.ignite.configuration.CacheConfiguration;
import org.apache.ignite.internal.processors.cache.CacheType;

/**
 * Cache definition used to create the destination cache and locate the source data.
 *
 * @param sourceName Original cache name before transformation.
 * @param configuration Cache configuration to transfer.
 * @param sql Whether the source cache was created through SQL DDL.
 * @param type Cache type.
 * @param createCacheIfNotExists Whether an existing destination cache is accepted.
 */
public record CacheConfigurationMigrationEntity(
    String sourceName,
    CacheConfiguration<?, ?> configuration,
    boolean sql,
    CacheType type,
    boolean createCacheIfNotExists
) {
}
