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

import org.apache.ignite.internal.management.api.Argument;
import org.apache.ignite.internal.management.api.NestedArguments;
import org.apache.ignite.util.migration.category.cache.configuration.CacheMigrationConfiguration;
import org.apache.ignite.util.migration.category.cache.data.CacheDataMigrationConfiguration;
import org.apache.ignite.util.migration.category.metastorage.MetastorageMigrationConfiguration;

/** The migration settings. Aggregates shared settings and per-category sub-configurations. */
public class IgniteMigrationConfiguration {
    /** Cache configurations migration settings. */
    @NestedArguments
    private final CacheMigrationConfiguration cache = new CacheMigrationConfiguration();

    /** Cache data migration settings. */
    @NestedArguments
    private final CacheDataMigrationConfiguration cacheData = new CacheDataMigrationConfiguration();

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
        cache.validate();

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
        return cache;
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
}
