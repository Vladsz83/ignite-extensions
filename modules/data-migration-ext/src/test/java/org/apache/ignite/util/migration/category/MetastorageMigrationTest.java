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

package org.apache.ignite.util.migration.category;

import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.ignite.internal.processors.cluster.ClusterIdAndTag;
import org.apache.ignite.util.migration.AbstractMigrationTest;
import org.apache.ignite.util.migration.IgniteMigrationConfiguration;
import org.apache.ignite.util.migration.category.metastorage.MetastorageMigrationConfiguration;
import org.apache.ignite.util.migration.category.metastorage.MetastorageTransferrer;
import org.apache.ignite.util.migration.category.metastorage.SqlViewsTransferrer;
import org.junit.Test;

/** Distributed metastorage and SQL view migration tests. */
public class MetastorageMigrationTest extends AbstractMigrationTest {
    /** Default distributed configuration persisted in metastorage. */
    private static final String BASELINE_AUTO_ADJUST_ENABLED_KEY = "distrConf-baselineAutoAdjustEnabled";

    /** Cluster identity and tag key. */
    private static final String CLUSTER_ID_TAG_KEY = "ignite.internal.cluster.id.tag";

    /** Graceful shutdown key. */
    private static final String GRACEFUL_SHUTDOWN_KEY = "ignite.internal.graceful.shutdown";

    /** Tests that the default migration copies SQL views but preserves destination settings and identity. */
    @Test
    public void testDefaultMetastorageMigration() throws Exception {
        startClusters(1, 1);

        src.cluster().baselineAutoAdjustEnabled(false);
        dest.cluster().baselineAutoAdjustEnabled(true);

        src.context().distributedMetastorage().write("migration.first", "value");
        src.context().distributedMetastorage().write("migration.second", "other");

        dest.context().distributedMetastorage().write("migration.first", "retained");

        sql(src, "CREATE TABLE DMS_MIGRATION_TEST (ID INT PRIMARY KEY, VAL VARCHAR) WITH \"BACKUPS=0\"");
        sql(src, "INSERT INTO DMS_MIGRATION_TEST VALUES (1, 'value')");
        sql(src, "CREATE VIEW DMS_MIGRATION_VIEW AS SELECT ID, VAL FROM DMS_MIGRATION_TEST");

        ClusterIdAndTag srcIdentity = src.context().distributedMetastorage().read(CLUSTER_ID_TAG_KEY);

        Boolean srcBaselineAutoAdjustEnabled = src.context().distributedMetastorage().read(BASELINE_AUTO_ADJUST_ENABLED_KEY);

        assertEquals(Boolean.FALSE, srcBaselineAutoAdjustEnabled);

        Boolean destBaselineAutoAdjustEnabled = dest.context().distributedMetastorage().read(BASELINE_AUTO_ADJUST_ENABLED_KEY);

        migrate(true, destinationEndpoint(true), new IgniteMigrationConfiguration());

        assertEquals("retained", dest.context().distributedMetastorage().read("migration.first"));
        assertNull(dest.context().distributedMetastorage().read("migration.second"));

        assertEquals(destBaselineAutoAdjustEnabled, dest.context().distributedMetastorage().read(BASELINE_AUTO_ADJUST_ENABLED_KEY));

        assertEquals(sql(src, "SELECT ID, VAL FROM DMS_MIGRATION_VIEW"), sql(dest, "SELECT ID, VAL FROM DMS_MIGRATION_VIEW"));

        assertFalse(src.cluster().id().equals(dest.cluster().id()));

        ClusterIdAndTag destIdentity = dest.context().distributedMetastorage().read(CLUSTER_ID_TAG_KEY);

        assertEquals(dest.cluster().id(), destIdentity.id());
        assertFalse(srcIdentity.id().equals(destIdentity.id()));
    }

    /** Tests that exclusions override selected keys and prefixes regardless of case. */
    @Test
    public void testMetastorageKeyFilters() throws Exception {
        startClusters(1, 1);

        src.context().distributedMetastorage().write("migration.keep", "value");
        src.context().distributedMetastorage().write("secret.password", "pwd");
        src.context().distributedMetastorage().write("Config.SkipMe", "v");
        src.context().distributedMetastorage().write("migration.prefix.entry", "prefix-value");
        src.context().distributedMetastorage().write("migration.other", "not-selected");

        IgniteMigrationConfiguration cfg = migrationOptions("--metastorage-keys", "migration.keep,secret.password," + CLUSTER_ID_TAG_KEY,
            "--metastorage-prefixes", "Config.,migration.prefix.", "--metastorage-skip-keys", "SECRET.Password",
            "--metastorage-skip-prefixes", "config.");

        dest.context().distributedMetastorage().write("migration.keep", "old");

        migrate(true, destinationEndpoint(true), cfg);

        assertEquals("value", dest.context().distributedMetastorage().read("migration.keep"));
        assertEquals("prefix-value", dest.context().distributedMetastorage().read("migration.prefix.entry"));
        assertNull(dest.context().distributedMetastorage().read("migration.other"));
        assertNull(dest.context().distributedMetastorage().read("secret.password"));
        assertNull(dest.context().distributedMetastorage().read("Config.SkipMe"));
        assertEquals(dest.cluster().id(), ((ClusterIdAndTag)dest.context().distributedMetastorage().read(CLUSTER_ID_TAG_KEY)).id());
    }

    /** Tests that wildcard selection includes portable keys and views and respects explicit exclusions. */
    @Test
    public void testMetastorageWildcard() throws Exception {
        startClusters(1, 1);

        src.context().distributedMetastorage().write("migration.first", "value");
        src.context().distributedMetastorage().write("migration.second", "value");

        sql(src, "CREATE TABLE WILDCARD_TEST (ID INT PRIMARY KEY, VAL INT)");
        sql(src, "CREATE VIEW WILDCARD_VIEW AS SELECT ID FROM WILDCARD_TEST");

        Set<String> srcKeys = new HashSet<>();

        src.context().distributedMetastorage().iterate("", (key, val) -> srcKeys.add(key));

        assertTrue(srcKeys.contains(CLUSTER_ID_TAG_KEY));
        assertTrue(srcKeys.stream().anyMatch(key -> key.startsWith("ignite.internal.sql.view.")));

        MetastorageMigrationConfiguration cfg = migrationOptions("--metastorage-keys", "*").getMetastorage();
        Set<String> transferred = new HashSet<>();
        TestConsumer consumer = new TestConsumer(transferred, e -> transferred.add((String)((Map.Entry<?, ?>)e).getKey()));

        new MetastorageTransferrer(src, log, cfg).transfer(consumer);
        new SqlViewsTransferrer(src, log, cfg).transfer(consumer);

        srcKeys.remove(CLUSTER_ID_TAG_KEY);
        srcKeys.remove(GRACEFUL_SHUTDOWN_KEY);

        assertEquals(srcKeys, transferred);

        cfg = migrationOptions(
            "--metastorage-keys", "*",
            "--metastorage-skip-keys", "migration.first",
            "--metastorage-skip-prefixes", "migration.second"
        ).getMetastorage();

        transferred.clear();

        new MetastorageTransferrer(src, log, cfg).transfer(consumer);
        new SqlViewsTransferrer(src, log, cfg).transfer(consumer);

        srcKeys.remove("migration.first");
        srcKeys.remove("migration.second");

        assertEquals(srcKeys, transferred);
    }

    /** Tests that wildcard migration preserves the destination identity and permits a subsequent migration. */
    @Test
    public void testWildcardPreservesDestinationIdentity() throws Exception {
        startClusters(1, 1);

        ClusterIdAndTag identity = dest.context().distributedMetastorage().read(CLUSTER_ID_TAG_KEY);

        src.context().distributedMetastorage().write("migration.wildcard", "value");

        IgniteMigrationConfiguration cfg = migrationOptions("--metastorage-keys", "*");

        migrate(true, destinationEndpoint(true), cfg);

        assertEquals(identity, dest.context().distributedMetastorage().read(CLUSTER_ID_TAG_KEY));
        assertEquals(identity.id(), dest.cluster().id());
        assertEquals("value", dest.context().distributedMetastorage().read("migration.wildcard"));

        migrate(true, destinationEndpoint(true), cfg);

        assertEquals(identity, dest.context().distributedMetastorage().read(CLUSTER_ID_TAG_KEY));
        assertEquals(identity.id(), dest.cluster().id());
    }

    /** Tests that a missing dependency skips the affected SQL view without blocking unrelated views on H2 or Calcite. */
    @Test
    public void testPartialSqlMigration() throws Exception {
        startClusters(1, 1);

        if (Boolean.getBoolean("migration.calcite.tests")) {
            assertTrue(src.context().query().queryEngineConfigured("calcite"));
            assertTrue(dest.context().query().queryEngineConfigured("calcite"));
        }

        sql(src, "CREATE TABLE INCLUDED (ID INT PRIMARY KEY, VAL VARCHAR) WITH \"CACHE_GROUP=selected\"");
        sql(src, "CREATE TABLE EXCLUDED (ID INT PRIMARY KEY, VAL VARCHAR) WITH \"CACHE_GROUP=excluded\"");
        sql(src, "CREATE VIEW EXCLUDED_VIEW AS SELECT ID FROM EXCLUDED");
        sql(src, "CREATE VIEW INCLUDED_VIEW AS SELECT ID, VAL FROM INCLUDED");
        sql(src, "INSERT INTO INCLUDED VALUES (1, 'value')");

        migrate(true, destinationEndpoint(true), migrationOptions("--cache-group-names", "selected"));

        assertEquals(List.of(List.of(1, "value")), sql(dest, "SELECT ID, VAL FROM INCLUDED_VIEW"));
        assertNull(dest.context().distributedMetastorage().read("ignite.internal.sql.view.PUBLIC.EXCLUDED_VIEW"));
    }

    /** Tests that a view is skipped when its backing table is excluded from migration. */
    @Test
    public void testSqlViewSkippedWhenTableExcluded() throws Exception {
        startClusters(1, 1);

        sql(src, "CREATE TABLE ORPHANED (ID INT PRIMARY KEY, VAL VARCHAR) WITH \"CACHE_GROUP=selected\"");
        sql(src, "CREATE VIEW ORPHANED_VIEW AS SELECT ID FROM ORPHANED");

        migrate(true, destinationEndpoint(true), migrationOptions("--cache-group-names", "empty-group"));

        assertNull(dest.cache("SQL_PUBLIC_ORPHANED"));

        AtomicInteger views = new AtomicInteger();

        dest.context().distributedMetastorage().iterate("ignite.internal.sql.view.", (key, val) -> views.incrementAndGet());

        assertEquals(0, views.get());
    }

    /** Tests that migration preserves an existing destination view without overwriting its metastorage entry. */
    @Test
    public void testExistingSqlView() throws Exception {
        startClusters(1, 1);

        sql(src, "CREATE TABLE SOURCE_TABLE (ID INT PRIMARY KEY, VAL INT)");
        sql(src, "INSERT INTO SOURCE_TABLE VALUES (1, 7)");
        sql(src, "CREATE VIEW EXISTING_VIEW AS SELECT ID FROM SOURCE_TABLE");
        sql(dest, "CREATE TABLE DEST_TABLE (ID INT PRIMARY KEY, VAL INT)");
        sql(dest, "INSERT INTO DEST_TABLE VALUES (42, 1)");
        sql(dest, "CREATE VIEW EXISTING_VIEW AS SELECT ID FROM DEST_TABLE");

        migrate(true, destinationEndpoint(true), new IgniteMigrationConfiguration());

        assertEquals(List.of(List.of(42)), sql(dest, "SELECT * FROM EXISTING_VIEW"));
        assertEquals(List.of(List.of(1, 7)), sql(dest, "SELECT ID, VAL FROM SOURCE_TABLE"));

        MetastorageMigrationConfiguration metaCfg = migrationOptions("--metastorage-keys", "*").getMetastorage();
        TestConsumer consumer = new TestConsumer(dest, e -> fail("SQL views must not be written directly to metastorage."));

        new SqlViewsTransferrer(src, log, metaCfg).transfer(consumer);

        assertEquals(List.of(List.of(42)), sql(dest, "SELECT * FROM EXISTING_VIEW"));
    }
}
