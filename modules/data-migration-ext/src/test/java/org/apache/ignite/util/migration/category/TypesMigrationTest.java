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

import java.util.Collection;
import java.util.List;
import java.util.Set;
import org.apache.ignite.Ignition;
import org.apache.ignite.binary.BinaryObject;
import org.apache.ignite.binary.BinaryType;
import org.apache.ignite.client.ClientCacheConfiguration;
import org.apache.ignite.client.IgniteClient;
import org.apache.ignite.configuration.ClientConfiguration;
import org.apache.ignite.lang.IgniteCallable;
import org.apache.ignite.util.migration.AbstractMigrationTest;
import org.apache.ignite.util.migration.IgniteMigrationConfiguration;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import static org.apache.ignite.internal.MarshallerPlatformIds.JAVA_ID;
import static org.apache.ignite.testframework.GridTestUtils.cartesianProduct;

/** Binary cache data and metadata migration across all endpoint combinations. */
@RunWith(Parameterized.class)
public class TypesMigrationTest extends AbstractMigrationTest {
    /** Whether to use a thick source endpoint. */
    @Parameterized.Parameter
    public boolean srcThick;

    /** Whether to use a thick destination endpoint. */
    @Parameterized.Parameter(1)
    public boolean destThick;

    /** */
    private static final String KNOWN_CACHE = "known-binary-cache";

    /** */
    private static final String OTHER_CACHE = "other-binary-cache";

    /** Known binary value. */
    private static final CustomData KNOWN_DATA = new CustomData("known", 1, "city");

    /** Additional binary value. */
    private static final OtherData OTHER_DATA = new OtherData("other");

    /** Endpoint pairs. */
    @Parameterized.Parameters(name = "sourceThick={0}, destinationThick={1}")
    public static Collection<Object[]> endpoints() {
        return cartesianProduct(List.of(false, true), List.of(false, true));
    }

    /** {@inheritDoc} */
    @Override protected boolean isMultiJvm() {
        return true;
    }

    /** Tests that migration registers the binary type and Java class mapping before the first destination read. */
    @Test
    public void testTypeMigration() throws Exception {
        startClusters(1, 1);

        src.createCache(smallCache(KNOWN_CACHE)).put(1, KNOWN_DATA);

        String clsName = CustomData.class.getName();
        BinaryType srcType = src.binary().type(clsName);

        assertNotNull(srcType);

        int typeId = srcType.typeId();

        assertEquals(clsName, src.context().marshallerContext().resolveClassName(JAVA_ID, typeId));
        assertNull(dest.binary().type(typeId));
        assertNull(dest.context().marshallerContext().resolveClassName(JAVA_ID, typeId));

        migrate(srcThick, destinationEndpoint(destThick), new IgniteMigrationConfiguration());

        BinaryType destType = dest.binary().type(typeId);

        assertNotNull(destType);
        assertEquals(srcType.typeName(), destType.typeName());
        assertEquals(Set.copyOf(srcType.fieldNames()), Set.copyOf(destType.fieldNames()));

        for (String field : srcType.fieldNames())
            assertEquals(srcType.fieldTypeName(field), destType.fieldTypeName(field));

        assertEquals(clsName, dest.context().marshallerContext().resolveClassName(JAVA_ID, typeId));
    }

    /** Tests that cache data is copied when binary metadata and type mapping registration are disabled. */
    @Test
    public void testWithDisabledTypesMigration() throws Exception {
        startClusters(1, 1);

        src.createCache(smallCache("skip-metadata")).put(1, new CustomData("payload", 1, "city"));

        migrate(srcThick, destinationEndpoint(destThick), migrationOptions("--skip-binary-metadata", "--skip-mappings"));

        assertEquals(1, dest.cache("skip-metadata").size());
        assertNull(dest.binary().type(CustomData.class.getName()));
    }

    /** Tests that top-level and nested binary types migrate from caches created through both client APIs. */
    @Test
    public void testBinaryTypesFromThickAndThinClients() throws Exception {
        // Keep two servers per cluster to connect through the second source server and check metadata on both destination servers.
        startClusters(2, 2);

        src.createCache(smallCache(KNOWN_CACHE)).put(1, KNOWN_DATA);

        BinaryObject item = src.binary().builder("migration.ArrayItem").setField("id", 42).build();

        src.cache(KNOWN_CACHE).put(2, src.binary().builder("migration.Container").setField("items", new Object[] {item}).build());

        try (IgniteClient client = Ignition.startClient(new ClientConfiguration().setAddresses(thinAddress(SRC + "-1")))) {
            client.createCache(new ClientCacheConfiguration().setName(OTHER_CACHE));

            client.<Integer, OtherData>cache(OTHER_CACHE).put(1, OTHER_DATA);
        }

        migrate(srcThick, destinationEndpoint(destThick), new IgniteMigrationConfiguration());

        assertMigratedCache(KNOWN_CACHE, KNOWN_DATA);
        assertMigratedCache(OTHER_CACHE, OTHER_DATA);
        assertNotNull(dest.binary().type("migration.ArrayItem"));

        for (Boolean present : dest.compute(dest.cluster().forServers()).broadcast(
            (IgniteCallable<Boolean>)() -> Ignition.localIgnite().binary().type(CustomData.class.getName()) != null))
            assertTrue(present);
    }

    /** Verifies a migrated typed value and its type metadata. */
    private <T> void assertMigratedCache(String cacheName, T expectedVal) {
        T val = dest.<Integer, T>cache(cacheName).get(1);

        assertEquals(expectedVal, val);
        assertNotNull(dest.binary().type(expectedVal.getClass().getName()));
    }

    /** Additional custom value. */
    private static class OtherData {
        /** */
        private final String val;

        /** */
        private OtherData(String val) {
            this.val = val;
        }

        /** {@inheritDoc} */
        @Override public boolean equals(Object obj) {
            return this == obj || obj instanceof OtherData && java.util.Objects.equals(val, ((OtherData)obj).val);
        }

        /** {@inheritDoc} */
        @Override public int hashCode() {
            return java.util.Objects.hash(val);
        }
    }
}
