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

package org.apache.ignite.util.migration.category.cache.data;

import javax.cache.Cache;
import org.apache.ignite.Ignite;
import org.apache.ignite.IgniteCheckedException;
import org.apache.ignite.IgniteException;
import org.apache.ignite.internal.IgniteEx;
import org.apache.ignite.internal.processors.cache.GridCacheContext;
import org.apache.ignite.internal.processors.cache.persistence.CacheDataRow;
import org.apache.ignite.lang.IgniteClosure;
import org.apache.ignite.resources.IgniteInstanceResource;

/** Reads entry metadata on the server that owns the scanned partition. */
class CacheEntryMigrationReader implements IgniteClosure<Cache.Entry<Object, Object>, CacheMigrationEntry> {
    /** */
    private static final long serialVersionUID = 0L;

    /** */
    private final String cacheName;

    /** */
    private final boolean skipExpireTime;

    /** */
    @IgniteInstanceResource
    private transient Ignite ignite;

    /**
     * @param cacheName Source cache name.
     * @param skipExpireTime Whether the source expiration timestamp is ignored.
     */
    CacheEntryMigrationReader(String cacheName, boolean skipExpireTime) {
        this.cacheName = cacheName;
        this.skipExpireTime = skipExpireTime;
    }

    /** {@inheritDoc} */
    @Override public CacheMigrationEntry apply(Cache.Entry<Object, Object> entry) {
        GridCacheContext<Object, Object> ctx = ((IgniteEx)ignite).cachex(cacheName).context();

        try {
            // Scan entries lack the version and absolute expiry. Even when skipping expiry, do not copy stale rows
            // that have expired but have not yet been removed from the partition.
            CacheDataRow row = ctx.offheap().read(ctx, ctx.toCacheKeyObject(entry.getKey()));

            if (row == null || row.expireTime() > 0 && row.expireTime() <= System.currentTimeMillis())
                return null;

            Long expireTime = skipExpireTime || row.expireTime() == 0 ? null : row.expireTime();

            return new CacheMigrationEntry(entry.getKey(), entry.getValue(), expireTime, row.version());
        }
        catch (IgniteCheckedException e) {
            throw new IgniteException("Failed to read migration row [cache='" + cacheName + "'].", e);
        }
    }
}
