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

package org.apache.ignite.util.migration.category.metastorage;

import java.util.Collection;
import java.util.Locale;
import java.util.function.Predicate;

import static java.util.stream.Collectors.toUnmodifiableSet;

/**
 * Excludes metastorage keys by case-insensitive exact or prefix match.
 *
 * @param keysToSkip Exact keys to exclude.
 * @param keyPrefixesToSkip Prefixes of keys to exclude.
 */
public record MetastorageKeyFilter(Collection<String> keysToSkip, Collection<String> keyPrefixesToSkip) implements Predicate<String> {
    /** Normalizes the exclusions once and keeps an immutable copy for subsequent lookups. */
    public MetastorageKeyFilter {
        keysToSkip = keysToSkip.stream().map(key -> key.toLowerCase(Locale.ROOT)).collect(toUnmodifiableSet());
        keyPrefixesToSkip = keyPrefixesToSkip.stream().map(prefix -> prefix.toLowerCase(Locale.ROOT)).toList();
    }

    /** {@inheritDoc} */
    @Override public boolean test(String key) {
        String normalized = key.toLowerCase(Locale.ROOT);

        if (keysToSkip.contains(normalized))
            return true;

        for (String prefix : keyPrefixesToSkip) {
            if (normalized.startsWith(prefix))
                return true;
        }

        return false;
    }
}
