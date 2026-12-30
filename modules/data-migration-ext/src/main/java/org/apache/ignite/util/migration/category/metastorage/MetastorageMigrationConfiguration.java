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

import java.util.List;
import java.util.Locale;
import java.util.Set;
import org.apache.ignite.internal.management.api.Argument;
import org.apache.ignite.internal.util.typedef.internal.A;

/** Metastorage migration settings. */
public class MetastorageMigrationConfiguration {
    /** */
    @Argument(optional = true, description = "Metastorage keys to copy, or * for all portable keys", example = "key1[,key2,...]")
    private String keys;

    /** */
    @Argument(optional = true, description = "Metastorage key prefixes to copy", example = "prefix1[,prefix2,...]")
    private String prefixes;

    /** */
    @Argument(optional = true, description = "Metastorage keys to exclude (case-insensitive)", example = "key1[,key2,...]")
    private String skipKeys;

    /** */
    @Argument(optional = true, description = "Metastorage key prefixes to exclude (case-insensitive)", example = "prefix1[,prefix2,...]")
    private String skipPrefixes;

    /** Case-sensitive selection, with {@code *} denoting all portable keys. */
    private Set<String> includedKeys = Set.of();

    /** Source key prefixes to include. */
    private Set<String> includedPrefixes = Set.of();

    /** Lowercase exclusions apply to both selected keys and SQL views. */
    private Set<String> excludedKeys = Set.of();

    /** Lowercase prefixes of excluded keys. */
    private Set<String> excludedPrefixes = Set.of();

    /** @return Comma-separated keys to copy, or {@code *} for all portable keys. */
    public String getKeys() {
        return keys;
    }

    /** @return Comma-separated key prefixes to copy. */
    public String getPrefixes() {
        return prefixes;
    }

    /** @return Comma-separated keys to exclude. */
    public String getSkipKeys() {
        return skipKeys;
    }

    /** @return Comma-separated key prefixes to exclude. */
    public String getSkipPrefixes() {
        return skipPrefixes;
    }

    /** @return Selected keys after preparation, including {@code *} if specified. */
    public Set<String> getIncludedKeys() {
        return includedKeys;
    }

    /** @return Selected key prefixes after preparation. */
    public Set<String> getIncludedPrefixes() {
        return includedPrefixes;
    }

    /** @return Lowercase keys excluded after preparation. */
    public Set<String> getExcludedKeys() {
        return excludedKeys;
    }

    /** @return Lowercase key prefixes excluded after preparation. */
    public Set<String> getExcludedPrefixes() {
        return excludedPrefixes;
    }

    /** Parses the selected keys and prefixes and normalizes case-insensitive exclusions. */
    public void prepare() {
        includedKeys = parse(keys);
        includedPrefixes = parse(prefixes);
        excludedKeys = parse(skipKeys == null ? null : skipKeys.toLowerCase(Locale.ROOT));
        excludedPrefixes = parse(skipPrefixes == null ? null : skipPrefixes.toLowerCase(Locale.ROOT));
    }

    /** Rejects empty elements because an empty prefix would match every key. */
    private static Set<String> parse(String val) {
        if (val == null)
            return Set.of();

        Set<String> vals = Set.copyOf(List.of(val.split(",", -1)));

        A.ensure(!vals.contains(""), "Metastorage keys and prefixes must not be empty.");

        return vals;
    }

    /** @return Whether the user selected any keys or prefixes. */
    boolean hasSelection() {
        return !includedKeys.isEmpty() || !includedPrefixes.isEmpty();
    }

    /** @return Whether the wildcard selects all portable keys before exclusions. */
    boolean allKeysSelected() {
        return includedKeys.contains("*");
    }

    /** Checks the case-sensitive keys and prefixes when the wildcard is absent. */
    boolean matchesKeyOrPrefix(String key) {
        return matches(key, includedKeys, includedPrefixes);
    }

    /** Checks a normalized metastorage key against the exclusions. */
    boolean excluded(String normalized) {
        return matches(normalized, excludedKeys, excludedPrefixes);
    }

    /** Checks exact keys first, then prefixes. */
    private static boolean matches(String key, Set<String> keys, Set<String> prefixes) {
        return keys.contains(key) || !prefixes.isEmpty() && prefixes.stream().anyMatch(key::startsWith);
    }
}
