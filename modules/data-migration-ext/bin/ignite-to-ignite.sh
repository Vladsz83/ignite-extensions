#!/usr/bin/env bash

#
# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License.  You may obtain a copy of the License at
#
#      http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#

MAIN_CLASS="org.apache.ignite.util.migration.IgniteToIgniteMigrationCommandLine"

# ignite.sh passes only the last positional argument (CONFIG) to Java. Pack all migration arguments into CONFIG.
# The leading newline tells IgniteToIgniteMigrationCommandLine to unpack it. Each subsequent newline separates
# arguments, preserving spaces in values. An embedded newline would split one argument into two.
[[ "$*" != *$'\n'* ]] || { echo "Migration arguments cannot contain newlines." >&2; exit 1; }

# With no arguments, -i prevents ignite.sh from passing config/default-config.xml to the migration utility.
args=-i
(( $# )) && printf -v args '\n%s' "$@"

source "${IGNITE_HOME:-$(dirname "$0")/..}/bin/ignite.sh" "$args"
exit "${ERRORCODE:-1}"
