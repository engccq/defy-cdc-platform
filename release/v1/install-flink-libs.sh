#!/usr/bin/env bash
# Runtime dependencies for the Flink SQL workers and submission nodes.
set -euo pipefail
F=${FLINK_HOME:-$HOME/Downloads/flink-1.20.5}; L="$F/lib"
[[ -f "$L/flink-dist-1.20.5.jar" ]] || { echo 'Expected Flink 1.20.5' >&2; exit 1; }
fetch(){ local path=$1 jar=${1##*/}; if [[ ! -f "$L/$jar" ]]; then curl --retry 2 -fsSL "https://repo.maven.apache.org/maven2/$path" -o "$L/$jar.part"; jar tf "$L/$jar.part" >/dev/null; mv "$L/$jar.part" "$L/$jar"; fi; }
fetch org/apache/flink/flink-sql-connector-mysql-cdc/3.7.0-1.20/flink-sql-connector-mysql-cdc-3.7.0-1.20.jar
fetch org/apache/flink/flink-sql-connector-mongodb-cdc/3.7.0-1.20/flink-sql-connector-mongodb-cdc-3.7.0-1.20.jar
fetch org/apache/iceberg/iceberg-flink-runtime-1.20/1.7.2/iceberg-flink-runtime-1.20-1.7.2.jar
fetch org/apache/iceberg/iceberg-aws-bundle/1.7.2/iceberg-aws-bundle-1.7.2.jar
fetch org/apache/flink/flink-sql-connector-hive-3.1.3_2.12/1.20.5/flink-sql-connector-hive-3.1.3_2.12-1.20.5.jar
fetch org/apache/hadoop/hadoop-client-api/3.3.6/hadoop-client-api-3.3.6.jar
fetch org/apache/hadoop/hadoop-client-runtime/3.3.6/hadoop-client-runtime-3.3.6.jar
fetch commons-logging/commons-logging/1.2/commons-logging-1.2.jar
fetch com/mysql/mysql-connector-j/8.0.33/mysql-connector-j-8.0.33.jar
fetch org/postgresql/postgresql/42.7.4/postgresql-42.7.4.jar
fetch org/apache/flink/flink-sql-connector-postgres-cdc/3.7.0-1.20/flink-sql-connector-postgres-cdc-3.7.0-1.20.jar
