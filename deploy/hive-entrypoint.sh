#!/usr/bin/env bash
set -euo pipefail

export HIVE_CONF_DIR="${HIVE_HOME}/conf"
if [[ -n "${KODO_ENDPOINT:-}" ]]; then
  /generate-hadoop-conf.sh
fi
export HADOOP_CLIENT_OPTS="${HADOOP_CLIENT_OPTS:-} -Xmx1G ${SERVICE_OPTS:-}"

# Reuse an existing schema on restart; initSchema never drops existing tables.
if "${HIVE_HOME}/bin/schematool" -dbType mysql -info; then
  echo 'Using existing Hive metastore schema.'
else
  "${HIVE_HOME}/bin/schematool" -dbType mysql -initSchema
fi
"${HIVE_HOME}/bin/schematool" -dbType mysql -validate

export METASTORE_PORT="${METASTORE_PORT:-9083}"
exec "${HIVE_HOME}/bin/hive" --skiphadoopversion --skiphbasecp --service metastore
