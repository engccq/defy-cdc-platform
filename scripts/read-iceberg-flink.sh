#!/usr/bin/env bash
# 用 Flink SQL Client 读 Iceberg（batch 查询 / streaming 增量读）
# 用法: ./scripts/read-iceberg-flink.sh "SELECT * FROM staff LIMIT 10"
#      ./scripts/read-iceberg-flink.sh "SELECT * FROM staff /*+ OPTIONS('streaming'='true','monitor-interval'='10s') */"
set -euo pipefail
cd "$(dirname "$0")/.."
set -a; . ./.env; set +a

FLINK_HOME=${FLINK_HOME:-$HOME/Downloads/flink-1.20.5}
# Iceberg 1.7.2 需要 Java 11+；本机只有 8/16，用 16
export JAVA_HOME=${JAVA_HOME_READ:-/usr/local/opt/openjdk@16}
: "${HIVE_METASTORE_URI:?}" "${ICEBERG_WAREHOUSE:?}" "${KODO_ENDPOINT:?}"

SQL=$(mktemp -t read-iceberg)
cat >"$SQL" <<EOF
SET 'execution.runtime-mode'='${FLINK_RUNTIME_MODE:-batch}';
SET 'sql-client.execution.result-mode'='tableau';
CREATE CATALOG lake WITH (
  'type'='iceberg','catalog-type'='hive',
  'uri'='${HIVE_METASTORE_URI}',
  'warehouse'='${ICEBERG_WAREHOUSE}',
  'io-impl'='org.apache.iceberg.aws.s3.S3FileIO',
  's3.endpoint'='${KODO_ENDPOINT}',
  's3.access-key-id'='${KODO_ACCESS_KEY}',
  's3.secret-access-key'='${KODO_SECRET_KEY}',
  'client.region'='${KODO_REGION:-cn-east-1}',
  's3.path-style-access'='${KODO_PATH_STYLE_ACCESS:-true}');
USE CATALOG lake;
USE \`${ICEBERG_DATABASE:-ods}\`;
${1:-SHOW TABLES;}
EOF

"$FLINK_HOME/bin/sql-client.sh" -f "$SQL"
rm -f "$SQL"
