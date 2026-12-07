#!/usr/bin/env bash
# 用 Spark 3.5 读同一个 Hive Metastore 下的 Iceberg 表
# 用法: ./scripts/read-iceberg-spark.sh "SELECT * FROM lake.ods.staff LIMIT 10"
set -euo pipefail
cd "$(dirname "$0")/.."
set -a; . ./.env; set +a

SPARK_HOME=${SPARK_HOME:-$HOME/Downloads/spark-3.5.0-bin-hadoop3}
export JAVA_HOME=${JAVA_HOME_READ:-/usr/local/opt/openjdk@16}
JARS=${ICEBERG_SPARK_JARS:-$HOME/.cache/iceberg-spark-jars}
mkdir -p "$JARS"

fetch() { local path=$1 jar=${1##*/}; [[ -f "$JARS/$jar" ]] || curl -fsSL -o "$JARS/$jar" "https://repo.maven.apache.org/maven2/$path"; }
fetch org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/1.7.2/iceberg-spark-runtime-3.5_2.12-1.7.2.jar
fetch org/apache/iceberg/iceberg-aws-bundle/1.7.2/iceberg-aws-bundle-1.7.2.jar

: "${HIVE_METASTORE_URI:?}" "${ICEBERG_WAREHOUSE:?}" "${KODO_ENDPOINT:?}"
"$SPARK_HOME/bin/spark-sql" \
  --jars "$JARS/iceberg-spark-runtime-3.5_2.12-1.7.2.jar,$JARS/iceberg-aws-bundle-1.7.2.jar" \
  --conf spark.ui.enabled=false \
  --conf spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions \
  --conf spark.sql.catalog.lake=org.apache.iceberg.spark.SparkCatalog \
  --conf spark.sql.catalog.lake.type=hive \
  --conf spark.sql.catalog.lake.uri="${HIVE_METASTORE_URI}" \
  --conf spark.sql.catalog.lake.warehouse="${ICEBERG_WAREHOUSE}" \
  --conf spark.sql.catalog.lake.io-impl=org.apache.iceberg.aws.s3.S3FileIO \
  --conf spark.sql.catalog.lake.s3.endpoint="${KODO_ENDPOINT}" \
  --conf spark.sql.catalog.lake.s3.access-key-id="${KODO_ACCESS_KEY}" \
  --conf spark.sql.catalog.lake.s3.secret-access-key="${KODO_SECRET_KEY}" \
  --conf spark.sql.catalog.lake.client.region="${KODO_REGION:-cn-east-1}" \
  --conf spark.sql.catalog.lake.s3.path-style-access="${KODO_PATH_STYLE_ACCESS:-true}" \
  -e "${1:-show databases; show tables in lake.ods;}"
