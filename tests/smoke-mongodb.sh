#!/usr/bin/env bash
set -Eeuo pipefail

# Isolated MongoDB replica set + Flink 1.20 SQL client. No existing containers/networks are used.
#
# Scope: proves end to end that the "jarvis" sample projection survives the real
# mongodb-cdc 3.7 connector with its BSON types intact:
#   _id (ObjectId -> STRING hex), day (Date -> TIMESTAMP(3)),
#   times (array<Date> -> ARRAY<TIMESTAMP(3)>), node_id (STRING),
#   in_flow / out_flow (array<long> -> ARRAY<BIGINT>)
# The field list and quoting mirror what frontend/src/taskSql.mjs emits for that sample
# (see tests/mongoFields.test.mjs); connector options are pinned to this isolated network
# instead of the ${SOURCE_*} placeholders.
# Assertions match whole printed rows, so array values, not just the primary key, are verified
# for snapshot, streaming insert, update (before + after image) and delete.
#
# Tunables: SMOKE_TIMEOUT_SECONDS (default 900) bounds the whole run;
#           SMOKE_KEEP=1 keeps the run directory with job.sql and taskmanager.log as evidence.
ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
RUN_DIR="${ROOT_DIR}/.mongodb-smoke-$$"
PROJECT="mongodb-cdc-smoke-$$"
export DOCKER_HOST="${DOCKER_HOST:-unix://${HOME}/.docker/run/docker.sock}"
DOCKER=(docker)
COMPOSE=("${DOCKER[@]}" compose -p "$PROJECT" -f "$RUN_DIR/compose.yaml")
SQL_CONTAINER="${PROJECT}-sql"
SMOKE_TIMEOUT_SECONDS="${SMOKE_TIMEOUT_SECONDS:-900}"
SMOKE_KEEP="${SMOKE_KEEP:-0}"
STARTED_AT=$SECONDS
JAR="flink-sql-connector-mongodb-cdc-3.7.0-1.20.jar"
DB="cdc_smoke"
COLLECTION="nodes"
LIVE_ID="66f1c0de1f5b2c0012ab34cd"    # seeded before the job starts, then updated
GONE_ID="66f1c0de1f5b2c0012ab34ce"    # seeded before the job starts, then deleted
NEW_ID="66f1c0de1f5b2c0012ab34cf"     # inserted while the job is streaming
LOG=""

fail() { printf 'FAIL: %s\n' "$*" >&2; exit 1; }

deadline() {
  if [ $((SECONDS - STARTED_AT)) -gt "$SMOKE_TIMEOUT_SECONDS" ]; then
    fail "run exceeded ${SMOKE_TIMEOUT_SECONDS}s; set SMOKE_TIMEOUT_SECONDS to raise the limit"
  fi
}

if ! "${DOCKER[@]}" info >/dev/null 2>&1; then
  echo "BLOCKED: Docker daemon is unavailable at ${DOCKER_HOST}; start Docker Desktop or expose that socket and rerun." >&2
  exit 2
fi
mkdir -p "$RUN_DIR"

cleanup() {
  status=$?
  set +e
  "${DOCKER[@]}" rm -f "$SQL_CONTAINER" >/dev/null 2>&1
  "${COMPOSE[@]}" down -v --remove-orphans >/dev/null 2>&1
  "${DOCKER[@]}" network rm "${PROJECT}_smoke" >/dev/null 2>&1
  if [ "$SMOKE_KEEP" = "1" ] && [ -d "$RUN_DIR" ]; then
    echo "kept evidence in ${RUN_DIR} (SMOKE_KEEP=1)" >&2
  else
    rm -rf "$RUN_DIR"
  fi
  exit "$status"
}
trap cleanup EXIT

# wait_for <limit-seconds> <description> <command...>
wait_for() {
  local limit=$1 description=$2
  shift 2
  local waited=0
  while [ "$waited" -lt "$limit" ]; do
    deadline
    if "$@" >/dev/null 2>&1; then return 0; fi
    sleep 1
    waited=$((waited + 1))
  done
  diagnose
  fail "timed out after ${limit}s waiting for ${description}"
}

mongo_eval() { "${COMPOSE[@]}" exec -T mongo mongosh --quiet --eval "$1"; }
mongo_up() { mongo_eval 'db.runCommand({ping:1}).ok' | grep -q 1; }
mongo_primary() { mongo_eval 'rs.isMaster().ismaster' | grep -q true; }
rest_ready() { "${COMPOSE[@]}" exec -T jobmanager curl -sf http://localhost:8081/overview; }
job_running() { "${COMPOSE[@]}" exec -T jobmanager curl -sf http://localhost:8081/jobs/overview | grep -Fq '"state":"RUNNING"'; }
taskmanager_log_has() { "${COMPOSE[@]}" logs --no-color taskmanager 2>/dev/null | grep -Fq -- "$1"; }

sql_client_logs() { "${DOCKER[@]}" logs "$SQL_CONTAINER" 2>&1 || true; }
diagnose() {
  {
    printf '%s\n' '--- sql-client log ---'
    sql_client_logs
    printf '%s\n' '--- jobmanager REST /jobs/overview ---'
    "${COMPOSE[@]}" exec -T jobmanager curl -s http://localhost:8081/jobs/overview 2>&1 || true
  } >&2
}

cat >"$RUN_DIR/compose.yaml" <<'YAML'
services:
  mongo:
    image: mongo:6.0
    hostname: mongo
    command: ["mongod", "--replSet", "rs0", "--bind_ip_all"]
    networks: [smoke]
  jobmanager:
    image: flink:1.20.5-scala_2.12-java17
    hostname: jobmanager
    command: jobmanager
    environment:
      - JOB_MANAGER_RPC_ADDRESS=jobmanager
    volumes:
      - ./connector.jar:/opt/flink/lib/flink-sql-connector-mongodb-cdc.jar:ro
    networks: [smoke]
  taskmanager:
    image: flink:1.20.5-scala_2.12-java17
    command: taskmanager
    depends_on: [jobmanager]
    environment:
      - JOB_MANAGER_RPC_ADDRESS=jobmanager
      - TASK_MANAGER_NUMBER_OF_TASK_SLOTS=2
    volumes:
      - ./connector.jar:/opt/flink/lib/flink-sql-connector-mongodb-cdc.jar:ro
    networks: [smoke]
  sql-client:
    image: flink:1.20.5-scala_2.12-java17
    entrypoint: ["/bin/bash", "-lc"]
    volumes:
      - ./connector.jar:/opt/flink/lib/flink-sql-connector-mongodb-cdc.jar:ro
      - ./job.sql:/opt/job.sql:ro
    depends_on: [jobmanager, taskmanager]
    networks: [smoke]
networks:
  smoke: {}
YAML

JAR_URL="https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-mongodb-cdc/3.7.0-1.20/${JAR}"
curl --fail --silent --show-error --location --max-time 300 --retry 2 "$JAR_URL" -o "$RUN_DIR/connector.jar"

"${COMPOSE[@]}" up -d mongo
wait_for 90 "MongoDB $DB to accept connections" mongo_up
mongo_eval 'try { rs.status() } catch (e) { rs.initiate({_id:"rs0",members:[{_id:0,host:"mongo:27017"}]}) }' >/dev/null
wait_for 90 "MongoDB replica set rs0 to elect a primary" mongo_primary

# Seed the jarvis sample documents before the job starts (snapshot + delete phases).
mongo_eval "$(cat <<JS
const nodes = db.getSiblingDB("${DB}").${COLLECTION};
nodes.insertMany([
  {
    _id: ObjectId("${LIVE_ID}"),
    day: ISODate("2024-09-23T00:00:00Z"),
    times: [ISODate("2024-09-23T01:00:00Z"), ISODate("2024-09-23T02:00:00Z")],
    node_id: "node-jarvis-live",
    in_flow: [Long("11"), Long("22")],
    out_flow: [Long("33"), Long("44")]
  },
  {
    _id: ObjectId("${GONE_ID}"),
    day: ISODate("2024-09-24T00:00:00Z"),
    times: [ISODate("2024-09-24T01:00:00Z")],
    node_id: "node-jarvis-gone",
    in_flow: [Long("91"), Long("92")],
    out_flow: [Long("93"), Long("94")]
  }
]);
print("seeded=" + nodes.countDocuments({}));
JS
)"

"${COMPOSE[@]}" up -d jobmanager taskmanager
wait_for 120 "Flink REST endpoint jobmanager:8081" rest_ready

cat >"$RUN_DIR/job.sql" <<'SQL'
SET 'execution.runtime-mode' = 'streaming';
SET 'parallelism.default' = '1';
CREATE TABLE nodes (
  `_id` STRING,
  `day` TIMESTAMP(3),
  `times` ARRAY<TIMESTAMP(3)>,
  `node_id` STRING,
  `in_flow` ARRAY<BIGINT>,
  `out_flow` ARRAY<BIGINT>,
  PRIMARY KEY (`_id`) NOT ENFORCED
) WITH (
  'connector' = 'mongodb-cdc',
  'hosts' = 'mongo:27017',
  'database' = 'cdc_smoke',
  'collection' = 'nodes',
  'connection.options' = 'authSource=admin',
  'scan.startup.mode' = 'initial'
);
CREATE TABLE print_sink (
  `_id` STRING,
  `day` TIMESTAMP(3),
  `times` ARRAY<TIMESTAMP(3)>,
  `node_id` STRING,
  `in_flow` ARRAY<BIGINT>,
  `out_flow` ARRAY<BIGINT>
) WITH ('connector' = 'print');
INSERT INTO print_sink SELECT `_id`, `day`, `times`, `node_id`, `in_flow`, `out_flow` FROM nodes;
SQL

# Rendered print rows, i.e. BSON values as Flink sees them.
SNAPSHOT_LIVE="+I[${LIVE_ID}, 2024-09-23T00:00, [2024-09-23T01:00, 2024-09-23T02:00], node-jarvis-live, [11, 22], [33, 44]]"
SNAPSHOT_GONE="+I[${GONE_ID}, 2024-09-24T00:00, [2024-09-24T01:00], node-jarvis-gone, [91, 92], [93, 94]]"
INSERT_NEW="+I[${NEW_ID}, 2024-09-25T00:00, [2024-09-25T01:00], node-jarvis-new, [7, 8], [9, 10]]"
UPDATE_BEFORE="-U[${LIVE_ID}, 2024-09-23T00:00, [2024-09-23T01:00, 2024-09-23T02:00], node-jarvis-live, [11, 22], [33, 44]]"
UPDATE_AFTER="+U[${LIVE_ID}, 2024-09-23T00:00, [2024-09-23T03:00], node-jarvis-live, [55, 66], [77, 88]]"
DELETE_GONE="-D[${GONE_ID}, 2024-09-24T00:00, [2024-09-24T01:00], node-jarvis-gone, [91, 92], [93, 94]]"

"${COMPOSE[@]}" run -d --name "$SQL_CONTAINER" sql-client 'exec /opt/flink/bin/sql-client.sh -Drest.address=jobmanager -Drest.port=8081 -f /opt/job.sql' >/dev/null
wait_for 180 "the mongodb-cdc job to reach RUNNING" job_running

# 1) snapshot: both seeded documents, arrays included
wait_for 180 "snapshot row for ${LIVE_ID}" taskmanager_log_has "$SNAPSHOT_LIVE"
wait_for 60 "snapshot row for ${GONE_ID}" taskmanager_log_has "$SNAPSHOT_GONE"

# 2) insert while streaming
mongo_eval "$(cat <<JS
print("inserted=" + db.getSiblingDB("${DB}").${COLLECTION}.insertOne({
  _id: ObjectId("${NEW_ID}"),
  day: ISODate("2024-09-25T00:00:00Z"),
  times: [ISODate("2024-09-25T01:00:00Z")],
  node_id: "node-jarvis-new",
  in_flow: [Long("7"), Long("8")],
  out_flow: [Long("9"), Long("10")]
}).acknowledged);
JS
)"
wait_for 120 "inserted row ${NEW_ID} with its arrays" taskmanager_log_has "$INSERT_NEW"

# 3) update: Date arrays and long arrays both change
mongo_eval "$(cat <<JS
const nodes = db.getSiblingDB("${DB}").${COLLECTION};
const result = nodes.updateOne({_id: ObjectId("${LIVE_ID}")}, {\$set: {
  times: [ISODate("2024-09-23T03:00:00Z")],
  in_flow: [Long("55"), Long("66")],
  out_flow: [Long("77"), Long("88")]
}});
print("modified=" + result.modifiedCount);
printjson(nodes.findOne({_id: ObjectId("${LIVE_ID}")}, {_id: 0, in_flow: 1, out_flow: 1, times: 1}));
JS
)"
wait_for 120 "update after image for ${LIVE_ID}" taskmanager_log_has "$UPDATE_AFTER"

# 4) delete
mongo_eval "print(\"deleted=\" + db.getSiblingDB(\"${DB}\").${COLLECTION}.deleteOne({_id: ObjectId(\"${GONE_ID}\")}).deletedCount);"
wait_for 120 "delete row for ${GONE_ID}" taskmanager_log_has "$DELETE_GONE"

LOG="$RUN_DIR/taskmanager.log"
"${COMPOSE[@]}" logs --no-color taskmanager >"$LOG" 2>&1 || true

expect_row() {
  if ! grep -Fq -- "$2" "$LOG"; then
    {
      printf 'FAIL: expected %s, missing from %s:\n  %s\n' "$1" "$LOG" "$2"
      printf '%s\n' '--- rows observed ---'
      grep -E '(\+I|\+U|-U|-D)\[' "$LOG" || true
    } >&2
    exit 1
  fi
}

printf '%s\n' '--- MongoDB CDC 3.7 jarvis projection smoke evidence ---'
grep -E '(\+I|\+U|-U|-D)\[' "$LOG" || true
expect_row "snapshot row for the live node" "$SNAPSHOT_LIVE"
expect_row "snapshot row for the node deleted later" "$SNAPSHOT_GONE"
expect_row "streaming insert row" "$INSERT_NEW"
expect_row "update before image with old array values" "$UPDATE_BEFORE"
expect_row "update after image with new array values" "$UPDATE_AFTER"
expect_row "delete row with its array values" "$DELETE_GONE"
printf 'PASS: ObjectId, Date, array<Date>, ARRAY<BIGINT> verified for snapshot, insert, update and delete; isolated resources cleaned on exit\n'
