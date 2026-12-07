import test from 'node:test';
import assert from 'node:assert/strict';
import { buildTaskSql } from '../frontend/src/taskSql.mjs';

const fields = [{ name: 'id', type: 'BIGINT' }, { name: 'name', type: 'STRING' }];

test('generates the complete MySQL to Iceberg SQL with quoted columns', () => {
  const sql = buildTaskSql({ sourceType: 'MYSQL', fields, primaryKeys: ['id'], mysqlServerId: 123, authenticated: true });
  assert.equal(sql, `CREATE TABLE source_table (\n  \`id\` BIGINT,\n  \`name\` STRING,\n  PRIMARY KEY (\`id\`) NOT ENFORCED\n) WITH (\n  'connector' = 'mysql-cdc',\n  'hostname' = '\${SOURCE_HOST}',\n  'port' = '\${SOURCE_PORT}',\n  'database-name' = '\${SOURCE_DATABASE}',\n  'table-name' = '\${SOURCE_TABLE}',\n  'server-id' = '123',\n  'username' = '\${SOURCE_USER}',\n  'password' = '\${SOURCE_PASSWORD}',\n  'scan.startup.mode' = 'initial'\n);\n\nCREATE DATABASE IF NOT EXISTS lake.\${TARGET_DATABASE};\nCREATE TABLE IF NOT EXISTS lake.\${TARGET_DATABASE}.\${TARGET_TABLE} (\n  \`id\` BIGINT,\n  \`name\` STRING,\n  PRIMARY KEY (\`id\`) NOT ENFORCED\n) WITH (\n  'format-version' = '2',\n  'write.upsert.enabled' = 'true',\n  'write.metadata.delete-after-commit.enabled' = 'true',\n  'write.metadata.previous-versions-max' = '100',\n  'write.parquet.compression-codec' = 'zstd'\n);\n\nINSERT INTO lake.\${TARGET_DATABASE}.\${TARGET_TABLE} SELECT \`id\`, \`name\` FROM source_table;`);
});

test('Mongo has only Mongo options and _id primary key', () => {
  const sql = buildTaskSql({ sourceType: 'MONGODB', fields: [{ name: '_id', type: 'STRING' }, { name: 'value', type: 'INT' }], mode: 'print' });
  assert.equal(sql, `CREATE TABLE source_table (\n  \`_id\` STRING,\n  \`value\` INT,\n  PRIMARY KEY (\`_id\`) NOT ENFORCED\n) WITH (\n  'connector' = 'mongodb-cdc',\n  'hosts' = '\${SOURCE_HOST}:\${SOURCE_PORT}',\n  'database' = '\${SOURCE_DATABASE}',\n  'collection' = '\${SOURCE_TABLE}',\n  'connection.options' = 'authSource=admin',\n  'scan.startup.mode' = 'initial'\n);\n\nCREATE TABLE print_sink (\n  \`_id\` STRING,\n  \`value\` INT,\n  PRIMARY KEY (\`_id\`) NOT ENFORCED\n) WITH ('connector' = 'print');\n\nINSERT INTO print_sink SELECT \`_id\`, \`value\` FROM source_table;`);
  assert.doesNotMatch(sql, /hostname|table-name/);
});

test('PostgreSQL uses pgoutput publication and omits startup mode', () => {
  const sql = buildTaskSql({ sourceType: 'POSTGRESQL', fields: [{ name: 'tenant_id', type: 'INT' }, ...fields], primaryKeys: ['tenant_id', 'id'], pgSlot: 'orders_slot', pgSchema: 'public', mode: 'custom', part: 'source' });
  assert.equal(sql, `CREATE TABLE source_table (\n  \`tenant_id\` INT,\n  \`id\` BIGINT,\n  \`name\` STRING,\n  PRIMARY KEY (\`tenant_id\`, \`id\`) NOT ENFORCED\n) WITH (\n  'connector' = 'postgres-cdc',\n  'hostname' = '\${SOURCE_HOST}',\n  'port' = '\${SOURCE_PORT}',\n  'database-name' = '\${SOURCE_DATABASE}',\n  'table-name' = '\${SOURCE_TABLE}',\n  'schema-name' = 'public',\n  'slot.name' = 'orders_slot',\n  'decoding.plugin.name' = 'pgoutput',\n  'debezium.publication.name' = 'orders_slot_pub',\n  'debezium.publication.autocreate.mode' = 'filtered'\n);`);
});

test('rejects invalid keys, unsafe SQL, unsupported PostgreSQL startup mode, and keyless Iceberg', () => {
  assert.throws(() => buildTaskSql({ sourceType: 'MYSQL', fields: [{ name: 'id', type: 'BIGINT' }, { name: 'id', type: 'STRING' }] }), /duplicate field/);
  assert.throws(() => buildTaskSql({ sourceType: 'MYSQL', fields, primaryKeys: ['missing'] }), /unknown primary key/);
  assert.throws(() => buildTaskSql({ sourceType: 'MYSQL', fields: [{ name: 'id; DROP TABLE x', type: 'BIGINT' }] }), /safe SQL identifier/);
  assert.throws(() => buildTaskSql({ sourceType: 'MYSQL', fields: [{ name: 'id', type: 'BIGINT; DROP TABLE x' }] }), /unsafe type/);
  assert.throws(() => buildTaskSql({ sourceType: 'MONGODB', fields: [{ name: '_id', type: 'STRING' }], primaryKeys: ['other'], mode: 'print' }), /unknown primary key/);
  assert.throws(() => buildTaskSql({ sourceType: 'MONGODB', fields: [{ name: '_id', type: 'STRING' }, { name: 'x', type: 'INT' }], primaryKeys: ['_id', 'x'], mode: 'print' }), /exactly _id/);
  assert.throws(() => buildTaskSql({ sourceType: 'POSTGRESQL', fields, primaryKeys: ['id'], pgSlot: 'slot', pgSchema: 'public', startupMode: 'initial', mode: 'custom', part: 'source' }), /does not support startupMode/);
  assert.throws(() => buildTaskSql({ sourceType: 'MYSQL', fields }), /Iceberg upsert requires/);
});
