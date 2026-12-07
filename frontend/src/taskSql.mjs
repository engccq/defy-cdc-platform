const IDENTIFIER = /^[A-Za-z_][A-Za-z0-9_]*$/;
const SAFE_TYPE = /^(BOOLEAN|TINYINT|SMALLINT|INT|INTEGER|BIGINT|FLOAT|DOUBLE|DATE|TIME|TIMESTAMP(?:\(\d\))?|STRING|BYTES|DECIMAL\(\d{1,3},\d{1,3}\)|VARCHAR\(\d{1,6}\)|CHAR\(\d{1,6}\))$/i;

function identifier(value, label) {
  if (typeof value !== 'string' || !IDENTIFIER.test(value)) throw new TypeError(`${label} must be a safe SQL identifier`);
  return value;
}
function quoteIdentifier(value) { return `\`${value}\``; }
// Accept arrays of a validated scalar, not arbitrary SQL inside angle brackets.
function typeName(value, field) {
  const array = typeof value === 'string' && /^ARRAY\s*<\s*([^<>]+?)\s*>$/i.exec(value.trim());
  if (array && SAFE_TYPE.test(array[1])) return `ARRAY<${array[1].toUpperCase()}>`;
  if (typeof value !== 'string' || !SAFE_TYPE.test(value.trim())) throw new TypeError(`unsafe type for field ${field}`);
  return value.trim().toUpperCase();
}
export function mongoFields(text = '') {
  const fields = [{name: '_id', type: 'STRING'}];
  const seen = new Set(['_id']);
  for (const [i, line] of text.split('\n').entries()) {
    if (!line.trim()) continue;
    const match = /^(\S+)\s+(.+)$/.exec(line.trim());
    if (!match) throw new TypeError(`第 ${i + 1} 行应为：字段名 Flink类型`);
    const name = identifier(match[1], `第 ${i + 1} 行字段名`);
    if (seen.has(name.toLowerCase())) throw new TypeError(`重复字段：${name}（_id 已自动添加）`);
    seen.add(name.toLowerCase());
    fields.push({name, type: typeName(match[2], name)});
  }
  return fields;
}
function sqlString(value) { return `'${String(value).replaceAll("'", "''")}'`; }

function normalize(options = {}) {
  const sourceType = String(options.sourceType || '').toUpperCase();
  if (!['MYSQL', 'POSTGRESQL', 'POSTGRES', 'MONGODB', 'MONGO'].includes(sourceType)) throw new TypeError('sourceType must be MYSQL, POSTGRESQL, or MONGODB');
  if (!Array.isArray(options.fields) || options.fields.length === 0) throw new TypeError('fields must not be empty');
  const seen = new Set();
  const columns = options.fields.map(field => {
    if (!field || typeof field.name !== 'string') throw new TypeError('each field needs a name');
    const name = identifier(field.name, 'field name');
    if (seen.has(name)) throw new TypeError(`duplicate field: ${name}`);
    seen.add(name);
    return { name, type: typeName(field.type, name) };
  });
  let keys = options.primaryKeys == null ? [] : options.primaryKeys;
  if (typeof keys === 'string') keys = keys.split(',').map(value => value.trim()).filter(Boolean);
  if (!Array.isArray(keys)) throw new TypeError('primaryKeys must be an array or comma-separated string');
  if (keys.length === 0 && (sourceType === 'MONGODB' || sourceType === 'MONGO')) keys = ['_id'];
  const uniqueKeys = [...new Set(keys)];
  uniqueKeys.forEach(key => { identifier(key, 'primary key'); if (!seen.has(key)) throw new TypeError(`unknown primary key: ${key}`); });
  if ((sourceType === 'MONGODB' || sourceType === 'MONGO') && (uniqueKeys.length !== 1 || uniqueKeys[0] !== '_id')) throw new TypeError('MongoDB primary key must be exactly _id');
  const isPostgres = sourceType === 'POSTGRESQL' || sourceType === 'POSTGRES';
  if (isPostgres && options.startupMode !== undefined) throw new TypeError('PostgreSQL does not support startupMode in this generator');
  if (!isPostgres && options.startupMode !== undefined && !['initial', 'latest-offset'].includes(options.startupMode)) throw new TypeError('unsupported startupMode');
  return { ...options, sourceType, columns, keys: uniqueKeys, isPostgres };
}

function sourceSql(o) {
  const { sourceType, columns, keys } = o;
  const connector = sourceType === 'MYSQL' ? 'mysql-cdc' : o.isPostgres ? 'postgres-cdc' : 'mongodb-cdc';
  const body = columns.map(column => `  ${quoteIdentifier(column.name)} ${column.type}`).join(',\n');
  const primary = keys.length ? `,\n  PRIMARY KEY (${keys.map(quoteIdentifier).join(', ')}) NOT ENFORCED` : '';
  const options = [`  'connector' = ${sqlString(connector)}`];
  if (connector === 'mongodb-cdc') {
    options.push(`  'hosts' = ${sqlString('${SOURCE_HOST}:${SOURCE_PORT}')}`, `  'database' = ${sqlString('${SOURCE_DATABASE}')}`, `  'collection' = ${sqlString('${SOURCE_TABLE}')}`, `  'connection.options' = 'authSource=admin'`);
  } else {
    options.push(`  'hostname' = ${sqlString('${SOURCE_HOST}')}`, `  'port' = ${sqlString('${SOURCE_PORT}')}`, `  'database-name' = ${sqlString('${SOURCE_DATABASE}')}`, `  'table-name' = ${sqlString('${SOURCE_TABLE}')}`);
  }
  if (o.isPostgres) {
    if (!o.pgSchema) throw new TypeError('pgSchema is required for PostgreSQL');
    if (!o.pgSlot) throw new TypeError('pgSlot is required for PostgreSQL');
    options.push(`  'schema-name' = ${sqlString(o.pgSchema)}`, `  'slot.name' = ${sqlString(o.pgSlot)}`, `  'decoding.plugin.name' = 'pgoutput'`, `  'debezium.publication.name' = ${sqlString(o.pgSlot + '_pub')}`, `  'debezium.publication.autocreate.mode' = 'filtered'`);
  } else if (connector === 'mysql-cdc' && o.mysqlServerId !== undefined) {
    if (!Number.isInteger(o.mysqlServerId) || o.mysqlServerId < 1 || o.mysqlServerId > 2147483583) throw new TypeError('mysqlServerId must be a positive 32-bit integer');
    options.push(`  'server-id' = ${sqlString(o.mysqlServerId)}`);
  }
  if (o.authenticated) options.push(`  'username' = ${sqlString('${SOURCE_USER}')}`, `  'password' = ${sqlString('${SOURCE_PASSWORD}')}`);
  if (!o.isPostgres) options.push(`  'scan.startup.mode' = ${sqlString(o.startupMode || 'initial')}`);
  return `CREATE TABLE source_table (\n${body}${primary}\n) WITH (\n${options.join(',\n')}\n);`;
}

function sinkSql(o) {
  const columns = o.columns.map(column => `  ${quoteIdentifier(column.name)} ${column.type}`).join(',\n');
  const primary = o.keys.length ? `,\n  PRIMARY KEY (${o.keys.map(quoteIdentifier).join(', ')}) NOT ENFORCED` : '';
  if (o.mode === 'print') return `CREATE TABLE print_sink (\n${columns}${primary}\n) WITH ('connector' = 'print');`;
  if (o.keys.length === 0) throw new TypeError('Iceberg upsert requires at least one primary key');
  return `CREATE DATABASE IF NOT EXISTS lake.\${TARGET_DATABASE};\nCREATE TABLE IF NOT EXISTS lake.\${TARGET_DATABASE}.\${TARGET_TABLE} (\n${columns}${primary}\n) WITH (\n  'format-version' = '2',\n  'write.upsert.enabled' = 'true',\n  'write.metadata.delete-after-commit.enabled' = 'true',\n  'write.metadata.previous-versions-max' = '100',\n  'write.parquet.compression-codec' = 'zstd'\n);`;
}

export function buildTaskSql(options = {}) {
  const o = normalize(options);
  const mode = o.mode || 'iceberg';
  if (!['iceberg', 'print', 'custom'].includes(mode)) throw new TypeError('mode must be iceberg, print, or custom');
  const part = o.part || 'all';
  if (!['all', 'source', 'sink', 'insert'].includes(part)) throw new TypeError('part must be source, sink, insert, or all');
  if (mode === 'custom' && part !== 'source') throw new TypeError('custom mode only supports source');
  const source = sourceSql(o);
  if (part === 'source' || mode === 'custom') return source;
  if (part === 'sink') return sinkSql({ ...o, mode });
  if (part === 'insert') {
    const target = mode === 'print' ? 'print_sink' : 'lake.${TARGET_DATABASE}.${TARGET_TABLE}';
    return `INSERT INTO ${target} SELECT ${o.columns.map(column => quoteIdentifier(column.name)).join(', ')} FROM source_table;`;
  }
  return `${source}\n\n${sinkSql({ ...o, mode })}\n\n${buildTaskSql({ ...options, mode, part: 'insert' })}`;
}
