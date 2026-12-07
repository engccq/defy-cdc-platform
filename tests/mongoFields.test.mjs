import test from 'node:test';
import assert from 'node:assert/strict';
import { mongoFields, buildTaskSql } from '../frontend/src/taskSql.mjs';

test('explicit jarvis projection is identical in both tables and insert', () => {
  const fields = mongoFields('day TIMESTAMP(3)\r\ntimes array<timestamp(3)>\nnode_id STRING\nin_flow ARRAY< BIGINT >\nout_flow ARRAY<BIGINT>');
  const sql = buildTaskSql({sourceType:'MONGODB', fields});
  const columns = ['`_id` STRING','`day` TIMESTAMP(3)','`times` ARRAY<TIMESTAMP(3)>','`node_id` STRING','`in_flow` ARRAY<BIGINT>','`out_flow` ARRAY<BIGINT>'].join(',\n  ');
  assert.equal(sql.split(columns).length - 1, 2);
  assert.ok(sql.endsWith('SELECT `_id`, `day`, `times`, `node_id`, `in_flow`, `out_flow` FROM source_table;'));
});
test('empty declaration preserves old template; malformed fields are rejected', () => {
  assert.deepEqual(mongoFields(), [{name:'_id',type:'STRING'}]);
  for (const invalid of ['_id STRING', 'x INT\nX BIGINT','x','x ARRAY<>','x ARRAY<BIGINT>;','x ARRAY<madeup>','bad-name STRING']) assert.throws(() => mongoFields(invalid));
});
