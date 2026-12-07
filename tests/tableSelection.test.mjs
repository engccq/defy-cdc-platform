import test from 'node:test';
import assert from 'node:assert/strict';
import {
  DEFAULT_PG_SCHEMA, defaultSchema, sameSelection, schemaNames, tableLabel, tablesInSchema, taskSchema
} from '../frontend/src/tableSelection.mjs';

const tables = [
  { schema: 'public', name: 'orders' },
  { schema: 'analytics', name: 'orders' },
  { schema: 'analytics', name: 'order_items' }
];

test('same-name tables in different schemas are labelled and filtered apart', () => {
  assert.deepEqual(tables.map(tableLabel), ['public.orders', 'analytics.orders', 'analytics.order_items']);
  assert.deepEqual(tablesInSchema(tables, 'analytics').map(tableLabel), ['analytics.orders', 'analytics.order_items']);
  assert.deepEqual(tablesInSchema(tables, 'public').map(tableLabel), ['public.orders']);
  assert.deepEqual(tablesInSchema(tables, undefined), []);
});

test('MySQL tables without a schema key stay selectable', () => {
  const mysql = [{ name: 'orders' }, { name: 'order_items' }];
  assert.deepEqual(tablesInSchema(mysql, null), mysql);
  assert.deepEqual(mysql.map(tableLabel), ['orders', 'order_items']);
});

test('editing a task keeps its own schema and never silently falls back to public', () => {
  const names = schemaNames(tables, taskSchema({ source_schema: 'analytics' }));
  assert.deepEqual(names, ['analytics', 'public']);
  assert.equal(defaultSchema(names, taskSchema({ source_schema: 'analytics' })), 'analytics');
  // A schema with no visible table (yet) must still survive reopening the editor.
  assert.equal(defaultSchema(schemaNames(tables, 'archive'), 'archive'), 'archive');
});

test('default schema stays public for legacy tasks and falls back predictably', () => {
  assert.equal(taskSchema({}), DEFAULT_PG_SCHEMA);
  assert.equal(taskSchema(null), DEFAULT_PG_SCHEMA);
  assert.equal(taskSchema({ source_schema: 'analytics' }), 'analytics');
  const names = schemaNames(tables);
  assert.equal(defaultSchema(names), DEFAULT_PG_SCHEMA);
  assert.equal(defaultSchema(schemaNames([{ schema: 'sales', name: 'orders' }])), 'sales');
  assert.equal(defaultSchema([]), null);
});

test('stale schema responses are rejected when the selection moved on', () => {
  const request = { sourceId: 7, table: 'order_items', schema: 'analytics' };
  assert.equal(sameSelection(request, { sourceId: '7', table: 'order_items', schema: 'analytics' }), true);
  assert.equal(sameSelection(request, { sourceId: 7, table: 'order_items', schema: 'public' }), false);
  assert.equal(sameSelection(request, { sourceId: 7, table: 'orders', schema: 'analytics' }), false);
  assert.equal(sameSelection(request, { sourceId: 8, table: 'order_items', schema: 'analytics' }), false);
  assert.equal(sameSelection(request, { sourceId: 7, table: 'order_items' }), false);
  assert.equal(sameSelection(request, null), false);
  assert.equal(sameSelection({ sourceId: 7, table: 'orders' }, { sourceId: 7, table: 'orders' }), true);
});
