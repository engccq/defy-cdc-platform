// Pure helpers for picking a PostgreSQL schema + table pair, shared by the task editor.
// The backend returns `{name, schema}` for PostgreSQL and `{name}` for MySQL/MongoDB.
export const DEFAULT_PG_SCHEMA = 'public';

export function tableLabel(table) {
  if (!table) return '';
  return table.schema ? `${table.schema}.${table.name}` : String(table.name ?? '');
}

// Selectable schemas: every schema present in the table list plus the currently selected one,
// so a task pointing at a schema without (yet) visible tables keeps its own value.
export function schemaNames(tables = [], ...preferred) {
  const names = new Set();
  for (const table of tables) if (table?.schema) names.add(table.schema);
  for (const name of preferred) if (name) names.add(name);
  return [...names].sort((left, right) => left.localeCompare(right));
}

// Keeps the schema stored on the task; only falls back to public (or the first schema) when it is gone.
export function defaultSchema(names = [], preferred) {
  if (preferred && names.includes(preferred)) return preferred;
  if (names.includes(DEFAULT_PG_SCHEMA)) return DEFAULT_PG_SCHEMA;
  return names[0] ?? null;
}

// Tables belonging to one schema. Entries without schema information (MySQL/MongoDB) match any schema.
export function tablesInSchema(tables = [], schema) {
  return tables.filter(table => !table?.schema || table.schema === schema);
}

// Schema persisted with the task; older tasks have no source_schema and keep the public default.
export function taskSchema(task) {
  return task?.source_schema || DEFAULT_PG_SCHEMA;
}

// Guards async schema lookups: a response is applied only when the selection is still the same.
export function sameSelection(request, current) {
  if (!request || !current) return false;
  return String(request.sourceId) === String(current.sourceId)
    && (request.table ?? null) === (current.table ?? null)
    && (request.schema ?? null) === (current.schema ?? null);
}
