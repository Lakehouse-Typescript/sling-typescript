import { minimatch } from 'minimatch';
import { setImmediate as yieldLoop } from 'node:timers/promises';
import { compare, cursor, json } from './values.js';
import type { Batch, Cursor, DataType, Row, ReadContext, Schema, WriteContext } from './types.js';

// SQL text collations can put '9' after '10' and order UTC offsets by spelling.
// Compare a single streamed column with the same ordering used during ingestion.
export async function scanWatermark(rows: Iterable<Row> | AsyncIterable<Row>, signal: AbortSignal) {
  let maximum: Cursor | undefined;
  let count = 0;
  for await (const row of rows) {
    if (++count % 2048 === 0) await yieldLoop();
    signal.throwIfAborted();
    if (row.value == null) continue;
    const value = cursor(row.value);
    if (maximum === undefined || compare(value, maximum) > 0) maximum = value;
  }
  return maximum;
}

export function textValue(value: unknown): string {
  if (value instanceof Uint8Array) return Buffer.from(value).toString('base64');
  return typeof value === 'object' ? json(value) : String(value);
}

export function emptyAppend(batch: Batch, context: WriteContext) {
  return (
    batch.count === 0 &&
    !Object.keys(batch.schema).length &&
    ['incremental', 'backfill', 'append', 'snapshot'].includes(context.mode)
  );
}

export function quote(name: string): string {
  if (!name || name.includes('\0')) throw new Error('Expected a nonempty SQL identifier without NUL');
  return '"' + name.replaceAll('"', '""') + '"';
}

export function tableName(name: string, defaultSchema: string) {
  const parts: string[] = [];
  let rest = name;
  while (rest) {
    const field = /^(?:"((?:[^"]|"")*)"|([^.]+))(?=\.|$)/.exec(rest);
    if (!field) throw new Error('Invalid SQL object name');
    parts.push(field[1]?.replaceAll('""', '"') ?? field[2]!);
    rest = rest.slice(field[0].length + 1);
  }
  if (!parts.length || parts.length > 2 || name.endsWith('.')) throw new Error('Expected [schema.]table');
  const table = parts.pop()!;
  const schema = parts[0] ?? defaultSchema;
  return { schema, table, sql: quote(schema) + '.' + quote(table) };
}

export function discoverNames(
  pattern: string,
  tables: { schema: string; name: string }[],
  defaultSchema: string,
) {
  const qualified = pattern.includes('.');
  const show = (name: string) => (/[."]/.test(name) ? quote(name) : name);
  return tables
    .filter(({ schema }) => qualified || schema === defaultSchema)
    .map(({ schema, name }) => (qualified ? show(schema) + '.' : '') + show(name))
    .filter((name) => minimatch(name, pattern, { dot: true, nocomment: true, nonegate: true }))
    .sort();
}

export function query(table: () => string, context: ReadContext, postgres: boolean) {
  const source = context.sql?.trim().replace(/;\s*$/, '') || 'SELECT * FROM ' + table();
  const sql = context.where
    ? 'SELECT * FROM (\n' + source + '\n) AS sling_src WHERE ' + context.where
    : source;
  const values: (string | number | bigint | null)[] = [];
  function bind() {
    values.push(context.watermark ?? null);
    return postgres ? '$' + values.length : '?';
  }
  const text = sql.replace(
    /'\{incremental_value\}'|\{(incremental_value|incremental_where_cond|update_key)\}/g,
    (_, key) => {
      if (!key || key === 'incremental_value') return bind();
      if (!context.updateKey) throw new Error('SQL incremental conditions require update_key');
      const column = quote(context.updateKey);
      if (key === 'update_key') return column;
      return context.watermark === undefined ? '1=1' : column + ' > ' + bind();
    },
  );
  return { text, values };
}

// Keep transaction boundaries under the connector's control. Hooks may contain
// several statements, including quoted strings with semicolons.
export function hooks(sql: string | undefined, target: string, postgres = false) {
  if (!sql) return [];
  const text = sql.replace(/\{(?:object|object_name)\}/g, () => target);
  const statements: string[] = [];
  let start = 0;
  let first = '';
  for (let i = 0; i <= text.length; i++) {
    const char = text[i];
    if (char === ';' || i === text.length) {
      if (
        /^(?:begin|start|commit|end|rollback|abort|savepoint|release|prepare|attach|detach)$/i.test(first)
      ) {
        throw new Error('SQL hooks run inside the target transaction');
      }
      if (first) statements.push(text.slice(start, i));
      start = i + 1;
      first = '';
    } else if (text.startsWith('--', i)) {
      const newline = text.indexOf('\n', i + 2);
      i = newline < 0 ? text.length - 1 : newline;
    } else if (text.startsWith('/*', i)) {
      i = text.indexOf('*/', i + 2);
      if (i < 0) throw new Error('Unclosed SQL comment');
      i++;
    } else if (postgres && char === '$' && !/[a-z0-9_$]/i.test(text[i - 1] ?? '')) {
      const tag = /^\$(?:[a-z_][a-z0-9_]*)?\$/i.exec(text.slice(i))?.[0];
      if (!tag) continue;
      const end = text.indexOf(tag, i + tag.length);
      if (end < 0) throw new Error('Unclosed PostgreSQL dollar quote');
      i = end + tag.length - 1;
    } else if (char === "'" || char === '"' || (!postgres && (char === '`' || char === '['))) {
      const close = char === '[' ? ']' : char;
      while (++i < text.length) {
        if (text[i] !== close) continue;
        if (text[i + 1] !== close || char === '[') break;
        i++;
      }
      if (i === text.length) throw new Error('Unclosed SQL literal');
    } else if (!first && !/\s/.test(char!)) {
      first = /^[a-z]+/i.exec(text.slice(i))?.[0] ?? char!;
    }
  }
  return statements;
}

export function schemaOf(columns: [string, DataType][], sqlite = false): Schema {
  const names = new Set(columns.map(([name]) => (sqlite ? name.toLowerCase() : name)));
  if (names.size !== columns.length) throw new Error('Expected unique SQL column names');
  return Object.fromEntries(columns);
}

export function upsertKeys(context: WriteContext) {
  return context.mode === 'incremental' || context.mode === 'backfill' ? context.primaryKey : [];
}

export function structure(batch: Batch, context: WriteContext, types: Record<DataType, string>) {
  const primary = context.mode === 'snapshot' || context.mode === 'append' ? [] : context.primaryKey;
  return definition(batch.schema, primary, types);
}

export function definition(schema: Schema, primary: string[], types: Record<DataType, string>) {
  const columns = Object.keys(schema);
  if (!columns.length) throw new Error('A SQL table requires at least one column');
  if (primary.some((key) => !columns.includes(key)))
    throw new Error('Missing primary key column in SQL input');
  const definitions = columns.map(
    (col) => quote(col) + ' ' + types[schema[col]!] + (primary.includes(col) ? ' NOT NULL' : ''),
  );
  if (primary.length) definitions.push('PRIMARY KEY (' + primary.map(quote).join(', ') + ')');
  return '(' + definitions.join(', ') + ')';
}

export function insertSql(table: string, columns: string[], keys: string[], rows = 1, postgres = false) {
  const fields = columns.map(quote).join(', ');
  let index = 0;
  const values = Array.from(
    { length: rows },
    () => '(' + columns.map(() => (postgres ? '$' + ++index : '?')).join(', ') + ')',
  );
  const sql = 'INSERT INTO ' + table + ' (' + fields + ') VALUES ' + values.join(', ');
  if (!keys.length) return sql;
  const assignments = columns
    .filter((col) => !keys.includes(col))
    .map(quote)
    .map((col) => col + ' = excluded.' + col);
  return (
    sql +
    ' ON CONFLICT (' +
    keys.map(quote).join(', ') +
    ') DO ' +
    (assignments.length ? 'UPDATE SET ' + assignments.join(', ') : 'NOTHING')
  );
}
