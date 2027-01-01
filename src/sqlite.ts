import { fileIdentity, physicalPath } from './paths.js';
import { existsSync, mkdirSync } from 'node:fs';
import { dirname, resolve } from 'node:path';
import { createHash, randomUUID } from 'node:crypto';
import type { DatabaseSync, SQLInputValue } from 'node:sqlite';
import {
  definition,
  discoverNames,
  emptyAppend,
  textValue,
  hooks,
  insertSql,
  query,
  quote,
  schemaOf,
  scanWatermark,
  structure,
  tableName,
  upsertKeys,
} from './sql.js';
import { cursor, json, keyOf, normalize, parseJson, widen } from './values.js';
import type { Batch, Connector, DataType, Row, Schema, WriteContext } from './types.js';

const types = {
  integer: 'INTEGER',
  bigint: 'BIGINT',
  boolean: 'BOOLEAN',
  float: 'REAL',
  binary: 'BLOB',
  string: 'TEXT',
  json: 'JSON TEXT',
};

function dataType(type: string | null): DataType {
  if (!type) return 'string';
  if (/json/i.test(type)) return 'json';
  if (/bool/i.test(type)) return 'boolean';
  if (/bigint|int8/i.test(type)) return 'bigint';
  if (/int/i.test(type)) return 'integer';
  if (/real|float|double/i.test(type)) return 'float';
  if (/blob/i.test(type)) return 'binary';
  return 'string';
}

function name(object: string) {
  const target = tableName(object, 'main');
  if (target.schema.toLowerCase() !== 'main') throw new Error('SQLite accepts the main schema');
  return target;
}

function bind(value: unknown, type: DataType): SQLInputValue {
  if (value == null) return null;
  if (type === 'json') return json(value);
  if (type === 'string') return textValue(value);
  if (typeof value === 'boolean') return Number(value);
  if (
    typeof value === 'string' ||
    typeof value === 'number' ||
    typeof value === 'bigint' ||
    value instanceof Uint8Array
  )
    return value;
  throw new Error('Unsupported SQLite value for ' + type);
}

function decode(source: Row, schema: Schema): Row {
  return Object.fromEntries(
    Object.entries(source).map(([field, value]) => {
      const type = schema[field];
      if (type === 'boolean' && (value === 1n || value === 0n)) return [field, value === 1n];
      if (type === 'json' && typeof value === 'string') return [field, parseJson(value)];
      return [field, normalize(value)];
    }),
  );
}

function fields(db: DatabaseSync, table: string) {
  return db.prepare('SELECT name, type, pk FROM pragma_table_xinfo(?) ORDER BY cid').all(table) as {
    name: string;
    type: string;
    pk: number;
  }[];
}

function checkReferences(db: DatabaseSync, table: string) {
  // DROP TABLE performs an implicit DELETE in SQLite, including any cascades.
  const inbound = db
    .prepare(
      `SELECT 1 FROM sqlite_schema s JOIN pragma_foreign_key_list(s.name) fk
    WHERE s.type='table' AND fk."table" = ? COLLATE NOCASE LIMIT 1`,
    )
    .get(table);
  if (inbound) throw new Error('Cannot replace ' + quote(table) + ' while foreign keys reference it');
}

function widenTable(db: DatabaseSync, table: string, batch: Batch, context: WriteContext) {
  const incoming = batch.schema;
  const existing = fields(db, table);
  const primary = existing
    .filter((f) => f.pk)
    .sort((a, b) => a.pk - b.pk)
    .map((f) => f.name);
  const before = schemaOf(existing.map((f) => [f.name, dataType(f.type)]));
  const after = { ...before };
  let changed = false;
  for (const { name } of existing) {
    const current = before[name]!;
    const column = Object.keys(incoming).find((k) => k.toLowerCase() === name.toLowerCase());
    if (!column || batch.untyped?.(column)) continue;
    const updated = widen(current, incoming[column]!);
    // SQLite INTEGER is already 64-bit.
    if (updated === current || (current === 'integer' && updated === 'bigint')) continue;
    if (context.options.adjust_column_type === false)
      throw new Error('Type change for ' + quote(name) + ' requires adjust_column_type');
    changed = true;
    after[name] = updated;
  }
  if (!changed) return;
  const original = db
    .prepare("SELECT name,sql FROM sqlite_schema WHERE type='table' AND name=? COLLATE NOCASE")
    .get(table);
  const prefix = 'CREATE TABLE ' + quote(String(original?.name)) + ' ';
  // Rebuild only a table whose complete declaration we can reproduce.
  if (!original || original.sql !== prefix + definition(before, primary, types)) {
    throw new Error(
      'Adapt the existing SQLite declaration before changing column types in ' + quote(table),
    );
  }
  checkReferences(db, table);
  const restore = db
    .prepare(
      "SELECT sql FROM sqlite_schema WHERE tbl_name=? COLLATE NOCASE AND type IN ('trigger','index') AND sql IS NOT NULL",
    )
    .all(table);
  const temp = 'temp.' + quote('sling_' + randomUUID());
  const destination = '"main".' + quote(table);
  db.exec('CREATE TABLE ' + temp + ' AS SELECT * FROM ' + destination);
  db.exec('DROP TABLE ' + destination);
  db.exec(prefix + definition(after, primary, types));
  const insert = db.prepare(insertSql(destination, Object.keys(after), []));
  const source = db.prepare('SELECT * FROM ' + temp);
  source.setReadBigInts(true);
  for (const row of source.iterate()) {
    context.signal.throwIfAborted();
    const decoded = decode(row, before);
    insert.run(...Object.keys(after).map((k) => bind(decoded[k], after[k]!)));
  }
  db.exec('DROP TABLE ' + temp);
  for (const item of restore) db.exec(String(item.sql));
}

function updateTable(
  db: DatabaseSync,
  target: ReturnType<typeof name>,
  batch: Batch,
  context: WriteContext,
) {
  const { table, sql } = target;
  const { mode, options, signal } = context;
  const keys = upsertKeys(context);
  const columns = Object.keys(batch.schema);
  const ddl = structure(batch, context, types);
  schemaOf(Object.entries(batch.schema), true);
  if (mode === 'full-refresh') {
    checkReferences(db, table);
    db.exec('DROP TABLE IF EXISTS ' + sql);
  }
  const existing = fields(db, table);
  if (!existing.length) {
    db.exec('CREATE TABLE ' + sql + ' ' + ddl);
  } else {
    if (mode === 'truncate') {
      checkReferences(db, table);
      db.exec('DELETE FROM ' + sql);
    }
    if (batch.count || mode === 'definition-only') widenTable(db, table, batch, context);
    for (const column of columns) {
      const field = existing.find((f) => f.name.toLowerCase() === column.toLowerCase());
      const type = batch.schema[column]!;
      if (!field) {
        if (options.add_new_columns === false)
          throw new Error('New column ' + quote(column) + ' requires add_new_columns');
        db.exec('ALTER TABLE ' + sql + ' ADD COLUMN ' + quote(column) + ' ' + types[type]);
      }
    }
    const primary = existing
      .filter((f) => f.pk)
      .sort((a, b) => a.pk - b.pk)
      .map((f) => f.name);
    if (keys.length && json(keys) !== json(primary)) {
      // Existing user tables may have been created without a key constraint.
      const id = createHash('sha256')
        .update(json([table, keys]))
        .digest('hex')
        .slice(0, 24);
      db.exec(
        'CREATE UNIQUE INDEX IF NOT EXISTS "sling_' +
          id +
          '" ON ' +
          quote(table) +
          ' (' +
          keys.map(quote).join(', ') +
          ')',
      );
    }
  }
  if (mode === 'definition-only' || !batch.count) return;
  const actual = new Map(
    fields(db, table)
      .filter((f) => f.type)
      .map((f) => [f.name.toLowerCase(), dataType(f.type)]),
  );
  const statement = db.prepare(insertSql(sql, columns, keys));
  for (const row of batch.rows()) {
    signal.throwIfAborted();
    if (keys.length) keyOf(row, keys);
    statement.run(
      ...columns.map((column) =>
        bind(
          Object.hasOwn(row, column) ? row[column] : null,
          actual.get(column.toLowerCase()) ?? batch.schema[column]!,
        ),
      ),
    );
  }
}

export function sqlite(path: string): Connector {
  if (!path || path === ':memory:') throw new Error('Provide a persistent SQLite path');
  const file = resolve(path);
  async function open(readOnly: boolean) {
    const { DatabaseSync } = await import('node:sqlite');
    const db = new DatabaseSync(file, { readOnly });
    try {
      db.exec('PRAGMA busy_timeout = 5000; PRAGMA foreign_keys = ON');
      if (readOnly) db.exec('PRAGMA query_only = ON');
      return db;
    } catch (error) {
      db.close();
      throw error;
    }
  }
  return {
    get backingFile() {
      return fileIdentity(file);
    },
    identity(object) {
      const physical = physicalPath(file);
      return 'sqlite:' + physical + '#' + name(object).table.toLowerCase();
    },
    async discover(pattern, signal) {
      signal.throwIfAborted();
      const db = await open(true);
      try {
        const rows = db
          .prepare(
            "SELECT name FROM sqlite_schema WHERE type IN ('table', 'view') AND name NOT GLOB 'sqlite_*'",
          )
          .all();
        return discoverNames(
          pattern,
          rows.map((row) => ({ schema: 'main', name: String(row.name) })),
          'main',
        );
      } finally {
        db.close();
      }
    },
    async read(stream, context) {
      context.signal.throwIfAborted();
      const { text, values } = query(() => name(stream).sql, context, false);
      const db = await open(true);
      let closed = false;
      function close() {
        if (!closed) db.close();
        closed = true;
      }
      try {
        if (!/^(?:\s|--[^\n]*\n|\/\*[\s\S]*?\*\/)*(?:select|with|values)\b/i.test(text))
          throw new Error('Expected a read-only SQL query');
        const stmt = db.prepare(text);
        if (stmt.sourceSQL.trim() !== text.trim()) throw new Error('Expected a single SQL query');
        const schema = schemaOf(
          stmt.columns().map((c) => [c.name, dataType(c.type)]),
          true,
        );
        if (!Object.keys(schema).length) throw new Error('Expected a read-only SQL query');
        stmt.setReadBigInts(true);
        function* rows() {
          try {
            for (const row of stmt.iterate(...values)) {
              context.signal.throwIfAborted();
              yield decode(row, schema);
            }
          } finally {
            close();
          }
        }
        return { schema, rows: rows(), close };
      } catch (error) {
        close();
        throw error;
      }
    },
    async watermark(object, key, context) {
      context.signal.throwIfAborted();
      const target = name(object);
      if (!existsSync(file)) return;
      const db = await open(true);
      try {
        const columns = fields(db, target.table);
        if (!columns.length) return;
        const column = columns.find((field) => field.name.toLowerCase() === key.toLowerCase());
        if (!column) throw new Error('Missing update key ' + quote(key) + ' in ' + target.sql);
        if (dataType(column.type) === 'string') {
          const values = db.prepare('SELECT ' + quote(key) + ' AS value FROM ' + target.sql);
          values.setReadBigInts(true);
          return await scanWatermark(values.iterate(), context.signal);
        }
        const stmt = db.prepare('SELECT MAX(' + quote(key) + ') AS value FROM ' + target.sql);
        stmt.setReadBigInts(true);
        const value = stmt.get()?.value;
        return value == null ? undefined : cursor(value);
      } finally {
        db.close();
      }
    },
    async write(object, batch, context) {
      context.signal.throwIfAborted();
      if (emptyAppend(batch, context)) return;
      const { signal, options } = context;
      const target = name(object);
      const before = hooks(options.pre_sql, target.sql);
      const after = hooks(options.post_sql, target.sql);
      mkdirSync(dirname(file), { recursive: true });
      const db = await open(false);
      try {
        db.exec('BEGIN IMMEDIATE');
        try {
          for (const sql of before) db.exec(sql);
          updateTable(db, target, batch, context);
          for (const sql of after) db.exec(sql);
          signal.throwIfAborted();
          db.exec('COMMIT');
        } catch (error) {
          if (db.isTransaction) db.exec('ROLLBACK');
          throw error;
        }
      } finally {
        db.close();
      }
    },
  };
}
