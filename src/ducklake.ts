import { fileIdentity, physicalPath } from './paths.js';
import { existsSync } from 'node:fs';
import { mkdir } from 'node:fs/promises';
import { dirname } from 'node:path';
import { minimatch } from 'minimatch';
import { changes, checkRead, checkWrite, lakeName, maxCursor } from './lake.js';
import { decodedRows, storageRows } from './parquet.js';
import { Stage } from './stage.js';
import type { Batch, Connector, DataType, Row, Schema, WriteContext } from './types.js';

// Keep the optional peer out of the public declarations.
interface Column {
  name: string;
  type: string;
}
interface Catalog {
  listSchemas(): Promise<{ name: string }[]>;
  listTables(schema: string): Promise<{ name: string }[]>;
}
interface Transaction extends Catalog {
  createSchema(name: string): Promise<void>;
  getTable(name: string): Promise<{ columns: Column[] }>;
  createTable(name: string, columns: Column[]): Promise<void>;
  addColumn(name: string, column: Column): Promise<void>;
  promoteColumn(name: string, column: string, type: string): Promise<void>;
  delete(name: string, test: (row: Row) => boolean): Promise<void>;
  appendStream(name: string, rows: Iterable<Row>, options: { signal: AbortSignal }): Promise<void>;
}
interface Lake extends Catalog {
  pinTable(name: string): Promise<{
    columns: Column[];
    scan(options: { signal: AbortSignal; columns?: string[] }): AsyncIterable<Row>;
  }>;
  transaction(work: (tx: Transaction) => Promise<void>, options: { message: string }): Promise<unknown>;
  close(): Promise<void>;
}

async function open(catalog: string, readOnly: boolean): Promise<Lake> {
  const name = 'ducklake-typescript';
  const module = await import(name).catch((error: NodeJS.ErrnoException) => {
    if (error.code === 'ERR_MODULE_NOT_FOUND' && error.message.includes("package '" + name + "'")) {
      throw new Error('Install the optional ducklake-typescript package to use DuckLake', { cause: error });
    }
    throw error;
  });
  if (!readOnly) await mkdir(dirname(catalog), { recursive: true });
  return module.DuckLake.open({ catalog, readOnly });
}

const types = {
  integer: 'int32',
  bigint: 'int64',
  float: 'float64',
  boolean: 'boolean',
  string: 'varchar',
  json: 'json',
  binary: 'blob',
};

function dataType(type: string): DataType {
  if (type === 'json' || type === 'boolean') return type;
  if (type === 'blob') return 'binary';
  if (/^(u?int64|time)/.test(type)) return 'bigint';
  if (/^(u?int|date)/.test(type)) return 'integer';
  if (type.startsWith('float')) return 'float';
  return 'string';
}

function schemaOf(columns: Column[]): Schema {
  return Object.fromEntries(columns.map(({ name, type }) => [name, dataType(type)]));
}

function fold(name: string) {
  return name.replace(/[A-Z]/g, (c) => c.toLowerCase());
}

function split(name: string) {
  const parts = lakeName(name);
  const table = parts.pop()!;
  return { schema: parts.join('.') || 'main', table };
}

async function exists(catalog: Catalog, object: string, create?: (name: string) => Promise<void>) {
  const { schema, table } = split(object);
  const known = new Set((await catalog.listSchemas()).map((s) => fold(s.name)));
  if (!known.has(fold(schema))) {
    if (create) {
      let parent = '';
      for (const part of schema.split('.')) {
        parent += (parent ? '.' : '') + part;
        if (!known.has(fold(parent))) await create(parent);
      }
    }
    return false;
  }
  return (await catalog.listTables(schema)).some((t) => fold(t.name) === fold(table));
}

async function merge(
  tx: Transaction,
  name: string,
  batch: Batch,
  context: WriteContext,
  existing: Column[],
) {
  const keys = context.primaryKey;
  // Engine batches have a disk-backed key index. Index custom batches on demand.
  const index = batch.get ? undefined : new Stage(keys);
  // Preserve fields omitted from the projection. Explicit nulls still overwrite old values.
  const partial = existing.some((column) => !Object.hasOwn(batch.schema, column.name));
  const previous = partial ? new Stage(keys) : undefined;
  try {
    if (index) {
      for (const row of batch.rows()) {
        context.signal.throwIfAborted();
        index.add(row);
      }
    }
    const lookup = index ?? batch;
    await tx.delete(name, (row) => {
      context.signal.throwIfAborted();
      if (!lookup.get!(row)) return false;
      previous?.add(row);
      return true;
    });
    function* replacements() {
      for (const row of storageRows(batch, false)) {
        const original = previous?.get(row);
        yield original ? { ...original, ...row } : row;
      }
    }
    await tx.appendStream(name, replacements(), { signal: context.signal });
    context.signal.throwIfAborted();
  } finally {
    previous?.close();
    index?.close();
  }
}

async function write(tx: Transaction, name: string, batch: Batch, context: WriteContext) {
  const { mode, signal, primaryKey } = context;
  const columns = Object.entries(batch.schema).map(([name, type]) => ({
    name,
    type: batch.untyped?.(name) ? 'null' : types[type],
  }));
  if (!(await exists(tx, name, (parent) => tx.createSchema(parent)))) {
    await tx.createTable(name, columns);
  } else {
    const table = await tx.getTable(name);
    const unknown = new Set(
      table.columns.filter((column) => column.type === 'null').map((column) => column.name),
    );
    const { add, promote } = changes(schemaOf(table.columns), unknown, batch, context);
    for (const column of columns) if (add.includes(column.name)) await tx.addColumn(name, column);
    for (const column of promote) await tx.promoteColumn(name, column, types[batch.schema[column]!]);
    if (mode === 'full-refresh' || mode === 'truncate') {
      await tx.delete(name, () => {
        signal.throwIfAborted();
        return true;
      });
    } else if (batch.count && primaryKey.length && (mode === 'incremental' || mode === 'backfill')) {
      return merge(tx, name, batch, context, table.columns);
    }
  }
  if (batch.count && mode !== 'definition-only') {
    await tx.appendStream(name, storageRows(batch, false), { signal });
  }
  signal.throwIfAborted();
}

export function ducklake(path: string): Connector {
  return {
    get backingFile() {
      return fileIdentity(path);
    },
    identity(name) {
      const { schema, table } = split(name);
      const physical = physicalPath(path);
      return 'ducklake:' + physical + '#' + fold(schema + '.' + table);
    },
    async discover(pattern, signal) {
      signal.throwIfAborted();
      const lake = await open(path, true);
      try {
        const names: string[] = [];
        for (const { name: schema } of await lake.listSchemas()) {
          signal.throwIfAborted();
          for (const { name } of await lake.listTables(schema)) {
            const qualified = schema === 'main' && !pattern.includes('.') ? name : schema + '.' + name;
            if (minimatch(qualified, pattern, { nocomment: true, nonegate: true })) names.push(qualified);
          }
        }
        return names.sort();
      } finally {
        await lake.close();
      }
    },
    async read(name, context) {
      checkRead(context);
      const lake = await open(path, true);
      try {
        const table = await lake.pinTable(name);
        const schema = schemaOf(table.columns);
        return {
          schema,
          rows: decodedRows(table.scan({ signal: context.signal }), schema),
          close: () => lake.close(),
        };
      } catch (error) {
        await lake.close();
        throw error;
      }
    },
    async watermark(name, key, { signal }) {
      signal.throwIfAborted();
      if (!existsSync(path)) return;
      const lake = await open(path, true);
      try {
        if (!(await exists(lake, name))) return;
        const table = await lake.pinTable(name);
        if (!table.columns.some((c) => c.name === key))
          throw new Error('Missing update key ' + key + ' in ' + name);
        return await maxCursor(table.scan({ columns: [key], signal }), key);
      } finally {
        await lake.close();
      }
    },
    async write(name, batch, context) {
      checkWrite(context);
      const lake = await open(path, false);
      try {
        await lake.transaction((tx) => write(tx, name, batch, context), {
          message: 'Sling ' + context.mode + ' ' + name,
        });
      } finally {
        await lake.close();
      }
    },
  };
}
