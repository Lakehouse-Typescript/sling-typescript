import { physicalPath } from './paths.js';
import { lstat, readdir } from 'node:fs/promises';
import { join } from 'node:path';
import { minimatch } from 'minimatch';
import type { LocalTable } from 'iceberg-typescript/table';
import { decodedRows, physicalType, storageRows } from './parquet.js';
import { compare, cursor } from './values.js';
import type {
  Batch,
  Connector,
  Cursor,
  DataType,
  ReadContext,
  Row,
  Schema,
  WriteContext,
} from './types.js';

export function checkRead(context: ReadContext) {
  context.signal.throwIfAborted();
  if (context.sql || context.where) throw new Error('sql and where require a SQL source');
}

export function checkWrite(context: WriteContext) {
  context.signal.throwIfAborted();
  if (context.options.pre_sql || context.options.post_sql)
    throw new Error('pre_sql and post_sql require a SQL target');
}

export async function maxCursor(rows: AsyncIterable<Row>, key: string): Promise<Cursor | undefined> {
  let maximum: Cursor | undefined;
  for await (const row of rows) {
    if (row[key] == null) continue;
    const value = cursor(row[key]);
    if (maximum === undefined || compare(value, maximum) > 0) maximum = value;
  }
  return maximum;
}

export function changes(schema: Schema, unknown: Set<string>, batch: Batch, context: WriteContext) {
  const add: string[] = [];
  const promote: string[] = [];
  for (const [name, type] of Object.entries(batch.schema)) {
    if (!Object.hasOwn(schema, name)) {
      if (context.options.add_new_columns === false)
        throw new Error('New column ' + name + ' requires add_new_columns');
      add.push(name);
    } else if (
      !batch.untyped?.(name) &&
      (unknown.has(name) || (schema[name] === 'integer' && type === 'bigint'))
    ) {
      if (context.options.adjust_column_type === false)
        throw new Error('Type change for ' + name + ' requires adjust_column_type');
      promote.push(name);
    }
  }
  return { add, promote };
}

export function lakeName(name: string) {
  const parts = name.split('.');
  if (parts.some((part) => !part.trim() || /[/\\\0]/.test(part))) {
    throw new Error('Expected a lake table name with optional dot-separated namespaces');
  }
  return parts;
}

function logicalType(type: unknown): DataType {
  if (typeof type !== 'string' || type === 'variant') return 'json';
  if (type === 'int' || type === 'date') return 'integer';
  if (type === 'long' || type.startsWith('time')) return 'bigint';
  if (type === 'double' || type === 'float') return 'float';
  if (type === 'boolean') return 'boolean';
  if (type === 'binary' || type.startsWith('fixed[')) return 'binary';
  return 'string';
}

function schemaOf(table: LocalTable): Schema {
  return Object.fromEntries(table.schema.fields.map(({ name, type }) => [name, logicalType(type)]));
}

async function directory(path: string) {
  try {
    const stat = await lstat(path);
    if (!stat.isDirectory()) throw new Error('Expected a lake directory at ' + path);
    return true;
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code === 'ENOENT') return false;
    throw error;
  }
}

async function isTable(path: string) {
  const metadata = join(path, 'metadata');
  return (
    (await directory(metadata)) &&
    (await readdir(metadata)).some(
      (name) => name === 'version-hint.text' || /^v\d+\..*metadata\./.test(name),
    )
  );
}

async function openTable(root: string, object: string) {
  let path = root;
  const parts = lakeName(object);
  for (const [index, part] of parts.entries()) {
    path = join(path, part);
    if (!(await directory(path))) return;
    if (await isTable(path)) {
      if (index < parts.length - 1) throw new Error('An existing Iceberg table cannot be a namespace');
      const { LocalTable } = await import('iceberg-typescript/table');
      return LocalTable.open(path);
    }
  }
  if ((await readdir(path)).length)
    throw new Error('Expected an Iceberg table or empty directory at ' + path);
}

// In v3 an all-null field can keep its identity when the first value arrives.
function fieldType(batch: Batch, name: string, version: number) {
  return version >= 3 && batch.untyped?.(name) ? 'unknown' : physicalType[batch.schema[name]!];
}

async function createTable(path: string, batch: Batch, signal: AbortSignal): Promise<LocalTable> {
  const { defineSchema, optional } = await import('iceberg-typescript');
  const { LocalTable } = await import('iceberg-typescript/table');
  const fields = Object.keys(batch.schema).map((name) => optional(name, fieldType(batch, name, 3)));
  if (!fields.length) throw new Error('A new Iceberg table requires at least one column');
  return LocalTable.create(path, defineSchema(fields), { formatVersion: 3, signal });
}

export function iceberg(root: string): Connector {
  const location = (name: string) => join(root, ...lakeName(name));
  return {
    identity: (name) => 'iceberg:' + physicalPath(location(name)),
    async discover(pattern, signal) {
      const names: string[] = [];
      async function walk(path: string, prefix: string) {
        signal.throwIfAborted();
        for (const entry of await readdir(path, { withFileTypes: true })) {
          if (!entry.isDirectory() || entry.name.includes('.')) continue;
          const child = join(path, entry.name);
          const name = prefix + entry.name;
          if (await isTable(child)) {
            if (minimatch(name, pattern, { nocomment: true, nonegate: true })) names.push(name);
          } else await walk(child, name + '.');
        }
      }
      await walk(root, '');
      return names.sort();
    },
    async read(stream, context) {
      checkRead(context);
      const table = await openTable(root, stream);
      if (!table) throw new Error('Iceberg table not found: ' + stream);
      const schema = schemaOf(table);
      const variants = new Set(table.schema.fields.filter((f) => f.type === 'variant').map((f) => f.name));
      return { schema, rows: decodedRows(table.scan({ signal: context.signal }), schema, variants) };
    },
    async watermark(object, key, { signal }) {
      signal.throwIfAborted();
      const table = await openTable(root, object);
      if (!table) return;
      if (!table.schema.fields.some((f) => f.name === key))
        throw new Error('Missing update key ' + key + ' in ' + object);
      return maxCursor(table.scan({ columns: [key], signal }), key);
    },
    async write(object, batch, context) {
      checkWrite(context);
      const { mode, signal, primaryKey } = context;
      const table = (await openTable(root, object)) ?? (await createTable(location(object), batch, signal));
      const unknown = new Set(table.schema.fields.filter((f) => f.type === 'unknown').map((f) => f.name));
      const { add, promote } = changes(schemaOf(table), unknown, batch, context);
      // The schema and data become visible through the same metadata pointer.
      await table.transaction(
        async (tx) => {
          if (add.length || promote.length) {
            await tx.table.updateSchema(
              (edit) => {
                for (const column of add)
                  edit.addColumn(column, fieldType(batch, column, table.metadata['format-version']));
                for (const column of promote)
                  edit.updateColumn(column, physicalType[batch.schema[column]!]);
              },
              { signal },
            );
          }
          if (mode === 'definition-only') return;
          const rows = storageRows(batch);
          if (mode === 'full-refresh' || mode === 'truncate') {
            await tx.table.replacePartitions(rows, { overwriteByRowFilter: true, signal });
          } else if (batch.count && primaryKey.length && (mode === 'incremental' || mode === 'backfill')) {
            await tx.table.mergeInto(rows, { keys: primaryKey, signal });
          } else if (batch.count) await tx.table.append(rows, { signal });
        },
        { signal },
      );
    },
  };
}
