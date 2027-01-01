import { open } from 'node:fs/promises';
import type { readParquetLayout } from 'parquet-typescript';
import type { Batch, DataType, Input, Row, Schema } from './types.js';
import { decodeVariant, encodeVariant, type Variant, type VariantInput } from 'iceberg-typescript/variant';
import { json, normalize, parseJson } from './values.js';

export const physicalType = {
  integer: 'int',
  bigint: 'long',
  float: 'double',
  boolean: 'boolean',
  string: 'string',
  json: 'variant',
  binary: 'binary',
} as const;

function storageValue(value: unknown, type: DataType, variant: boolean): unknown {
  if (value == null) return null;
  if (type === 'json') return variant ? encodeVariant(value as VariantInput) : json(value);
  if (type === 'string' && typeof value !== 'string') {
    if (value instanceof Uint8Array) return Buffer.from(value).toString('base64');
    return typeof value === 'object' ? json(value) : String(value);
  }
  return value;
}

export function* storageRows(batch: Batch, variant = true): Iterable<Row> {
  const columns = Object.entries(batch.schema);
  for (const input of batch.rows()) {
    const row: Row = Object.create(null);
    for (const [name, type] of columns) {
      const value = Object.hasOwn(input, name) ? input[name] : null;
      row[name] = storageValue(value, type, variant);
    }
    yield row;
  }
}

export async function* decodedRows(
  rows: AsyncIterable<Row>,
  schema: Schema,
  variants = new Set<string>(),
): AsyncIterable<Row> {
  for await (const row of rows) {
    for (const [key, value] of Object.entries(row)) {
      if (value == null) continue;
      if (variants.has(key)) row[key] = decodeVariant(value as Variant);
      else if (schema[key] === 'json' && typeof value === 'string') row[key] = parseJson(value);
      else if (value instanceof Map) row[key] = [...value];
      else if (typeof value === 'bigint') row[key] = normalize(value);
    }
    yield row;
  }
}

type Field = Awaited<ReturnType<typeof readParquetLayout>>['tree']['children'][number];

function logicalType({ element, children }: Field): DataType {
  const logical = element.logical_type?.type ?? element.converted_type;
  if (children.length || logical === 'JSON') return 'json';
  if (
    logical === 'ENUM' ||
    logical === 'STRING' ||
    logical === 'UTF8' ||
    logical === 'DECIMAL' ||
    logical === 'UUID'
  )
    return 'string';
  switch (element.type) {
    case 'BOOLEAN':
      return 'boolean';
    case 'INT32':
      return 'integer';
    case 'INT64':
    case 'INT96':
      return 'bigint';
    case 'DOUBLE':
    case 'FLOAT':
      return 'float';
    default:
      return 'binary';
  }
}

export async function readParquetFile(path: string, signal: AbortSignal): Promise<Input> {
  signal.throwIfAborted();
  const { readParquetLayout, streamParquet } = await import('parquet-typescript');
  const file = await open(path, 'r');
  try {
    const source = {
      size: (await file.stat()).size,
      async read(offset: number, length: number, request?: AbortSignal) {
        const bytes = Buffer.allocUnsafe(length);
        let done = 0;
        while (done < length) {
          signal.throwIfAborted();
          request?.throwIfAborted();
          const { bytesRead } = await file.read(bytes, done, length - done, offset + done);
          if (!bytesRead) throw new Error('Unexpected end of Parquet file');
          done += bytesRead;
        }
        return bytes;
      },
    };
    const { tree } = await readParquetLayout(source, { signal });
    const schema = Object.fromEntries(
      tree.children.map((field) => [field.element.name, logicalType(field)]),
    );
    const variants = new Set(
      tree.children
        .filter(({ element }) => element.logical_type?.type === 'VARIANT')
        .map(({ element }) => element.name),
    );
    return {
      schema,
      rows: decodedRows(streamParquet(source, { signal }), schema, variants),
      close: () => file.close(),
    };
  } catch (error) {
    await file.close();
    throw error;
  }
}

export async function* encodeParquet(batch: Batch, signal: AbortSignal): AsyncIterable<Uint8Array> {
  signal.throwIfAborted();
  const { writeParquetStream } = await import('parquet-typescript');
  const schema = Object.entries(batch.schema).map(([name, type]) => ({ name, type: physicalType[type] }));
  if (!schema.length) throw new Error('Parquet requires at least one column');
  yield* writeParquetStream(schema, storageRows(batch), { batchRows: 4096, signal });
}
