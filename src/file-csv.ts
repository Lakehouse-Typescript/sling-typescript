import type { Readable } from 'node:stream';
import { pipeline } from 'node:stream/promises';
import { parse } from 'csv-parse';
import type { Batch, Input, Row, Schema, SourceOptions, TargetOptions } from './types.js';
import { infer, json } from './values.js';

function delimiter(options: SourceOptions | TargetOptions): string {
  const value = options.delimiter ?? (options.format === 'tsv' ? '\t' : ',');
  if (!value || /["\r\n]/.test(value)) throw new Error('Invalid field delimiter');
  return value;
}

function generatedName(index: number) {
  return `col_${String(index + 1).padStart(3, '0')}`;
}

async function* records(
  stream: Readable,
  options: SourceOptions,
  signal: AbortSignal,
  schema: Schema,
  declared?: Record<string, string>,
): AsyncGenerator<Row> {
  const header = options.header !== false;
  const raw = new Set<number>();
  const parser = parse({
    bom: true,
    delimiter: delimiter(options),
    cast(value, context) {
      // Defer declared casts to projection so decimals and identifiers retain
      // their original digits until the requested conversion runs.
      if (context.records === 0 && declared) {
        const name = header ? value : generatedName(context.index);
        if (Object.hasOwn(declared, name) || Object.hasOwn(declared, '*')) raw.add(context.index);
      }
      if ((header && context.records === 0) || context.quoting) return value;
      if (value === options.null_if || (value === '' && options.empty_as_null !== false)) return null;
      return raw.has(context.index) ? value : infer(value);
    },
  });
  // The iterator receives parser and upstream errors. Settle the pipeline as well
  // on an early break (for example a source limit) to close the file promptly.
  const done = pipeline(stream, parser, { signal }).catch((error: unknown) => error);
  let columns: string[] | undefined;
  try {
    for await (const cells of parser) {
      if (!columns) {
        columns = header
          ? (cells as string[])
          : Array.from({ length: cells.length }, (_, i) => generatedName(i));
        if (columns.some((name) => !name.trim()) || new Set(columns).size !== columns.length) {
          throw new Error('CSV header requires unique, nonempty column names');
        }
        if (header) continue;
      }
      yield Object.fromEntries(columns.map((name, i) => [name, cells[i]]));
    }
    const error = await done;
    if (error) throw error;
  } finally {
    parser.destroy();
    await done;
  }
  if (columns && header && parser.info.records === 1) {
    for (const name of columns) schema[name] = 'string';
  }
}

export async function csvInput(
  stream: Readable,
  options: SourceOptions,
  signal: AbortSignal,
  columns?: Record<string, string>,
): Promise<Input> {
  const schema: Schema = Object.create(null);
  const rows = records(stream, options, signal, schema, columns);
  const first = await rows.next();
  if (first.done) return { rows: [], schema };
  const row = first.value;
  async function* replay() {
    try {
      yield row;
      yield* rows;
    } finally {
      await rows.return(undefined);
    }
  }
  return {
    rows: replay(),
    close: async () => {
      await rows.return(undefined);
    },
  };
}

function field(value: unknown, sep: string): string {
  if (value == null) return '';
  if (value instanceof Uint8Array) return field(Buffer.from(value).toString('base64'), sep);
  const text = typeof value === 'object' ? json(value) : String(value);
  // Quote strings that the CSV reader would otherwise infer as numbers or booleans.
  if (
    text.includes(sep) ||
    /["\r\n]/.test(text) ||
    (typeof value === 'string' && (text === '' || infer(text) !== text))
  ) {
    return '"' + text.replaceAll('"', '""') + '"';
  }
  return text;
}

export function* csvRows(batch: Batch, options: TargetOptions): Generator<string> {
  const sep = delimiter(options);
  const columns = Object.keys(batch.schema);
  if (options.header !== false && columns.length) {
    yield columns.map((name) => field(name, sep)).join(sep) + '\n';
  }
  for (const row of batch.rows()) {
    yield columns.map((name) => field(Object.hasOwn(row, name) ? row[name] : null, sep)).join(sep) + '\n';
  }
}
