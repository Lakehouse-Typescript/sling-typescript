import { randomUUID } from 'node:crypto';
import { createReadStream, createWriteStream } from 'node:fs';
import { mkdir, mkdtemp, open, rename, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { dirname, extname, join } from 'node:path';
import { Readable, pipeline as pipe } from 'node:stream';
import { pipeline } from 'node:stream/promises';
import { createGunzip, createGzip } from 'node:zlib';
import { csvInput, csvRows } from './file-csv.js';
import { jsonArray, jsonLines } from './file-json.js';
import { json } from './values.js';
import type { Batch, Format, Input, SourceOptions, TargetOptions } from './types.js';

function gzip(path: string) {
  return /\.(gz|gzip)$/i.test(path);
}

export function formatOf(path: string, format?: Format): Format {
  if (format) return format;
  const extension = extname(path.replace(/\.(gz|gzip)$/i, ''))
    .slice(1)
    .toLowerCase();
  switch (extension) {
    case '':
      return 'csv';
    case 'json':
    case 'ndjson':
    case 'jsonl':
    case 'jsonlines':
    case 'tsv':
    case 'csv':
    case 'parquet':
      return extension;
    default:
      throw new Error(`Unknown file extension .${extension}. Specify a format`);
  }
}

// Opening on the first read lets callers inspect an input and close it without
// racing an unhandled filesystem error.
async function* bytes(path: string, signal: AbortSignal) {
  signal.throwIfAborted();
  const stream = path === '-' ? process.stdin : createReadStream(path, { signal });
  if (gzip(path)) {
    const decoder = createGunzip();
    pipe(stream, decoder, () => {
      /* The iterator receives pipeline errors. */
    });
    yield* decoder;
  } else {
    yield* stream;
  }
}

async function parquet(path: string, signal: AbortSignal): Promise<Input> {
  const { readParquetFile } = await import('./parquet.js');
  if (path !== '-' && !gzip(path)) return readParquetFile(path, signal);
  // Parquet footer and column reads require a seekable source.
  const dir = await mkdtemp(join(tmpdir(), 'sling-parquet-'));
  const temp = join(dir, 'input.parquet');
  const clean = () => rm(dir, { recursive: true, force: true });
  try {
    await pipeline(bytes(path, signal), createWriteStream(temp), { signal });
    const input = await readParquetFile(temp, signal);
    return {
      ...input,
      async close() {
        try {
          await input.close?.();
        } finally {
          await clean();
        }
      },
    };
  } catch (error) {
    await clean();
    throw error;
  }
}

export async function readFileInput(
  path: string,
  options: SourceOptions,
  signal: AbortSignal,
  columns?: Record<string, string>,
): Promise<Input> {
  signal.throwIfAborted();
  const format = formatOf(path, options.format);
  if (format === 'parquet') return parquet(path, signal);
  const stream = Readable.from(bytes(path, signal), { objectMode: false, signal });
  if (format === 'csv' || format === 'tsv')
    return csvInput(stream, { ...options, format }, signal, columns);
  return {
    rows: format === 'json' ? jsonArray(stream) : jsonLines(stream),
    close: () => {
      stream.destroy();
    },
  };
}

function* textRows(batch: Batch, options: TargetOptions): Generator<string> {
  if (options.format === 'csv' || options.format === 'tsv') {
    yield* csvRows(batch, options);
  } else if (options.format === 'json') {
    let first = true;
    yield '[';
    for (const row of batch.rows()) {
      yield (first ? '' : ',') + json(row);
      first = false;
    }
    yield ']\n';
  } else {
    for (const row of batch.rows()) yield json(row) + '\n';
  }
}

async function* encode(batch: Batch, options: TargetOptions, signal: AbortSignal) {
  if (options.format === 'parquet') {
    const { encodeParquet } = await import('./parquet.js');
    yield* encodeParquet(batch, signal);
  } else {
    // Amortize stream and gzip overhead without buffering a file in memory.
    let chunk = '';
    for (const row of textRows(batch, options)) {
      chunk += row;
      if (chunk.length >= 65536) {
        signal.throwIfAborted();
        yield chunk;
        chunk = '';
      }
    }
    if (chunk) yield chunk;
  }
}

export async function publish(
  path: string,
  batch: Batch,
  options: TargetOptions,
  signal: AbortSignal,
  mode?: number,
): Promise<void> {
  signal.throwIfAborted();
  const source = encode(batch, { ...options, format: formatOf(path, options.format) }, signal);
  if (path === '-') {
    await pipeline(source, process.stdout, { signal, end: false });
    return;
  }
  const folder = dirname(path);
  await mkdir(folder, { recursive: true });
  const temp = join(folder, `.sling-${randomUUID()}.tmp`);
  const file = await open(temp, 'wx', mode == null ? 0o600 : mode & 0o777);
  try {
    const output = file.createWriteStream({ flush: true });
    if (gzip(path)) await pipeline(source, createGzip(), output, { signal });
    else await pipeline(source, output, { signal });
    signal.throwIfAborted();
    await rename(temp, path);
  } finally {
    await file.close();
    await rm(temp, { force: true });
  }
}
