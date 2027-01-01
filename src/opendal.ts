import { createHash, randomUUID } from 'node:crypto';
import { createReadStream, createWriteStream } from 'node:fs';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import type { Readable } from 'node:stream';
import { pipeline } from 'node:stream/promises';
import { formatOf } from './file-io.js';
import { mapping, string } from './config.js';
import { files } from './files.js';
import type { Connector, Format, Row, StreamConfig, WriteContext } from './types.js';

interface Revision {
  version: string | null;
  etag: string | null;
  lastModified: string | null;
  contentLength: bigint | null;
  isFile(): boolean;
}
interface Entry {
  path(): string;
  metadata(): { isFile(): boolean };
}
interface Upload {
  signal: AbortSignal;
  ifVersionMatch?: string;
  ifMatch?: string;
  ifNotExists?: boolean;
}

/** The host supplies and owns an open opendal-typescript Operator. */
export interface OperatorLike {
  capability(): {
    readWithVersion: boolean;
    readWithIfMatch: boolean;
    writeWithIfVersionMatch: boolean;
    writeWithIfMatch: boolean;
    writeWithIfNotExists: boolean;
  };
  stat(key: string, options: { signal: AbortSignal }): Promise<Revision>;
  lister(
    root: string,
    options: { signal: AbortSignal; glob: string },
  ): Promise<AsyncIterable<Entry> & { close(): Promise<void> }>;
  createReadStream(
    key: string,
    options: { signal: AbortSignal; version?: string; ifMatch?: string },
  ): Promise<Readable>;
  writeStream(key: string, source: AsyncIterable<Uint8Array>, options: Upload): Promise<unknown>;
}

const operators = new WeakMap<OperatorLike, string>();

function relative(path: string) {
  const parts = path.split('/').filter((p) => p && p !== '.');
  if (parts.includes('..') || /[\\\0]/.test(path) || path.includes('://')) {
    throw new Error('Expected a relative OpenDAL path within the configured prefix');
  }
  return parts.join('/');
}

async function staging(key: string, format?: Format) {
  const name = 'object.' + (format ? 'data' : formatOf(key)) + (/\.(gz|gzip)$/i.test(key) ? '.gz' : '');
  const dir = await mkdtemp(join(tmpdir(), 'sling-opendal-'));
  return {
    local: files(dir),
    name,
    path: join(dir, name),
    close: () => rm(dir, { recursive: true, force: true }),
  };
}

async function* upload(path: string, signal: AbortSignal) {
  yield* createReadStream(path, { signal });
}

/** All stream and target names are relative to the selected operator prefix. */
export function opendal(operator: OperatorLike, prefix = ''): Connector {
  return storage(operator, prefix, new WeakMap());
}

type Revisions = WeakMap<WriteContext, { key: string; revision: Revision | undefined }>;

function validate(name: string, config: StreamConfig, role: 'source' | 'target') {
  if (!relative(name) || name.endsWith('/')) throw new Error('OpenDAL requires an object name');
  if (role === 'source') {
    if (config.sql || config.where) throw new Error('SQL queries and where require a SQL source');
    formatOf(name, config.source_options?.format);
  } else {
    if (config.target_options?.pre_sql || config.target_options?.post_sql)
      throw new Error('SQL hooks require a SQL target');
    formatOf(name, config.target_options?.format);
  }
}

function storage(operator: OperatorLike, prefix: string, observed: Revisions): Connector {
  const root = relative(prefix);
  const base = root ? root + '/' : '';
  const id = operators.get(operator) ?? randomUUID();
  operators.set(operator, id);

  function object(name: string) {
    const path = relative(name);
    if (!path || name.endsWith('/')) throw new Error('OpenDAL requires an object name');
    return base + path;
  }

  async function stat(key: string, signal: AbortSignal) {
    try {
      const current = await operator.stat(key, { signal });
      if (!current.isFile()) throw new Error('Expected an OpenDAL file');
      return current;
    } catch (error) {
      if ((error as { kind?: string }).kind === 'NotFound') return;
      throw error;
    }
  }

  async function download(key: string, path: string, signal: AbortSignal, before?: Revision) {
    const caps = operator.capability();
    const version =
      before?.version && caps.readWithVersion
        ? { version: before.version }
        : before?.etag && caps.readWithIfMatch
          ? { ifMatch: before.etag }
          : {};
    const stream = await operator.createReadStream(key, { signal, ...version });
    await pipeline(stream, createWriteStream(path, { flags: 'wx', mode: 0o600 }), { signal });
  }

  async function conditions(key: string, signal: AbortSignal, before?: Revision): Promise<Upload> {
    const caps = operator.capability();
    if (!before && caps.writeWithIfNotExists) return { signal, ifNotExists: true };
    if (before?.version && caps.writeWithIfVersionMatch) return { signal, ifVersionMatch: before.version };
    if (before?.etag && caps.writeWithIfMatch) return { signal, ifMatch: before.etag };
    // Filesystem operators lack a conditional replace. Detect changes up to the start of the upload.
    const current = await stat(key, signal);
    if (
      current?.version !== before?.version ||
      current?.etag !== before?.etag ||
      current?.lastModified !== before?.lastModified ||
      current?.contentLength !== before?.contentLength
    ) {
      throw new Error('OpenDAL object changed during transfer');
    }
    return { signal };
  }

  return {
    validate,
    identity: (name) => 'opendal:' + id + '/' + object(name),
    async discover(pattern, signal) {
      signal.throwIfAborted();
      const glob = relative(pattern.endsWith('/') ? pattern + '*' : pattern);
      const entries = await operator.lister(base || '/', { glob, signal });
      const result: string[] = [];
      try {
        for await (const entry of entries) {
          signal.throwIfAborted();
          const path = entry.path();
          if (path.startsWith(base) && entry.metadata().isFile()) result.push(path.slice(base.length));
        }
      } finally {
        await entries.close();
      }
      return result.sort();
    },
    async read(name, context) {
      const { signal, options } = context;
      signal.throwIfAborted();
      if (context.sql || context.where) throw new Error('SQL queries and where require a SQL source');
      const key = object(name);
      const stage = await staging(key, options.format);
      try {
        await download(key, stage.path, signal);
        const input = await stage.local.read!(stage.name, context);
        let closed = false;
        async function close() {
          if (closed) return;
          closed = true;
          try {
            await input.close?.();
          } finally {
            await stage.close();
          }
        }
        async function* rows() {
          try {
            yield* input.rows;
          } finally {
            await close();
          }
        }
        return { ...input, rows: rows(), close };
      } catch (error) {
        await stage.close();
        throw error;
      }
    },
    async watermark(name, column, context) {
      const { signal, options } = context;
      signal.throwIfAborted();
      const key = object(name);
      const revision = await stat(key, signal);
      observed.set(context, { key, revision });
      if (!revision) return;
      const stage = await staging(key, options.format);
      try {
        await download(key, stage.path, signal, revision);
        return await stage.local.watermark!(stage.name, column, context);
      } finally {
        await stage.close();
      }
    },
    async write(name, batch, context) {
      const { signal, options, mode } = context;
      signal.throwIfAborted();
      if (options.pre_sql || options.post_sql) throw new Error('SQL hooks require a SQL target');
      const key = object(name);
      const cached = observed.get(context);
      observed.delete(context);
      const revision =
        mode === 'full-refresh'
          ? undefined
          : cached?.key === key
            ? cached.revision
            : await stat(key, signal);
      if (revision && !batch.count && (mode === 'incremental' || mode === 'backfill')) return;
      const stage = await staging(key, options.format);
      try {
        if (revision) await download(key, stage.path, signal, revision);
        await stage.local.write!(stage.name, batch, context);
        signal.throwIfAborted();
        const guard = mode === 'full-refresh' ? { signal } : await conditions(key, signal, revision);
        await operator.writeStream(key, upload(stage.path, signal), guard);
      } finally {
        await stage.close();
      }
    },
  };
}

interface ManagedOperator extends OperatorLike {
  check(options: { signal: AbortSignal }): Promise<unknown>;
  close(): Promise<void>;
}

function scheme(value: string) {
  const name = value.toLowerCase();
  return name === 'gs' ? 'gcs' : name;
}

/** URI jobs own the operator. Downloads finish before a local input is returned. */
export function objectStore(config: Row): Connector {
  const { url, type, options = {} } = config;
  for (const key of Object.keys(config)) {
    if (!['url', 'type', 'options'].includes(key))
      throw new Error('Place storage setting "' + key + '" under options');
  }
  string(url, 'Object storage URL');
  string(type, 'Object storage type');
  mapping(options, 'Object storage options');
  const uri = new URL(url);
  const service = scheme(type);
  if (
    service !== scheme(uri.protocol.slice(0, -1)) ||
    !uri.host ||
    uri.username ||
    uri.password ||
    uri.hash
  )
    throw new Error('Use a matching storage URL with a bucket or container and separate credentials');
  for (const key of ['bucket', 'container', 'root']) {
    if (Object.hasOwn(options, key))
      throw new Error('Set the bucket or container and prefix in the storage URL');
  }
  const rawPath = decodeURIComponent(url.split(/[?#]/, 1)[0]!);
  if (rawPath.split(/[\\/]/).includes('..'))
    throw new Error('Expected an object storage URL within the configured prefix');
  const prefix = relative(decodeURIComponent(uri.pathname));
  const endpoint = options.endpoint ?? uri.searchParams.get('endpoint') ?? '';
  const account = options.account_name ?? uri.searchParams.get('account_name') ?? '';
  const domain = createHash('sha256')
    .update(JSON.stringify([service, endpoint, account, uri.host]))
    .digest('hex');
  const observed: Revisions = new WeakMap();
  async function use<T>(
    signal: AbortSignal,
    work: (storage: Connector, operator: ManagedOperator) => T | Promise<T>,
  ) {
    signal.throwIfAborted();
    const name = 'opendal-typescript';
    const module = await import(name).catch((error: NodeJS.ErrnoException) => {
      if (error.code === 'ERR_MODULE_NOT_FOUND' && error.message.includes("package '" + name + "'"))
        throw new Error('Install opendal-typescript and the storage SDK for ' + service, { cause: error });
      throw error;
    });
    const operator: ManagedOperator = module.Operator.fromUri(url, options);
    try {
      return await work(storage(operator, '', observed), operator);
    } finally {
      await operator.close();
    }
  }
  return {
    validate,
    identity: (name) => 'object:' + domain + '/' + relative(prefix + '/' + name),
    test: (signal) =>
      use(signal, async (_, operator) => {
        await operator.check({ signal });
      }),
    discover: (pattern, signal) => use(signal, (store) => store.discover!(pattern, signal)),
    read: (name, context) => use(context.signal, (store) => store.read!(name, context)),
    watermark: (name, key, context) => use(context.signal, (store) => store.watermark!(name, key, context)),
    write: (name, batch, context) => use(context.signal, (store) => store.write!(name, batch, context)),
  };
}
