import { fileIdentity } from './paths.js';
import { glob, lstat, opendir } from 'node:fs/promises';
import { resolve } from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { formatOf, publish, readFileInput } from './file-io.js';
import { Stage } from './stage.js';
import type { Batch, Connector, Cursor, Schema, TargetOptions, WriteContext } from './types.js';
import { compare, cursor, widen } from './values.js';

function local(name: string): string {
  if (/^file:\/\/\.\.?\//i.test(name)) return decodeURIComponent(name.slice(7));
  if (/^file:/i.test(name)) return fileURLToPath(name.replaceAll('?', '%3F').replaceAll('#', '%23'));
  if (/^[a-z][\w+.-]*:\/\//i.test(name)) throw new Error('Local files require a path or file:// URL');
  return name;
}

async function existing(path: string) {
  if (path === '-') return undefined;
  try {
    const info = await lstat(path);
    if (!info.isFile()) throw new Error('Expected a regular file as the destination');
    return info;
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code === 'ENOENT') return undefined;
    throw error;
  }
}

function incomingSchema(existing: Stage, batch: Batch, options: TargetOptions): Schema {
  const before = existing.schema;
  if (!Object.keys(before).length) return batch.schema;
  const incoming = { ...batch.schema };
  for (const [name, type] of Object.entries(incoming)) {
    if (!Object.hasOwn(before, name)) {
      if (options.add_new_columns === false)
        throw new Error(`New column "${name}" requires add_new_columns`);
    } else if (batch.untyped?.(name)) {
      incoming[name] = before[name]!;
    } else if (
      !existing.untyped(name) &&
      options.adjust_column_type === false &&
      widen(before[name]!, type) !== before[name]
    ) {
      throw new Error(`Type change for "${name}" requires adjust_column_type`);
    }
  }
  return incoming;
}

function previous(path: string, { options, signal }: WriteContext) {
  const format = formatOf(path, options.format);
  if ((format === 'csv' || format === 'tsv') && options.header === false) {
    throw new Error('Merging existing CSV or TSV files requires a header');
  }
  return readFileInput(path, options, signal);
}

async function watermark(path: string, key: string, context: WriteContext) {
  context.signal.throwIfAborted();
  if (path === '-') throw new Error('Incremental watermarks require a readable target file');
  if (!(await existing(path))) return undefined;
  const input = await previous(path, context);
  let max: Cursor | undefined;
  try {
    for await (const row of input.rows) {
      context.signal.throwIfAborted();
      if (!Object.hasOwn(row, key)) throw new Error(`Missing update key "${key}" in target file`);
      if (row[key] == null) continue;
      const value = cursor(row[key]);
      if (max === undefined || compare(value, max) > 0) max = value;
    }
  } finally {
    await input.close?.();
  }
  return max;
}

async function write(path: string, batch: Batch, context: WriteContext) {
  const { options, signal, mode, primaryKey } = context;
  signal.throwIfAborted();
  if (options.pre_sql || options.post_sql) throw new Error('SQL hooks require a SQL target');
  const info = await existing(path);
  if (mode === 'definition-only') batch = { schema: batch.schema, count: 0, rows: () => [] };
  if (!info || mode === 'full-refresh') {
    return publish(path, batch, options, signal, info?.mode);
  }
  const upsert = mode === 'incremental' || mode === 'backfill';
  if (upsert && !batch.count) return;
  const combined = new Stage(upsert ? primaryKey : []);
  try {
    const input = await previous(path, context);
    try {
      if (input.schema) combined.declare(input.schema);
      for await (const row of input.rows) {
        signal.throwIfAborted();
        combined.add(row);
      }
    } finally {
      await input.close?.();
    }
    const incoming = incomingSchema(combined, batch, options);
    if (mode === 'truncate') {
      return await publish(
        path,
        {
          count: batch.count,
          schema: { ...combined.schema, ...incoming },
          rows: () => batch.rows(),
        },
        options,
        signal,
        info.mode,
      );
    }
    if (upsert && combined.count) {
      const numeric = new Set(['integer', 'bigint', 'float']);
      for (const key of primaryKey) {
        const previousType = combined.schema[key]!;
        const nextType = batch.schema[key]!;
        if (previousType !== nextType && !(numeric.has(previousType) && numeric.has(nextType))) {
          throw new Error(`Primary key "${key}" changed type. Cast incoming keys to the target type`);
        }
      }
    }
    const retained =
      upsert && primaryKey.length
        ? Object.keys(combined.schema).filter((name) => !Object.hasOwn(batch.schema, name))
        : [];
    combined.declare(incoming);
    for (const row of batch.rows()) {
      signal.throwIfAborted();
      const prior = retained.length ? combined.get(row) : undefined;
      if (prior) {
        const fields = retained.filter((k) => Object.hasOwn(prior, k)).map((k) => [k, prior[k]]);
        combined.add({ ...Object.fromEntries(fields), ...row });
      } else {
        combined.add(row);
      }
    }
    await publish(path, combined, options, signal, info.mode);
  } finally {
    combined.close();
  }
}

/** Local paths resolve against root. The special stream "-" uses standard I/O. */
export function files(root: string): Connector {
  const base = resolve(local(root));
  const path = (name: string) => (name === '-' ? name : resolve(base, local(name)));
  return {
    validate(name, config, role) {
      const reading = role === 'source';
      formatOf(path(name), reading ? config.source_options?.format : config.target_options?.format);
      if (reading && (config.sql || config.where))
        throw new Error('SQL queries and where require a SQL source');
      if (!reading) {
        if (config.target_options?.pre_sql || config.target_options?.post_sql)
          throw new Error('SQL hooks require a SQL target');
        if (name === '-' && config.mode === 'incremental' && config.update_key)
          throw new Error('Incremental watermarks require a readable target file');
      }
    },
    async test(signal) {
      signal.throwIfAborted();
      await (await opendir(base)).close();
    },
    identity: (name) => (name === '-' ? 'stdio' : fileIdentity(path(name))),
    async discover(pattern, signal) {
      signal.throwIfAborted();
      const uri = /^file:/i.test(pattern);
      const names: string[] = [];
      const match = local(pattern);
      for await (const name of glob(match.endsWith('/') ? match + '*' : match, { cwd: base })) {
        signal.throwIfAborted();
        const absolute = resolve(base, name);
        if (!(await lstat(absolute)).isFile()) continue;
        const relative = match.startsWith('./') && !name.startsWith('./') ? './' + name : name;
        if (!uri) names.push(relative);
        else if (/^file:\/\/\.\.?\//i.test(pattern))
          names.push('file://' + relative.split('/').map(encodeURIComponent).join('/'));
        else names.push(pathToFileURL(absolute).href);
      }
      return names.sort();
    },
    async read(name, context) {
      if (context.sql || context.where) throw new Error('SQL queries and where require a SQL source');
      return readFileInput(path(name), context.options, context.signal, context.columns);
    },
    watermark: (name, key, context) => watermark(path(name), key, context),
    write: (name, batch, context) => write(path(name), batch, context),
  };
}
