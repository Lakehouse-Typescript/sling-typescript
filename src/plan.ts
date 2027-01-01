import { basename, dirname, extname, resolve } from 'node:path';
import { readFile } from 'node:fs/promises';
import { fileURLToPath } from 'node:url';
import { minimatch } from 'minimatch';
import { list, mergeConfig, string, validateReplication } from './config.js';
import { connect } from './connections.js';
import { projection } from './transform.js';
import type { Connector, PlannedStream, Replication, RunOptions, StreamConfig } from './types.js';

export interface Work {
  task: PlannedStream;
  config: StreamConfig;
  identity?: string;
}

export function intSetting(value: unknown, label: string, min: number, max: number) {
  const number = Number(value);
  if (!Number.isSafeInteger(number) || number < min || number > max)
    throw new Error(`${label} must be an integer from ${min} to ${max}`);
  return number;
}

function wild(name: string) {
  return /[?*]/.test(name) || name.endsWith('/');
}
function matches(value: string, pattern: string) {
  return value === pattern || minimatch(value, pattern, { dot: true, nocomment: true, nonegate: true });
}

function render(template: string, name: string, date: Date, env: Record<string, unknown>) {
  const file = basename(name).replace(/\.(gz|gzip)$/i, '');
  const ext = extname(file);
  const parts = name.split(/\.(?=(?:[^"]*"[^"]*")*[^"]*$)/);
  const unquote = (s: string) => s.replace(/^"|"$/g, '').replaceAll('""', '"');
  const iso = date.toISOString();
  const tokens: Record<string, string> = {
    stream_name: name,
    stream_table: unquote(parts.pop()!),
    stream_schema: unquote(parts.join('.')),
    stream_file_name: basename(file, ext),
    stream_file_folder: basename(dirname(name)),
    stream_file_ext: ext.slice(1),
    stream_file_path: name,
    YYYY: iso.slice(0, 4),
    MM: iso.slice(5, 7),
    DD: iso.slice(8, 10),
    HH: iso.slice(11, 13),
    mm: iso.slice(14, 16),
    ss: iso.slice(17, 19),
    run_timestamp: iso.slice(0, 19).replace(/[-T]/g, '_').replaceAll(':', ''),
  };
  return template.replace(/\{([\w]+)\}/g, (_, key: string) => {
    const base = key.replace(/_(upper|lower)$/, '');
    if (!Object.hasOwn(tokens, base)) {
      if (Object.hasOwn(env, key)) return String(env[key]);
      throw new Error(`Unknown object variable {${key}}`);
    }
    const value = tokens[base]!;
    if (key.endsWith('_upper')) return value.toUpperCase();
    if (key.endsWith('_lower')) return value.toLowerCase();
    return value;
  });
}

function selected(patterns: string[], name: string, config: StreamConfig) {
  const test = (pattern: string) =>
    pattern.startsWith('tag:') ? config.tags?.includes(pattern.slice(4)) : matches(name, pattern);
  const include = patterns.filter((p) => !p.startsWith('-'));
  return (
    (!include.length || include.some(test)) && !patterns.some((p) => p.startsWith('-') && test(p.slice(1)))
  );
}

async function expandStreams(job: Replication, source: Connector, patterns: string[], signal: AbortSignal) {
  const entries = Object.entries(job.streams).map(([pattern, stream]) => ({
    pattern,
    config: mergeConfig(job.defaults, stream),
  }));
  const isWild = source.wildcard ?? wild;
  const explicit = new Set(entries.filter((e) => !isWild(e.pattern)).map((e) => e.pattern));
  const deny = entries.filter((e) => e.config.disabled).map((e) => e.pattern);
  const used = new Set<string>();
  const streams: { name: string; inputs: string[]; config: StreamConfig }[] = [];
  for (const { pattern, config } of entries) {
    signal.throwIfAborted();
    if (config.disabled) continue;
    const glob = isWild(pattern);
    if (glob && config.sql) throw new Error('Custom SQL requires an explicit stream name');
    if (glob && !source.discover) throw new Error('This source does not support wildcard discovery');
    const names = glob ? (await source.discover!(pattern, signal)).sort() : [pattern];
    if (!names.length) throw new Error(`No source streams match "${pattern}"`);
    const inputs: string[] = [];
    for (const name of names) {
      if (used.has(name) || (glob && explicit.has(name)) || deny.some((p) => matches(name, p))) continue;
      used.add(name);
      if (selected(patterns, name, config)) inputs.push(name);
    }
    if (config.single && inputs.length) streams.push({ name: pattern, inputs, config });
    else for (const name of inputs) streams.push({ name, inputs: [name], config });
  }
  if (patterns.length && !streams.length) throw new Error('Stream selection matched no enabled streams');
  return streams;
}

export interface Execution {
  source: Connector;
  target: Connector;
  signal: AbortSignal;
  work: Work[];
  env: Record<string, unknown>;
  now: Date;
  threads: number;
  retries: number;
}
export async function prepare(job: Replication, options: RunOptions): Promise<Execution> {
  validateReplication(job);
  const env = { ...(options.env ?? process.env), ...job.env };
  const settings = {
    ...options,
    connections: { ...job.connections, ...options.connections },
    env: Object.fromEntries(
      Object.entries(env).map(([k, v]) => [k, v === undefined ? undefined : String(v)]),
    ),
  };
  const signal = options.signal ?? new AbortController().signal;
  signal.throwIfAborted();
  const source = connect(job.source, settings),
    target = connect(job.target, settings);
  if (!source.read) throw new Error('Connection does not support reading');
  if (!target.write) throw new Error('Connection does not support writing');
  const threads = intSetting(options.threads ?? env.SLING_THREADS ?? 1, 'threads', 1, 128);
  const retries = intSetting(options.retries ?? env.SLING_RETRIES ?? 0, 'retries', 0, 100);
  const patterns = options.streams === undefined ? [] : list(options.streams, 'streams');
  const streams = await expandStreams(job, source, patterns, signal);
  const now = options.now?.() ?? new Date();
  const reserved = new Set<string>();
  const inputs = new Set<string>();
  if (source.backingFile) inputs.add(source.backingFile);
  const work: Work[] = [];
  for (const { name, inputs: names, config } of streams) {
    if (config.sql && /^file:\/\//i.test(config.sql)) {
      const file = /^file:\/\/\.\.?\//i.test(config.sql)
        ? resolve(options.cwd ?? process.cwd(), decodeURIComponent(config.sql.slice(7)))
        : fileURLToPath(config.sql);
      config.sql = await readFile(file, { encoding: 'utf8', signal });
      string(config.sql, 'SQL query file');
    }
    const project = projection(config);
    const mode = config.mode ?? 'full-refresh';
    const object = render(config.object ?? '{stream_name}', name, now, job.env ?? {});
    string(object, 'target object');
    if (wild(object)) throw new Error('Use a distinct target object or a file name template');
    const primaryKey = config.primary_key
      ? list(config.primary_key, 'primary_key').map(project.nameOf)
      : [];
    if (new Set(primaryKey).size !== primaryKey.length)
      throw new Error('Duplicate primary key after column casing');
    const task: PlannedStream = { stream: name, inputs: names, object, mode, primaryKey };
    if (config.update_key) task.updateKey = project.nameOf(config.update_key);
    if (mode === 'incremental' && task.updateKey && !target.watermark)
      throw new Error('Incremental update_key requires a target watermark reader');
    for (const input of names) source.validate?.(input, config, 'source');
    target.validate?.(object, config, 'target');
    const identity = target.identity?.(object);
    const dest = identity ?? object;
    if (reserved.has(dest))
      throw new Error(`Multiple streams target "${object}". Set single: true or use a template`);
    reserved.add(dest);
    if (!config.sql && source.identity) for (const input of names) inputs.add(source.identity(input));
    work.push({ task, config, ...(identity ? { identity } : {}) });
  }
  if (target.backingFile && inputs.has(target.backingFile) && source.backingFile !== target.backingFile)
    throw new Error('The target database file is also an input');
  for (const { task, identity } of work) {
    if (identity && identity !== 'stdio' && inputs.has(identity))
      throw new Error(`Target "${task.object}" is also a source. Choose a separate destination`);
  }
  return { source, target, signal, work, env, now, threads, retries };
}

export async function planReplication(
  job: Replication,
  options: RunOptions = {},
): Promise<PlannedStream[]> {
  return (await prepare(job, options)).work.map((w) => w.task);
}
