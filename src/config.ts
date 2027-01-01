import { readFile } from 'node:fs/promises';
import { parseDocument, visit } from 'yaml';
import type { Connection, Mode, Replication, Row, StreamConfig } from './types.js';
import { compare, cursor } from './values.js';

const modes: Mode[] = [
  'full-refresh',
  'incremental',
  'truncate',
  'backfill',
  'snapshot',
  'definition-only',
  'append',
];
const formats = ['csv', 'tsv', 'json', 'jsonl', 'jsonlines', 'ndjson', 'parquet'];

export function mapping(value: unknown, label: string): asserts value is Row {
  if (value === null || typeof value !== 'object' || Array.isArray(value)) {
    throw new Error(`${label} must be a mapping`);
  }
}

export function string(value: unknown, label: string): asserts value is string {
  if (typeof value !== 'string' || !value.trim() || value.includes('\0'))
    throw new Error(`${label} must be a non-empty string`);
}

export function list(value: unknown, label: string): string[] {
  const values = typeof value === 'string' ? value.split(',').map((s) => s.trim()) : value;
  if (!Array.isArray(values) || !values.length) throw new Error(`${label} requires a list`);
  for (const v of values) string(v, label);
  if (new Set(values).size !== values.length) throw new Error(`Duplicate entry in ${label}`);
  return values;
}

function allowed(obj: Row, fields: string, label: string) {
  const names = new Set(fields.split(' '));
  for (const name of Object.keys(obj)) {
    if (!names.has(name)) throw new Error(`Unknown ${label} setting "${name}"`);
  }
}

function bools(obj: Row, names: string) {
  for (const name of names.split(' ')) {
    if (name in obj && typeof obj[name] !== 'boolean') throw new Error(`${name} must be a boolean`);
  }
}

function validateOptions(options: unknown, source: boolean) {
  const label = source ? 'source_options' : 'target_options';
  mapping(options, label);
  allowed(
    options,
    'format delimiter header ' +
      (source
        ? 'empty_as_null null_if flatten limit offset range'
        : 'add_new_columns adjust_column_type column_casing pre_sql post_sql'),
    label,
  );
  bools(options, 'header empty_as_null flatten add_new_columns adjust_column_type');
  if (options.format !== undefined && !formats.includes(options.format as string))
    throw new Error('Unsupported file format');
  if (
    options.column_casing !== undefined &&
    !['upper', 'lower', 'snake', 'source'].includes(options.column_casing as string)
  )
    throw new Error('Invalid column_casing');
  if (
    options.delimiter !== undefined &&
    (typeof options.delimiter !== 'string' ||
      !options.delimiter.length ||
      /[\r\n"]/.test(options.delimiter))
  )
    throw new Error('Invalid delimiter');
  for (const k of ['null_if', 'pre_sql', 'post_sql'])
    if (k in options && typeof options[k] !== 'string') throw new Error(`${k} must be a string`);
  for (const k of ['limit', 'offset']) {
    const n = options[k];
    if (n !== undefined && (typeof n !== 'number' || !Number.isSafeInteger(n) || n < 0))
      throw new Error(`${k} must be a non-negative integer`);
  }
}

function stream(value: unknown, label: string) {
  mapping(value, label);
  allowed(
    value,
    'object mode primary_key update_key range select sql where disabled single tags columns transforms source_options target_options',
    label,
  );
  bools(value, 'disabled single');
  if (value.mode !== undefined && !modes.includes(value.mode as Mode))
    throw new Error(`Unsupported mode. Choose ${modes.join(', ')}`);
  for (const k of ['object', 'sql', 'where', 'update_key']) if (k in value) string(value[k], k);
  for (const k of ['select', 'primary_key', 'tags']) if (k in value) list(value[k], k);
  if (value.tags !== undefined && !Array.isArray(value.tags)) throw new Error('tags must be an array');
  if (value.source_options !== undefined) validateOptions(value.source_options, true);
  if (value.target_options !== undefined) validateOptions(value.target_options, false);
  if (value.columns !== undefined) {
    mapping(value.columns, 'columns');
    for (const [k, v] of Object.entries(value.columns)) {
      string(k, 'column name');
      string(v, 'column type');
    }
  }
  if (value.transforms !== undefined) {
    if (Array.isArray(value.transforms)) list(value.transforms, 'transforms');
    else {
      mapping(value.transforms, 'transforms');
      for (const v of Object.values(value.transforms)) list(v, 'transform');
    }
  }
}

export function rangeOf(config: StreamConfig) {
  const range = config.range ?? config.source_options?.range;
  const pair = typeof range === 'string' ? range.split(',').map((s) => s.trim()) : range;
  if (!Array.isArray(pair) || pair.length !== 2)
    throw new Error('Backfill requires range with a start and end');
  const start = cursor(pair[0]),
    end = cursor(pair[1]);
  if (compare(start, end) > 0) throw new Error('Backfill range start must precede its end');
  return { start, end };
}

export function mergeConfig(defaults: StreamConfig = {}, override: StreamConfig | null = {}): StreamConfig {
  const config = {
    ...defaults,
    ...override,
    source_options: { ...defaults.source_options, ...override?.source_options },
    target_options: { ...defaults.target_options, ...override?.target_options },
  };
  if (config.disabled) return config;
  if (config.mode === 'incremental' && !config.primary_key && !config.update_key)
    throw new Error('Incremental mode requires primary_key or update_key');
  if (config.mode === 'backfill') {
    if (!config.update_key) throw new Error('Backfill requires update_key');
    rangeOf(config);
  } else if (config.range !== undefined || config.source_options.range !== undefined)
    throw new Error('range requires backfill mode');
  if (
    config.mode === 'incremental' &&
    config.update_key &&
    (config.source_options.limit !== undefined || config.source_options.offset)
  ) {
    throw new Error(
      'Use backfill ranges to slice an incremental stream safely. A limit or offset can skip unseen rows',
    );
  }
  return config;
}

function connection(value: unknown) {
  if (typeof value === 'string') return string(value, 'connection');
  mapping(value, 'connection');
  string(value.type, 'connection type');
  if (value.url !== undefined) string(value.url, 'connection url');
}

export function validateReplication(input: unknown): asserts input is Replication {
  mapping(input, 'replication');
  allowed(input, 'source target defaults streams env connections', 'replication');
  connection(input.source);
  connection(input.target);
  if (input.connections !== undefined) {
    mapping(input.connections, 'connections');
    for (const c of Object.values(input.connections)) connection(c);
  }
  if (input.env !== undefined) {
    mapping(input.env, 'env');
    for (const v of Object.values(input.env))
      if (!['boolean', 'number', 'string'].includes(typeof v))
        throw new Error('Environment values must be scalars');
  }
  if (input.defaults !== undefined) stream(input.defaults, 'defaults');
  mapping(input.streams, 'streams');
  if (!Object.keys(input.streams).length) throw new Error('Replication requires at least one stream');
  for (const [name, settings] of Object.entries(input.streams)) {
    string(name, 'stream name');
    if (settings !== null) stream(settings, `stream ${name}`);
    mergeConfig(input.defaults as StreamConfig | undefined, settings as StreamConfig | null);
  }
}

export function parseYaml(text: string): unknown {
  const document = parseDocument(text, { merge: true, prettyErrors: false, intAsBigInt: true });
  visit(document, {
    Scalar(_, scalar) {
      if (typeof scalar.value === 'bigint')
        scalar.value = Number.isSafeInteger(Number(scalar.value))
          ? Number(scalar.value)
          : String(scalar.value);
    },
  });
  const error = document.errors[0] ?? document.warnings[0];
  if (error) throw new Error('Invalid YAML or JSON: ' + error.message);
  return document.toJS({ maxAliasCount: 50 });
}

export function expand(value: unknown, env: Record<string, unknown>, depth = 0): unknown {
  if (depth > 50) throw new Error('Configuration nesting exceeds 50 levels');
  if (typeof value === 'string')
    return value.replace(/\$\{([A-Za-z_][A-Za-z0-9_]*)\}/g, (_, name: string) => {
      if (!Object.hasOwn(env, name) || env[name] === undefined)
        throw new Error(`Missing environment variable ${name}`);
      return String(env[name]);
    });
  if (Array.isArray(value)) return value.map((v) => expand(v, env, depth + 1));
  if (value === null || typeof value !== 'object') return value;
  const entries = Object.entries(value).map(
    ([k, v]) => [expand(k, env, depth + 1) as string, expand(v, env, depth + 1)] as const,
  );
  const object = Object.fromEntries(entries);
  if (Object.keys(object).length !== entries.length)
    throw new Error('Environment expansion created duplicate keys');
  return object;
}

export function parseReplication(
  text: string,
  env: Record<string, string | undefined> = process.env,
): Replication {
  const doc = parseYaml(text);
  mapping(doc, 'replication');
  const local = expand(doc.env ?? {}, env);
  mapping(local, 'env');
  const config = expand(doc, { ...env, ...local });
  validateReplication(config);
  return config;
}

export async function loadReplication(path: string, env: Record<string, string | undefined> = process.env) {
  return parseReplication(await readFile(path, 'utf8'), env);
}

export async function loadConnections(
  file: string,
  env: Record<string, string | undefined> = process.env,
): Promise<Record<string, Connection>> {
  const doc = expand(parseYaml(await readFile(file, 'utf8')), env);
  mapping(doc, 'env.yaml');
  mapping(doc.connections, 'connections');
  for (const v of Object.values(doc.connections)) connection(v);
  return doc.connections as Record<string, Connection>;
}
