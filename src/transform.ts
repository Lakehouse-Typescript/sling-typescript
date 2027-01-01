import { minimatch } from 'minimatch';
import { list, mapping } from './config.js';
import type { DataType, Row, Schema, StreamConfig, TargetOptions } from './types.js';
import { json, normalize, parseJson } from './values.js';

const transforms: Record<string, (value: string) => unknown> = {
  trim_space: (s) => s.trim(),
  trim: (s) => s.trim(),
  lower: (s) => s.toLowerCase(),
  upper: (s) => s.toUpperCase(),
  remove_diacritics: (s) => s.normalize('NFD').replace(/\p{M}/gu, ''),
  replace_non_printable: (s) => s.replace(/\p{Cc}/gu, ' '),
  empty_as_null: (s) => (s === '' ? null : s),
  null_if_empty: (s) => (s === '' ? null : s),
  parse_json: parseJson,
};

const aliases: Record<string, DataType> = {
  int: 'integer',
  integer: 'integer',
  smallint: 'integer',
  bigint: 'bigint',
  long: 'bigint',
  double: 'float',
  float: 'float',
  real: 'float',
  number: 'float',
  string: 'string',
  text: 'string',
  varchar: 'string',
  decimal: 'string',
  numeric: 'string',
  date: 'string',
  datetime: 'string',
  timestamp: 'string',
  timestampz: 'string',
  bool: 'boolean',
  boolean: 'boolean',
  binary: 'binary',
  json: 'json',
};

function resolveType(type: string): DataType {
  const name = type.toLowerCase();
  if (!Object.hasOwn(aliases, name)) throw new Error(`Unsupported column type "${type}"`);
  return aliases[name]!;
}

function cast(value: unknown, type: string): unknown {
  if (value == null) return null;
  const text = typeof value === 'object' ? json(value) : String(value);
  switch (resolveType(type)) {
    case 'integer':
    case 'bigint': {
      if (/^[+-]?\d+$/.test(text)) {
        const n = BigInt(text);
        if (n >= -(1n << 63n) && n < 1n << 63n)
          return type.toLowerCase() === 'bigint' || type.toLowerCase() === 'long' ? n : normalize(n);
      }
      break;
    }
    case 'float':
      if (text.trim() && Number.isFinite(Number(text))) return Number(text);
      break;
    case 'boolean':
      if (/^(true|yes|1|t)$/i.test(text)) return true;
      if (/^(false|no|0|f)$/i.test(text)) return false;
      break;
    case 'json':
      return typeof value === 'string' ? parseJson(value) : value;
    case 'binary': {
      if (value instanceof Uint8Array) return value;
      if (typeof value !== 'string') break;
      const decoded = Buffer.from(value, 'base64');
      if (decoded.toString('base64') === value) return decoded;
      break;
    }
    case 'string':
      if (/^(date|datetime|timestampz?)$/i.test(type)) {
        const stamp =
          /^(\d{4}-\d\d-\d\d)(?:[T ]\d\d:\d\d(?::\d\d(?:\.(\d{1,9}))?)?(Z|[+-]\d\d:?\d\d)?)?$/i.exec(text);
        if (
          !stamp ||
          !Number.isFinite(Date.parse(text)) ||
          new Date(stamp[1]!).toISOString().slice(0, 10) !== stamp[1]
        )
          break;
        const utc = text.length === 10 || stamp[3] ? text : text + 'Z';
        const iso = new Date(utc).toISOString().slice(0, -1) + (stamp[2]?.slice(3) ?? '') + 'Z';
        return type.toLowerCase() === 'date' ? iso.slice(0, 10) : iso;
      }
      if (/^(numeric|decimal)$/i.test(type) && !/^[+-]?\d+(?:\.\d+)?$/.test(text)) break;
      return value instanceof Uint8Array ? Buffer.from(value).toString('base64') : text;
  }
  throw new Error(`Cannot cast value to ${type}`);
}

function flatten(row: Row) {
  const output: Row = Object.create(null);
  function visit(input: Row, prefix: string, depth: number) {
    if (depth > 50) throw new Error('Nested data exceeds 50 levels');
    for (const [k, v] of Object.entries(input)) {
      const field = prefix + k;
      if (
        v &&
        typeof v === 'object' &&
        !Array.isArray(v) &&
        !(v instanceof Date) &&
        !(v instanceof Uint8Array) &&
        Object.keys(v).length
      ) {
        visit(v as Row, field + '_', depth + 1);
      } else {
        if (Object.hasOwn(output, field))
          throw new Error(`Flattening produced duplicate column "${field}"`);
        output[field] = v;
      }
    }
  }
  visit(row, '', 0);
  return output;
}

export function rename(name: string, casing: TargetOptions['column_casing']) {
  switch (casing) {
    case 'lower':
      return name.toLowerCase();
    case 'upper':
      return name.toUpperCase();
    case 'snake':
      return name
        .replace(/([A-Z]+)([A-Z][a-z])/g, '$1_$2')
        .replace(/([a-z0-9])([A-Z])/g, '$1_$2')
        .replace(/[^\p{L}\p{N}]+/gu, '_')
        .toLowerCase();
    default:
      return name;
  }
}

function matches(name: string, pattern: string) {
  return (
    pattern === '*' ||
    pattern === name ||
    minimatch(name, pattern, { dot: true, nonegate: true, nocomment: true })
  );
}

export function projection(config: StreamConfig) {
  const select = config.select ? list(config.select, 'select') : ['*'];
  const positive = select.filter((p) => !p.startsWith('-'));
  const negative = select.filter((p) => p.startsWith('-')).map((p) => p.slice(1));
  const types = new Map(Object.entries(config.columns ?? {}));
  for (const type of types.values()) resolveType(type);
  const include = (key: string) =>
    (!positive.length || positive.some((p) => matches(key, p))) && !negative.some((p) => matches(key, p));
  for (const key of config.primary_key ? list(config.primary_key, 'primary_key') : []) {
    if (!include(key)) throw new Error('Selection excludes primary key "' + key + '"');
  }
  if (
    config.update_key &&
    (config.mode === 'incremental' || config.mode === 'backfill') &&
    !include(config.update_key)
  ) {
    throw new Error('Selection excludes update key "' + config.update_key + '"');
  }
  const functions = new Map<string, ((s: string) => unknown)[]>();
  const rules = Array.isArray(config.transforms) ? { '*': config.transforms } : (config.transforms ?? {});
  for (const [key, items] of Object.entries(rules)) {
    functions.set(
      key,
      list(items, 'transforms').map((t) => {
        if (!Object.hasOwn(transforms, t)) throw new Error(`Unknown transform "${t}"`);
        return transforms[t]!;
      }),
    );
  }
  const sources = new Map<string, string>();
  const selected = new Set<string>();
  const cache = new Map<string, string | undefined>();
  const nameOf = (k: string) => rename(k, config.target_options?.column_casing);
  function column(k: string) {
    if (cache.has(k)) return cache.get(k);
    if (!include(k)) {
      cache.set(k, undefined);
      return;
    }
    const name = nameOf(k);
    if (!name || name.includes('\0')) throw new Error('Invalid column name');
    if (sources.has(name) && sources.get(name) !== k)
      throw new Error(`Column casing produced duplicate column "${name}"`);
    sources.set(name, k);
    selected.add(k);
    cache.set(k, name);
    return name;
  }
  function names(input: Row) {
    if (positive.length && !positive.some((p) => /[*?]/.test(p)))
      return positive.filter((p) => Object.hasOwn(input, p));
    return Object.keys(input);
  }
  return {
    nameOf,
    row(input: Row): Row {
      mapping(input, 'Row');
      const values = config.source_options?.flatten ? flatten(input) : input;
      const out: Row = Object.create(null);
      for (const k of names(values)) {
        const dest = column(k);
        if (!dest) continue;
        try {
          let v = normalize(values[k]);
          for (const fn of functions.get('*') ?? []) if (typeof v === 'string') v = fn(v);
          for (const fn of functions.get(k) ?? []) if (typeof v === 'string') v = fn(v);
          const type = types.get(k) ?? types.get('*');
          out[dest] = type ? cast(v, type) : v;
        } catch (error) {
          throw new Error(`Column "${k}": ${(error as Error).message}`, { cause: error });
        }
      }
      return out;
    },
    schema(input: Schema): Schema {
      const output: Schema = Object.create(null);
      for (const k of names(input)) {
        const dest = column(k);
        const type = types.get(k) ?? types.get('*');
        if (dest) output[dest] = type ? resolveType(type) : input[k]!;
      }
      return output;
    },
    finish(): Schema {
      const typed: Schema = Object.create(null);
      const hasData = selected.size > 0;
      for (const p of positive) {
        if (hasData && p !== '*' && ![...selected].some((k) => matches(k, p)))
          throw new Error(`Selection "${p}" matched no columns`);
      }
      const fallback = types.get('*');
      if (fallback) for (const k of selected) typed[nameOf(k)] = resolveType(fallback);
      for (const [k, v] of types) {
        if (k !== '*' && column(k)) typed[nameOf(k)] = resolveType(v);
      }
      return typed;
    },
  };
}
