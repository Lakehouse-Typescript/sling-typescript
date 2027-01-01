import { resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { parseYaml, string } from './config.js';
import type { Connection, Connector, RunOptions } from './types.js';
import { objectStore } from './opendal.js';
import { files } from './files.js';
import { sqlite } from './sqlite.js';
import { postgres } from './postgres.js';
import { iceberg } from './lake.js';
import { ducklake } from './ducklake.js';
import { airbyte } from './airbyte.js';
import { http } from './http.js';

function localPath(value: string, cwd: string) {
  if (/^file:\/\/\.?\.?\//i.test(value) && !value.startsWith('file:///'))
    return resolve(cwd, decodeURIComponent(value.slice(7)));
  if (/^file:/i.test(value)) return fileURLToPath(value);
  return resolve(cwd, decodeURIComponent(value.replace(/^[a-z][\w+.-]*:(?:\/\/)?/i, '')));
}

function typed(value: Connection): Exclude<Connection, string> {
  if (typeof value !== 'string') return value;
  if (['local', 'file', 'local_file', 'localfile'].includes(value.toLowerCase())) return { type: 'file' };
  const protocol = /^([a-z][\w+-]*):/i.exec(value)?.[1];
  if (protocol) return { type: protocol, url: value };
  if (value.startsWith('/') || value.startsWith('./') || value.startsWith('../'))
    return { type: 'file', url: value };
  throw new Error(`Unknown connection "${value}". Define it in connections, env.yaml or the environment`);
}

function pgUrl(config: Exclude<Connection, string>): string {
  if (config.url) return config.url;
  string(config.host, 'PostgreSQL host');
  string(config.database, 'PostgreSQL database');
  const url = new URL('postgresql://localhost');
  url.hostname = config.host;
  if (config.port) url.port = String(config.port);
  if (config.user) url.username = String(config.user);
  if (config.password) url.password = String(config.password);
  url.pathname = '/' + encodeURIComponent(config.database);
  if (config.sslmode) url.searchParams.set('sslmode', String(config.sslmode));
  return url.href;
}

export function connect(connection: Connection, options: RunOptions = {}): Connector {
  const cwd = options.cwd ?? process.cwd();
  const env = options.env ?? process.env;
  const seen = new Set<string>();
  let spec = connection;
  while (typeof spec === 'string' && !spec.includes(':')) {
    if (seen.has(spec)) throw new Error('Circular connection alias');
    seen.add(spec);
    if (options.connectors && Object.hasOwn(options.connectors, spec)) return options.connectors[spec]!;
    if (options.connections && Object.hasOwn(options.connections, spec)) spec = options.connections[spec]!;
    else if (/^[A-Za-z_]\w*$/.test(spec) && Object.hasOwn(env, spec) && env[spec]) {
      const raw = env[spec]!;
      spec = /^\s*\{|^\s*type:/.test(raw) ? (parseYaml(raw) as Connection) : raw;
    } else break;
  }
  const cfg = typed(spec);
  string(cfg.type, 'connection type');
  const type = cfg.type.toLowerCase();
  const path = cfg.url ?? cfg.path ?? cfg.database ?? cfg.catalog;
  switch (type) {
    case 'file':
    case 'local':
    case 'local_file':
    case 'localfile':
      return files(path ? localPath(String(path), cwd) : cwd);
    case 's3':
    case 'gs':
    case 'gcs':
    case 'azblob':
      return objectStore(cfg);
    case 'sqlite':
    case 'sqlite3':
    case 'iceberg':
    case 'ducklake': {
      string(path, type + ' path');
      if (/^(?:sqlite3?:(?:\/\/)?)?:memory:$/.test(path)) throw new Error('Use a persistent SQLite path');
      const location = localPath(path, cwd);
      if (type === 'iceberg') return iceberg(location);
      if (type === 'ducklake') return ducklake(location);
      return sqlite(location);
    }
    case 'postgres':
    case 'postgresql':
      return postgres(pgUrl(cfg));
    case 'airbyte': {
      string(cfg.connector, 'Airbyte connector');
      const params = cfg.config ?? {};
      if (
        params &&
        typeof params === 'object' &&
        'path' in params &&
        typeof params.path === 'string' &&
        ['csv-file', 'jsonl-file'].includes(cfg.connector)
      ) {
        return airbyte(cfg.connector, { ...params, path: resolve(cwd, params.path) });
      }
      return airbyte(cfg.connector, params);
    }
    case 'http':
    case 'https':
    case 'api':
      return http(cfg);
    default:
      throw new Error(`Unsupported connection type "${type}"`);
  }
}

export async function discover(connection: Connection, pattern = '*', options: RunOptions = {}) {
  const connector = connect(connection, options);
  if (!connector.discover) throw new Error('Connection does not support discovery');
  return connector.discover(pattern, options.signal ?? new AbortController().signal);
}
