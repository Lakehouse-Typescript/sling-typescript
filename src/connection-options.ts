import { resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { string } from './config.js';
import type { Connection } from './types.js';

export function localPath(value: string, cwd: string) {
  if (/^file:\/\/\.?\.?\//i.test(value) && !value.startsWith('file:///'))
    return resolve(cwd, decodeURIComponent(value.slice(7)));
  if (/^file:/i.test(value)) return fileURLToPath(value);
  return resolve(cwd, decodeURIComponent(value.replace(/^[a-z][\w+.-]*:(?:\/\/)?/i, '')));
}

export function typed(value: Connection): Exclude<Connection, string> {
  if (typeof value !== 'string') return value;
  if (['local', 'file', 'local_file', 'localfile'].includes(value.toLowerCase())) return { type: 'file' };
  const protocol = /^([a-z][\w+-]*):/i.exec(value)?.[1];
  if (protocol) return { type: protocol, url: value };
  if (value.startsWith('/') || value.startsWith('./') || value.startsWith('../'))
    return { type: 'file', url: value };
  throw new Error(`Unknown connection "${value}". Define it in connections, env.yaml or the environment`);
}

export function pgUrl(config: Exclude<Connection, string>): string {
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
