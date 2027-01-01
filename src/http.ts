import { minimatch } from 'minimatch';
import { mapping, string } from './config.js';
import type { Connector, Row } from './types.js';
import { parseJson } from './values.js';

function field(value: unknown, path: unknown): unknown {
  if (!path) return value;
  string(path, 'JSON field path');
  for (const key of path.split('.')) {
    if (!value || typeof value !== 'object' || !Object.hasOwn(value, key)) return;
    value = (value as Row)[key];
  }
  return value;
}

/** One request at a time. Pagination links stay on the configured origin. */
export function http(config: Row): Connector {
  string(config.url, 'HTTP connection URL');
  const root = new URL(config.url);
  if (!['https:', 'http:'].includes(root.protocol)) throw new Error('Expected HTTP or HTTPS');
  const headers = config.headers ?? {};
  mapping(headers, 'HTTP headers');
  for (const v of Object.values(headers)) string(v, 'header value');
  const endpoints = config.endpoints ?? {};
  mapping(endpoints, 'HTTP endpoints');
  const paths: Row = endpoints;
  const pages = Number(config.max_pages ?? 1000);
  if (!Number.isSafeInteger(pages) || pages < 1) throw new Error('Invalid max_pages');
  async function* rows(name: string, signal: AbortSignal) {
    const path = Object.hasOwn(paths, name) ? paths[name] : name;
    string(path, 'HTTP endpoint');
    let url = path === '-' ? root : new URL(path, root);
    const seen = new Set<string>();
    for (;;) {
      if (url.origin !== root.origin) throw new Error('HTTP endpoint must share the connection origin');
      if (seen.size >= pages || seen.has(url.href))
        throw new Error('Check HTTP pagination links and max_pages');
      seen.add(url.href);
      const response = await fetch(url, {
        headers: headers as Record<string, string>,
        redirect: 'error',
        signal,
      });
      if (!response.ok) {
        await response.body?.cancel();
        throw new Error(`HTTP source returned ${response.status} for page ${seen.size}`);
      }
      const body = parseJson(await response.text());
      const records = field(body, config.records_path);
      if (!Array.isArray(records)) throw new Error('Expected a JSON array at records_path');
      for (const row of records) {
        signal.throwIfAborted();
        mapping(row, 'API record');
        yield row;
      }
      const next = config.next_path && field(body, config.next_path);
      if (!next) return;
      string(next, 'Next page URL');
      url = new URL(next, url);
    }
  }
  return {
    wildcard: (name) => name.includes('*'),
    async test(signal) {
      const response = await fetch(root, {
        headers: headers as Record<string, string>,
        redirect: 'error',
        signal,
        method: 'GET',
      });
      await response.body?.cancel();
      if (!response.ok) throw new Error('HTTP connection returned ' + response.status);
    },
    discover: (pattern) =>
      Object.keys(endpoints)
        .filter((k) => minimatch(k, pattern))
        .sort(),
    read(stream, { sql, where, signal }) {
      if (sql || where) throw new Error('SQL filters require a SQL source');
      return { rows: rows(stream, signal) };
    },
  };
}
