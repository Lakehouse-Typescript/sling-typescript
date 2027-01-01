import { fileIdentity } from './paths.js';
import { minimatch } from 'minimatch';
import { mapping } from './config.js';
import type { Batch, Connector, Row } from './types.js';
import { json } from './values.js';

type Stream = { name: string; namespace?: string };
type Message = { type: string; record?: Stream & { data: Row; stream: string }; trace?: { type: string } };
interface Source {
  discover(config: Row, signal: AbortSignal): Promise<{ streams: Stream[] }>;
  read(
    config: Row,
    catalog: Row,
    state: undefined,
    signal: AbortSignal,
  ): Promise<AsyncIterable<Message>> | AsyncIterable<Message>;
}
interface Destination {
  write(
    config: Row,
    catalog: Row,
    messages: AsyncIterable<Row>,
    onMessage: (value: Message) => void,
    signal: AbortSignal,
  ): AsyncIterable<unknown> | Promise<AsyncIterable<unknown>>;
}
interface Runtime {
  isBuiltinConnector(name: string, role: string): boolean;
  loadConnector(name: string, role: 'source'): Promise<Source>;
  loadConnector(name: string, role: 'destination'): Promise<Destination>;
}

async function runtime(name: string, role: string) {
  const pkg = 'airbyte-typescript/runtime';
  const api: Runtime = await import(pkg).catch((error) => {
    throw new Error('Install airbyte-typescript to use Airbyte connections', { cause: error });
  });
  if (!api.isBuiltinConnector(name, role)) throw new Error(`Unknown built-in Airbyte ${role} "${name}"`);
  return api;
}

function qualify(s: Stream) {
  return s.namespace ? s.namespace + '.' + s.name : s.name;
}

function check(message: Message) {
  if (message.type === 'TRACE' && message.trace?.type === 'ERROR')
    throw new Error('Airbyte connector reported an error');
}

function outputSchema(batch: Batch) {
  const properties = Object.fromEntries(
    Object.entries(batch.schema).map(([field, type]) => {
      switch (type) {
        case 'json':
          return [field, {}];
        case 'binary':
        case 'bigint':
          return [field, { type: ['null', 'string'] }];
        case 'float':
          return [field, { type: ['null', 'number'] }];
        default:
          return [field, { type: ['null', type] }];
      }
    }),
  );
  return { type: 'object', properties };
}

async function* records(batch: Batch, stream: Stream, signal: AbortSignal) {
  for (const row of batch.rows()) {
    signal.throwIfAborted();
    const data = Object.fromEntries(
      Object.entries(row).map(([k, v]) => {
        if (v instanceof Uint8Array) return [k, Buffer.from(v).toString('base64')];
        if (v != null && batch.schema[k] === 'bigint') return [k, String(v)];
        if (v != null && batch.schema[k] === 'string' && typeof v !== 'string') return [k, json(v)];
        return [k, v];
      }),
    );
    yield {
      type: 'RECORD',
      record: {
        stream: stream.name,
        ...(stream.namespace ? { namespace: stream.namespace } : {}),
        data,
        emitted_at: Date.now(),
      },
    };
  }
}

export function airbyte(name: string, config: unknown): Connector {
  mapping(config, 'Airbyte config');
  const settings = config;
  async function catalog(signal: AbortSignal) {
    const api = await runtime(name, 'source');
    const source = await api.loadConnector(name, 'source');
    const { streams } = await source.discover(settings, signal);
    return { source, streams };
  }
  const path = settings.path;
  const local = (name === 'jsonl-file' || name === 'csv-file') && typeof path === 'string';
  return {
    ...(local ? { identity: () => fileIdentity(path) } : {}),
    async discover(pattern, signal) {
      return (await catalog(signal)).streams
        .map(qualify)
        .filter((n) => minimatch(n, pattern))
        .sort();
    },
    async read(key, { signal, sql, where }) {
      if (sql || where) throw new Error('SQL filters require a SQL source');
      const { source, streams } = await catalog(signal);
      const stream = streams.find((s) => qualify(s) === key);
      if (!stream) throw new Error(`Unknown Airbyte stream "${key}"`);
      const spec = { streams: [{ stream, sync_mode: 'full_refresh', destination_sync_mode: 'append' }] };
      async function* rows() {
        for await (const m of await source.read(settings, spec, undefined, signal)) {
          signal.throwIfAborted();
          check(m);
          if (m.type === 'RECORD' && m.record) {
            const id = m.record.namespace ? m.record.namespace + '.' + m.record.stream : m.record.stream;
            if (id !== key) throw new Error('Unexpected stream in Airbyte response');
            yield m.record.data;
          }
        }
      }
      return { rows: rows() };
    },
    async write(object, batch, { mode, signal, options }) {
      if (!['full-refresh', 'append', 'snapshot'].includes(mode))
        throw new Error('Airbyte destinations support full-refresh, append and snapshot');
      if (options.pre_sql || options.post_sql) throw new Error('SQL hooks require a SQL target');
      const api = await runtime(name, 'destination');
      const dest = await api.loadConnector(name, 'destination');
      const index = object.lastIndexOf('.');
      const stream = {
        name: object.slice(index + 1),
        ...(index >= 0 ? { namespace: object.slice(0, index) } : {}),
        json_schema: outputSchema(batch),
        supported_sync_modes: ['full_refresh'],
      };
      const spec = {
        streams: [
          {
            stream,
            sync_mode: 'full_refresh',
            destination_sync_mode: mode === 'full-refresh' ? 'overwrite' : 'append',
          },
        ],
      };
      for await (const _state of await dest.write(
        settings,
        spec,
        records(batch, stream, signal),
        check,
        signal,
      ))
        signal.throwIfAborted();
    },
  };
}
