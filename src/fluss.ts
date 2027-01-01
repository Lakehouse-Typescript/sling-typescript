import { minimatch } from 'minimatch';
import type { Awaitable, Connector, DataType, Row, Schema } from './types.js';

interface FlussInfo {
  readonly uuid: string;
  readonly schemaId: number;
  readonly schema: Readonly<Record<string, string>>;
  readonly primaryKey: readonly string[];
}

interface Position {
  partitionId: number;
  bucket: number;
  nextOffset: bigint;
}

export interface FlussCursor {
  tableId: string;
  positions: Position[];
}

interface Change {
  readonly row: Row;
  readonly kind: '+A' | '+I' | '-U' | '+U' | '-D';
  readonly offset: bigint;
  readonly partitionId: number;
  readonly bucket: number;
  readonly timestamp: number;
  readonly schemaId: number;
}

/** Structural interface shared by embedded and HTTP Fluss tables. */
export interface FlussTable {
  readonly info: FlussInfo | (() => Awaitable<FlussInfo>);
  snapshot(): Awaitable<{ rows: readonly Row[]; schemaId: number }>;
  cursor(where?: 'earliest' | 'latest'): Awaitable<FlussCursor>;
  read(
    options: { from: FlussCursor; until: FlussCursor; limit: number },
    signal?: AbortSignal,
  ): Awaitable<{ records: readonly Change[]; cursor: FlussCursor }>;
}

export interface FlussOptions {
  /** The rows view reads the current keyed snapshot or the retained append log. */
  view?: 'rows' | 'changes';
  /** Maximum changes per log read. Defaults to 1,000. */
  pageSize?: number;
  /** Optional starting cursors for log reads, keyed by the registered stream name. */
  from?: Readonly<Record<string, FlussCursor>>;
  /** Exclusive end cursors. Each stream defaults to its latest position at read time. */
  until?: Readonly<Record<string, FlussCursor>>;
}

const metadata: Schema = {
  _fluss_kind: 'string',
  _fluss_partition: 'bigint',
  _fluss_bucket: 'integer',
  _fluss_offset: 'bigint',
  _fluss_timestamp: 'bigint',
  _fluss_schema_id: 'integer',
};

function columnType(column: string): DataType {
  const type = column.replace(/\?$/, '');
  if (['int', 'tinyint', 'smallint', 'time'].includes(type)) return 'integer';
  if (['float', 'double'].includes(type)) return 'float';
  if (type === 'bigint' || type === 'boolean') return type;
  if (type === 'bytes') return 'binary';
  if (
    ['date', 'timestamp', 'timestamp_ltz', 'string'].includes(type) ||
    /^decimal\(\d+,\d+\)$/.test(type)
  ) {
    return 'string';
  }
  throw new Error('Unsupported Fluss type ' + column);
}

function values(row: Row, columns: readonly string[]) {
  return Object.fromEntries(
    columns.map((name) => {
      const value = row[name];
      return [name, value instanceof Date ? value.toISOString() : value];
    }),
  );
}

function changeRow(event: Change, columns: readonly string[]) {
  return {
    ...values(event.row, columns),
    _fluss_kind: event.kind,
    _fluss_partition: event.partitionId,
    _fluss_bucket: event.bucket,
    _fluss_offset: event.offset,
    _fluss_timestamp: event.timestamp,
    _fluss_schema_id: event.schemaId,
  };
}

function bucket(position: { partitionId: number; bucket: number }) {
  return position.partitionId + '/' + position.bucket;
}

function offsets(cursor: FlussCursor) {
  return new Map(cursor.positions.map((p) => [bucket(p), p.nextOffset]));
}

/** Register existing table handles by stream name. The caller owns the database or client. */
export function fluss(tables: Readonly<Record<string, FlussTable>>, options: FlussOptions = {}): Connector {
  const sources = new Map(Object.entries(tables));
  const { view = 'rows', pageSize = 1000 } = options;
  function cursors(input: FlussOptions['from']) {
    const result = new Map(Object.entries(structuredClone(input ?? {})));
    for (const [stream, value] of result) {
      if (!sources.has(stream)) throw new Error('Unknown Fluss stream for cursor: ' + stream);
      if (!value?.tableId || !Array.isArray(value.positions))
        throw new Error('Invalid Fluss cursor: ' + stream);
    }
    return result;
  }
  const starts = cursors(options.from);
  const ends = cursors(options.until);
  if (view !== 'rows' && view !== 'changes') throw new Error('Expected Fluss rows or changes');
  if (!Number.isSafeInteger(pageSize) || pageSize < 1 || pageSize > 1_000_000) {
    throw new Error('Fluss pageSize must be between 1 and 1000000');
  }
  return {
    discover(pattern, signal) {
      signal.throwIfAborted();
      return [...sources.keys()]
        .filter((name) => minimatch(name, pattern, { dot: true, nocomment: true, nonegate: true }))
        .sort();
    },
    async read(stream, context) {
      const { signal } = context;
      signal.throwIfAborted();
      if (context.sql || context.where) throw new Error('sql and where require a SQL source');
      const table = sources.get(stream);
      if (!table) throw new Error('Unknown Fluss stream: ' + stream);
      const description = table.info;
      const info = typeof description === 'function' ? await description.call(table) : description;
      signal.throwIfAborted();
      const columns = Object.keys(info.schema);
      const schema: Schema = Object.fromEntries(
        columns.map((name) => [name, columnType(info.schema[name]!)]),
      );
      const start = starts.get(stream);
      const end = ends.get(stream);
      if (view === 'rows' && info.primaryKey.length) {
        if (start || end) throw new Error('Use the changes view for keyed Fluss cursors');
        const snapshot = await table.snapshot();
        signal.throwIfAborted();
        if (snapshot.schemaId !== info.schemaId) throw new Error('Fluss schema changed during snapshot');
        function* rows() {
          for (const row of snapshot.rows) {
            signal.throwIfAborted();
            yield values(row, columns);
          }
        }
        return { schema, rows: rows() };
      }
      if (view === 'changes') {
        const conflict = columns.find((name) => Object.hasOwn(metadata, name));
        if (conflict) throw new Error('Fluss metadata column already exists: ' + conflict);
        Object.assign(schema, metadata);
      }
      const first = start ?? (await table.cursor('earliest'));
      signal.throwIfAborted();
      const until = end ?? (await table.cursor());
      signal.throwIfAborted();
      if (until.tableId !== info.uuid || first.tableId !== info.uuid) {
        throw new Error('Expected a cursor for this Fluss table');
      }
      if (view === 'changes' && context.updateKey === '_fluss_offset' && until.positions.length > 1) {
        throw new Error(
          'Fluss offsets are local to each bucket. Use a starting cursor for multiple buckets',
        );
      }
      async function* log(source: FlussTable) {
        let from = first;
        const next = offsets(first);
        const stops = offsets(until);
        for (;;) {
          signal.throwIfAborted();
          const page = await source.read({ from, until, limit: pageSize }, signal);
          signal.throwIfAborted();
          if (!page.records.length) {
            for (const [key, stop] of stops) {
              if ((next.get(key) ?? 0n) !== stop) throw new Error('Incomplete Fluss log for bucket ' + key);
            }
            return;
          }
          for (const event of page.records) {
            signal.throwIfAborted();
            const key = bucket(event);
            const stop = stops.get(key);
            if (stop === undefined || event.offset !== (next.get(key) ?? 0n) || event.offset >= stop) {
              throw new Error('Unexpected Fluss offset for bucket ' + key);
            }
            next.set(key, event.offset + 1n);
            if (event.schemaId > info.schemaId) throw new Error('Fluss schema changed during log read');
            yield view === 'changes' ? changeRow(event, columns) : values(event.row, columns);
          }
          from = page.cursor;
        }
      }
      return { schema, rows: log(table) };
    },
  };
}
