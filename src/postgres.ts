import { createHash } from 'node:crypto';
import type { Client, FieldDef } from 'pg';
import {
  discoverNames,
  emptyAppend,
  textValue,
  hooks,
  insertSql,
  query,
  quote,
  schemaOf,
  scanWatermark,
  structure,
  tableName,
  upsertKeys,
} from './sql.js';
import { cursor, json, keyOf, normalize, parseJson, widen } from './values.js';
import type { Batch, Connector, DataType, Row, WriteContext } from './types.js';

const types = {
  integer: 'INTEGER',
  bigint: 'BIGINT',
  boolean: 'BOOLEAN',
  float: 'DOUBLE PRECISION',
  binary: 'BYTEA',
  string: 'TEXT',
  json: 'JSONB',
};
const postgresTypes: Record<number, DataType> = {
  16: 'boolean',
  17: 'binary',
  20: 'bigint',
  21: 'integer',
  23: 'integer',
  700: 'float',
  701: 'float',
  114: 'json',
  3802: 'json',
};

function ident(name: string) {
  if (Buffer.byteLength(name) > 63) throw new Error('PostgreSQL identifiers can contain at most 63 bytes');
  return name;
}

function name(object: string) {
  const target = tableName(object, 'public');
  ident(target.schema);
  ident(target.table);
  return target;
}

async function connect(connectionString: string, signal: AbortSignal) {
  signal.throwIfAborted();
  const {
    default: { Client },
  } = await import('pg');
  signal.throwIfAborted();
  const client = new Client({ connectionString, connectionTimeoutMillis: 15_000 });
  client.setTypeParser(20, (value) => normalize(BigInt(value)));
  // Preserve the full decimal and timestamp precision, including microseconds.
  for (const oid of [1082, 1114, 1700, 114, 3802]) client.setTypeParser(oid, (value) => value);
  client.setTypeParser(1184, (value) =>
    value.replace(
      /^(\d{4}-\d\d-\d\d) (\d\d:\d\d:\d\d)(?:\.(\d+))?\+00$/,
      (_, day, time, fraction = '') => day + 'T' + time + '.' + fraction.padEnd(6, '0') + 'Z',
    ),
  );
  let closing: Promise<void> | undefined;
  function close() {
    signal.removeEventListener('abort', abort);
    return (closing ??= client.end());
  }
  function abort() {
    void close().catch(() => undefined);
  }
  client.on('error', abort);
  signal.addEventListener('abort', abort, { once: true });
  try {
    await client.connect();
    signal.throwIfAborted();
    await client.query("SET TIME ZONE 'UTC'");
    return { client, close };
  } catch (error) {
    await close();
    signal.throwIfAborted();
    throw error;
  }
}

async function fields(client: Client, target: ReturnType<typeof name>) {
  const { rows } = await client.query<{ name: string; oid: number; primary: boolean }>(
    `
    SELECT a.attname AS name, a.atttypid AS oid, COALESCE(a.attnum = ANY(i.indkey), false) AS "primary"
    FROM pg_catalog.pg_attribute a
    LEFT JOIN pg_catalog.pg_index i ON i.indrelid = a.attrelid AND i.indisprimary
    WHERE a.attrelid = to_regclass($1) AND a.attnum > 0 AND NOT a.attisdropped
    ORDER BY a.attnum`,
    [target.sql],
  );
  return rows;
}

async function updateTable(
  client: Client,
  target: ReturnType<typeof name>,
  batch: Batch,
  context: WriteContext,
) {
  const { sql, schema } = target;
  const { mode, options, signal } = context;
  const keys = upsertKeys(context);
  const columns = Object.keys(batch.schema).map(ident);
  const definition = structure(batch, context, types);
  const effective = { ...batch.schema };
  if (mode === 'full-refresh') await client.query('DROP TABLE IF EXISTS ' + sql);
  const existing = await fields(client, target);
  if (!existing.length) {
    if (schema !== 'public') await client.query('CREATE SCHEMA IF NOT EXISTS ' + quote(schema));
    await client.query('CREATE TABLE ' + sql + ' ' + definition);
  } else {
    if (mode === 'truncate') await client.query('TRUNCATE ' + sql);
    for (const column of columns) {
      const field = existing.find((f) => f.name === column);
      const type = batch.schema[column]!;
      if (!field) {
        if (options.add_new_columns === false)
          throw new Error('New column ' + quote(column) + ' requires add_new_columns');
        await client.query('ALTER TABLE ' + sql + ' ADD COLUMN ' + quote(column) + ' ' + types[type]);
      } else {
        const old = postgresTypes[field.oid] ?? 'string';
        const updated = widen(old, type);
        if (field.oid === 25 || field.oid === 1043 || field.oid === 1042 || old !== updated)
          effective[column] = updated;
        if (old === updated || batch.untyped?.(column) || (!batch.count && mode !== 'definition-only'))
          continue;
        if (options.adjust_column_type === false)
          throw new Error('Type change for ' + quote(column) + ' requires adjust_column_type');
        await client.query(
          'ALTER TABLE ' +
            sql +
            ' ALTER COLUMN ' +
            quote(column) +
            ' TYPE ' +
            types[updated] +
            ' USING ' +
            quote(column) +
            '::' +
            types[updated],
        );
      }
    }
    const primary = existing.filter((f) => f.primary).map((f) => f.name);
    if (keys.length && !(keys.length === primary.length && keys.every((k) => primary.includes(k)))) {
      const id = createHash('sha256')
        .update(json([sql, keys]))
        .digest('hex')
        .slice(0, 24);
      await client.query(
        'CREATE UNIQUE INDEX IF NOT EXISTS "sling_' +
          id +
          '" ON ' +
          sql +
          ' (' +
          keys.map(quote).join(', ') +
          ')',
      );
    }
  }
  if (mode === 'definition-only' || !batch.count) return;
  const batchSize = Math.min(500, Math.floor(60000 / columns.length));
  let values: unknown[] = [];
  async function flush() {
    if (!values.length) return;
    await client.query(insertSql(sql, columns, keys, values.length / columns.length, true), values);
    values = [];
  }
  for (const row of batch.rows()) {
    signal.throwIfAborted();
    if (keys.length) keyOf(row, keys);
    for (const column of columns) {
      const value = Object.hasOwn(row, column) ? row[column] : null;
      const type = effective[column];
      values.push(
        value == null ? null : type === 'json' ? json(value) : type === 'string' ? textValue(value) : value,
      );
    }
    if (values.length >= batchSize * columns.length) await flush();
  }
  await flush();
}

export function postgres(url: string): Connector {
  const location = new URL(url);
  const dbId = json([
    location.searchParams.get('host') ?? location.hostname,
    location.port || '5432',
    location.pathname || '/' + location.username,
  ]);
  return {
    identity(object) {
      return 'postgres:' + dbId + '/' + name(object).sql;
    },
    async discover(pattern, signal) {
      const { client, close } = await connect(url, signal);
      try {
        const { rows } = await client.query<{ schema: string; name: string }>(`
          SELECT n.nspname AS schema, c.relname AS name
          FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
          WHERE c.relkind IN ('r','p','v','m','f') AND NOT c.relispartition
            AND n.nspname !~ '^pg_' AND n.nspname <> 'information_schema'
            AND has_table_privilege(c.oid, 'SELECT')`);
        return discoverNames(pattern, rows, 'public');
      } finally {
        await close();
      }
    },
    async read(stream, context) {
      const { signal } = context;
      const { text, values } = query(() => name(stream).sql, context, true);
      const { client, close } = await connect(url, signal);
      try {
        await client.query('BEGIN READ ONLY');
        const { default: PgCursor } = await import('pg-cursor');
        const reader = client.query(
          new PgCursor<unknown[]>('SELECT * FROM (\n' + text + '\n) AS sling_query', values, {
            rowMode: 'array',
            types: { getTypeParser: client.getTypeParser.bind(client) },
          }),
        );
        // Capture the row description with the first fetch, even for an empty table.
        const first = await new Promise<{ rows: unknown[][]; fields: FieldDef[] }>((resolve, reject) => {
          reader.read(512, (error, rows, result) =>
            error ? reject(error) : resolve({ rows, fields: result.fields }),
          );
        });
        const schema = schemaOf(first.fields.map((f) => [f.name, postgresTypes[f.dataTypeID] ?? 'string']));
        async function* rows(): AsyncGenerator<Row> {
          try {
            let page = first.rows;
            while (page.length) {
              for (const row of page) {
                signal.throwIfAborted();
                yield Object.fromEntries(
                  first.fields.map((field, i) => {
                    const value = row[i];
                    return [
                      field.name,
                      schema[field.name] === 'json' && typeof value === 'string' ? parseJson(value) : value,
                    ];
                  }),
                );
              }
              if (page.length < 512) break;
              page = await reader.read(512);
            }
          } finally {
            await close();
          }
        }
        return { schema, rows: rows(), close };
      } catch (error) {
        await close();
        signal.throwIfAborted();
        throw error;
      }
    },
    async watermark(object, key, context) {
      const target = name(object);
      const { client, close } = await connect(url, context.signal);
      try {
        const columns = await fields(client, target);
        if (!columns.length) return;
        const column = columns.find((field) => field.name === key);
        if (!column) throw new Error('Missing update key ' + quote(key) + ' in ' + target.sql);
        if (![20, 21, 23, 700, 701, 1700, 1082, 1114, 1184].includes(column.oid)) {
          const { default: PgCursor } = await import('pg-cursor');
          const reader = client.query(
            new PgCursor<Row>('SELECT ' + quote(ident(key)) + ' AS value FROM ' + target.sql),
          );
          async function* pages() {
            for (;;) {
              const rows = await reader.read(2048);
              yield* rows;
              if (rows.length < 2048) return;
            }
          }
          return await scanWatermark(pages(), context.signal);
        }
        const { rows } = await client.query(
          'SELECT MAX(' + quote(ident(key)) + ') AS value FROM ' + target.sql,
        );
        const value: unknown = rows[0]?.value;
        return value == null ? undefined : cursor(value);
      } finally {
        await close();
      }
    },
    async write(object, batch, context) {
      context.signal.throwIfAborted();
      if (emptyAppend(batch, context)) return;
      const target = name(object);
      const { signal, options } = context;
      const before = hooks(options.pre_sql, target.sql, true);
      const after = hooks(options.post_sql, target.sql, true);
      const { client, close } = await connect(url, signal);
      try {
        await client.query('BEGIN');
        for (const sql of before) await client.query(sql);
        await updateTable(client, target, batch, context);
        for (const sql of after) await client.query(sql);
        signal.throwIfAborted();
        await client.query('COMMIT');
      } catch (error) {
        await client.query('ROLLBACK').catch(() => undefined);
        signal.throwIfAborted();
        throw error;
      } finally {
        await close();
      }
    },
  };
}
