import assert from 'node:assert/strict';
import { test } from 'node:test';
import { postgres } from '../../dist/postgres.js';

const socket = process.env.SLING_TEST_SOCKET;
assert.ok(socket, 'Start an isolated server with npm run test:postgres');
const url = 'postgresql://sling@localhost/postgres?host=' + encodeURIComponent(socket);
const c = postgres(url);
const signal = new AbortController().signal;
const read = { signal, options: {} };
const write = { ...read, primaryKey: ['id'], mode: 'incremental' };
const batch = (schema, rows) => ({ schema, count: rows.length, rows: () => rows });
const rows = async (object, extra = {}) =>
  Array.fromAsync((await c.read(object, { ...read, ...extra })).rows);
const schema = { id: 'integer', label: 'string', rev: 'bigint' };

test('stream across cursor pages, bind placeholders and discover tables in a named schema', async () => {
  const data = Array.from({ length: 1100 }, (_, i) => ({
    id: i,
    label: "value'" + i,
    rev: 9007199254740992n + BigInt(i),
  }));
  const table = 'shop.events';
  assert.equal(await c.watermark(table, 'rev', write), undefined);
  await c.write(table, batch(schema, data), write);
  assert.equal(await c.watermark(table, 'rev', write), data.at(-1).rev);
  assert.deepEqual(await c.discover('shop.*', signal), [table]);
  assert.equal(c.identity('events'), c.identity('public.events'));
  assert.deepEqual(await rows(table, { sql: 'SELECT * FROM shop.events ORDER BY id;' }), data);
  const sql = 'SELECT * FROM shop.events WHERE {incremental_where_cond} ORDER BY id';
  assert.deepEqual(
    await rows('custom', { sql, updateKey: 'rev', watermark: data[1097].rev }),
    data.slice(-2),
  );
  assert.deepEqual(
    await rows('custom', {
      sql: 'SELECT * FROM shop.events WHERE label = {incremental_value}',
      watermark: data[20].label,
    }),
    [data[20]],
  );
  const empty = await c.read(table, { ...read, where: 'false' });
  assert.deepEqual(empty.schema, schema);
  assert.deepEqual(await Array.fromAsync(empty.rows), []);
  const early = await c.read(table, read);
  await early.rows.next();
  await early.close();
  await early.close();
  await assert.rejects(c.read(table, { ...read, sql: 'DELETE FROM shop.events' }));
  await assert.rejects(c.read(table, { ...read, sql: 'SELECT id, id FROM shop.events' }), /unique/);
});

test('PostgreSQL schema changes, upserts, exact binary and JSON values and transactional hooks', async () => {
  const table = 'archive';
  const a = { id: 1, label: 'Ada', rev: 1 };
  await c.write(table, batch(schema, []), { ...write, mode: 'definition-only' });
  await c.write(table, batch(schema, [a]), write);
  const b = {
    id: 1,
    label: 'updated',
    rev: 2,
    ok: true,
    bytes: Buffer.from([1, 0, 9]),
    info: { n: 9007199254740993n },
  };
  const extended = { ...schema, ok: 'boolean', bytes: 'binary', info: 'json' };
  const changes = batch(extended, [b]);
  await assert.rejects(
    c.write(table, changes, { ...write, options: { add_new_columns: false } }),
    /add_new_columns/,
  );
  await c.write(table, changes, { ...write, mode: 'backfill' });
  assert.deepEqual(await rows(table), [b]);
  await assert.rejects(
    c.write(table, batch(schema, [a]), {
      ...write,
      mode: 'full-refresh',
      options: {
        pre_sql: 'CREATE TABLE audit(id int)',
        post_sql: 'INSERT INTO missing SELECT id FROM {object}',
      },
    }),
    /missing/,
  );
  assert.deepEqual(await rows(table), [b]);
  assert.deepEqual(await c.discover('*', signal), [table]);
  await c.write(table, batch(schema, [a]), { ...write, mode: 'truncate' });
  assert.deepEqual(await rows(table), [{ ...a, ok: null, bytes: null, info: null }]);
  await c.write(table, batch(schema, [a]), { ...write, mode: 'full-refresh' });
  assert.deepEqual(await rows(table), [a]);
  const changed = batch({ ...schema, rev: 'string' }, [{ ...a, rev: 'test' }]);
  await assert.rejects(
    c.write(table, changed, { ...write, options: { adjust_column_type: false } }),
    /adjust_column_type/,
  );
  await c.write(table, changed, write);
  assert.deepEqual(await rows(table), [{ ...a, rev: 'test' }]);
});

test('server type precision, cancellation and identifier lengths', async () => {
  const sql = "SELECT 12.00000000000001::numeric AS n, '2026-01-01 01:02:03.123456'::timestamp AS ts";
  assert.deepEqual(await rows('custom', { sql }), [
    { n: '12.00000000000001', ts: '2026-01-01 01:02:03.123456' },
  ]);
  await assert.rejects(c.write('x'.repeat(64), batch(schema, []), write), /63 bytes/);
  await assert.rejects(
    c.read('custom', { ...read, sql: 'SELECT pg_sleep(10)', signal: AbortSignal.timeout(100) }),
    { name: 'TimeoutError' },
  );
});

test('UTC cursors retain microseconds and mixed text uses JSON for nested values', async () => {
  const sql = "SELECT '2026-01-03T02:03:04.001024+02:00'::timestamptz as t";
  assert.deepEqual(await rows('custom', { sql }), [{ t: '2026-01-03T00:03:04.001024Z' }]);
  const data = [
    { id: 1, s: 'prefix' },
    { id: 2, s: [1, { x: 9007199254740993n }] },
  ];
  await c.write('mixed', batch({ id: 'bigint', s: 'string' }, data), write);
  assert.deepEqual(await rows('mixed', { sql: 'SELECT * FROM mixed ORDER BY id' }), [
    data[0],
    { id: 2, s: '[1,{"x":9007199254740993}]' },
  ]);
  assert.deepEqual(await rows('mixed', { where: "s = '{incremental_value}'", watermark: 'prefix' }), [
    data[0],
  ]);
});

test('null-only upserts retain typed PostgreSQL columns', async () => {
  await c.write('maybe', batch(schema, [{ id: 1, label: 'initial', rev: 1 }]), write);
  const input = {
    ...batch({ ...schema, rev: 'string' }, [{ id: 1, label: 'changed', rev: null }]),
    untyped: (column) => column === 'rev',
  };
  await c.write('maybe', input, write);
  const current = await c.read('maybe', read);
  assert.deepEqual(current.schema, schema);
  assert.deepEqual(await Array.fromAsync(current.rows), [{ id: 1, label: 'changed', rev: null }]);
});

test('YAML-style replication round trips PostgreSQL through SQLite with resume and exact IDs', async (t) => {
  const { runReplication } = await import('../../dist/engine.js');
  const { mkdtemp, rm } = await import('node:fs/promises');
  const { tmpdir } = await import('node:os');
  const { join } = await import('node:path');
  const dir = await mkdtemp(join(tmpdir(), 'sling-pg-copy-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const sqlite = { type: 'sqlite', path: join(dir, 'local.sqlite') };
  const shape = { id: 'bigint', payload: 'json', ok: 'boolean', rev: 'bigint' };
  const a = { id: 9007199254740993n, payload: { items: [1, 9007199254740995n] }, ok: false, rev: 1 };
  await c.write('src.orders', batch(shape, [a]), write);
  const job = {
    source: url,
    target: sqlite,
    defaults: { mode: 'incremental', primary_key: 'id', update_key: 'rev', object: '{stream_table}' },
    streams: { 'src.*': null },
  };
  assert.equal((await runReplication(job)).rowsWritten, 1);
  assert.equal((await runReplication(job)).rowsWritten, 0);
  const b = { ...a, ok: true, rev: 2 };
  await c.write('src.orders', batch(shape, [b]), write);
  assert.equal((await runReplication(job)).rowsWritten, 1);
  await runReplication({ source: sqlite, target: url, streams: { orders: { object: 'copy.orders' } } });
  assert.deepEqual(await rows('copy.orders'), [b]);
});

test('trusted PostgreSQL hooks accept dollar-quoted bodies and preserve transaction scope', async () => {
  const options = { post_sql: "DO $body$ BEGIN UPDATE {object} SET label = 'ok; done'; END $body$;" };
  await c.write('hook_test', batch(schema, [{ id: 1, label: 'initial', rev: 1 }]), { ...write, options });
  assert.deepEqual(await rows('hook_test'), [{ id: 1, label: 'ok; done', rev: 1 }]);
  await assert.rejects(
    c.write('hook_test', batch(schema, []), { ...write, options: { pre_sql: 'COMMIT' } }),
    /transaction/,
  );
});

test('PostgreSQL streams text watermarks and retains native timestamp precision', async () => {
  const start = '2026-01-03T02:03:04.001024+02:00';
  const end = '2026-01-03T00:03:04.001025Z';
  const entries = Array.from({ length: 2050 }, (_, i) => ({
    id: i,
    rev: String(i),
    ts: i === 2049 ? end : start,
  }));
  const shape = { id: 'integer', rev: 'string', ts: 'string' };
  await c.write('time_text', batch(shape, entries), write);
  assert.equal(await c.watermark('time_text', 'rev', write), '2049');
  assert.equal(await c.watermark('time_text', 'ts', write), end);
  const options = { pre_sql: 'CREATE TABLE {object} (id INTEGER PRIMARY KEY, rev TEXT, ts TIMESTAMPTZ)' };
  await c.write('time_native', batch(shape, [entries[0], entries[2049]]), { ...write, options });
  assert.equal(await c.watermark('time_native', 'ts', write), end);
  assert.deepEqual(await rows('time_native', { where: 'id=0' }), [
    { ...entries[0], ts: '2026-01-03T00:03:04.001024Z' },
  ]);
});
