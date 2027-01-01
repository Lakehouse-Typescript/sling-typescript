import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import { test } from 'node:test';
import { sqlite } from '../dist/sqlite.js';

const signal = new AbortController().signal;
const read = { signal, options: {} };
const write = { ...read, primaryKey: ['id'], mode: 'incremental' };
const batch = (schema, ...rows) => ({ schema, count: rows.length, rows: () => rows });
const rows = async (c, name, extra = {}) =>
  Array.fromAsync((await c.read(name, { ...read, ...extra })).rows);
const schema = { id: 'integer', name: 'string', updated: 'bigint' };

async function fixture(t) {
  const dir = await mkdtemp(join(tmpdir(), 'sling-sqlite-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const file = join(dir, 'test.sqlite');
  return { c: sqlite(file), file };
}

test('SQL identifiers, views, wildcard discovery and bound cursors', async (t) => {
  const { c } = await fixture(t);
  const a = { id: 1, name: "Lucy's", updated: 9007199254740993n };
  const b = { id: 2, name: 'Alice', updated: 9007199254740994n };
  assert.equal(await c.watermark('sales', 'updated', write), undefined);
  await c.write('sales', batch(schema, a, b), {
    ...write,
    options: { post_sql: 'CREATE VIEW sales_view AS SELECT * FROM {object}' },
  });
  assert.deepEqual(await c.discover('sal*', signal), ['sales', 'sales_view']);
  assert.deepEqual(await c.discover('main.*', signal), ['main.sales', 'main.sales_view']);
  assert.equal(c.identity('main.sales'), c.identity('SALES'));
  assert.equal(await c.watermark('main.sales', 'updated', write), b.updated);
  assert.deepEqual(await rows(c, 'sales_view', { where: "name = 'Lucy''s'" }), [a]);
  const sql = 'SELECT * FROM sales WHERE {incremental_where_cond};';
  assert.deepEqual(await rows(c, 'custom', { sql, updateKey: 'updated' }), [a, b]);
  assert.deepEqual(await rows(c, 'custom', { sql, updateKey: 'updated', watermark: a.updated }), [b]);
  assert.deepEqual(
    await rows(c, 'custom', {
      sql: 'SELECT * FROM sales WHERE name = {incremental_value}',
      watermark: a.name,
    }),
    [a],
  );
  const odd = { 'sn"ap': 1, constructor: 'yes' };
  await c.write('"strange.table"', batch({ 'sn"ap': 'integer', constructor: 'string' }, odd), {
    ...write,
    primaryKey: [],
  });
  assert.deepEqual(await rows(c, '"strange.table"'), [odd]);
  await assert.rejects(c.read('x', { ...read, sql: 'DELETE FROM sales' }), /read-only/);
  await assert.rejects(
    c.read('x', { ...read, sql: 'SELECT * FROM sales; DELETE FROM sales' }),
    /single SQL query/,
  );
  await assert.rejects(c.read('x', { ...read, sql: 'SELECT id, id FROM sales' }), /unique/);
  assert.deepEqual(await rows(c, 'sales'), [a, b]);
});

test('schema evolution, composite upserts, append, snapshot, truncate and replacement', async (t) => {
  const { c, file } = await fixture(t);
  const keys = { ...write, primaryKey: ['id', 'name'] };
  const a = { id: 1, name: 'Ada', updated: 1 };
  const b = { ...a, name: 'Sue' };
  await c.write('t', batch(schema), { ...keys, mode: 'definition-only' });
  assert.deepEqual(await rows(c, 't'), []);
  await c.write('t', batch(schema, a, b), keys);
  const extended = { ...schema, secret: 'binary', info: 'json', ok: 'boolean' };
  const updated = {
    ...a,
    updated: 2,
    secret: new Uint8Array([0, 5]),
    info: { n: 9007199254740997n },
    ok: false,
  };
  const changes = batch(extended, updated);
  await assert.rejects(
    c.write('t', changes, { ...keys, options: { add_new_columns: false } }),
    /add_new_columns/,
  );
  await c.write('t', changes, { ...keys, mode: 'backfill' });
  assert.deepEqual(await rows(c, 't', { where: 'ok=0' }), [updated]);
  assert.deepEqual(await rows(c, 't', { where: 'ok IS NULL' }), [
    { ...b, secret: null, info: null, ok: null },
  ]);
  await c.write('t', batch(schema, a), { ...keys, mode: 'truncate' });
  assert.deepEqual(await rows(c, 't'), [{ ...a, secret: null, info: null, ok: null }]);
  await c.write('t', batch(schema, b), { ...keys, mode: 'full-refresh' });
  assert.deepEqual(await rows(c, 't'), [b]);
  await c.write('history', batch(schema, a), { ...write, mode: 'snapshot' });
  await c.write('history', batch(schema, a), { ...write, mode: 'append' });
  assert.deepEqual(await rows(c, 'history'), [a, a]);
  const db = new DatabaseSync(file);
  db.exec("CREATE TABLE legacy(id INTEGER, note TEXT); INSERT INTO legacy VALUES(1,'old')");
  db.close();
  await c.write('legacy', batch({ id: 'integer', note: 'string' }, { id: 1, note: 'new' }), write);
  assert.deepEqual(await rows(c, 'legacy'), [{ id: 1, note: 'new' }]);
});

test('SQLite rollback covers hooks, replacement, cancellation and insert errors', async (t) => {
  const { c } = await fixture(t);
  const a = { id: 1, name: 'Ada', updated: 1 };
  const b = { ...a, name: 'Ed' };
  await c.write('orders', batch(schema, a), write);
  const replacement = {
    ...write,
    mode: 'full-refresh',
    options: {
      pre_sql: "CREATE TABLE audit(v TEXT); INSERT INTO audit VALUES ('start; still running')",
      post_sql: 'INSERT INTO missing SELECT * FROM {object_name}',
    },
  };
  await assert.rejects(c.write('orders', batch(schema, b), replacement), /missing/);
  assert.deepEqual(await c.discover('*', signal), ['orders']);
  await assert.rejects(c.write('orders', batch(schema, b, b), { ...write, mode: 'truncate' }), /UNIQUE/);
  await assert.rejects(
    c.write('orders', batch(schema, b), { ...write, options: { post_sql: '-- x\n COMMIT;' } }),
    /transaction/,
  );
  const stop = new AbortController();
  const interrupted = {
    ...batch(schema, b),
    *rows() {
      yield b;
      stop.abort();
    },
  };
  await assert.rejects(c.write('orders', interrupted, { ...write, signal: stop.signal }), {
    name: 'AbortError',
  });
  assert.deepEqual(await rows(c, 'orders'), [a]);
  const source = await c.read('orders', read);
  await source.close();
  await source.close();
});

test('SQLite widens its own declarations without changing strings, indexes or 64-bit values', async (t) => {
  const { c, file } = await fixture(t);
  const original = { id: 1, rev: 9007199254740993n, v: 1, flag: true };
  const shape = { id: 'bigint', rev: 'bigint', v: 'integer', flag: 'boolean' };
  await c.write('mixed', batch(shape, original), {
    ...write,
    options: { post_sql: 'CREATE INDEX mixed_v ON mixed(v)' },
  });
  const next = { id: 2n, rev: 42n, v: '001', flag: false };
  const other = { id: 3n, rev: 43n, v: { n: 9007199254740993n }, flag: true };
  const update = batch({ ...shape, v: 'string' }, next, other);
  await assert.rejects(
    c.write('mixed', update, { ...write, options: { adjust_column_type: false } }),
    /adjust_column_type/,
  );
  await c.write('mixed', update, write);
  assert.deepEqual(await rows(c, 'mixed'), [
    { ...original, v: '1' },
    { ...next, id: 2, rev: 42 },
    { ...other, id: 3, rev: 43, v: '{"n":9007199254740993}' },
  ]);
  const db = new DatabaseSync(file);
  assert.equal(db.prepare("SELECT count(*) n FROM sqlite_schema WHERE name='mixed_v'").get().n, 1);
  db.exec(
    'CREATE TABLE detail(fk BIGINT REFERENCES mixed(id) ON DELETE CASCADE); INSERT INTO detail VALUES(1)',
  );
  db.close();
  await assert.rejects(c.write('mixed', update, { ...write, mode: 'full-refresh' }), /foreign keys/);
  assert.deepEqual(await rows(c, 'detail'), [{ fk: 1 }]);
});

test('all-null updates retain the SQL type and later numeric values', async (t) => {
  const { c } = await fixture(t);
  await c.write('nullable', batch({ id: 'integer', qty: 'integer' }, { id: 1, qty: 12 }), write);
  const input = {
    ...batch({ id: 'integer', qty: 'string' }, { id: 1, qty: null }),
    untyped: (column) => column === 'qty',
  };
  await c.write('nullable', input, write);
  const current = await c.read('nullable', read);
  assert.deepEqual(current.schema, { id: 'integer', qty: 'integer' });
  assert.deepEqual(await Array.fromAsync(current.rows), [{ id: 1, qty: null }]);
  await c.write('nullable', batch({ id: 'integer', qty: 'integer' }, { id: 1, qty: 17 }), write);
  assert.deepEqual(await rows(c, 'nullable'), [{ id: 1, qty: 17 }]);
});

test('SQLite binds later numeric values as text for existing text keys and rejects colliding names', async (t) => {
  const { c } = await fixture(t);
  await c.write('t', batch({ id: 'string', v: 'string' }, { id: '1', v: 'old' }), write);
  await c.write('t', batch({ id: 'integer', v: 'integer' }, { id: 1, v: 2 }), write);
  assert.deepEqual(await rows(c, 't'), [{ id: '1', v: '2' }]);
  await assert.rejects(
    c.write('t', batch({ id: 'integer', v: 'integer', V: 'integer' }, { id: 1, v: 3, V: 4 }), write),
    /unique SQL column/,
  );
  assert.deepEqual(await rows(c, 't'), [{ id: '1', v: '2' }]);
});

test('SQLite text watermarks compare numeric strings and instants across offsets', async (t) => {
  const { c } = await fixture(t);
  const schema = { id: 'integer', rev: 'string', ts: 'string' };
  const a = { id: 1, rev: '9', ts: '2026-01-03T02:03:04.001024+02:00' };
  const b = { id: 2, rev: '10', ts: '2026-01-03T00:03:04.001025Z' };
  await c.write('times', batch(schema, a, b, { id: 3, rev: null, ts: null }), write);
  assert.equal(await c.watermark('times', 'rev', write), '10');
  assert.equal(await c.watermark('times', 'ts', write), b.ts);
  assert.deepEqual(await rows(c, 'times', { where: 'id=1' }), [a]);
});
