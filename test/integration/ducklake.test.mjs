import { test } from 'node:test';
import assert from 'node:assert/strict';
import { mkdtemp, rm, readFile, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { DuckLake } from 'ducklake-typescript';
import { ducklake, runTask } from '../../dist/index.js';
import { Stage } from '../../dist/stage.js';

const signal = new AbortController().signal;
const context = { mode: 'incremental', primaryKey: ['account', 'id'], options: {}, signal };

async function setup(t, table = 'sales.eu.orders') {
  const root = await mkdtemp(join(tmpdir(), 'sling-duck-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const path = join(root, 'warehouse', 'lake.sqlite');
  const lake = ducklake(path);
  return {
    path,
    lake,
    table,
    async write(rows, options = {}, schema = {}) {
      const mode = options.mode ?? context.mode;
      const data = new Stage(['incremental', 'backfill'].includes(mode) ? context.primaryKey : []);
      try {
        data.declare(schema);
        for (const row of rows) data.add(row);
        await lake.write(table, data, { ...context, ...options });
      } finally {
        data.close();
      }
    },
    async read() {
      const input = await lake.read(table, context);
      try {
        const rows = await Array.fromAsync(input.rows);
        return { schema: input.schema, rows };
      } finally {
        await input.close();
      }
    },
  };
}

test('DuckLake commits composite-key upserts and schema evolution in one snapshot', async (t) => {
  const { path, lake, table, write, read } = await setup(t);
  assert.equal(await lake.watermark(table, 'rev', context), undefined);
  await write([
    { account: 'A', id: 1, rev: 1, details: { items: [1] } },
    { account: 'B', id: 1, rev: 2, details: null },
  ]);
  const catalog = await DuckLake.open({ catalog: path, readOnly: true });
  try {
    const before = await catalog.currentSnapshot();
    const update = {
      account: 'A',
      id: 1,
      rev: 9007199254740993n,
      details: { n: 9007199254740993n },
      paid: false,
    };
    await write([update]);
    assert.equal((await catalog.currentSnapshot()).id, before.id + 1);
    assert.deepEqual(await catalog.read(table, { snapshot: before.id, columns: ['rev'] }), [
      { rev: 1 },
      { rev: 2 },
    ]);
    await write([update], { mode: 'backfill' });
    const { schema, rows } = await read();
    assert.deepEqual(schema, {
      account: 'string',
      id: 'integer',
      rev: 'bigint',
      details: 'json',
      paid: 'boolean',
    });
    assert.deepEqual(
      rows.sort((a, b) => a.account.localeCompare(b.account)),
      [update, { account: 'B', id: 1, rev: 2, details: null, paid: null }],
    );
    assert.equal(await lake.watermark(table, 'rev', context), update.rev);
    assert.deepEqual(await lake.discover('sales.*.ord*', signal), [table]);
    await assert.rejects(lake.watermark(table, 'missing', context), /Missing update key/);
  } finally {
    await catalog.close();
  }
});

test('DuckLake rolls back an invalid replacement after deleting old rows', async (t) => {
  const { lake, write, read } = await setup(t, 'orders');
  assert.equal(lake.identity('ORDERS'), lake.identity('main.orders'));
  const original = [{ id: 1, account: 'A', rev: 1 }];
  await write(original);
  assert.deepEqual(await lake.discover('*', signal), ['orders']);
  assert.deepEqual(await lake.discover('main.*', signal), ['main.orders']);
  const invalid = [{ id: 1, account: 'A', rev: 1n << 70n, extra: 'fails' }];
  await assert.rejects(write(invalid, { mode: 'full-refresh' }), /range/i);
  await assert.rejects(
    write(invalid, { options: { add_new_columns: false, adjust_column_type: false } }),
    /adjust_column_type|add_new_columns/,
  );
  assert.deepEqual((await read()).rows, original);
  await write([], { mode: 'truncate' });
  assert.deepEqual((await read()).rows, []);
  await write(original, { mode: 'snapshot' });
  await write(original, { mode: 'snapshot' });
  assert.deepEqual((await read()).rows, [...original, ...original]);
});

test('DuckLake creates definitions and rejects unsupported hooks before writing', async (t) => {
  const { lake, table, write, read } = await setup(t, 'events');
  const schema = { id: 'integer', name: 'string' };
  await write([], { mode: 'definition-only' }, schema);
  assert.deepEqual(await read(), { schema, rows: [] });
  await assert.rejects(lake.read(table, { ...context, sql: 'SELECT * FROM events' }), /SQL source/);
  await assert.rejects(write([], { options: { post_sql: 'SELECT 1' } }), /SQL target/);
  await assert.rejects(write([], { signal: AbortSignal.abort() }), { name: 'AbortError' });
});

test('DuckLake resolves a new all-null column when a later row supplies a type', async (t) => {
  const { write, read } = await setup(t);
  await write([{ account: 'A', id: 1, total: null }]);
  await write([{ account: 'B', id: 2, total: 11.5 }]);
  const { schema, rows } = await read();
  assert.equal(schema.total, 'float');
  assert.deepEqual(
    rows.sort((a, b) => a.id - b.id),
    [
      { account: 'A', id: 1, total: null },
      { account: 'B', id: 2, total: 11.5 },
    ],
  );
});

test('JSON Lines through Parquet, Iceberg and DuckLake preserves exact nested integers on replay', async (t) => {
  const cwd = await mkdtemp(join(tmpdir(), 'sling-chain-'));
  t.after(() => rm(cwd, { recursive: true, force: true }));
  const lines = '{"id":1,"rev":3,"items":[{"n":9007199254740993}]}\n{"id":2,"rev":1,"items":[]}\n';
  await writeFile(join(cwd, 'orders.jsonl'), lines);
  await runTask({ stream: 'orders.jsonl', object: 'orders.parquet' }, { cwd });
  const load = {
    stream: 'orders.parquet',
    target: 'iceberg://warehouse',
    object: 'sales.orders',
    mode: 'incremental',
    primary_key: 'id',
    update_key: 'rev',
  };
  assert.equal((await runTask(load, { cwd })).rowsWritten, 2);
  assert.equal((await runTask(load, { cwd })).rowsWritten, 0);
  const target = 'ducklake://db/duck.sqlite';
  const migrate = { source: load.target, stream: 'sales.*', target, object: 'main.{stream_table}' };
  assert.equal((await runTask(migrate, { cwd })).rowsWritten, 2);
  await runTask({ source: target, stream: 'orders', object: 'export.jsonl' }, { cwd });
  const output = await readFile(join(cwd, 'export.jsonl'), 'utf8');
  assert.deepEqual(output.trim().split('\n').sort(), lines.trim().split('\n').sort());
});

test('DuckLake upserts preserve unselected columns and clear explicitly null values', async (t) => {
  const { write, read } = await setup(t);
  const old = { account: 'A', id: 1, rev: 1, nested: { items: [9007199254740993n] }, note: 'clear me' };
  await write([old]);
  await write([
    { account: 'A', id: 1, rev: 2, note: null },
    { account: 'B', id: 1, rev: 3, note: null },
  ]);
  assert.deepEqual(
    (await read()).rows.sort((a, b) => a.account.localeCompare(b.account)),
    [
      { ...old, rev: 2, note: null },
      { account: 'B', id: 1, rev: 3, nested: null, note: null },
    ],
  );
});
