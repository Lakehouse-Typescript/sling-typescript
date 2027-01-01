import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { Client, Fluss } from '../../../fluss-typescript/dist/index.js';
import { serve } from '../../../fluss-typescript/dist/server/index.js';
import { fluss, runReplication, sqlite } from 'sling-typescript';
import { archiveOrders } from '../../examples/fluss.mjs';

const context = { signal: new AbortController().signal, options: {} };

async function fixture(t) {
  const db = new Fluss();
  const server = await serve(db);
  t.after(async () => {
    await server.close();
    db.close();
  });
  return { db, client: new Client(server.url) };
}

test('Fluss embedded and HTTP snapshots replicate exact current values into SQLite', async (t) => {
  const { db, client } = await fixture(t);
  const folder = await mkdtemp(join(tmpdir(), 'sling-fluss-'));
  t.after(() => rm(folder, { recursive: true, force: true }));
  const archive = sqlite(join(folder, 'archive.db'));
  const local = db.createTable(
    'orders',
    { id: 'bigint', amount: 'decimal(25,2)', raw: 'bytes?', created: 'timestamp', paid: 'boolean' },
    { primaryKey: ['id'], buckets: 2 },
  );
  const row = {
    id: 9007199254740993n,
    amount: '9007199254740993.05',
    raw: Uint8Array.of(0, 3, 255),
    created: new Date(500),
    paid: false,
  };
  local.upsert(row);
  local.patch({ id: row.id, paid: true });
  local.upsert({ ...row, id: 2n });
  local.delete({ id: 2n });
  const remote = await client.table('orders');
  const warehouse = fluss({ local, remote });
  const job = { source: 'warehouse', target: 'archive', streams: { '*': { object: '{stream_name}' } } };
  const result = await runReplication(job, { connectors: { warehouse, archive } });
  assert.equal(result.rowsWritten, 2);
  for (const stream of result.streams) {
    const data = await archive.read(stream.object, context);
    assert.deepEqual(await Array.fromAsync(data.rows), [
      { ...row, created: row.created.toISOString(), paid: true },
    ]);
  }
  const source = fluss({ remote }, { view: 'changes', pageSize: 1 });
  const changes = await Array.fromAsync((await source.read('remote', context)).rows);
  assert.deepEqual(
    changes.map((r) => [r._fluss_kind, r.id, r.paid]),
    [
      ['+I', row.id, false],
      ['-U', row.id, false],
      ['+U', row.id, true],
      ['+I', 2n, false],
      ['-D', 2n, false],
    ],
  );
});

test('Fluss paged logs stop at the captured end, resume across buckets and surface expired cursors', async (t) => {
  const { db, client } = await fixture(t);
  const local = db.createTable('events', { n: 'int' }, { buckets: 2 });
  local.append({ n: 1 }, { bucket: 1 });
  const start = local.cursor();
  local.append({ n: 2 }, { bucket: 0 });
  local.append({ n: 3 }, { bucket: 1 });
  const events = await client.table('events');
  const until = await events.cursor();
  const replay = fluss({ events }, { pageSize: 1, from: { events: start }, until: { events: until } });
  const source = fluss({ events }, { pageSize: 1, from: { events: start } });
  const input = await source.read('events', context);
  local.append({ n: 4 }, { bucket: 0 });
  assert.deepEqual(await Array.fromAsync(input.rows), [{ n: 2 }, { n: 3 }]);
  const next = fluss({ events }, { from: { events: until } });
  until.positions.length = 0;
  for (let attempt = 0; attempt < 2; attempt++) {
    const bounded = await replay.read('events', context);
    assert.deepEqual(await Array.fromAsync(bounded.rows), [{ n: 2 }, { n: 3 }]);
  }
  assert.deepEqual(await Array.fromAsync((await next.read('events', context)).rows), [{ n: 4 }]);
  local.trim(start);
  const retained = await fluss({ local }, { pageSize: 1 }).read('local', context);
  assert.deepEqual(await Array.fromAsync(retained.rows), [{ n: 2 }, { n: 3 }, { n: 4 }]);
  local.trim(local.cursor());
  const expired = await source.read('events', context);
  await assert.rejects(Array.fromAsync(expired.rows), { code: 'OFFSET_RANGE' });
});

test('a bounded change archive is safe to replay while producers keep writing', async (t) => {
  const { db, client } = await fixture(t);
  const folder = await mkdtemp(join(tmpdir(), 'sling-fluss-'));
  t.after(() => rm(folder, { recursive: true, force: true }));
  const archive = sqlite(join(folder, 'archive.db'));
  const events = db.createTable('events', { n: 'int' }, { buckets: 2 });
  const remote = await client.table('events');
  const first = events.cursor();
  events.append({ n: 1 }, { bucket: 0 });
  events.append({ n: 2 }, { bucket: 1 });
  const cut = events.cursor();
  events.append({ n: 3 }, { bucket: 0 });
  const job = {
    source: 'warehouse',
    target: 'archive',
    streams: {
      events: {
        object: 'history',
        mode: 'incremental',
        primary_key: ['_fluss_partition', '_fluss_bucket', '_fluss_offset'],
      },
    },
  };
  const run = (start, end) => {
    const warehouse = fluss(
      { events: remote },
      { view: 'changes', from: { events: start }, until: { events: end }, pageSize: 1 },
    );
    return runReplication(job, { connectors: { warehouse, archive } });
  };
  const contents = async () => {
    const input = await archive.read('history', { ...context, sql: 'SELECT n FROM history ORDER BY n' });
    return Array.fromAsync(input.rows, (row) => row.n);
  };
  await run(first, cut);
  await run(first, cut);
  assert.deepEqual(await contents(), [1, 2]);
  await run(cut, events.cursor());
  assert.deepEqual(await contents(), [1, 2, 3]);
});

test('the archive example checkpoints only after a confirmed write and recovers a lost reply', async (t) => {
  const { db, client } = await fixture(t);
  const folder = await mkdtemp(join(tmpdir(), 'sling-fluss-'));
  t.after(() => rm(folder, { recursive: true, force: true }));
  const archive = sqlite(join(folder, 'archive.db'));
  const orders = db.createTable('orders', { id: 'int' }, { primaryKey: ['id'] });
  orders.upsert({ id: 1 });
  const remote = await client.table('orders');
  const interrupted = {
    ...archive,
    async write(...args) {
      await archive.write(...args);
      throw new Error('lost reply');
    },
  };
  await assert.rejects(archiveOrders(remote, interrupted), /lost reply/);
  assert.equal(orders.committed('order-history'), undefined);
  assert.equal((await archiveOrders(remote, archive)).rowsWritten, 1);
  assert.deepEqual(orders.committed('order-history'), orders.cursor());
  orders.delete({ id: 1 });
  assert.equal((await archiveOrders(remote, archive)).rowsWritten, 1);
  assert.equal((await archiveOrders(remote, archive)).rowsWritten, 0);
  const history = await archive.read('order_history', {
    ...context,
    sql: 'SELECT _fluss_kind FROM order_history ORDER BY _fluss_offset',
  });
  assert.deepEqual(await Array.fromAsync(history.rows, (row) => row._fluss_kind), ['+I', '-D']);
});
