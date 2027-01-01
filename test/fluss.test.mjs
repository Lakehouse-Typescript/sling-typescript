import assert from 'node:assert/strict';
import test from 'node:test';
import { fluss } from '../dist/fluss.js';

const context = { signal: new AbortController().signal, options: {} };
const info = {
  schemaId: 2,
  uuid: 'orders-1',
  primaryKey: ['id'],
  schema: {
    id: 'bigint',
    amount: 'decimal(30,4)',
    note: 'string?',
    created: 'timestamp_ltz',
    raw: 'bytes',
  },
};
const row = {
  id: 9007199254740993n,
  amount: '9007199254740993.0001',
  note: null,
  created: new Date(500),
  raw: Uint8Array.of(255, 0),
};
const cursor = (nextOffset) => ({
  tableId: info.uuid,
  positions: [{ partitionId: 1, bucket: 0, nextOffset }],
});

test('Fluss snapshots expose schema even for an empty table and preserve exact native values', async () => {
  const table = { info, snapshot: () => ({ schemaId: 2, rows: [row] }) };
  const empty = { info, snapshot: () => ({ schemaId: 2, rows: [] }) };
  const source = fluss({ orders: table, orders_empty: empty, events: table });
  assert.deepEqual(await source.discover('orders*', context.signal), ['orders', 'orders_empty']);
  const input = await source.read('orders', context);
  assert.deepEqual(input.schema, {
    id: 'bigint',
    amount: 'string',
    note: 'string',
    created: 'string',
    raw: 'binary',
  });
  assert.deepEqual(await Array.fromAsync(input.rows), [{ ...row, created: row.created.toISOString() }]);
  const blank = await source.read('orders_empty', context);
  assert.deepEqual(blank.schema, input.schema);
  assert.deepEqual(await Array.fromAsync(blank.rows), []);
  await assert.rejects(source.read('other', context), /Unknown Fluss/);
  await assert.rejects(source.read('orders', { ...context, where: 'id=1' }), /SQL/);
  await assert.rejects(source.read('orders', { ...context, signal: AbortSignal.abort() }), {
    name: 'AbortError',
  });
  await assert.rejects(
    fluss({ table }, { from: { table: cursor(1n) } }).read('table', context),
    /changes view/,
  );
});

test('Fluss change pages honor the captured end, an exact cursor, metadata and cancellation', async () => {
  const start = 9007199254740993n;
  const from = cursor(start);
  const stop = start + 2n;
  const calls = [];
  const table = {
    info: async () => info,
    cursor: async () => cursor(stop),
    async read({ from, until, limit }, signal) {
      const offset = from.positions[0].nextOffset;
      calls.push(offset);
      assert.equal(limit, 1);
      assert.deepEqual(until, cursor(stop));
      signal.throwIfAborted();
      if (offset >= stop) return { records: [], cursor: from };
      return {
        records: [
          {
            row,
            kind: offset === start ? '-U' : '+U',
            partitionId: 1,
            bucket: 0,
            schemaId: 2,
            timestamp: 500,
            offset,
          },
        ],
        cursor: cursor(offset + 1n),
      };
    },
  };
  const source = fluss({ orders: table }, { view: 'changes', pageSize: 1, from: { orders: from } });
  from.positions[0].nextOffset = 0n;
  const input = await source.read('orders', context);
  const rows = await Array.fromAsync(input.rows);
  assert.deepEqual(
    rows.map((r) => [r._fluss_kind, r._fluss_offset]),
    [
      ['-U', start],
      ['+U', start + 1n],
    ],
  );
  assert.deepEqual(rows[1], {
    ...row,
    created: row.created.toISOString(),
    _fluss_kind: '+U',
    _fluss_offset: start + 1n,
    _fluss_bucket: 0,
    _fluss_partition: 1,
    _fluss_timestamp: 500,
    _fluss_schema_id: 2,
  });
  const controller = new AbortController();
  const { rows: partial } = await source.read('orders', { ...context, signal: controller.signal });
  await partial.next();
  controller.abort();
  await assert.rejects(partial.next(), { name: 'AbortError' });
  assert.deepEqual(calls, [start, start + 1n, stop, start]);
});

test('Fluss rejects collisions, stale or incomplete ranges and ambiguous watermarks', async () => {
  const log = {
    info: { ...info, primaryKey: [] },
    cursor: (where) => cursor(where === 'earliest' ? 0n : 2n),
    read: () => ({ records: [], cursor: cursor(0n) }),
  };
  assert.throws(() => fluss({ log }, { pageSize: 0 }), /pageSize/);
  assert.throws(() => fluss({ log }, { until: { missing: cursor(1n) } }), /Unknown Fluss/);
  assert.throws(() => fluss({ log }, { from: { log: null } }), /Invalid Fluss cursor/);
  const incomplete = await fluss({ log }).read('log', context);
  await assert.rejects(Array.fromAsync(incomplete.rows), /Incomplete Fluss/);
  const stale = fluss({ log }, { from: { log: { tableId: 'old', positions: [] } } });
  await assert.rejects(stale.read('log', context), /cursor for this/);
  const wrongEnd = fluss({ log }, { until: { log: { tableId: 'old', positions: [] } } });
  await assert.rejects(wrongEnd.read('log', context), /cursor for this/);
  const collision = { info: { ...info, schema: { _fluss_kind: 'string' } } };
  await assert.rejects(
    fluss({ collision }, { view: 'changes' }).read('collision', context),
    /already exists/,
  );
  const multi = {
    ...log,
    cursor: () => ({
      tableId: info.uuid,
      positions: [0, 1].map((bucket) => ({ partitionId: 1, bucket, nextOffset: 0n })),
    }),
  };
  await assert.rejects(
    fluss({ multi }, { view: 'changes' }).read('multi', { ...context, updateKey: '_fluss_offset' }),
    /local to each bucket/,
  );
});
