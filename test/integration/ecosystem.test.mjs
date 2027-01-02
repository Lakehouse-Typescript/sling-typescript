import assert from 'node:assert/strict';
import test from 'node:test';
import { mkdtemp, readFile, writeFile, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { changeLogSink, runTask, discover, sqlite } from '../../dist/index.js';
import {
  runTransfer,
  inspectTransfer,
  debeziumChanges,
} from '../../../transferia-typescript/dist/index.js';
import { SqliteStore } from '../../../lakeflow-typescript/dist/checkpoints/sqlite.js';
import { pipeline } from '../../../seatunnel-typescript/dist/index.js';

async function sandbox(t) {
  const cwd = await mkdtemp(join(tmpdir(), 'sling-ecosystem-'));
  t.after(() => rm(cwd, { recursive: true, force: true }));
  return cwd;
}

test('Airbyte JSONL source to Parquet, then through an Airbyte destination to SeaTunnel', async (t) => {
  const cwd = await sandbox(t);
  const input = join(cwd, 'raw.jsonl');
  const path = join(cwd, 'out.jsonl');
  await writeFile(input, '{"id":1,"name":" Ada "}\n{"id":2,"name":" Eve "}\n');
  const source = {
    type: 'airbyte',
    connector: 'jsonl-file',
    config: { path: input, stream_name: 'orders', namespace: 'sales' },
  };
  assert.deepEqual(await discover(source, 'sales.*'), ['sales.orders']);
  const result = await runTask(
    { source, stream: 'sales.orders', object: 'orders.parquet', transforms: ['trim_space'] },
    { cwd },
  );
  assert.equal(result.rowsWritten, 2);
  const task = {
    stream: 'orders.parquet',
    target: { type: 'airbyte', connector: 'jsonl-file', config: { path } },
    object: 'data.orders',
  };
  await runTask(task, { cwd });
  await runTask(task, { cwd });
  const envelopes = (await readFile(path, 'utf8'))
    .trim()
    .split('\n')
    .map((s) => JSON.parse(s));
  assert.equal(envelopes.length, 2);
  assert.equal(envelopes[0].namespace, 'data');
  const buyers = await pipeline(envelopes)
    .map((e) => ({ buyer: e.data.name }))
    .collect();
  assert.deepEqual(buyers, [{ buyer: 'Ada' }, { buyer: 'Eve' }]);
  await assert.rejects(discover({ ...source, connector: './nonbuiltin.mjs' }), /built-in/);
});

test('restart after a lost reply preserves every change at the same source offset', async (t) => {
  const cwd = await sandbox(t);
  const offset = 9007199254740993n;
  const source = {
    id: 'sales/v1',
    partitions: [0],
    start: new Map([[0, offset]]),
    *replication({ nextOffset }) {
      if (nextOffset > offset) return;
      const before = { id: 1, state: 'new' },
        after = { id: 1, state: 'paid' };
      const events = [
        { op: 'c', after: before },
        { op: 'u', before, after },
        { op: 'd', before: after },
        { op: 't' },
      ];
      yield { offset, changes: events.flatMap((event) => debeziumChanges(event, 'orders')) };
    },
  };
  const path = join(cwd, 'history.sqlite');
  const sink = changeLogSink({ id: 'history', target: 'sqlite://' + path, object: 'history' });
  const calls = [];
  let interrupt = true;
  const transfer = {
    id: 'orders-v1',
    source,
    chunkSize: 1,
    sinks: [
      {
        ...sink,
        async write(d) {
          calls.push(d.index);
          const receipt = await sink.write(d);
          if (interrupt && d.index === 1) throw new Error('reply lost');
          return receipt;
        },
      },
    ],
  };
  const db = join(cwd, 'offsets.sqlite');
  let store = new SqliteStore(db);
  try {
    await assert.rejects(runTransfer(transfer, store), { code: 'DELIVERY' });
    assert.equal((await inspectTransfer(store, transfer.id)).partitions[0].pending.index, 1);
    store.close();
    interrupt = false;
    store = new SqliteStore(db);
    await runTransfer(transfer, store);
    assert.deepEqual(calls, [0, 1, 1, 2, 3]);
    assert.equal((await inspectTransfer(store, transfer.id)).partitions[0].nextOffset, offset + 1n);
  } finally {
    store.close();
  }
  const input = await sqlite(path).read('history', {
    signal: new AbortController().signal,
    options: {},
    sql: 'SELECT * FROM history ORDER BY change_index',
  });
  const rows = await Array.fromAsync(input.rows);
  assert.deepEqual(
    rows.map((r) => r.operation),
    ['insert', 'update', 'delete', 'truncate'],
  );
  assert.ok(rows.every((r) => r.source_offset === String(offset)));
  assert.equal(rows[1].before_image.state, 'new');
  assert.equal(rows[2].before_image.state, 'paid');
  assert.equal(rows[3].after_image, null);
});
