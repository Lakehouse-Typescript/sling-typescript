import { test } from 'node:test';
import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { Operator } from '../../../opendal-typescript/dist/index.js';
import { opendal, discover, runTask } from '../../dist/index.js';

const signal = new AbortController().signal;
const incremental = { primary_key: 'id', update_key: 'rev', mode: 'incremental' };

function memory(t) {
  const store = new Operator('memory', { versioning: true });
  t.after(() => store.close());
  return store;
}

async function rows(connector, name) {
  const input = await connector.read(name, { signal, options: {} });
  try {
    return await Array.fromAsync(input.rows);
  } finally {
    await input.close();
  }
}

test('OpenDAL scopes discovery to a prefix and round trips gzip Parquet through real operators', async (t) => {
  const store = memory(t);
  await store.write('incoming/orders.csv', 'id,city\n9007199254740993,Zürich\n');
  await store.write('incoming/eu/details.csv', 'id,city\n2,Oslo\n');
  await store.write('other/private.csv', 'id,city\n3,Paris\n');
  const incoming = opendal(store, 'incoming/');
  const archive = opendal(store, 'archive');
  const options = { connectors: { incoming, archive }, threads: 2 };
  assert.deepEqual(await discover('incoming', '**/*.csv', options), ['eu/details.csv', 'orders.csv']);
  assert.deepEqual(await discover('incoming', 'eu/', options), ['eu/details.csv']);
  const result = await runTask(
    {
      source: 'incoming',
      stream: '**/*.csv',
      target: 'archive',
      object: '{stream_file_name}.parquet.gz',
    },
    options,
  );
  assert.equal(result.rowsWritten, 2);
  assert.deepEqual(await rows(archive, 'orders.parquet.gz'), [{ id: 9007199254740993n, city: 'Zürich' }]);
  assert.deepEqual(await rows(archive, 'details.parquet.gz'), [{ id: 2, city: 'Oslo' }]);
  assert.deepEqual(await archive.discover('*', signal), ['details.parquet.gz', 'orders.parquet.gz']);
  assert.equal(incoming.identity('orders.csv'), opendal(store, '/incoming').identity('./orders.csv'));
  await assert.rejects(
    incoming.read('../other/private.csv', { signal, options: {} }),
    /relative OpenDAL path/,
  );
  await assert.rejects(incoming.discover('**', AbortSignal.abort()), { name: 'AbortError' });
  assert.equal(await store.exists('incoming/orders.csv'), true);
});

test('OpenDAL advances the target watermark, merges updates and replays bounded backfills', async (t) => {
  const store = memory(t);
  const remote = opendal(store);
  const task = {
    source: 'remote',
    stream: 'source.jsonl',
    target: 'remote',
    object: 'target.jsonl',
    ...incremental,
  };
  const options = { connectors: { remote } };
  await store.write(task.stream, '{"id":1,"rev":1,"city":"Oslo"}\n{"id":2,"rev":2,"city":"Rome"}\n');
  assert.equal((await runTask(task, options)).rowsWritten, 2);
  const saved = await store.stat(task.object);
  assert.equal((await runTask(task, options)).rowsWritten, 0);
  assert.equal((await store.stat(task.object)).version, saved.version);
  await store.write(task.stream, '{"id":1,"rev":3,"city":"Paris"}\n{"id":2,"rev":2,"city":"Riga"}\n');
  assert.equal((await runTask(task, options)).rowsWritten, 1);
  assert.deepEqual(
    (await rows(remote, task.object)).sort((a, b) => a.id - b.id),
    [
      { id: 1, rev: 3, city: 'Paris' },
      { id: 2, rev: 2, city: 'Rome' },
    ],
  );
  await runTask({ ...task, mode: 'backfill', range: [2, 2] }, options);
  assert.deepEqual(
    (await rows(remote, task.object)).sort((a, b) => a.id - b.id),
    [
      { id: 1, rev: 3, city: 'Paris' },
      { id: 2, rev: 2, city: 'Riga' },
    ],
  );
  await assert.rejects(runTask({ ...task, stream: './target.jsonl' }, options), /also a source/);
});

test('OpenDAL rejects stale merges and protects a competing create', async (t) => {
  const store = memory(t);
  const remote = opendal(store);
  const object = 'orders.jsonl';
  const conflicting = '{"id":7,"rev":123}\n';
  const writer = {
    async read() {
      await store.write(object, conflicting);
      return { rows: [{ id: 2, rev: 3 }] };
    },
  };
  const task = { source: 'writer', stream: 'orders', target: 'remote', object, ...incremental };
  const options = { connectors: { remote, writer } };
  await assert.rejects(runTask(task, options), /ConditionNotMatch|AlreadyExists/);
  assert.equal(await store.readText(object), conflicting);
  await store.write(object, '{"id":1,"rev":1}\n');
  await assert.rejects(runTask(task, options), /ConditionNotMatch/);
  assert.equal(await store.readText(object), conflicting);
});

test('OpenDAL filesystem appends reuse one header and reject malformed input before upload', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'sling-operator-'));
  const storage = new Operator('fs', { root });
  t.after(async () => {
    await storage.close();
    await rm(root, { recursive: true, force: true });
  });
  const remote = opendal(storage, 'public');
  const options = { connectors: { remote } };
  await storage.write('public/source.json', '[{"id":1,"city":"Oslo"}]');
  const task = { source: 'remote', stream: 'source.json', target: 'remote', object: 'merged.csv' };
  await runTask(task, options);
  await runTask({ ...task, mode: 'append' }, options);
  const before = await storage.readText('public/merged.csv');
  assert.equal(before, 'id,city\n1,Oslo\n1,Oslo\n');
  await storage.write('public/source.json', '[{"id":2},');
  await assert.rejects(runTask(task, options), /Incomplete JSON/);
  assert.equal(await storage.readText('public/merged.csv'), before);
  await assert.rejects(runTask({ ...task, stream: 'missing.json' }, options), /NotFound/);
});
