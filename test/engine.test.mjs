import assert from 'node:assert/strict';
import test from 'node:test';
import { mkdtemp, readFile, writeFile, rm, access } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import {
  connect,
  discover,
  parseReplication,
  planReplication,
  runReplication,
  runTask,
  sqlite,
} from 'sling-typescript';

async function sandbox(t) {
  const cwd = await mkdtemp(join(tmpdir(), 'sling-job-'));
  t.after(() => rm(cwd, { recursive: true, force: true }));
  return {
    cwd,
    write: (name, data) => writeFile(join(cwd, name), data),
    read: async (name) => JSON.parse(await readFile(join(cwd, name), 'utf8')),
    data: async (name, db = 'data.db') => {
      const input = await sqlite(join(cwd, db)).read(name, {
        options: {},
        signal: new AbortController().signal,
      });
      try {
        return await Array.fromAsync(input.rows);
      } finally {
        await input.close?.();
      }
    },
  };
}

test('planning resolves variables, explicit overrides, wildcard exclusions, tags and folder templates', async (t) => {
  const { cwd, write } = await sandbox(t);
  for (const n of ['users', 'audit', 'sales', 'sales_old']) await write(n + '.csv', 'id\n1\n');
  const job = parseReplication(`
source: local
target: DB
connections:
  DB: sqlite://data.db
env:
  SLING_THREADS: 2
  prefix: stage
defaults:
  object: '{prefix}_{stream_file_name}_{YYYY}'
  tags: [main]
streams:
  '*.csv':
  sales_old*: {disabled: true}
  users.csv: {object: buyers, tags: [vip]}
  audit.csv: {disabled: true}`);
  const options = { cwd, now: () => new Date('2026-01-01') };
  const plan = await planReplication(job, options);
  assert.deepEqual(
    plan.map((t) => t.object),
    ['stage_sales_2026', 'buyers'],
  );
  await assert.rejects(access(join(cwd, 'data.db')), { code: 'ENOENT' });
  assert.equal((await runReplication(job, { ...options, streams: 'tag:vip' })).rowsWritten, 1);
  assert.deepEqual(await discover('sqlite://data.db', '*', { cwd }), ['buyers']);
  assert.deepEqual(
    (await planReplication(job, { ...options, streams: '*.csv,-users.csv' })).map((t) => t.stream),
    ['sales.csv'],
  );
  await assert.rejects(planReplication(job, { ...options, streams: 'tag:missing' }), /matched no/);
});

test('one target per stream is enforced before the first side effect, single concatenates deterministically', async (t) => {
  const { cwd, write, read } = await sandbox(t);
  await write('a.csv', 'id\n1\n');
  await write('b.csv', 'id,name\n2,Bo\n');
  const job = { source: 'local', target: 'local', streams: { '*.csv': { object: 'all.json' } } };
  await assert.rejects(runReplication(job, { cwd }), /Multiple streams/);
  await assert.rejects(access(join(cwd, 'all.json')), { code: 'ENOENT' });
  job.streams['*.csv'].single = true;
  const result = await runReplication({ ...job, env: { SLING_STREAM_URL_COLUMN: true } }, { cwd });
  assert.equal(result.rowsWritten, 2);
  assert.deepEqual(await read('all.json'), [
    { id: 1, _sling_stream_url: 'a.csv' },
    { id: 2, name: 'Bo', _sling_stream_url: 'b.csv' },
  ]);
  await assert.rejects(runTask({ stream: 'a.csv', object: './a.csv' }, { cwd }), /also a source/);
  await assert.rejects(runTask({ stream: 'none-*', object: 'a.csv' }, { cwd }), /No source streams/);
  await assert.rejects(
    runTask(
      {
        stream: '*.csv',
        object: '{stream_file_name}',
        target: { type: 'airbyte', connector: 'jsonl-file', config: { path: 'one.jsonl' } },
      },
      { cwd },
    ),
    /Multiple streams/,
  );
});

test('CSV to SQLite merges by greatest revision, appends new rows, evolves, and accepts a bounded backfill', async (t) => {
  const { cwd, write, data } = await sandbox(t);
  const task = {
    stream: 'orders.csv',
    target: 'sqlite3://data.db',
    object: 'orders',
    mode: 'incremental',
    primary_key: ['shop', 'id'],
    update_key: 'UpdatedAt',
    target_options: { column_casing: 'snake' },
    columns: { id: 'string', amount: 'decimal' },
  };
  await write(
    'orders.csv',
    'shop,id,UpdatedAt,amount\nx,001,3,200.123456789123456789\nx,001,1,1\ny,001,2,4\n',
  );
  const initial = await runTask(task, { cwd });
  assert.deepEqual([initial.rowsRead, initial.rowsWritten], [3, 2]);
  assert.equal((await runTask(task, { cwd })).rowsWritten, 0);
  await write(
    'orders.csv',
    'shop,id,UpdatedAt,amount,BuyerName\nx,001,4,0.10,Ada\nx,002,5,0.12,Bo\ny,002,2,0.34,Cy\n',
  );
  const next = await runTask(task, { cwd });
  assert.equal(next.streams[0].watermark, 3);
  assert.equal(next.rowsWritten, 2);
  assert.equal((await runTask({ ...task, mode: 'backfill', range: [2, 2] }, { cwd })).rowsWritten, 1);
  const rows = await data('orders');
  assert.equal(rows.length, 4);
  assert.deepEqual(
    rows.find((r) => r.id === '001' && r.shop === 'x'),
    { shop: 'x', id: '001', updated_at: 4, amount: '0.10', buyer_name: 'Ada' },
  );
  assert.equal(rows.find((r) => r.shop === 'y' && r.id === '002').buyer_name, 'Cy');
});

test('timestamp, integer and composite keys survive ingestion and a fresh reader', async (t) => {
  const { cwd, write, read } = await sandbox(t);
  const task = {
    stream: 's.csv',
    object: 'result.json',
    mode: 'incremental',
    update_key: 'ts',
    columns: { ts: 'timestamp' },
  };
  await write('s.csv', 'id,ts\n1,2026-01-01T01:00:00.123001+01:00\n');
  await runTask(task, { cwd });
  await write('s.csv', 'id,ts\n2,2026-01-01T00:00:00.123002Z\n3,2026-01-01T00:00:00.123000Z\n');
  assert.equal((await runTask(task, { cwd })).rowsWritten, 1);
  assert.deepEqual(
    (await read('result.json')).map((r) => r.ts),
    ['2026-01-01T00:00:00.123001Z', '2026-01-01T00:00:00.123002Z'],
  );
  const config = parseReplication(`source: local
target: local
streams:
  big.csv:
    object: big.jsonl
    mode: backfill
    update_key: id
    range: [9007199254740993,9007199254740995]`);
  await write(
    'big.csv',
    'id\n9007199254740992\n9007199254740993\n9007199254740994\n9007199254740995\n9007199254740996\n',
  );
  assert.equal((await runReplication(config, { cwd })).rowsWritten, 3);
  assert.equal(
    await readFile(join(cwd, 'big.jsonl'), 'utf8'),
    '{"id":9007199254740993}\n{"id":9007199254740994}\n{"id":9007199254740995}\n',
  );
});

test('selection, flattening, transforms and strict casts preserve prior data on errors', async (t) => {
  const { cwd, read, write } = await sandbox(t);
  await write('people.json', '[{"id":"3","person":{"name":"  Zoë  "},"keep":1,"private":true}]');
  const task = {
    stream: 'people.json',
    object: 'people-out.json',
    source_options: { flatten: true },
    select: 'id,person_name',
    transforms: { '*': 'trim_space', person_name: ['remove_diacritics', 'upper'] },
    columns: { id: 'integer' },
  };
  await runTask(task, { cwd });
  const expect = [{ id: 3, person_name: 'ZOE' }];
  assert.deepEqual(await read('people-out.json'), expect);
  for (const overrides of [
    { select: 'id,unknown', columns: { unknown: 'string' } },
    { select: '-private', columns: { id: 'binary' } },
    { columns: { id: 'date' } },
    { columns: { id: 'boolean' } },
    { transforms: ['missing'] },
    { primary_key: 'absent' },
    { select: '-id', primary_key: 'id' },
  ])
    await assert.rejects(runTask({ ...task, ...overrides }, { cwd }));
  await write('people.json', '[{"id":1,"person_name":"a","person":{"name":"b"}}]');
  await assert.rejects(runTask(task, { cwd }), /duplicate column/);
  assert.deepEqual(await read('people-out.json'), expect);
});

test('load modes preserve snapshot timestamps and typed empty definitions', async (t) => {
  const { cwd, data, write } = await sandbox(t);
  const task = { stream: 'a.csv', target: 'sqlite://data.db', object: 'orders' };
  await write('a.csv', 'id,value\n1,yes\n2,no\n');
  await runTask({ ...task, mode: 'definition-only' }, { cwd });
  assert.deepEqual(await data('orders'), []);
  await runTask({ ...task, mode: 'truncate', source_options: { limit: 1, offset: 1 } }, { cwd });
  await runTask({ ...task, mode: 'append' }, { cwd });
  await runTask({ ...task, mode: 'snapshot' }, { cwd, now: () => new Date('2026-02-01') });
  const rows = await data('orders');
  assert.equal(rows.length, 5);
  assert.equal(rows[0].id, 2);
  assert.equal(rows[4]._sling_loaded_at, '2026-02-01T00:00:00.000Z');
  await runTask({ ...task, mode: 'full-refresh' }, { cwd });
  assert.deepEqual(await data('orders'), [
    { id: 1, value: 'yes' },
    { id: 2, value: 'no' },
  ]);
});

test('failures during input can retry, publication failures surface once and abort closes the input', async () => {
  let reads = 0,
    closes = 0,
    writes = 0;
  const task = { source: 'src', stream: 'events', target: 'dest', object: 'out' };
  const connectors = {
    src: {
      read: () => ({
        rows: (function* () {
          yield { id: 1 };
          if (++reads === 1) throw new Error('interrupted');
          yield { id: 2 };
        })(),
        close() {
          closes++;
        },
      }),
    },
    dest: {
      write(_object, batch) {
        writes++;
        assert.deepEqual([...batch.rows()], [{ id: 1 }, { id: 2 }]);
      },
    },
  };
  const events = [];
  const opts = { connectors, retries: 1, onEvent: (e) => events.push(e.type) };
  const result = await runTask(task, opts);
  assert.equal(result.streams[0].attempts, 2);
  assert.deepEqual([writes, reads, closes], [1, 2, 2]);
  assert.deepEqual(events, ['start', 'retry', 'start', 'finish']);
  connectors.dest.write = () => {
    writes++;
    throw new Error('lost reply');
  };
  await assert.rejects(runTask(task, opts), /lost reply/);
  assert.equal(writes, 2);
  const controller = new AbortController();
  connectors.src.read = () => ({
    rows: (function* () {
      yield { id: 1 };
      controller.abort();
      yield { id: 2 };
    })(),
    close() {
      closes++;
    },
  });
  await assert.rejects(runTask(task, { ...opts, signal: controller.signal }), { name: 'AbortError' });
  assert.equal(closes, 4);
  assert.equal(writes, 2);
});

test('bounded workers preserve plan order, even when later inputs finish first', async () => {
  let concurrent = 0,
    max = 0;
  const reads = [];
  const connectors = {
    src: {
      async read(name) {
        max = Math.max(max, ++concurrent);
        await delay(name === 'a' ? 40 : 5);
        reads.push(name);
        concurrent--;
        return { rows: [{ name }] };
      },
    },
    dest: { write() {} },
  };
  const result = await runReplication(
    { source: 'src', target: 'dest', streams: { a: null, b: null, c: null } },
    { threads: 2, connectors },
  );
  assert.equal(max, 2);
  assert.equal(reads[0], 'b');
  assert.deepEqual(
    result.streams.map((s) => s.stream),
    ['a', 'b', 'c'],
  );
});

test('validation rejects typos, duplicate keys, unsafe ranges, cyclic aliases and destructive combinations', () => {
  const yaml = 'source: local\ntarget: local\nstreams:\n  orders: ';
  for (const settings of [
    '{mod: truncate}',
    '{mode: invalid}',
    '{mode: incremental}',
    '{source_options: {offset: -2}}',
    '{mode: backfill, update_key: x, range: [10, 4]}',
    '{mode: incremental, update_key: n, source_options: {limit: 1}}',
    '{mode: snapshot, mode: append}',
    '{target_options: {column_casing: weird}}',
    '{disabled: "false"}',
  ]) {
    assert.throws(() => parseReplication(yaml + settings), Error, settings);
  }
  assert.throws(() => connect('a', { connections: { a: 'b', b: 'a' } }), /Circular/);
  assert.throws(() => parseReplication(yaml + '{object: "${MISSING}"}', {}), /Missing environment/);
  assert.throws(() => parseReplication(yaml + '{object: "${MISSING}"}', { MISSING: '' }), /non-empty/);
  const value = 'key: value\nmalformed-yaml: true';
  const config = parseReplication(yaml + '{object: "${DEST}"}', { DEST: value });
  assert.equal(config.streams.orders.object, value);
});

test('planning protects database files, directory aliases, and all targets from invalid later formats', async (t) => {
  const { cwd, write } = await sandbox(t);
  const { mkdir, symlink } = await import('node:fs/promises');
  await mkdir(join(cwd, 'data'));
  await symlink(join(cwd, 'data'), join(cwd, 'alias'), 'dir');
  await write('data/a.csv', 'id\n1\n');
  await assert.rejects(runTask({ stream: 'data/a.csv', object: 'alias/a.csv' }, { cwd }), /also a source/);
  const job = {
    source: 'local',
    target: 'local',
    streams: { 'data/a.csv': { object: 'data/copy.csv' }, 'second.csv': { object: 'alias/copy.csv' } },
  };
  await assert.rejects(planReplication(job, { cwd }), /Multiple streams/);
  job.streams['second.csv'].object = 'bad.unknown';
  await assert.rejects(runReplication(job, { cwd }), /Unknown file extension/);
  await assert.rejects(access(join(cwd, 'data/copy.csv')), { code: 'ENOENT' });
  await assert.rejects(
    runTask(
      { source: 'sqlite://db.sqlite', stream: 't', object: 'db.sqlite', target_options: { format: 'csv' } },
      { cwd },
    ),
    /also a source/,
  );
  await assert.rejects(
    runTask({ stream: 'data/a.csv', object: 't', target: 'sqlite://alias/a.csv' }, { cwd }),
    /database file is also an input/,
  );
});

test('one UTC clock controls file and timestamp template variables', async () => {
  const [task] = await planReplication(
    {
      source: 'local',
      target: 'local',
      streams: {
        'folder/events.csv.gz': {
          object: '{stream_file_folder}/{stream_file_name}-{stream_file_ext}-{run_timestamp}.json',
        },
      },
    },
    { now: () => new Date('2026-03-04T05:06:07Z') },
  );
  assert.equal(task.object, 'folder/events-csv-2026_03_04_050607.json');
});

test('named SQL files resolve from cwd, accept bound incremental predicates and preserve quoted identifiers', async (t) => {
  const { cwd, write, read } = await sandbox(t);
  await write('a.csv', 'id,revision\n1,9\n2,11\n');
  await runTask({ stream: 'a.csv', target: 'sqlite://db.sqlite', object: '"orders.eu"' }, { cwd });
  await write('orders.sql', 'SELECT * FROM "orders.eu" WHERE {incremental_where_cond} ORDER BY id;');
  const job = parseReplication(`source: sqlite://db.sqlite
target: local
streams:
  selected:
    object: orders.json
    mode: incremental
    update_key: revision
    sql: file://./orders.sql`);
  assert.equal((await runReplication(job, { cwd })).rowsWritten, 2);
  assert.equal((await runReplication(job, { cwd })).rowsWritten, 0);
  assert.equal((await read('orders.json')).length, 2);
  const [task] = await planReplication(
    {
      source: 'sqlite://db.sqlite',
      target: 'local',
      streams: { 'main.*': { object: '{stream_schema}-{stream_table}.csv' } },
    },
    { cwd },
  );
  assert.equal(task.object, 'main-orders.eu.csv');
});

test('incompatible key types fail before publication, including the first incremental run', async () => {
  for (const [key, mode] of [
    ['id', { primary_key: 'id' }],
    ['seq', { update_key: 'seq' }],
  ]) {
    let writes = 0;
    const connectors = {
      source: { read: () => ({ rows: [{ [key]: 1 }, { [key]: 'value' }] }) },
      target: {
        watermark: () => undefined,
        write() {
          writes++;
        },
      },
    };
    await assert.rejects(
      runTask(
        {
          stream: 'input',
          source: 'source',
          object: 'out',
          target: 'target',
          mode: 'incremental',
          ...mode,
        },
        { connectors },
      ),
      /type/i,
    );
    assert.equal(writes, 0);
  }
});

test('object store plans normalize prefixes and aliases and validate destinations offline', async () => {
  for (const [source, target] of [
    ['s3://bucket/orders?region=eu-west-1', 's3://bucket'],
    ['gs://bucket/orders', 'gcs://bucket'],
    ['azblob://reports/orders', 'azblob://reports'],
  ]) {
    const job = { source, target, streams: { 'a.csv': { object: 'orders/a.csv' } } };
    await assert.rejects(planReplication(job), /also a source/);
    job.streams['a.csv'].object = 'other/a.csv';
    assert.equal((await planReplication(job))[0].object, 'other/a.csv');
    job.streams['a.csv'].object = '../a.csv';
    await assert.rejects(planReplication(job), /relative OpenDAL path/);
  }
  assert.throws(() => connect({ type: 's3', url: 'gcs://bucket' }), /matching storage URL/);
  assert.throws(
    () => connect({ type: 's3', url: 's3://bucket', endpoint: 'http://localhost' }),
    /under options/,
  );
  assert.throws(() => connect('s3://bucket/a/%2e%2e/b'), /prefix/);
  assert.throws(
    () => connect({ type: 's3', url: 's3://bucket', options: { root: 'other' } }),
    /prefix in the storage URL/,
  );
});
