import { test } from 'node:test';
import assert from 'node:assert/strict';
import { mkdtemp, readFile, rm, symlink, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { LocalTable } from 'iceberg-typescript/table';
import { readParquet, readParquetLayout, writeParquet } from 'parquet-typescript';
import { iceberg } from '../dist/lake.js';
import { readParquetFile, encodeParquet } from '../dist/parquet.js';
import { Stage } from '../dist/stage.js';

const signal = new AbortController().signal;
const context = { mode: 'incremental', primaryKey: ['id'], options: {}, signal };

async function directory(t) {
  const root = await mkdtemp(join(tmpdir(), 'sling-lake-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  return root;
}

function stage(t, rows, schema = {}) {
  const data = new Stage();
  t.after(() => data.close());
  data.declare(schema);
  for (const row of rows) data.add(row);
  return data;
}

async function collect(input) {
  try {
    return await Array.fromAsync(input.rows);
  } finally {
    await input.close?.();
  }
}

test('Parquet uses native scalar and variant columns across multiple row groups', async (t) => {
  const file = join(await directory(t), 'orders.parquet');
  const first = {
    id: 1,
    big: 9007199254740993n,
    amount: 12.5,
    paid: false,
    text: '東京',
    raw: new Uint8Array([0, 255]),
    details: { lines: ['abc', 42], id: 9007199254740993n },
  };
  const data = stage(t, [first]);
  for (let id = 2; id <= 4200; id++) data.add({ id });
  await writeFile(file, encodeParquet(data, signal));
  const bytes = await readFile(file);
  const layout = await readParquetLayout(bytes);
  assert.equal(layout.metadata.row_groups.length, 2);
  assert.equal(layout.tree.children.at(-1).element.logical_type.type, 'VARIANT');
  assert.deepEqual(await readParquet(bytes, { columns: ['big'], limit: 1 }), [{ big: first.big }]);
  const input = await readParquetFile(file, signal);
  assert.deepEqual(input.schema, { ...data.schema });
  const rows = await collect(input);
  assert.equal(rows.length, 4200);
  assert.deepEqual(rows[0], first);
  assert.deepEqual(rows.at(-1), {
    id: 4200,
    big: null,
    amount: null,
    paid: null,
    text: null,
    raw: null,
    details: null,
  });
});

test('Parquet preserves an empty schema, reads external decimals and cancels writes', async (t) => {
  const file = join(await directory(t), 'external.parquet');
  const schema = { id: 'integer', name: 'string', amount: 'float', payload: 'json' };
  const data = stage(t, [], schema);
  await writeFile(file, encodeParquet(data, signal));
  const empty = await readParquetFile(file, signal);
  assert.deepEqual(empty.schema, schema);
  assert.deepEqual(await collect(empty), []);
  await writeFile(
    file,
    writeParquet([{ name: 'total', type: 'decimal(24,2)' }], [{ total: '9007199254740993.05' }]),
  );
  const input = await readParquetFile(file, signal);
  assert.deepEqual(input.schema, { total: 'string' });
  assert.deepEqual(await collect(input), [{ total: '9007199254740993.05' }]);
  await assert.rejects(Array.fromAsync(encodeParquet(data, AbortSignal.abort())), { name: 'AbortError' });
  await assert.rejects(readParquetFile(file, AbortSignal.abort()), { name: 'AbortError' });
  await writeFile(file, 'invalid');
  await assert.rejects(readParquetFile(file, signal));
});

test('Iceberg merges by key and evolves one snapshot without losing precision', async (t) => {
  const root = await directory(t);
  const lake = iceberg(root);
  const name = 'sales.orders';
  assert.equal(await lake.watermark(name, 'rev', context), undefined);
  await lake.write(
    name,
    stage(t, [
      { id: 1, rev: 1, details: { items: [1] } },
      { id: 2, rev: 3, details: null },
    ]),
    context,
  );
  const original = await LocalTable.open(join(root, 'sales', 'orders'));
  const next = { id: 1, rev: 9007199254740993n, details: { items: ['café', 1] }, paid: false };
  await lake.write(name, stage(t, [next]), context);
  await lake.write(name, stage(t, [next]), { ...context, mode: 'backfill' });
  assert.deepEqual(await lake.discover('sales.ord*', signal), [name]);
  assert.equal(await lake.watermark(name, 'rev', context), next.rev);
  assert.equal(await original.countRows(), 2n);
  assert.equal(original.schema.fields.find((f) => f.name === 'rev').type, 'int');
  const input = await lake.read(name, context);
  assert.deepEqual(input.schema, { id: 'integer', rev: 'bigint', details: 'json', paid: 'boolean' });
  assert.deepEqual(
    (await collect(input)).sort((a, b) => a.id - b.id),
    [next, { id: 2, rev: 3, details: null, paid: null }],
  );
  await assert.rejects(lake.watermark(name, 'missing', context), /Missing update key/);
});

test('Iceberg rolls schema edits and row replacement back together on write failure', async (t) => {
  const root = await directory(t);
  const lake = iceberg(root);
  const before = [{ id: 1, name: 'existing' }];
  const write = (batch, options = {}) =>
    lake.write('orders', batch, { ...context, mode: 'full-refresh', options });
  await write(stage(t, before));
  const table = await LocalTable.open(join(root, 'orders'));
  const invalid = stage(t, [
    { id: 1, name: 'partial', extra: true },
    { id: 1n << 70n, name: 'bad', extra: false },
  ]);
  await assert.rejects(write(invalid), /64-bit|range|long/i);
  assert.equal((await table.refresh()).metadataLocation, table.metadataLocation);
  await assert.rejects(write(invalid, { add_new_columns: false }), /add_new_columns/);
  await assert.rejects(
    write(stage(t, [{ id: 1n << 40n }]), { adjust_column_type: false }),
    /adjust_column_type/,
  );
  assert.deepEqual(await collect(await lake.read('orders', context)), before);
  await write(stage(t, [], { id: 'integer', name: 'string' }));
  assert.deepEqual(await collect(await lake.read('orders', context)), []);
  assert.equal(await table.countRows(), 1n);
});

test('Iceberg supports schema-only creation, historical snapshots, and truncation', async (t) => {
  const lake = iceberg(await directory(t));
  const send = (mode, rows) =>
    lake.write('events', stage(t, rows, { id: 'integer' }), { ...context, mode });
  await send('definition-only', []);
  assert.equal(await lake.watermark('events', 'id', context), undefined);
  const event = { id: 5, _sling_loaded_at: '2026-03-01T10:00:00Z' };
  await send('snapshot', [event]);
  await send('snapshot', [event]);
  assert.deepEqual(await collect(await lake.read('events', context)), [event, event]);
  await send('truncate', [{ id: 3 }]);
  assert.deepEqual(await collect(await lake.read('events', context)), [{ id: 3, _sling_loaded_at: null }]);
});

test('Lake names stay under their configured root and reject incompatible SQL options', async (t) => {
  const root = await directory(t);
  const lake = iceberg(root);
  const data = stage(t, [{ id: 1 }]);
  for (const name of ['../other', '..', 'a..b', '/tmp/path', 'x\\y']) {
    await assert.rejects(lake.write(name, data, context), /lake table name/);
  }
  await symlink(await directory(t), join(root, 'link'), 'dir');
  await assert.rejects(lake.write('link.table', data, context), /lake directory/);
  await assert.rejects(lake.read('x', { ...context, where: 'id>1' }), /SQL source/);
  await assert.rejects(
    lake.write('x', data, { ...context, options: { pre_sql: 'select 1' } }),
    /SQL target/,
  );
  await assert.rejects(lake.write('x', data, { ...context, signal: AbortSignal.abort() }), {
    name: 'AbortError',
  });
});

test('Iceberg infers a type from the first non-null value and keeps the original field ID', async (t) => {
  const root = await directory(t);
  const lake = iceberg(root);
  await lake.write('orders', stage(t, [{ id: 1, details: null }]), context);
  const before = await LocalTable.open(join(root, 'orders'));
  const column = before.schema.fields.find((f) => f.name === 'details');
  assert.equal(column.type, 'unknown');
  await lake.write('orders', stage(t, [{ id: 2, details: { items: [1] } }]), context);
  const changed = (await before.refresh()).schema.fields.find((f) => f.name === 'details');
  assert.equal(changed.id, column.id);
  assert.equal(changed.type, 'variant');
  await lake.write('orders', stage(t, [{ id: 3, details: null }]), {
    ...context,
    options: { adjust_column_type: false },
  });
  const rows = await collect(await lake.read('orders', context));
  assert.deepEqual(
    rows.sort((a, b) => a.id - b.id),
    [
      { id: 1, details: null },
      { id: 2, details: { items: [1] } },
      { id: 3, details: null },
    ],
  );
  await assert.rejects(lake.write('orders.nested', stage(t, [{ id: 1 }]), context), /namespace/);
});

test('Iceberg upserts preserve unselected columns and clear explicitly null values', async (t) => {
  const lake = iceberg(await directory(t));
  const original = { id: 1, rev: 1, nested: { items: [9007199254740993n] }, note: 'clear me' };
  await lake.write('orders', stage(t, [original]), context);
  await lake.write(
    'orders',
    stage(t, [
      { id: 1, rev: 2, note: null },
      { id: 2, rev: 3, note: null },
    ]),
    context,
  );
  const rows = await collect(await lake.read('orders', context));
  assert.deepEqual(
    rows.sort((a, b) => a.id - b.id),
    [
      { ...original, rev: 2, note: null },
      { id: 2, rev: 3, nested: null, note: null },
    ],
  );
});
