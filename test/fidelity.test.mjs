import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { runTask, sqlite } from 'sling-typescript';
import { compare } from '../dist/values.js';

async function target(t) {
  const dir = await mkdtemp(join(tmpdir(), 'sling-values-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  return sqlite(join(dir, 'archive.db'));
}

test('decimal cursors preserve significant digits, exponents, signs and equality', () => {
  for (const [low, high] of [
    ['9007199254740993.0001', '9007199254740993.0002'],
    ['1000000000000', '1.000000000000000000000000001e12'],
    ['-100.0000000000000000001', -100],
    [9007199254740993n, '9007199254740993.001'],
    ['-1e-100000000', 0],
    ['0.000099', '1e-4'],
    ['1.0201', '1.1'],
  ]) {
    assert.equal(compare(low, high), -1);
    assert.equal(compare(high, low), 1);
  }
  for (const [a, b] of [
    ['-0.00', 0],
    ['1.20', '12e-1'],
    ['100.0', 100n],
    ['-1000', '-1.000e3'],
  ]) {
    assert.equal(compare(a, b), 0);
  }
  assert.throws(() => compare('1.20', 'test'), /Incompatible/);
  assert.equal(compare('A', 'B'), -1);
});

test('SQLite text watermarks and staged upserts use the same exact ordering as the incremental filter', async (t) => {
  const archive = await target(t);
  const rows = [
    { id: 1, revision: '9.00' },
    { id: 2, revision: '10.00' },
  ];
  const source = { read: () => ({ rows }) };
  const run = () =>
    runTask(
      {
        source: 'source',
        target: 'archive',
        stream: 'items',
        object: 'items',
        mode: 'incremental',
        primary_key: 'id',
        update_key: 'revision',
      },
      { connectors: { source, archive } },
    );
  assert.equal((await run()).rowsWritten, 2);
  const replay = await run();
  assert.equal(replay.streams[0].watermark, '10.00');
  assert.equal(replay.rowsWritten, 0);
  rows.push({ id: 2, revision: '10.0000000000000000002' }, { id: 2, revision: '10.0000000000000000001' });
  assert.equal((await run()).rowsWritten, 1);
  const after = await run();
  assert.equal(after.streams[0].watermark, '10.0000000000000000002');
  assert.equal(after.rowsWritten, 0);
});

test('declared JSON columns keep objects, numbers, strings and booleans through SQLite', async (t) => {
  const archive = await target(t);
  const rows = [
    { doc: { id: 9007199254740993n } },
    { doc: 'text' },
    { doc: true },
    { doc: 42 },
    { doc: null },
  ];
  const source = { read: () => ({ schema: { doc: 'json' }, rows }) };
  const result = await runTask(
    { source: 'source', target: 'archive', stream: 'events', object: 'events' },
    { connectors: { source, archive } },
  );
  assert.equal(result.streams[0].schema.doc, 'json');
  const input = await archive.read('events', { signal: new AbortController().signal, options: {} });
  assert.deepEqual(await Array.fromAsync(input.rows), rows);
});

test('wildcard casts preserve the declared type for scalar JSON and all-null fields', async (t) => {
  const archive = await target(t);
  const source = { read: () => ({ rows: [{ a: '"text"', b: 'true', c: null, id: '7' }] }) };
  const result = await runTask(
    {
      source: 'source',
      target: 'archive',
      stream: 'items',
      object: 'items',
      columns: { '*': 'json', id: 'integer' },
    },
    { connectors: { source, archive } },
  );
  assert.deepEqual(result.streams[0].schema, { a: 'json', b: 'json', c: 'json', id: 'integer' });
  const input = await archive.read('items', { signal: new AbortController().signal, options: {} });
  assert.deepEqual(await Array.fromAsync(input.rows), [{ a: 'text', b: true, c: null, id: 7 }]);
});
