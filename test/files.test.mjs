import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { mkdtemp, readFile, readdir, rm, stat, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { pathToFileURL } from 'node:url';
import { gzipSync } from 'node:zlib';
import { files } from '../dist/files.js';
import { Stage } from '../dist/stage.js';

const signal = new AbortController().signal;
const refresh = { mode: 'full-refresh', primaryKey: [], signal, options: {} };

async function setup(t) {
  const dir = await mkdtemp(join(tmpdir(), 'sling files '));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const connector = files(dir);
  const local = (name) => join(dir, name);
  const put = (name, value) => writeFile(local(name), value);
  const read = async (name, options = {}) => {
    const input = await connector.read(name, { options, signal });
    try {
      return await Array.fromAsync(input.rows);
    } finally {
      await input.close?.();
    }
  };
  const write = async (name, rows, overrides = {}) => {
    const batch = new Stage();
    try {
      for (const row of rows) batch.add(row);
      await connector.write(name, batch, { ...refresh, ...overrides });
    } finally {
      batch.close();
    }
  };
  return { dir, connector, local, put, read, write };
}

test('round trip scalar records, quotes, large integers, Unicode and line breaks across formats', async (t) => {
  const { read, write } = await setup(t);
  const rows = [
    { id: 1, active: true, name: 'Sally, "Sam"\t🦆\r\n', code: '001', amount: 1.5 },
    { id: 9007199254740993n, active: false, name: 'true', code: '204', amount: null },
    { id: -22, active: null, name: '', code: null, amount: -1.5 },
  ];
  for (const suffix of [
    'csv',
    'tsv',
    'csv.gz',
    'tsv.gzip',
    'json',
    'json.gz',
    'jsonl',
    'ndjson.gz',
    'jsonlines',
    'parquet',
    'parquet.gz',
  ]) {
    const name = `dir/orders.${suffix}`;
    await write(name, rows);
    assert.deepEqual(await read(name), rows, suffix);
  }
});

test('CSV honors caller delimiters, encoded header, null conventions and headerless fields', async (t) => {
  const { put, read, write, connector } = await setup(t);
  await put('rows.txt', '\uFEFFid|qty|code|active\r\n5||NA|true\r\n6||"NA"|false\r\n');
  const options = { format: 'csv', delimiter: '|', null_if: 'NA', empty_as_null: false };
  assert.deepEqual(await read('rows.txt', options), [
    { id: 5, qty: '', code: null, active: true },
    { id: 6, qty: '', code: 'NA', active: false },
  ]);
  await put('headers.csv', 'id,word\n');
  const empty = await connector.read('headers.csv', { options: {}, signal });
  assert.deepEqual({ ...empty.schema }, { id: 'string', word: 'string' });
  assert.deepEqual(await Array.fromAsync(empty.rows), []);
  await write(
    'rows.csv',
    [
      { id: 1, word: 'A|B' },
      { id: 2, word: 'X' },
    ],
    { options: { delimiter: '|', header: false } },
  );
  assert.deepEqual(await read('rows.csv', { delimiter: '|', header: false }), [
    { col_001: 1, col_002: 'A|B' },
    { col_001: 2, col_002: 'X' },
  ]);
  await assert.rejects(
    write('rows.csv', [{ id: 3 }], { mode: 'append', options: { header: false } }),
    /requires a header/,
  );
  await put('one.csv', 'value\n\n""\n');
  assert.deepEqual(await read('one.csv'), [{ value: null }, { value: '' }]);
});

test('JSON parser tracks nesting, escaping and UTF-8 across chunks', async (t) => {
  const { put, read } = await setup(t);
  const rows = [
    { name: '\\'.repeat(65535) + '"{}]🌐', nested: [{ special: ']"\\ {' }, 1, null] },
    { large: '🤔'.repeat(35000), objects: { id: 1234 } },
  ];
  const text = '\uFEFF' + JSON.stringify(rows, null, 2);
  await put('big.json', text);
  await put('big.jsonl', rows.map((row) => JSON.stringify(row)).join('\r\n \n'));
  await put('one.json', JSON.stringify(rows[0]));
  assert.deepEqual(await read('big.json'), rows);
  assert.deepEqual(await read('big.jsonl'), rows);
  assert.deepEqual(await read('one.json'), [rows[0]]);
  await put('empty.json', '[ ]\n');
  assert.deepEqual(await read('empty.json'), []);
});

test('malformed records and failed streams reject cleanly', async (t) => {
  const { put, read } = await setup(t);
  for (const [suffix, data, pattern] of [
    ['csv', 'id,id\n1,2', /unique/],
    ['csv', 'id,\n1,2', /nonempty/],
    ['csv', 'a,b\n1,2\n3,4,5', /Invalid Record Length/],
    ['csv', 'a,b\n1,"unclosed', /Quote Not Closed/],
    ['json', '[{"id":42}', /Incomplete/],
    ['json', '[{},]', /Invalid JSON/],
    ['json', '{} {}', /Invalid JSON/],
    ['json', '[{"n":}]', /Invalid JSON/],
    ['json', '[null]', /Invalid JSON/],
    ['json', '{}]', /Invalid JSON/],
    ['jsonl', '{}\n\nxx', /line 3/],
    ['ndjson', '[{}]', /object at line 1/],
    ['csv.gz', gzipSync('a,b\n1,2').subarray(0, -4), /unexpected end/i],
    ['json.gz', Buffer.from('bad gzip'), /header check/],
    ['json', Buffer.from([0xff, 0xff]), /encoded data/],
  ]) {
    await put('bad.' + suffix, data);
    await assert.rejects(read('bad.' + suffix), pattern);
  }
  await assert.rejects(read('missing.csv'), /ENOENT/);
  await assert.rejects(read('unknown.any'), /Unknown file extension/);
  await assert.rejects(read('https://example.com/data.csv'), /Local files/);
});

test('file discovery handles recursive globbing, file URLs and canonical identities', async (t) => {
  const { local, connector, read, write } = await setup(t);
  await write('a/1.csv', [{ id: 1 }]);
  await write('a/2.csv', [{ id: 2 }]);
  await write('a/sub/3.csv', [{ id: 3 }]);
  await write('a/sub/4.json', [{ id: 4 }]);
  const url = pathToFileURL(local('a/1.csv')).href;
  assert.equal(connector.identity('a/1.csv'), connector.identity(url));
  assert.equal(connector.identity('a/1.csv'), connector.identity(local('a/./1.csv')));
  assert.deepEqual(await connector.discover('a/', signal), ['a/1.csv', 'a/2.csv']);
  assert.deepEqual(await connector.discover('a/**/*.csv', signal), ['a/1.csv', 'a/2.csv', 'a/sub/3.csv']);
  assert.deepEqual(await connector.discover(url.replace('1.csv', '?.csv'), signal), [
    url,
    url.replace('1.csv', '2.csv'),
  ]);
  assert.deepEqual(await read(url), [{ id: 1 }]);
  assert.deepEqual(await read('file://./a/1.csv'), [{ id: 1 }]);
});

test('incremental and backfill merge by composite key, append and snapshot retain duplicates', async (t) => {
  const { write, read, connector, local } = await setup(t);
  const first = { tenant: 'x', id: 1, v: 5 };
  const second = { tenant: 'y', id: 1, v: 10 };
  const change = { ...first, v: 18, label: 'late' };
  const ctx = { ...refresh, mode: 'incremental', primaryKey: ['tenant', 'id'], updateKey: 'v' };
  for (const path of ['rows.csv', 'rows.json', 'rows.ndjson.gz', 'rows.parquet']) {
    assert.equal(await connector.watermark(path, 'v', ctx), undefined);
    await write(path, [first, second], ctx);
    assert.equal(await connector.watermark(path, 'v', ctx), 10);
    await write(path, [change], ctx);
    assert.equal(await connector.watermark(path, 'v', ctx), 18);
    const merged = (await read(path)).sort((a, b) => a.tenant.localeCompare(b.tenant));
    assert.deepEqual(merged[0], change);
    assert.equal(merged[1].v, 10);
    assert.equal(merged.length, 2);
    const after = await stat(local(path));
    await write(path, [], ctx);
    assert.equal((await stat(local(path))).ino, after.ino);
    await write(path, [{ ...second, v: 3 }], { ...ctx, mode: 'backfill' });
    assert.deepEqual(
      (await read(path)).map((row) => row.v).sort((a, b) => a - b),
      [3, 18],
    );
    await write(path, [change], { mode: 'append' });
    await write(path, [{ ...change, _sling_loaded_at: 11 }], { mode: 'snapshot' });
    const appended = await read(path);
    assert.equal(appended.length, 4);
    assert.equal(appended.at(-1)._sling_loaded_at, 11);
    await write(path, [first], { mode: 'truncate' });
    assert.equal((await read(path)).length, 1);
  }
});

test('schema and encoding failures keep the previous generation and clean temporary files', async (t) => {
  const { dir, connector, local, put, write } = await setup(t);
  await put('target.csv', 'id,name\n1,Max\n');
  await assert.rejects(
    write('target.csv', [{ id: 2, label: true }], { mode: 'append', options: { add_new_columns: false } }),
    /add_new_columns/,
  );
  await assert.rejects(
    write('target.csv', [{ id: 'two' }], { mode: 'append', options: { adjust_column_type: false } }),
    /adjust_column_type/,
  );
  await assert.rejects(write('target.csv', [{ id: 2 }], { options: { post_sql: 'select 1' } }), /SQL/);
  await assert.rejects(connector.read('target.csv', { options: {}, signal, where: 'id=1' }), /SQL/);
  const broken = {
    schema: { id: 'integer', name: 'string' },
    count: 2,
    *rows() {
      yield { id: 2, name: 'x'.repeat(131072) };
      throw new Error('injected writer failure');
    },
  };
  await assert.rejects(connector.write('target.csv', broken, refresh), /injected writer failure/);
  await assert.rejects(write('target.csv', [{ id: 2 }], { signal: AbortSignal.abort() }), {
    name: 'AbortError',
  });
  assert.deepEqual(await readdir(dir), ['target.csv']);
  assert.equal(await readFile(local('target.csv'), 'utf8'), 'id,name\n1,Max\n');
});

test('reading a prefix closes CSV and gzip pipelines and handles standard input and output', async (t) => {
  const { connector, put } = await setup(t);
  await put('stream.csv.gz', gzipSync('a,b\n' + '1,2\n'.repeat(50000)));
  const input = await connector.read('stream.csv.gz', { options: {}, signal });
  for await (const row of input.rows) {
    assert.deepEqual(row, { a: 1, b: 2 });
    break;
  }
  await input.close();
  const url = new URL('../dist/files.js', import.meta.url).href;
  const program = `
    import {files} from ${JSON.stringify(url)};
    const io=files('.'), signal=new AbortController().signal;
    const source=await io.read('-', {options:{}, signal});
    const rows=await Array.fromAsync(source.rows);
    await io.write('-', {schema:{id:'integer'},count:rows.length,rows:()=>rows},
      {mode:'full-refresh',primaryKey:[],options:{format:'jsonlines'},signal});
    process.stdout.write('done\\n');
  `;
  const result = spawnSync(process.execPath, ['--input-type=module', '-e', program], {
    input: 'id\n1\n2\n',
    encoding: 'utf8',
    timeout: 5000,
  });
  assert.equal(result.status, 0, result.stderr);
  assert.equal(result.stdout, '{"id":1}\n{"id":2}\ndone\n');
});

test('keyed merges keep unprojected columns, reject key type drift, and preserve data on definition-only', async (t) => {
  const { write, read, local } = await setup(t);
  const inc = { mode: 'incremental', primaryKey: ['id'] };
  await write('a.csv', [{ id: '123', kind: 'order', seq: 1 }], inc);
  await write('a.csv', [{ id: '123', seq: 2 }], inc);
  await assert.rejects(write('a.csv', [{ id: 123, seq: 3 }], inc), /changed type/);
  assert.deepEqual(await read('a.csv'), [{ id: '123', kind: 'order', seq: 2 }]);
  await write('a.csv', [{ id: '123', seq: 4, extra: true }], { mode: 'definition-only' });
  assert.deepEqual(await read('a.csv'), [{ id: '123', kind: 'order', seq: 2, extra: null }]);
  await write('b.csv', [{ id: '123', v: 2 }], { mode: 'definition-only' });
  assert.equal(await readFile(local('b.csv'), 'utf8'), 'id,v\n');
});

test('declared CSV columns retain their lexical value until explicit projection', async (t) => {
  const { connector, put } = await setup(t);
  await put('numeric.csv', 'id,price,qty\n123,1000000000000000.00100,88\n42,1.00,9\n');
  const input = await connector.read('numeric.csv', {
    options: {},
    columns: { id: 'string', price: 'decimal' },
    signal,
  });
  assert.deepEqual(await Array.fromAsync(input.rows), [
    { id: '123', price: '1000000000000000.00100', qty: 88 },
    { id: '42', price: '1.00', qty: 9 },
  ]);
  await put('no-header.csv', '123,00001.00,99\n');
  const plain = await connector.read('no-header.csv', {
    options: { header: false },
    columns: { '*': 'string' },
    signal,
  });
  assert.deepEqual(await Array.fromAsync(plain.rows), [
    { col_001: '123', col_002: '00001.00', col_003: '99' },
  ]);
});

test('all-null batches retain established physical column types and dotted glob prefixes', async (t) => {
  const { connector, write, read } = await setup(t);
  await write('a.parquet', [{ id: 1, value: 8 }]);
  await write('a.parquet', [{ id: 2, value: null }], {
    mode: 'append',
    options: { adjust_column_type: false },
  });
  assert.deepEqual(await read('a.parquet'), [
    { id: 1, value: 8 },
    { id: 2, value: null },
  ]);
  assert.deepEqual(await connector.discover('./*.parquet', signal), ['./a.parquet']);
  assert.deepEqual(await connector.discover('file://./*.parquet', signal), ['file://./a.parquet']);
});
