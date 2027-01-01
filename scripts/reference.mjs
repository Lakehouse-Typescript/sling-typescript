import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { mkdirSync, mkdtempSync, readFileSync, readdirSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { isAbsolute, join } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { isDeepStrictEqual } from 'node:util';
import { gunzipSync } from 'node:zlib';

const reference = process.env.SLING_REFERENCE;
if (!reference || !isAbsolute(reference))
  throw new Error('Set SLING_REFERENCE to the absolute path of the Go Sling executable');
const cli = fileURLToPath(new URL('../dist/cli.js', import.meta.url));
const root = mkdtempSync(join(tmpdir(), 'sling-reference-'));
const csv = 'id,product,revision\n1,Alpha,10\n2,Bravo,20\n3,Charlie,30\n4,Delta,40\n';
const deadline = Date.now() + 120_000;

function fixture(name, program, args) {
  const dir = join(root, name);
  const local = (file) => join(dir, file);
  const url = (file) => pathToFileURL(dir).href + '/' + file;
  const text = (file) => readFileSync(local(file), 'utf8');
  const put = (file, data) => writeFileSync(local(file), data);
  for (const path of ['data', 'out', 'home/.sling', 'tmp']) mkdirSync(local(path), { recursive: true });
  put('data/orders.csv', csv);
  put('data/ignored.csv', csv);
  put('input.txt', csv.replaceAll(',', '|'));
  // Keep the reference process independent of user profiles, service credentials,
  // optional driver downloads and the network.
  function run(argv, input) {
    const timeout = Math.min(12_000, deadline - Date.now());
    if (timeout <= 0) throw new Error('Reference comparison exceeded two minutes');
    const result = spawnSync(program, [...args, ...argv], {
      cwd: dir,
      encoding: 'utf8',
      input,
      timeout,
      killSignal: 'SIGKILL',
      env: {
        HOME: local('home'),
        SLING_HOME_DIR: local('home/.sling'),
        TMPDIR: local('tmp'),
        PATH: '/usr/bin:/bin',
        TZ: 'UTC',
        LANG: 'C.UTF-8',
        SLING_DISABLE_TELEMETRY: 'true',
        SLING_NO_INPUT: 'true',
        HTTP_PROXY: 'http://127.0.0.1:1',
        HTTPS_PROXY: 'http://127.0.0.1:1',
      },
    });
    assert.ifError(result.error);
    assert.equal(result.status, 0, `${name} ${argv.join(' ')}\n${result.stderr}`);
    return result.stdout;
  }
  function sql(file, statement) {
    const db = new DatabaseSync(local(file));
    try {
      return db
        .prepare(statement)
        .all()
        .map((row) => ({ ...row }));
    } finally {
      db.close();
    }
  }
  sql('source.sqlite', 'create table orders(id integer primary key, product text, revision integer)');
  sql(
    'source.sqlite',
    "insert into orders values(1,'Alpha',10),(2,'Bravo',20),(3,'Charlie',30),(4,'Delta',40)",
  );
  const file = ['--src-stream', url('data/orders.csv')];
  const table = ['--src-conn', 'sqlite://' + local('source.sqlite'), '--src-stream', 'main.orders'];
  const target = (object) => ['--tgt-conn', 'sqlite://' + local('target.sqlite'), '--tgt-object', object];
  const readTable = (object) =>
    sql('target.sqlite', 'select id,product,revision from ' + object + ' order by id');
  return { local, url, text, put, run, sql, file, table, target, readTable };
}

function collect(f) {
  const { local, url, text, put, run, sql, file, table, target, readTable } = f;
  const results = new Map();
  const stdout = (...args) => run(['run', ...args, '--stdout']);
  const keyed = ['--primary-key', 'id', '--update-key', 'revision'];
  const range = ['--mode', 'backfill', ...keyed, '--range', '20,30'];
  const copy = (name) => run(['run', ...file, '--tgt-object', url('out/' + name)]);
  const jsonLines = (path) =>
    text(path)
      .trimEnd()
      .split('\n')
      .map((line) => JSON.parse(line));

  results.set('CSV stdout', stdout(...file));
  results.set('CSV stdin', run(['run', '--stdout'], csv));
  results.set(
    'delimiter',
    stdout('--src-stream', url('input.txt'), '--src-options', '{format: csv, delimiter: "|"}'),
  );
  results.set('ordered projection and limit', stdout(...file, '--select', 'product,id', '--limit', '2'));
  results.set('uppercase transform', stdout(...file, '--transforms', '{product: [upper]}'));
  copy('plain');
  results.set('extensionless default', text('out/plain'));
  copy('orders.json');
  results.set('JSON array', JSON.parse(text('out/orders.json')));
  copy('orders.jsonl');
  results.set('JSON lines', jsonLines('out/orders.jsonl'));
  copy('orders.csv.gz');
  results.set('gzip CSV', gunzipSync(readFileSync(local('out/orders.csv.gz'))).toString());
  results.set('gzip input', stdout('--src-stream', url('out/orders.csv.gz')));

  put(
    'replication.yaml',
    `source: LOCAL
target: LOCAL
defaults:
  object: '${url('out/copy/{stream_file_folder}/{stream_file_name}-{stream_file_ext}.jsonl')}'
  select: [id, product]
streams:
  '${url('data/*.csv')}':
  '${url('data/ignored.csv')}':
    disabled: true
`,
  );
  run(['run', '-r', 'replication.yaml']);
  results.set('YAML wildcard, disabled stream and filename variables', [
    readdirSync(local('out/copy/data')).sort(),
    jsonLines('out/copy/data/orders-csv.jsonl'),
  ]);
  copy('at-{run_timestamp}.csv');
  const timestamp = readdirSync(local('out')).find((name) => name.startsWith('at-'));
  assert.match(timestamp, /^at-\d{4}_\d{2}_\d{2}_\d{6}\.csv$/);
  results.set('run timestamp format', timestamp.replace(/\d/g, '0'));
  run(['run', ...table, '--tgt-object', url('out/{stream_schema}_{stream_table_upper}.csv')]);
  results.set('SQLite schema and table variables', text('out/main_ORDERS.csv'));
  results.set('SQLite WHERE', stdout(...table, '--where', 'revision >= 30'));
  results.set('custom SQL', stdout(...table.slice(0, -1), 'select product, id from orders where id=2'));
  run(['run', ...table, ...target('subset'), ...range]);
  results.set('inclusive SQLite backfill', readTable('subset'));

  const upsert = () => run(['run', ...table, ...target('replica'), '--mode', 'incremental', ...keyed]);
  upsert();
  results.set('incremental bootstrap', readTable('replica'));
  sql('source.sqlite', "update orders set product='New',revision=50 where id=2");
  sql('source.sqlite', "insert into orders values(5,'Echo',60)");
  upsert();
  results.set('incremental insert and update', readTable('replica'));
  upsert();
  results.set('incremental rerun', readTable('replica'));

  for (let i = 0; i < 2; i++) run(['run', ...table, ...target('snapshots'), '--mode', 'snapshot']);
  results.set(
    'snapshot multiplicity and populated load times',
    sql(
      'target.sqlite',
      'select id, count(*) as copies, count(_sling_loaded_at) as stamped from snapshots group by id order by id',
    ),
  );
  sql('source.sqlite', 'delete from orders where id > 2');
  run(['run', ...table, ...target('replica'), '--mode', 'truncate']);
  results.set('truncate replacement', readTable('replica'));

  results.set('file offset', stdout(...file, '--offset', '1', '--limit', '2'));
  results.set('file backfill', stdout(...file, ...range));
  return results;
}

try {
  const go = fixture('go', reference, []);
  const ts = fixture('ts', process.execPath, [cli]);
  console.log('Sling reference', go.run(['--version']).trim());
  const expected = collect(go);
  const actual = collect(ts);
  const rows = csv.trimEnd().split('\n');
  const selected = [rows[0], rows[2], rows[3]].join('\n') + '\n';
  const known = new Map([
    ['file offset', [rows[0], rows[1], rows[2]].join('\n') + '\n'],
    ['file backfill', csv],
  ]);
  const ids = (text) =>
    text
      .trimEnd()
      .split('\n')
      .slice(1)
      .map((row) => row.split(',')[0])
      .join(', ');
  let matches = 0;
  for (const [name, value] of expected) {
    const output = actual.get(name);
    if (known.has(name)) assert.equal(output, selected, name);
    if (isDeepStrictEqual(output, value)) {
      matches++;
      console.log('Matched', name);
    } else if (known.has(name)) {
      assert.equal(value, known.get(name), name);
      console.log(`Observed difference in ${name} (Go IDs ${ids(value)}, TypeScript IDs ${ids(output)})`);
    } else {
      assert.deepEqual(output, value, name);
    }
  }
  console.log(matches, 'of', expected.size, 'comparisons matched.');
} finally {
  rmSync(root, { recursive: true, force: true });
}
