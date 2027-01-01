import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtemp, readFile, writeFile, rm, access } from 'node:fs/promises';
import { spawnSync } from 'node:child_process';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

const cli = fileURLToPath(new URL('../dist/cli.js', import.meta.url));
async function sandbox(t) {
  const cwd = await mkdtemp(join(tmpdir(), 'sling-cli-'));
  t.after(() => rm(cwd, { recursive: true, force: true }));
  const run = (args, input = '', code = 0) => {
    const result = spawnSync(process.execPath, [cli, ...args], {
      cwd,
      input,
      encoding: 'utf8',
      timeout: 15000,
      env: { ...process.env, SLING_HOME_DIR: cwd, NODE_REDIRECT_WARNINGS: join(cwd, 'warnings.log') },
    });
    assert.ifError(result.error);
    assert.equal(result.status, code, result.stderr);
    return result;
  };
  return { run, cwd, write: (name, content) => writeFile(join(cwd, name), content) };
}

test('standard streams keep diagnostics separate and handle exclusion flags and YAML options', async (t) => {
  const { run } = await sandbox(t);
  const input = 'id,name,secret\n1,  Ann  ,private\n2,Bo,private\n';
  const args = [
    'run',
    '--select',
    '-secret',
    '-l',
    '1',
    '--transforms',
    '[trim_space, upper]',
    '--stdout',
    '--tgt-options',
    'format: jsonlines',
    '--json',
  ];
  const output = run(args, input);
  assert.deepEqual(JSON.parse(output.stdout), { id: 1, name: 'ANN' });
  assert.equal(JSON.parse(output.stderr).rowsWritten, 1);
  assert.equal(
    run(['run', '--stdout', '--src-options', '{format: json}'], '[{"name":"Sam"}]').stdout,
    'name\nSam\n',
  );
  assert.match(run(['--help']).stdout, /conns list/);
  assert.match(run(['--version']).stdout, /^\d+\.\d+\.\d+\n$/);
});

test('named profiles, env expansion, discovery, dry-run, SQL files, inline WHERE and a restart', async (t) => {
  const { run, cwd, write } = await sandbox(t);
  await write(
    'env.yaml',
    `connections:
  SALES: sqlite://target.db
  REMOTE: postgres://user:private-password@host/db`,
  );
  await write(
    'replication.yaml',
    `source: local
target: SALES
defaults:
  mode: incremental
  primary_key: id
  update_key: updated
  object: '{stream_file_name}'
streams:
  '\${NAME}.csv':
    tags: [shop]`,
  );
  await write('orders.csv', 'id,updated,price\n1,5,12\n2,7,30\n');
  const args = [
    'run',
    '--env',
    'NAME: orders',
    '-r',
    'replication.yaml',
    '--streams',
    'tag:shop',
    '--json',
  ];
  assert.equal(JSON.parse(run([...args, '--dry-run']).stdout)[0].object, 'orders');
  await assert.rejects(access(join(cwd, 'target.db')), { code: 'ENOENT' });
  assert.equal(JSON.parse(run(args).stdout).rowsWritten, 2);
  assert.equal(JSON.parse(run(args).stdout).rowsWritten, 0);
  assert.deepEqual(JSON.parse(run(['conns', 'list', '--json']).stdout), ['REMOTE', 'SALES']);
  assert.deepEqual(
    JSON.parse(run(['conns', 'discover', 'SALES', '--pattern', 'main.*', '--json']).stdout),
    ['main.orders'],
  );
  assert.equal(JSON.parse(run(['conns', 'test', 'SALES', '--json']).stdout).ok, true);
  await write('report.sql', 'SELECT id,price FROM orders ORDER BY id;');
  for (const name of [
    'report.sql',
    'SELECT id,price FROM orders',
    pathToFileURL(join(cwd, 'report.sql')).href,
  ]) {
    const result = run([
      'run',
      '--src-conn',
      'SALES',
      '--src-stream',
      name,
      '--where',
      'price > 20',
      '--stdout',
    ]);
    assert.equal(result.stdout, 'id,price\n2,30\n');
  }
  const url = pathToFileURL(join(cwd, 'copy.jsonl')).href;
  run(['run', '--src-stream', 'orders.csv', '--tgt-object', url]);
  assert.equal((await readFile(join(cwd, 'copy.jsonl'), 'utf8')).trim().split('\n').length, 2);
});

test('the CLI explains invalid requests without stack traces or accidental stdin reuse', async (t) => {
  const { run, cwd, write } = await sandbox(t);
  await write('saved.csv', 'id\n1\n');
  for (const [args, input, match] of [
    [['run', '--unknown-option'], '', /Unknown option/],
    [['run', '--stdout', '--tgt-object', 'saved.csv'], '', /Choose/],
    [['run', '--src-stream', 'missing.csv', '--tgt-object', 'saved.csv'], '', /ENOENT/],
    [
      ['run', '-r', '-'],
      'source: local\ntarget: local\nstreams:\n  "-": {object: saved.csv}',
      /separate inputs/,
    ],
    [['run', '--tgt-object', 'saved.csv', '--mode', 'incremental'], '', /primary_key or update_key/],
    [['run', '-r', '-'], 'source: local\nsource: dup\n', /Invalid YAML/],
    [['conns', 'test', './missing'], '', /ENOENT/],
  ]) {
    const failure = run([...args, '--json'], input, 1);
    assert.equal(failure.stdout, '');
    assert.doesNotMatch(failure.stderr, /node:internal/);
    assert.match(JSON.parse(failure.stderr).error, match);
  }
  assert.equal(await readFile(join(cwd, 'saved.csv'), 'utf8'), 'id\n1\n');
});

test('CLI plans, progress, result summaries and generated metadata conceal URL credentials', async (t) => {
  const { run, write, cwd } = await sandbox(t);
  const remote = 'https://user:private@example.invalid/data?token=private&limit=1&api_key=private';
  const plan = [
    'run',
    '--src-conn',
    'https://example.invalid',
    '--src-stream',
    remote,
    '--tgt-object',
    'data.json',
    '--dry-run',
  ];
  const hidden = 'https://[redacted]@example.invalid/data?token=[redacted]&limit=1&api_key=[redacted]';
  assert.equal(JSON.parse(run([...plan, '--json']).stdout)[0].inputs[0], hidden);
  assert.equal(run(plan).stdout.trim(), hidden + ' -> data.json (full-refresh)');
  const name = 'rows?access_token=private&limit=1.csv';
  await write(name, 'id\n1\n');
  const args = [
    'run',
    '--env',
    'SLING_STREAM_URL_COLUMN: true',
    '--src-stream',
    name,
    '--src-options',
    'format: csv',
    '--tgt-object',
    'data.json',
  ];
  const job = `source: local
target: local
streams:
  '${name}':
    object: data.json
    source_options: {format: csv}`;
  await write('job.yaml', job);
  const result = run(args);
  assert.doesNotMatch(result.stderr, /private/);
  const output = JSON.parse(await readFile(join(cwd, 'data.json'), 'utf8'));
  assert.equal(output[0]._sling_stream_url, 'rows?access_token=[redacted]&limit=1.csv');
  const summary = run(['run', '-r', 'job.yaml', '--json']);
  assert.doesNotMatch(summary.stdout, /private/);
  assert.equal(JSON.parse(summary.stdout).rowsWritten, 1);
});
