import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { createRequire } from 'node:module';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { fileURLToPath } from 'node:url';
import { promisify } from 'node:util';
import { gunzipSync } from 'node:zlib';
import { readParquet } from 'parquet-typescript';
import {
  createS3Server,
  createStaticAuthenticator,
  FileObjectStore,
} from '../../../s3-platform/dist/index.js';
import { Operator } from '../../../opendal-typescript/dist/index.js';
import { runTask } from '../../dist/index.js';

const sdk = createRequire(new URL('../../../opendal-typescript/package.json', import.meta.url))(
  '@aws-sdk/client-s3',
);
const cli = fileURLToPath(new URL('../../dist/cli.js', import.meta.url));
const execute = promisify(execFile);

test('local S3 supports incremental Parquet, prefix discovery and gzip exports through the CLI', async (t) => {
  const cwd = await mkdtemp(join(tmpdir(), 'sling-local-s3-'));
  const errors = [];
  const onError = (error) => errors.push(error);
  const credentials = { accessKeyId: 'SLINGTEST', secretAccessKey: randomUUID() };
  const region = 'us-east-1';
  const Bucket = 'sling-transfer';
  let store, server, client, storage;
  t.after(async () => {
    await storage?.close();
    client?.destroy();
    if (server?.listening) await new Promise((resolve) => server.close(resolve));
    await store?.close();
    await rm(cwd, { recursive: true, force: true });
    assert.deepEqual(errors, []);
  });
  store = await FileObjectStore.open({ directory: join(cwd, 'store'), onError });
  server = createS3Server({ store, region, ...createStaticAuthenticator([credentials]), onError });
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  const endpoint = 'http://127.0.0.1:' + server.address().port;
  client = new sdk.S3Client({ endpoint, region, forcePathStyle: true, credentials, maxAttempts: 1 });
  await client.send(new sdk.CreateBucketCommand({ Bucket }));
  await client.send(
    new sdk.PutBucketVersioningCommand({ Bucket, VersioningConfiguration: { Status: 'Enabled' } }),
  );

  const options = {
    region,
    endpoint,
    access_key_id: credentials.accessKeyId,
    secret_access_key: credentials.secretAccessKey,
  };
  storage = Operator.fromUri('s3://' + Bucket, options);
  await storage.write('outside/sales/other.parquet', 'outside the connection prefix');
  const target = { type: 's3', url: 's3://' + Bucket + '/warehouse', options };
  const task = {
    stream: 'orders.csv',
    target,
    object: 'sales/orders.parquet',
    mode: 'incremental',
    primary_key: 'id',
    update_key: 'rev',
  };
  const key = 'warehouse/' + task.object;
  const input = join(cwd, 'orders.csv');
  await writeFile(input, 'id,rev,city\n1,2,Paris\n2,1,東京\n');
  assert.equal((await runTask(task, { cwd, env: {} })).rowsWritten, 2);
  const first = await storage.stat(key);
  assert.ok(first.version);
  assert.equal((await runTask(task, { cwd, env: {} })).rowsWritten, 0);
  assert.equal((await storage.stat(key)).version, first.version);

  await writeFile(input, 'id,rev,city\n1,3,Zürich\n2,1,stale\n3,4,Oslo\n');
  const delta = await runTask(task, { cwd, env: {} });
  assert.equal(delta.streams[0].watermark, 2);
  assert.equal(delta.rowsWritten, 2);
  const expected = [
    { id: 1, rev: 3, city: 'Zürich' },
    { id: 2, rev: 1, city: '東京' },
    { id: 3, rev: 4, city: 'Oslo' },
  ];
  const byId = (a, b) => a.id - b.id;
  assert.deepEqual((await readParquet(await storage.read(key))).sort(byId), expected);
  assert.equal((await readParquet(await storage.read(key, { version: first.version }))).length, 2);

  const profile = { ...target, options: { ...options, secret_access_key: '${LOCAL_S3_SECRET}' } };
  await writeFile(join(cwd, 'env.yaml'), JSON.stringify({ connections: { BUCKET: profile } }));
  async function run(...args) {
    // The local HTTP server must keep servicing requests while the child runs.
    const { stdout, stderr } = await execute(process.execPath, [cli, ...args, '--json'], {
      cwd,
      timeout: 20000,
      env: {
        SLING_HOME_DIR: cwd,
        LOCAL_S3_SECRET: credentials.secretAccessKey,
        AWS_EC2_METADATA_DISABLED: 'true',
      },
    });
    assert.ok(!(stdout + stderr).includes(credentials.secretAccessKey));
    return JSON.parse(stdout);
  }
  assert.deepEqual(await run('conns', 'discover', 'BUCKET', '--pattern', '**/*.parquet'), [task.object]);
  const result = await run(
    'run',
    '--src-conn',
    'BUCKET',
    '--src-stream',
    'sales/*.parquet',
    '--tgt-conn',
    'BUCKET',
    '--tgt-object',
    'exports/{stream_file_name}.jsonl.gz',
  );
  assert.equal(result.rowsWritten, 3);
  const compressed = await storage.read('warehouse/exports/orders.jsonl.gz');
  const data = gunzipSync(compressed)
    .toString('utf8')
    .trim()
    .split('\n')
    .map((line) => JSON.parse(line));
  assert.deepEqual(data.sort(byId), expected);
});
