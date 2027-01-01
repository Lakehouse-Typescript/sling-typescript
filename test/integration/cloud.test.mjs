import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { randomBytes } from 'node:crypto';
import { once } from 'node:events';
import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { createRequire } from 'node:module';
import { createServer } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import { gunzipSync } from 'node:zlib';
import { connect, discover, runTask } from '../../dist/index.js';

const sdk = createRequire(new URL('../../../opendal-typescript/package.json', import.meta.url));
const object = 'export/orders.jsonl.gz';
const key = 'prefix/' + object;

async function start(t, dir, azure, account, secret) {
  const socket = createServer();
  socket.listen(0, '127.0.0.1');
  await once(socket, 'listening');
  const port = String(socket.address().port);
  await new Promise((resolve) => socket.close(resolve));
  const url = 'http://127.0.0.1:' + port;
  const command = azure ? 'azurite-blob' : 'fake-gcs-server';
  const args = azure
    ? [
        '--blobHost',
        '127.0.0.1',
        '--blobPort',
        port,
        '--location',
        dir,
        '--skipApiVersionCheck',
        '--silent',
        '--disableTelemetry',
      ]
    : [
        '-scheme',
        'http',
        '-host',
        '127.0.0.1',
        '-port',
        port,
        '-backend',
        'memory',
        '-external-url',
        url,
        '-log-level',
        'error',
      ];
  const child = spawn(command, args, {
    cwd: dir,
    stdio: ['ignore', 'pipe', 'pipe'],
    env: { PATH: process.env.PATH, HOME: dir, AZURITE_ACCOUNTS: account + ':' + secret, GOMAXPROCS: '2' },
  });
  let failure,
    output = '';
  child.on('error', (error) => {
    failure = error;
  });
  for (const pipe of [child.stdout, child.stderr])
    pipe.on('data', (data) => {
      output += data;
    });
  t.after(async () => {
    if (child.pid && child.exitCode === null && child.signalCode === null) {
      const ended = once(child, 'exit');
      child.kill();
      const timer = setTimeout(() => child.kill('SIGKILL'), 3000);
      try {
        await ended;
      } finally {
        clearTimeout(timer);
      }
    }
    await rm(dir, { recursive: true, force: true });
  });
  for (let i = 0; i < 200; i++) {
    if (failure) throw failure;
    if (child.exitCode !== null || child.signalCode !== null) break;
    try {
      const response = await fetch(url, { signal: AbortSignal.timeout(500) });
      await response.body?.cancel();
      return url;
    } catch {
      await delay(50);
    }
  }
  throw new Error(command + ' did not start on loopback. ' + output);
}

async function setup(t, dir, type) {
  const account = 'slingtest';
  const secret = randomBytes(64).toString('base64');
  const url = await start(t, dir, type === 'azblob', account, secret);
  if (type === 'azblob') {
    const { ContainerClient, StorageSharedKeyCredential } = sdk('@azure/storage-blob');
    const endpoint = url + '/' + account;
    const container = new ContainerClient(
      endpoint + '/objects',
      new StorageSharedKeyCredential(account, secret),
    );
    await container.create();
    const blob = container.getBlockBlobClient(key);
    return {
      config: {
        type,
        url: 'azblob://objects/prefix',
        options: { account_name: account, account_key: secret, endpoint },
      },
      version: async () => (await blob.getProperties()).etag,
      download: () => blob.downloadToBuffer(),
    };
  }
  const { PassThroughClient } = sdk('google-auth-library');
  const { Storage } = sdk('@google-cloud/storage');
  const storage = new Storage({
    authClient: new PassThroughClient(),
    projectId: 'slingtest',
    apiEndpoint: url,
  });
  const [bucket] = await storage.createBucket('test-bucket');
  const file = bucket.file(key);
  return {
    config: {
      type,
      url: 'gcs://test-bucket/prefix',
      options: { endpoint: url, project_id: 'slingtest', skip_signature: true },
    },
    version: async () => (await file.getMetadata())[0].generation,
    download: async () => (await file.download({ decompress: false }))[0],
  };
}

for (const type of ['azblob', 'gcs']) {
  test(
    type + ' incremental gzip JSONL replay and wildcard export on loopback',
    { timeout: 45000 },
    async (t) => {
      const cwd = await mkdtemp(join(tmpdir(), 'sling-' + type + '-'));
      const { config, version, download } = await setup(t, cwd, type);
      const options = { cwd, signal: t.signal };
      await connect(config).test(t.signal);
      const task = {
        stream: 'orders.csv',
        target: config,
        object,
        mode: 'incremental',
        primary_key: 'id',
        update_key: 'rev',
      };
      const publish = () => runTask(task, options);
      const seed = (rows) => writeFile(join(cwd, task.stream), 'id,rev,city\n' + rows);
      await seed('1,1,Leeds\n2,2,Rome\n');
      assert.equal((await publish()).rowsWritten, 2);
      const first = await version();
      assert.ok(first);
      assert.equal((await publish()).rowsWritten, 0);
      assert.equal(await version(), first);
      await seed('1,3,Zürich\n2,2,Stale\n3,4,Oslo\n');
      assert.equal((await publish()).rowsWritten, 2);
      assert.notEqual(await version(), first);
      assert.equal((await publish()).rowsWritten, 0);
      const expected = [
        { id: 1, rev: 3, city: 'Zürich' },
        { id: 2, rev: 2, city: 'Rome' },
        { id: 3, rev: 4, city: 'Oslo' },
      ];
      const byId = (a, b) => a.id - b.id;
      const stored = gunzipSync(await download())
        .toString('utf8')
        .trim()
        .split('\n')
        .map((line) => JSON.parse(line));
      assert.deepEqual(stored.sort(byId), expected);
      const stream = 'export/*.jsonl.gz';
      assert.deepEqual(await discover(config, stream, options), [object]);
      const result = await runTask(
        { source: config, stream, object: 'local/{stream_file_name}.json' },
        options,
      );
      assert.equal(result.rowsWritten, 3);
      const output = JSON.parse(await readFile(join(cwd, 'local/orders.json'), 'utf8'));
      assert.deepEqual(output.sort(byId), expected);
    },
  );
}
