import assert from 'node:assert/strict';
import { spawn, spawnSync } from 'node:child_process';
import { once } from 'node:events';
import { writeSync } from 'node:fs';
import { appendFile, mkdtemp, readFile, readdir, rm, stat, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { files, runTask, sqlite } from '../dist/index.js';

const cli = fileURLToPath(new URL('../dist/cli.js', import.meta.url));
const object = (kind) => (kind === 'file' ? 'orders.jsonl' : 'orders');
const connector = (kind, dir) => (kind === 'file' ? files(dir) : sqlite(join(dir, 'orders.sqlite')));
const signal = AbortSignal.timeout(30_000);
const source = 'events.jsonl';

function task(kind, mode) {
  return {
    stream: source,
    object: object(kind),
    target: 'sink',
    mode,
    primary_key: 'id',
    update_key: 'revision',
  };
}

// Pause at a precise boundary while the real connector owns the writer lock.
// The parent can inspect the on-disk state and terminate the writer without
// a timing race or a test hook in the production code.
function pause(point) {
  writeSync(1, point);
  Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, 15_000);
  throw new Error('Parent did not stop the writer within 15 seconds');
}

async function worker(kind, point) {
  const sink = connector(kind, process.cwd());
  const interrupted = {
    ...sink,
    async write(name, batch, context) {
      if (point === 'published') {
        await sink.write(name, batch, context);
        pause(point);
      }
      await sink.write(
        name,
        {
          schema: batch.schema,
          count: batch.count,
          *rows() {
            let count = 0;
            for (const row of batch.rows()) {
              if (++count === 128) pause(point);
              yield row;
            }
          },
        },
        context,
      );
    },
  };
  await runTask(task(kind, point === 'published' ? 'incremental' : 'full-refresh'), {
    connectors: { sink: interrupted },
    signal,
  });
  throw new Error('Writer did not reach the interruption point');
}

function rerun(dir, kind, blocked = false) {
  const args = [
    cli,
    'run',
    '--json',
    '--src-stream',
    source,
    '--tgt-object',
    object(kind),
    '--mode',
    'incremental',
    '--primary-key',
    'id',
    '--update-key',
    'revision',
    '--home-dir',
    dir,
  ];
  if (kind === 'sqlite') args.push('--tgt-conn', 'sqlite://orders.sqlite');
  const result = spawnSync(process.execPath, args, {
    cwd: dir,
    encoding: 'utf8',
    timeout: 5000,
    killSignal: 'SIGKILL',
  });
  assert.ifError(result.error);
  assert.equal(result.status, blocked ? 1 : 0, result.stderr);
  if (blocked) {
    assert.match(result.stderr, /Another transfer is writing this destination/);
    return;
  }
  return JSON.parse(result.stdout).rowsWritten;
}

async function interrupt(dir, kind, point, inspect) {
  const child = spawn(process.execPath, [import.meta.filename, 'worker', kind, point], {
    cwd: dir,
    stdio: ['ignore', 'pipe', 'pipe'],
    timeout: 20_000,
    killSignal: 'SIGKILL',
  });
  const exit = once(child, 'close');
  let error = '';
  child.stderr.setEncoding('utf8').on('data', (chunk) => {
    error += chunk;
  });
  try {
    const ready = await Promise.race([
      once(child.stdout, 'data', { signal: AbortSignal.timeout(6000) }),
      exit.then(() => {
        throw new Error('Writer exited early: ' + error);
      }),
    ]);
    assert.equal(String(ready[0]), point);
    await inspect();
  } finally {
    const killed = child.kill('SIGKILL');
    const [code, reason] = await exit;
    assert.ok(killed && code === null && reason === 'SIGKILL', error);
  }
}

async function snapshot(sink, name) {
  const input = await sink.read(name, { options: {}, signal });
  try {
    return await Array.fromAsync(input.rows);
  } finally {
    await input.close?.();
  }
}

const lines = (rows) => rows.map((row) => JSON.stringify(row) + '\n').join('');
async function crash(dir, kind) {
  const sink = connector(kind, dir);
  const old = [{ id: 0, revision: 0, description: 'original' }];
  const next = Array.from({ length: 256 }, (_, id) => ({
    id,
    revision: id + 1,
    description: 'v'.repeat(2048),
  }));
  const read = () => snapshot(sink, object(kind));
  await writeFile(join(dir, source), lines(old));
  await runTask(task(kind, 'full-refresh'), { cwd: dir, connectors: { sink }, signal });
  await writeFile(join(dir, source), lines(next));

  await interrupt(dir, kind, 'writing', async () => {
    if (kind === 'file') {
      const temp = (await readdir(dir)).find((name) => /^\.sling-.*\.tmp$/.test(name));
      assert.ok(temp, 'Expected a staged output file');
      const { size } = await stat(join(dir, temp));
      assert.ok(
        size > 0 && size < Buffer.byteLength(lines(next)),
        'Expected a partially written temporary file',
      );
    }
    assert.deepEqual(await read(), old);
    rerun(dir, kind, true);
  });
  assert.deepEqual(await read(), old);

  await interrupt(dir, kind, 'published', async () => {
    assert.deepEqual(await read(), next);
    rerun(dir, kind, true);
  });
  assert.deepEqual(await read(), next);
  assert.equal(rerun(dir, kind), 0);
  assert.deepEqual(await read(), next);
  console.log(
    kind,
    'preserved the old generation during an interrupted write and the new generation after a lost reply. Both overlapping writers were rejected.',
  );
}

async function replay(dir) {
  const { createPlan, runReplay, checkLatest, checkHistory } =
    await import('../../lakeflow-typescript/dist/replay/index.js');
  const events = Array.from({ length: 12 }, (_, i) => ({
    tenant: i % 2,
    id: i % 3,
    revision: i + 1,
    value: 'v' + i,
  }));
  const plan = createPlan(events, {
    seed: 417,
    shuffleWindow: 12,
    restartRate: 1,
    duplicateRate: 1,
    lostAckRate: 1,
  });
  const model = { key: (row) => [row.tenant, row.id], revision: (row) => row.revision };
  const log = join(dir, 'history.jsonl');
  const file = join(dir, 'replay.sqlite');
  const job = {
    stream: log,
    target: 'sink',
    object: 'revisions',
    mode: 'backfill',
    range: [1, events.length],
    primary_key: ['tenant', 'id'],
    update_key: 'revision',
  };
  let sink = sqlite(file);
  const read = () => snapshot(sink, job.object);
  // Keep the arrival log across restarts. A bounded backfill includes late
  // revisions and Stage chooses the latest entry per composite key.
  const report = await runReplay(
    plan,
    {
      async apply(event) {
        await appendFile(log, lines([event]));
        await runTask(job, { connectors: { sink }, signal });
      },
      async restart() {
        sink = sqlite(file);
        const delivered = (await readFile(log, 'utf8'))
          .trim()
          .split('\n')
          .map((line) => JSON.parse(line));
        assert.deepEqual(checkLatest(delivered, await read(), model).issues, []);
      },
      read,
    },
    model,
    { signal },
  );
  assert.equal(checkHistory(plan, report.history).ok, true);
  assert.deepEqual(report.issues, []);
  assert.equal(report.ok, true);
  assert.equal(report.actualRows, 6);
  assert.equal(report.retries, events.length);
  assert.equal(report.duplicates, events.length);
  assert.equal(report.restarts, events.length);
  console.log(
    'LakeFlow replay verified',
    report.writes,
    'deliveries,',
    report.lostAcks,
    'lost replies and',
    report.restarts,
    'restarts against',
    report.actualRows,
    'latest rows.',
  );
}

if (process.argv[2] === 'worker') {
  await worker(process.argv[3], process.argv[4]);
} else {
  const dir = await mkdtemp(join(tmpdir(), 'sling-recovery-'));
  try {
    for (const kind of ['file', 'sqlite']) await crash(dir, kind);
    await replay(dir);
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
}
