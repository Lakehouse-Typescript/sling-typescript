import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { runTask, files } from 'sling-typescript';

const cwd = await mkdtemp(join(tmpdir(), 'sling-stress-'));
const count = Number(process.env.SLING_STRESS_ROWS ?? 200000);
assert.ok(Number.isSafeInteger(count) && count > 0);
const first = 9007199254740993n;
function* rows() {
  for (let i = 0; i < count; i++) yield { id: first + BigInt(i), revision: i + 1, value: 'x'.repeat(320) };
}
const options = { cwd, connectors: { generated: { read: () => ({ rows: rows() }) } } };
try {
  const write = await runTask({ source: 'generated', stream: 'input', object: 'batch.csv.gz' }, options);
  assert.equal(write.rowsWritten, count);
  const transfer = {
    stream: 'batch.csv.gz',
    target: 'sqlite://db.sqlite',
    object: 'events',
    primary_key: 'id',
    update_key: 'revision',
    mode: 'incremental',
  };
  assert.equal((await runTask(transfer, options)).rowsWritten, count);
  assert.equal((await runTask(transfer, options)).rowsWritten, 0);
  assert.equal(
    (await runTask({ source: 'sqlite://db.sqlite', stream: 'events', object: 'result.jsonl.gz' }, options))
      .rowsWritten,
    count,
  );
  const result = await files(cwd).read('result.jsonl.gz', {
    signal: new AbortController().signal,
    options: {},
  });
  let n = 0;
  try {
    for await (const row of result.rows) {
      assert.equal(row.id, first + BigInt(n));
      assert.equal(row.revision, ++n);
      assert.equal(row.value.length, 320);
    }
    assert.equal(n, count);
  } finally {
    await result.close?.();
  }
  console.log(
    'Verified',
    count,
    'large keyed rows through gzip CSV, SQLite, incremental replay and gzip JSONL.',
  );
} finally {
  await rm(cwd, { recursive: true, force: true });
}
