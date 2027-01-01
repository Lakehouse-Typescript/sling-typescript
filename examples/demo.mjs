// Run `npm run demo` from the repository root.

import { mkdtemp, rm, readFile } from 'node:fs/promises';
import { join } from 'node:path';
import { tmpdir } from 'node:os';
import { fileURLToPath } from 'node:url';
import { loadReplication, runReplication, runTask } from 'sling-typescript';

const folder = await mkdtemp(join(tmpdir(), 'sling-orders-'));
try {
  const job = await loadReplication(fileURLToPath(new URL('orders.yaml', import.meta.url)));
  const target = 'sqlite://' + join(folder, 'shop.sqlite');
  const options = { cwd: fileURLToPath(new URL('../', import.meta.url)) };
  const first = await runReplication({ ...job, target }, options);
  const second = await runReplication({ ...job, target }, options);
  console.log(
    `Read ${first.rowsRead} changes, wrote ${first.rowsWritten} orders. Rerun wrote ${second.rowsWritten} rows.`,
  );
  await runTask({ source: target, stream: 'orders', object: 'orders.parquet' }, { cwd: folder });
  await runTask({ stream: 'orders.parquet', object: 'orders.json' }, { cwd: folder });
  console.table(JSON.parse(await readFile(join(folder, 'orders.json'), 'utf8')));
} finally {
  await rm(folder, { recursive: true, force: true });
}
