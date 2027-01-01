import { createHash } from 'node:crypto';
import { mkdirSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { DatabaseSync } from 'node:sqlite';

// Hold the lock from the watermark read through publication. SQLite gives up
// the OS lock on process exit, including a forced exit during a transfer.
export async function withWriter<T>(identity: string | undefined, work: () => Promise<T>) {
  if (!identity || identity === 'stdio') return work();
  const dir = join(tmpdir(), 'sling-writers-' + (process.getuid?.() ?? 'local'));
  mkdirSync(dir, { recursive: true, mode: 0o700 });
  const lock = new DatabaseSync(join(dir, createHash('sha256').update(identity).digest('hex')));
  try {
    try {
      lock.exec('BEGIN IMMEDIATE');
    } catch (error) {
      if ((error as { errcode?: number }).errcode === 5)
        throw new Error('Another transfer is writing this destination', { cause: error });
      throw error;
    }
    return await work();
  } finally {
    lock.close();
  }
}
