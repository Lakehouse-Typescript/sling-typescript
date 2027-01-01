import { execFileSync } from 'node:child_process';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

const bin = process.env.PG_BINDIR ?? execFileSync('pg_config', ['--bindir'], { encoding: 'utf8' }).trim();
const root = await mkdtemp(join(tmpdir(), 'sling-pg-'));
const data = join(root, 'data');
const run = (exe, args) =>
  execFileSync(exe, args, { timeout: 60_000, stdio: ['ignore', 'inherit', 'inherit'] });
let started = false;
try {
  run(join(bin, 'initdb'), [
    '-D',
    data,
    '-U',
    'sling',
    '--auth-local=trust',
    '--auth-host=reject',
    '--no-locale',
    '--encoding=UTF8',
    '--no-sync',
  ]);
  run(join(bin, 'pg_ctl'), [
    '-D',
    data,
    '-l',
    join(root, 'postgres.log'),
    '-o',
    "-c listen_addresses='' -k '" + root + "'",
    '-w',
    'start',
  ]);
  started = true;
  process.env.SLING_TEST_SOCKET = root;
  run(process.execPath, ['--test', '--test-timeout=30000', 'test/integration/postgres.test.mjs']);
} finally {
  if (started) run(join(bin, 'pg_ctl'), ['-D', data, '-m', 'fast', '-w', 'stop']);
  await rm(root, { recursive: true, force: true });
}
