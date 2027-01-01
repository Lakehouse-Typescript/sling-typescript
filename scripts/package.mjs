import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { mkdtemp, writeFile, readFile, rm, copyFile, cp } from 'node:fs/promises';
import { join } from 'node:path';
import { tmpdir } from 'node:os';
import { fileURLToPath } from 'node:url';

const root = fileURLToPath(new URL('../', import.meta.url));
const dir = await mkdtemp(join(tmpdir(), 'sling-consumer-'));
function run(command, args, cwd = dir) {
  return execFileSync(command, args, {
    cwd,
    encoding: 'utf8',
    timeout: 120000,
    stdio: ['ignore', 'pipe', 'inherit'],
    env: { ...process.env, SLING_HOME_DIR: dir, NODE_NO_WARNINGS: '1' },
  });
}
try {
  const [tar] = JSON.parse(run('npm', ['pack', '--json', '--silent', '--pack-destination', dir], root));
  assert.ok(tar.files.some((f) => f.path === 'dist/index.d.ts'));
  assert.ok(tar.files.some((f) => f.path === 'examples/orders.yaml'));
  assert.ok(!tar.files.some((f) => /^src\/|^test\/|^node_modules\/|\.sqlite/.test(f.path)));
  await writeFile(join(dir, 'package.json'), '{"private":true,"type":"module"}');
  run('npm', [
    'install',
    '--ignore-scripts',
    '--no-fund',
    '--no-audit',
    '--prefer-offline',
    '--strict-peer-deps',
    join(dir, tar.filename),
  ]);
  await copyFile(join(root, 'test/types/consumer.mts'), join(dir, 'consumer.mts'));
  await writeFile(
    join(dir, 'tsconfig.json'),
    JSON.stringify({
      compilerOptions: {
        strict: true,
        exactOptionalPropertyTypes: true,
        noUncheckedIndexedAccess: true,
        target: 'ES2023',
        module: 'NodeNext',
        moduleResolution: 'NodeNext',
        typeRoots: [join(root, 'node_modules/@types')],
        types: ['node'],
      },
      files: ['consumer.mts'],
    }),
  );
  run(join(root, 'node_modules/.bin/tsc'), ['-p', 'tsconfig.json']);
  run(process.execPath, ['consumer.mjs']);
  assert.deepEqual(JSON.parse(await readFile(join(dir, 'out.json'), 'utf8')), [{ id: 1, name: 'Bo' }]);
  for (const name of ['sling', 'sling-ts', 'sling-typescript']) {
    const cli = join(dir, 'node_modules/.bin', name);
    assert.equal(run(cli, ['--version']).trim(), tar.version);
    assert.match(run(cli, ['--help']), new RegExp('Usage: ' + name + ' run'));
  }
  const examples = join(dir, 'node_modules/sling-typescript/examples');
  await cp(examples, join(dir, 'examples'), { recursive: true });
  const cli = join(dir, 'node_modules/.bin/sling');
  const args = ['run', '-r', 'examples/orders.yaml', '--json'];
  assert.equal(JSON.parse(run(cli, args)).rowsWritten, 2);
  assert.equal(JSON.parse(run(cli, args)).rowsWritten, 0);
  assert.match(run(process.execPath, [join(examples, 'demo.mjs')]), /Rerun wrote 0 rows/);
  console.log(
    tar.filename,
    tar.size,
    'bytes. Verified strict imports, CLI aliases, examples and replay in a clean install.',
  );
} finally {
  await rm(dir, { recursive: true, force: true });
}
