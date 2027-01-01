import test from 'node:test';
import assert from 'node:assert/strict';
import { createServer } from 'node:http';
import { once } from 'node:events';
import { connect, runTask, discover } from 'sling-typescript';

async function server(t) {
  const seen = [];
  const app = createServer((req, res) => {
    seen.push([req.url, req.headers['x-key']]);
    switch (req.url) {
      case '/orders?page=1':
        return res.end('{"data":{"rows":[{"id":9007199254740993}]},"next":"?page=2"}');
      case '/orders?page=2':
        return res.end('{"data":{"rows":[{"id":2}]}}');
      case '/loop':
        return res.end('{"data":{"rows":[{"id":1}]},"next":"/loop"}');
      case '/cross':
        return res.end('{"data":{"rows":[]},"next":"https://example.invalid/"}');
      case '/':
        return res.end('[]');
      default:
        res.writeHead(404);
        res.end();
    }
  });
  app.listen(0, '127.0.0.1');
  await once(app, 'listening');
  t.after(() => new Promise((resolve) => app.close(resolve)));
  const source = {
    type: 'http',
    url: 'http://127.0.0.1:' + app.address().port,
    records_path: 'data.rows',
    next_path: 'next',
    headers: { 'X-Key': 'test' },
    endpoints: { orders: '/orders?page=1' },
  };
  const rows = [];
  const run = (stream, opts = {}) =>
    runTask(
      { source: { ...source, ...opts }, stream, target: 'sink', object: 'out' },
      {
        connectors: {
          sink: {
            write(_object, batch) {
              rows.push(...batch.rows());
            },
          },
        },
      },
    );
  return { source, seen, rows, run };
}

test('JSON APIs follow relative page links and keep query strings and large integers', async (t) => {
  const { run, rows, seen, source } = await server(t);
  assert.deepEqual(await discover(source, 'ord*'), ['orders']);
  assert.equal((await run('orders')).rowsWritten, 2);
  assert.deepEqual(rows, [{ id: 9007199254740993n }, { id: 2 }]);
  assert.deepEqual(seen, [
    ['/orders?page=1', 'test'],
    ['/orders?page=2', 'test'],
  ]);
  assert.equal((await run('/orders?page=1')).rowsWritten, 2);
  await connect(source).test(AbortSignal.timeout(2000));
});

test('failed pages, cycles, cross-origin links and page limits abort before publication', async (t) => {
  const { run, rows, source } = await server(t);
  await assert.rejects(run('/loop'), /pagination/);
  await assert.rejects(run('/cross'), /origin/);
  await assert.rejects(run('orders', { max_pages: 1 }), /max_pages/);
  await assert.rejects(run('/absent'), /404/);
  await assert.rejects(
    connect({ ...source, url: source.url + '/unknown' }).test(AbortSignal.timeout(2000)),
    /404/,
  );
  assert.deepEqual(rows, []);
});
