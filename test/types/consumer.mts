import assert from 'node:assert/strict';
import {
  runTask,
  runReplication,
  planReplication,
  parseReplication,
  changeLogSink,
  type Connector,
  type Replication,
  type Row,
} from 'sling-typescript';

const rows: Row[] = [];
const source: Connector = { read: () => ({ rows: [{ id: 1, name: 'Bo' }] }) };
const target: Connector = {
  write(_name, batch) {
    rows.push(...batch.rows());
  },
};
const options = { connectors: { source, target } };
const job: Replication = parseReplication(
  'source: source\ntarget: target\nstreams: {orders: {object: result}}',
);
assert.equal((await planReplication(job, options))[0]?.object, 'result');
assert.equal((await runReplication(job, options)).rowsWritten, 1);
assert.deepEqual(rows, [{ id: 1, name: 'Bo' }]);
assert.equal(
  (await runTask({ stream: 'orders', source: 'source', object: 'out.parquet' }, options)).rowsWritten,
  1,
);
assert.equal((await runTask({ stream: 'out.parquet', object: 'out.json' })).rowsWritten, 1);
assert.equal(
  changeLogSink({ id: 'history', target: 'sqlite://db.sqlite', object: 'history' }).id,
  'history',
);
