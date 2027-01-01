import test from 'node:test';
import assert from 'node:assert/strict';
import { Stage } from '../dist/stage.js';
test('the disk stage preserves nested exact integers, binary columns and escaped strings across reads', () => {
  const stage = new Stage(['id']);
  try {
    const row = {
      id: 9007199254740993n,
      raw: Uint8Array.of(0, 255),
      nested: [{ a: -9007199254740999n, b: Uint8Array.of(9, 8, 7) }],
      values: ['\0i23', '\0bAA==', '\0', '\\u0000', 'abc\0', '\0\0', '💾'],
    };
    stage.add(row);
    assert.deepEqual([...stage.rows()], [row]);
    assert.deepEqual(stage.get(row), row);
    assert.deepEqual([...stage.rows()], [row]);
    stage.add({ id: 1, payload: Buffer.from([1, 2]) });
    assert.deepEqual(stage.get({ id: 1 }).payload, Uint8Array.of(1, 2));
    assert.throws(() => stage.add({ id: 2, nested: [NaN] }), /finite/);
    assert.throws(() => stage.add({ id: 2, nested: new Map() }), /plain object/);
  } finally {
    stage.close();
  }
});
