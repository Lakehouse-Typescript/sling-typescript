import type { Row } from './types.js';

// Escape the tag in user strings too. A plain row can use JSON.parse's fast
// path and large runs avoid allocating a native serializer for every row.
const tag = '\u0000';
function encode(this: Row, key: string, value: unknown): unknown {
  if (typeof value === 'string') return value.startsWith(tag) ? tag + value : value;
  if (typeof value === 'bigint') return tag + 'i' + String(value);
  if (typeof value === 'object' && value !== null) {
    const original = this[key];
    if (original instanceof Uint8Array) return tag + 'b' + Buffer.from(original).toString('base64');
    if (
      !Array.isArray(value) &&
      Object.getPrototypeOf(value) !== Object.prototype &&
      Object.getPrototypeOf(value) !== null
    ) {
      throw new Error('Expected a plain object, array or binary value');
    }
  }
  if (typeof value === 'number' && !Number.isFinite(value)) throw new Error('Expected a finite number');
  if (typeof value === 'function' || typeof value === 'symbol')
    throw new Error('Expected serializable values');
  return value ?? null;
}

function decode(_key: string, value: unknown) {
  if (typeof value !== 'string' || value[0] !== tag) return value;
  if (value[1] === 'i') return BigInt(value.slice(2));
  if (value[1] === 'b') return Uint8Array.from(Buffer.from(value.slice(2), 'base64'));
  return value.slice(1);
}

export function pack(row: Row): string {
  return JSON.stringify(row, encode);
}

export function unpack(text: string): Row {
  return text.includes('\\u0000') ? JSON.parse(text, decode) : JSON.parse(text);
}
