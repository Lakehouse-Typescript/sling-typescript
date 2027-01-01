import type { Cursor, DataType, Row } from './types.js';

export function normalize(value: unknown): unknown {
  if (value == null) return null;
  if (value instanceof Date) return value.toISOString();
  if (typeof value === 'bigint' && Number.isSafeInteger(Number(value))) return Number(value);
  if (typeof value === 'number' && !Number.isFinite(value)) throw new Error('Expected a finite number');
  return value;
}

export function json(value: unknown): string {
  return JSON.stringify(value, function (key, item) {
    if (typeof item === 'bigint') {
      return (JSON as JSON & { rawJSON(s: string): unknown }).rawJSON(String(item));
    }
    const original = this[key];
    return original instanceof Uint8Array ? Buffer.from(original).toString('base64') : item;
  });
}

export function parseJson(text: string): unknown {
  return JSON.parse(text, (_key: string, value: unknown, ctx?: { source?: string }) => {
    if (
      typeof value === 'number' &&
      !Number.isSafeInteger(value) &&
      ctx?.source &&
      /^-?\d+$/.test(ctx.source)
    ) {
      return BigInt(ctx.source);
    }
    return normalize(value);
  });
}

export function infer(value: string): unknown {
  if (/^-?(0|[1-9]\d*)$/.test(value)) {
    const n = Number(value);
    return Number.isSafeInteger(n) ? n : BigInt(value);
  }
  if (/^-?(0|[1-9]\d*)(\.\d+)?([Ee][+-]?\d+)?$/.test(value) && Number.isFinite(Number(value))) {
    return Number(value);
  }
  if (/^(true|false)$/i.test(value)) return value.toLowerCase() === 'true';
  return value;
}

export function dataType(value: unknown): DataType {
  if (typeof value === 'bigint') return 'bigint';
  if (typeof value === 'number') {
    if (!Number.isInteger(value)) return 'float';
    return value < -2147483648 || value > 2147483647 ? 'bigint' : 'integer';
  }
  if (typeof value === 'boolean') return 'boolean';
  if (value instanceof Uint8Array) return 'binary';
  if (typeof value === 'object' && value !== null) return 'json';
  return 'string';
}

export function widen(left: DataType, right: DataType): DataType {
  if (left === right) return left;
  const numeric = ['integer', 'bigint', 'float'] as const;
  if (numeric.some((t) => t === left) && numeric.some((t) => t === right)) {
    return left === 'float' || right === 'float' ? 'float' : 'bigint';
  }
  return 'string';
}

export function cursor(value: unknown): Cursor {
  const v = normalize(value);
  if (typeof v === 'number' && Number.isInteger(v) && !Number.isSafeInteger(v))
    throw new Error('Use bigint or string for an exact update key');
  if ((typeof v === 'string' && v.length) || typeof v === 'number' || typeof v === 'bigint') return v;
  throw new Error('Expected a non-empty update key containing a number, date or string');
}

// Keep the decimal point separate so comparison is exact even for large exponents.
function decimal(value: Cursor) {
  const parts = /^(-?)(0|[1-9]\d*)(?:\.(\d+))?(?:[eE]([+-]?\d+))?$/.exec(String(value));
  if (!parts) return;
  const fraction = parts[3] ?? '';
  const digits = (parts[2]! + fraction).replace(/^0+/, '');
  if (!digits) return { sign: 0, magnitude: 0n, digits: '' };
  const magnitude = BigInt(digits.length - fraction.length) + BigInt(parts[4] ?? 0);
  let end = digits.length;
  while (digits[end - 1] === '0') end--;
  return { sign: parts[1] ? -1 : 1, magnitude, digits: digits.slice(0, end) };
}

function order(a: Cursor, b: Cursor) {
  return a < b ? -1 : a > b ? 1 : 0;
}

export function compare(left: Cursor, right: Cursor): number {
  if (typeof left !== 'string' && typeof right !== 'string') return order(left, right);
  const a = decimal(left),
    b = decimal(right);
  if (a && b) {
    if (a.sign !== b.sign) return order(a.sign, b.sign);
    const difference = order(a.magnitude, b.magnitude) || order(a.digits, b.digits);
    return difference ? a.sign * difference : 0;
  }
  if (a || b || typeof left !== 'string' || typeof right !== 'string') {
    throw new Error('Incompatible update key types. Cast the column to a consistent type');
  }
  const iso = /^\d{4}-\d{2}-\d{2}[T ]\d\d:\d\d:\d\d(?:\.(\d+))?(?:Z|[+-]\d\d:?\d\d)$/i;
  const m = iso.exec(left),
    n = iso.exec(right);
  if (m && n) {
    const ms = Date.parse(left) - Date.parse(right);
    if (Number.isFinite(ms)) {
      if (ms !== 0) return Math.sign(ms);
      const precision = Math.max(m[1]?.length ?? 0, n[1]?.length ?? 0);
      return order((m[1] ?? '').padEnd(precision, '0'), (n[1] ?? '').padEnd(precision, '0'));
    }
  }
  return order(left, right);
}

export function keyOf(row: Row, keys: string[]): string {
  return json(
    keys.map((name) => {
      const v = row[name];
      if (
        !Object.hasOwn(row, name) ||
        v == null ||
        !['string', 'number', 'bigint', 'boolean'].includes(typeof v)
      ) {
        throw new Error(`Primary key "${name}" requires a non-null scalar value`);
      }
      return normalize(v);
    }),
  );
}
