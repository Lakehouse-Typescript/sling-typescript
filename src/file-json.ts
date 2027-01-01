import type { Readable } from 'node:stream';
import { parseJson } from './values.js';
import type { Row } from './types.js';

async function* utf8(stream: Readable): AsyncGenerator<string> {
  const decoder = new TextDecoder('utf-8', { fatal: true });
  for await (const chunk of stream) {
    yield decoder.decode(chunk, { stream: true });
  }
  yield decoder.decode();
}

function record(text: string, label: string): Row {
  let value: unknown;
  try {
    value = parseJson(text);
  } catch (cause) {
    throw new Error(`Invalid JSON at ${label}`, { cause });
  }
  if (!value || typeof value !== 'object' || Array.isArray(value)) {
    throw new Error(`Expected a JSON object at ${label}`);
  }
  return value as Row;
}

export async function* jsonLines(stream: Readable): AsyncGenerator<Row> {
  let partial = '';
  let line = 0;
  for await (const chunk of utf8(stream)) {
    const parts = chunk.split('\n');
    const tail = parts.pop()!;
    for (const part of parts) {
      line++;
      const text = partial + part;
      if (text.trim()) yield record(text, `line ${line}`);
      partial = '';
    }
    partial += tail;
  }
  if (partial.trim()) yield record(partial, `line ${line + 1}`);
}

// Keep just the current object across chunks. JSON.parse validates and decodes each
// complete record, including escape sequences and lossless integer literals.
export async function* jsonArray(stream: Readable): AsyncGenerator<Row> {
  let phase: 'start' | 'first' | 'next' | 'separator' | 'done' = 'start';
  let array = false;
  let depth = 0;
  let quoted = false;
  let escaped = false;
  let partial = '';
  let index = 0;
  for await (const chunk of utf8(stream)) {
    let start = 0;
    for (let i = 0; i < chunk.length; i++) {
      const c = chunk[i]!;
      if (depth > 0) {
        if (escaped) escaped = false;
        else if (quoted && c === '\\') escaped = true;
        else if (c === '"') quoted = !quoted;
        else if (!quoted && (c === '{' || c === '[')) depth++;
        else if (!quoted && (c === '}' || c === ']') && --depth === 0) {
          yield record(partial + chunk.slice(start, i + 1), `record ${++index}`);
          partial = '';
          phase = array ? 'separator' : 'done';
        }
      } else if (' \n\t\r'.includes(c)) {
        continue;
      } else if (phase === 'start' && c === '[') {
        array = true;
        phase = 'first';
      } else if ((phase === 'first' || phase === 'separator') && c === ']') {
        phase = 'done';
      } else if (phase === 'separator' && c === ',') {
        phase = 'next';
      } else if ((phase === 'start' || phase === 'first' || phase === 'next') && c === '{') {
        start = i;
        depth = 1;
      } else {
        throw new Error(`Invalid JSON near record ${index + 1}, expected an object or array of objects`);
      }
    }
    if (depth > 0) partial += chunk.slice(start);
  }
  if (phase !== 'done') throw new Error(`Incomplete JSON document after ${index} records`);
}
