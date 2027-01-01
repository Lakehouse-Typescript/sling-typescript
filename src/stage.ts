import { DatabaseSync, type StatementSync } from 'node:sqlite';
import { pack, unpack } from './codec.js';
import type { Batch, Row, Schema } from './types.js';
import { compare, cursor, dataType, keyOf, widen } from './values.js';

// An unnamed SQLite database uses the OS temporary directory and disappears on close.
export class Stage implements Batch {
  readonly schema: Schema = Object.create(null);
  readonly #db = new DatabaseSync('');
  readonly #insert: StatementSync;
  readonly #find?: StatementSync;
  readonly #unknown = new Set<string>();
  readonly #declaredJson = new Set<string>();
  readonly #keys: string[];
  readonly #keyTypes = new Map<string, string>();
  readonly #order: string | undefined;

  constructor(keys: string[] = [], order?: string) {
    this.#keys = keys;
    this.#order = order;
    this.#db.exec(`
      PRAGMA journal_mode=OFF;
      PRAGMA synchronous=OFF;
      PRAGMA cache_size=-2048;
      CREATE TABLE staged (k TEXT, payload TEXT NOT NULL);
      BEGIN;`);
    if (keys.length) {
      this.#db.exec('CREATE UNIQUE INDEX staged_key ON staged(k)');
      this.#find = this.#db.prepare('SELECT payload FROM staged WHERE k=?');
    }
    this.#insert = this.#db.prepare('INSERT OR REPLACE INTO staged VALUES (?,?)');
  }

  get count(): number {
    return Number(this.#db.prepare('SELECT count(*) AS n FROM staged').get()!.n);
  }

  untyped(column: string) {
    return this.#unknown.has(column);
  }

  declare(schema: Schema) {
    for (const [k, v] of Object.entries(schema)) {
      // JSON columns also carry scalar values, including ordinary strings.
      if (v === 'json') this.#declaredJson.add(k);
      if (this.#declaredJson.has(k)) this.schema[k] = 'json';
      else this.schema[k] = !this.schema[k] || this.#unknown.has(k) ? v : widen(this.schema[k], v);
      this.#unknown.delete(k);
    }
  }

  get(row: Row): Row | undefined {
    if (!this.#find) return;
    const bytes = this.#find.get(keyOf(row, this.#keys))?.payload;
    if (typeof bytes === 'string') return unpack(bytes);
    return;
  }

  add(row: Row): void {
    const id = this.#keys.length ? keyOf(row, this.#keys) : null;
    for (const key of this.#keys) {
      const type = typeof row[key] === 'bigint' ? 'number' : typeof row[key];
      const prior = this.#keyTypes.get(key);
      if (prior && prior !== type)
        throw new Error('Primary key "' + key + '" changed type. Cast incoming keys to a consistent type');
      if (!prior) this.#keyTypes.set(key, type);
    }
    if (this.#find && this.#order) {
      const prior = this.#find.get(id)?.payload;
      if (
        typeof prior === 'string' &&
        compare(cursor(row[this.#order]), cursor(unpack(prior)[this.#order])) < 0
      )
        return;
    }
    this.observe(row);
    this.#insert.run(id, pack(row));
  }

  hints(schema: Schema) {
    for (const [name, type] of Object.entries(schema)) {
      if (
        type === 'json' ||
        !this.schema[name] ||
        this.#unknown.has(name) ||
        (type === 'bigint' && this.schema[name] === 'integer') ||
        (type === 'float' && this.schema[name] === 'integer')
      )
        this.declare({ [name]: type });
    }
  }

  observe(row: Row) {
    for (const [k, v] of Object.entries(row)) {
      if (!k || k.includes('\0'))
        throw new Error('Column names must be non-empty and contain no NUL bytes');
      const old = this.schema[k];
      if (this.#declaredJson.has(k)) continue;
      if (v == null) {
        if (!old) {
          this.#unknown.add(k);
          this.schema[k] = 'string';
        }
      } else {
        const type = dataType(v);
        this.schema[k] = !old || this.#unknown.delete(k) ? type : widen(old, type);
      }
    }
  }

  *rows(): Iterable<Row> {
    for (const { payload } of this.#db.prepare('SELECT payload FROM staged ORDER BY rowid').iterate()) {
      yield unpack(payload as string);
    }
  }

  close() {
    this.#db.close();
  }
}
