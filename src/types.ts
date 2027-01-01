export type Row = Record<string, unknown>;
export type DataType = 'integer' | 'bigint' | 'float' | 'boolean' | 'string' | 'json' | 'binary';
export type Schema = Record<string, DataType>;
export type Cursor = string | number | bigint;
export type Mode =
  'full-refresh' | 'incremental' | 'backfill' | 'truncate' | 'snapshot' | 'definition-only' | 'append';
export type Format = 'csv' | 'tsv' | 'json' | 'jsonlines' | 'jsonl' | 'ndjson' | 'parquet';
export interface SourceOptions {
  format?: Format;
  delimiter?: string;
  header?: boolean;
  empty_as_null?: boolean;
  null_if?: string;
  flatten?: boolean;
  limit?: number;
  offset?: number;
  range?: string | readonly [Cursor, Cursor];
}
export interface TargetOptions {
  format?: Format;
  delimiter?: string;
  header?: boolean;
  add_new_columns?: boolean;
  adjust_column_type?: boolean;
  column_casing?: 'source' | 'snake' | 'lower' | 'upper';
  pre_sql?: string;
  post_sql?: string;
}
export interface StreamConfig {
  object?: string;
  mode?: Mode;
  primary_key?: string | readonly string[];
  update_key?: string;
  range?: SourceOptions['range'];
  select?: string | readonly string[];
  sql?: string;
  where?: string;
  disabled?: boolean;
  single?: boolean;
  tags?: readonly string[];
  columns?: Record<string, string>;
  transforms?: readonly string[] | Record<string, string | readonly string[]>;
  source_options?: SourceOptions;
  target_options?: TargetOptions;
}
export type Connection = string | { type: string; url?: string; [key: string]: unknown };
export interface Replication {
  source: Connection;
  target: Connection;
  defaults?: StreamConfig;
  streams: Record<string, StreamConfig | null>;
  env?: Record<string, string | boolean | number>;
  connections?: Record<string, Connection>;
}
export type Awaitable<T> = T | Promise<T>;
export interface Input {
  rows: Iterable<Row> | AsyncIterable<Row>;
  schema?: Schema;
  close?(): Awaitable<void>;
}
export interface Batch {
  untyped?(column: string): boolean;
  get?(row: Row): Row | undefined;
  schema: Schema;
  count: number;
  rows(): Iterable<Row>;
}
export interface ReadContext {
  columns?: Record<string, string>;
  options: SourceOptions;
  sql?: string;
  where?: string;
  signal: AbortSignal;
  updateKey?: string;
  watermark?: Cursor;
}
export interface WriteContext {
  mode: Mode;
  primaryKey: string[];
  updateKey?: string;
  options: TargetOptions;
  signal: AbortSignal;
}
export interface Connector {
  test?(signal: AbortSignal): Awaitable<void>;
  /** Resource containing the table, protected from file output by the planner. */
  readonly backingFile?: string;
  /** Perform static checks on each stream before starting any transfers. */
  validate?(name: string, config: StreamConfig, role: 'source' | 'target'): void;
  /** A source may distinguish literal query parameters from glob characters. */
  wildcard?(name: string): boolean;
  discover?(pattern: string, signal: AbortSignal): Awaitable<string[]>;
  read?(stream: string, context: ReadContext): Awaitable<Input>;
  watermark?(object: string, key: string, context: WriteContext): Awaitable<Cursor | undefined>;
  write?(object: string, batch: Batch, context: WriteContext): Awaitable<void>;
  /** A stable resource name for collision checks and cooperative writer locks. */
  identity?(object: string): string;
}

export interface RunOptions {
  /** Directory for relative connection paths. Defaults to the current directory. */
  cwd?: string;
  connections?: Record<string, Connection>;
  /** Custom adapters registered by connection name. */
  connectors?: Record<string, Connector>;
  env?: Record<string, string | undefined>;
  streams?: string | readonly string[];
  signal?: AbortSignal;
  threads?: number;
  retries?: number;
  now?: () => Date;
  onEvent?: (event: RunEvent) => void;
}

export interface PlannedStream {
  stream: string;
  inputs: string[];
  object: string;
  mode: Mode;
  primaryKey: string[];
  updateKey?: string;
}
export interface StreamResult extends PlannedStream {
  rowsRead: number;
  rowsWritten: number;
  rowsSkipped: number;
  attempts: number;
  durationMs: number;
  watermark?: Cursor;
  schema: Schema;
}
export interface RunResult {
  streams: StreamResult[];
  rowsRead: number;
  rowsWritten: number;
  durationMs: number;
}
export type RunEvent =
  | { type: 'start'; task: PlannedStream; attempt: number }
  | { type: 'retry'; task: PlannedStream; attempt: number; error: Error }
  | { type: 'finish'; result: StreamResult };
