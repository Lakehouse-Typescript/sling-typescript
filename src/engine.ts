import { setImmediate as yieldLoop, setTimeout as delay } from 'node:timers/promises';
import { rangeOf } from './config.js';
import { safeLabel } from './diagnostics.js';
import { withWriter } from './lock.js';
import { prepare, type Execution, type Work } from './plan.js';
import { Stage } from './stage.js';
import { projection } from './transform.js';
import type {
  Connection,
  Cursor,
  ReadContext,
  Replication,
  Row,
  RunOptions,
  RunResult,
  Schema,
  StreamConfig,
  StreamResult,
  WriteContext,
} from './types.js';
import { compare, cursor, keyOf } from './values.js';

function filter({ config, task }: Work, watermark: Cursor | undefined) {
  const range = task.mode === 'backfill' ? rangeOf(config) : undefined;
  let first: Cursor | undefined;
  const custom = /\{incremental_(value|where_cond)\}/.test([config.sql, config.where].join(' '));
  return (row: Row) => {
    if (!task.updateKey || (task.mode !== 'incremental' && !range)) return true;
    if (!Object.hasOwn(row, task.updateKey)) throw new Error(`Missing update key "${task.updateKey}"`);
    const value = cursor(row[task.updateKey]);
    if (watermark === undefined && !range) {
      if (first === undefined) first = value;
      else compare(value, first);
    }
    if (range) return compare(value, range.start) >= 0 && compare(value, range.end) <= 0;
    return custom || watermark === undefined || compare(value, watermark) > 0;
  };
}

function metadata({ env, now }: Execution, work: Work, stream: string) {
  const enabled = (name: string) => ['true', '1', 'yes'].includes(String(env[name]).toLowerCase());
  const fields: Row = {};
  if (work.task.mode === 'snapshot' || enabled('SLING_LOADED_AT_COLUMN'))
    fields._sling_loaded_at = now.toISOString();
  if (enabled('SLING_STREAM_URL_COLUMN')) fields._sling_stream_url = safeLabel(stream);
  return fields;
}

function readContext({ config }: Work, signal: AbortSignal, watermark: Cursor | undefined): ReadContext {
  const ctx: ReadContext = { signal, options: config.source_options ?? {} };
  if (config.columns) ctx.columns = config.columns;
  if (config.sql) ctx.sql = config.sql;
  if (config.where) ctx.where = config.where;
  if (config.update_key) ctx.updateKey = config.update_key;
  if (watermark !== undefined) ctx.watermark = watermark;
  return ctx;
}

async function ingest(execution: Execution, work: Work, stage: Stage, watermark: Cursor | undefined) {
  const { signal, source } = execution;
  const { task, config } = work;
  const project = projection(config);
  const include = filter(work, watermark);
  const ctx = readContext(work, signal, watermark);
  const { limit, offset = 0 } = ctx.options;
  let read = 0,
    accepted = 0;
  let firstFiltered: Row | undefined;
  for (const name of task.inputs) {
    signal.throwIfAborted();
    const input = await source.read!(name, ctx);
    try {
      const fields = metadata(execution, work, name);
      const extras = Object.keys(fields);
      const sourceSchema = input.schema && !ctx.options.flatten ? project.schema(input.schema) : undefined;
      if (sourceSchema && Object.keys(sourceSchema).length && task.mode === 'definition-only') {
        stage.declare(sourceSchema);
      } else {
        for await (const inputRow of input.rows) {
          if (accepted === limit) break;
          if ((read & 2047) === 2047) await yieldLoop();
          signal.throwIfAborted();
          read++;
          if (read <= offset) continue;
          try {
            const row = project.row(inputRow);
            if (!include(row)) {
              firstFiltered ??= row;
              continue;
            }
            for (const key of extras) {
              if (Object.hasOwn(row, key)) throw new Error(`Metadata column "${key}" already exists`);
              row[key] = fields[key];
            }
            if (!Object.keys(row).length) throw new Error('Projection produced a row with no columns');
            if (task.mode === 'definition-only') stage.observe(row);
            else {
              if (task.primaryKey.length && task.mode === 'full-refresh') keyOf(row, task.primaryKey);
              stage.add(row);
            }
            accepted++;
            if (accepted === limit) break;
          } catch (error) {
            throw new Error(`Row ${read}: ${(error as Error).message}`, { cause: error });
          }
        }
        if (sourceSchema) stage.hints(sourceSchema);
      }
      for (const key of extras) stage.declare({ [key]: 'string' });
    } finally {
      await input.close?.();
    }
    if (accepted === limit) break;
  }
  if (!accepted && firstFiltered) stage.observe(firstFiltered);
  stage.declare(project.finish());
  if (Object.keys(stage.schema).length && (accepted || watermark === undefined)) {
    for (const key of task.primaryKey)
      if (!Object.hasOwn(stage.schema, key)) throw new Error(`Missing primary key "${key}"`);
  }
  return read;
}

function elapsed(start: number) {
  return Math.round(performance.now() - start);
}

async function transfer(execution: Execution, work: Work, options: RunOptions): Promise<StreamResult> {
  const { task, config } = work;
  const { signal, target } = execution;
  const start = performance.now();
  const merging = task.mode === 'incremental' || task.mode === 'backfill';
  const context: WriteContext = {
    mode: task.mode,
    primaryKey: task.primaryKey,
    options: config.target_options ?? {},
    signal,
    ...(task.updateKey ? { updateKey: task.updateKey } : {}),
  };
  for (let attempt = 1; ; attempt++) {
    signal.throwIfAborted();
    options.onEvent?.({ type: 'start', task, attempt });
    const stage = new Stage(merging ? task.primaryKey : [], merging ? task.updateKey : undefined);
    let publishing = false;
    try {
      const watermark =
        task.mode === 'incremental' && task.updateKey
          ? await target.watermark!(task.object, task.updateKey, context)
          : undefined;
      const rowsRead = await ingest(execution, work, stage, watermark);
      const rowsWritten = stage.count;
      const schema: Schema = { ...stage.schema };
      signal.throwIfAborted();
      publishing = true;
      if (!(watermark !== undefined && rowsWritten === 0)) await target.write!(task.object, stage, context);
      const result: StreamResult = {
        ...task,
        rowsRead,
        rowsWritten,
        rowsSkipped: rowsRead - rowsWritten,
        attempts: attempt,
        durationMs: elapsed(start),
        schema,
      };
      if (watermark !== undefined) result.watermark = watermark;
      return result;
    } catch (cause) {
      signal.throwIfAborted();
      const error = cause instanceof Error ? cause : new Error(String(cause));
      // A failure after publication began may mean a lost acknowledgement.
      // Replaying an append or a hook here could duplicate a committed effect.
      if (publishing || attempt > execution.retries || task.inputs.includes('-')) throw error;
      options.onEvent?.({ type: 'retry', task, attempt, error });
    } finally {
      stage.close();
    }
    await delay(Math.min(5000, 100 * 2 ** (attempt - 1)), undefined, { signal });
  }
}

export async function runReplication(job: Replication, options: RunOptions = {}): Promise<RunResult> {
  const start = performance.now();
  const execution = await prepare(job, options);
  const results: StreamResult[] = [];
  let next = 0;
  let failure: Error | undefined;
  async function worker() {
    while (!failure && next < execution.work.length) {
      const i = next++;
      const work = execution.work[i]!;
      try {
        const result = await withWriter(work.identity, () => transfer(execution, work, options));
        results[i] = result;
        options.onEvent?.({ type: 'finish', result });
      } catch (cause) {
        failure ??= new Error(
          `Stream "${safeLabel(work.task.stream)}" to "${safeLabel(work.task.object)}": ${(cause as Error)?.message ?? String(cause)}`,
          { cause },
        );
      }
    }
  }
  await Promise.all(Array.from({ length: Math.min(execution.threads, execution.work.length) }, worker));
  execution.signal.throwIfAborted();
  if (failure) throw failure;
  return {
    streams: results,
    rowsRead: results.reduce((n, r) => n + r.rowsRead, 0),
    rowsWritten: results.reduce((n, r) => n + r.rowsWritten, 0),
    durationMs: elapsed(start),
  };
}

export interface Task extends StreamConfig {
  source?: Connection;
  target?: Connection;
  stream: string;
  object: string;
}

export function taskReplication({
  source = 'local',
  target = 'local',
  stream,
  ...config
}: Task): Replication {
  return { source, target, streams: { [stream]: config } };
}

export async function runTask(task: Task, options: RunOptions = {}) {
  return runReplication(taskReplication(task), options);
}
