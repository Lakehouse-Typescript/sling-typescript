import { createHash } from 'node:crypto';
import { string } from './config.js';
import { runTask } from './engine.js';
import type { Connection, Row, RunOptions } from './types.js';

/** The part of a Transferia delivery needed to persist a change history. */
export interface ChangeDelivery {
  readonly transfer: string;
  readonly source: string;
  readonly phase: 'snapshot' | 'replication';
  readonly partition: number;
  readonly offset: bigint;
  readonly index: number;
  readonly token: string;
  readonly transaction?: string;
  readonly signal: AbortSignal;
  readonly changes: readonly (
    | {
        readonly table: string;
        readonly kind: 'insert' | 'update' | 'delete';
        readonly row: Readonly<Row>;
        readonly before?: Readonly<Row>;
      }
    | { readonly table: string; readonly kind: 'truncate' }
  )[];
}
export interface ChangeLogOptions {
  id: string;
  target: Connection;
  object: string;
  options?: Omit<RunOptions, 'signal' | 'streams'>;
}

function* history(d: ChangeDelivery) {
  for (const [i, change] of d.changes.entries()) {
    yield {
      transfer_id: d.transfer,
      source_id: d.source,
      phase: d.phase,
      partition_id: d.partition,
      source_offset: String(d.offset),
      change_index: d.index + i,
      source_table: change.table,
      operation: change.kind,
      transaction_id: d.transaction ?? null,
      before_image:
        change.kind === 'delete' ? change.row : 'before' in change ? (change.before ?? null) : null,
      after_image: change.kind === 'delete' || change.kind === 'truncate' ? null : change.row,
    };
  }
}

/** Store every image, including deletes, keyed by its stable source position. */
export function changeLogSink({ id, target, object, options }: ChangeLogOptions) {
  string(id, 'sink id');
  string(object, 'target object');
  const binding = createHash('sha256')
    .update(JSON.stringify([target, object]))
    .digest('hex');
  return {
    id,
    binding,
    async write(delivery: ChangeDelivery): Promise<string> {
      delivery.signal.throwIfAborted();
      if (!Number.isSafeInteger(delivery.index) || delivery.index < 0)
        throw new Error('Invalid change index');
      if (!delivery.changes.length) return delivery.token;
      await runTask(
        {
          source: '_sling_changes',
          stream: 'changes',
          target,
          object,
          mode: 'incremental',
          primary_key: [
            'transfer_id',
            'source_id',
            'phase',
            'partition_id',
            'source_offset',
            'change_index',
          ],
          columns: {
            source_offset: 'string',
            transaction_id: 'string',
            before_image: 'json',
            after_image: 'json',
          },
        },
        {
          ...options,
          signal: delivery.signal,
          connectors: {
            ...options?.connectors,
            _sling_changes: { read: () => ({ rows: history(delivery) }) },
          },
        },
      );
      return delivery.token;
    },
  };
}
