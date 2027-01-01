import type { RemoteTable, Table } from '../../../fluss-typescript/dist/index.js';
import { fluss, type Connector } from 'sling-typescript';

type Order = { id: bigint; created: Date; raw: Uint8Array | null };

export async function connect(local: Table<Order>, remote: RemoteTable<Order>): Promise<Connector> {
  const from = { local: local.cursor(), remote: await remote.cursor() };
  const until = { local: local.cursor(), remote: await remote.cursor() };
  return fluss({ local, remote }, { from, until, view: 'changes', pageSize: 1 });
}
