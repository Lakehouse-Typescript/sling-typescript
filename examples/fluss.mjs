import { fluss, runTask } from 'sling-typescript';

// Pass an embedded or HTTP Fluss table and a Sling target such as sqlite('archive.db').
export async function archiveOrders(orders, archive) {
  const group = 'order-history';
  const checkpoint = await orders.committed(group);
  const from = checkpoint ?? (await orders.cursor('earliest'));
  const until = await orders.cursor();
  const warehouse = fluss(
    { orders },
    { view: 'changes', from: { orders: from }, until: { orders: until } },
  );
  const result = await runTask(
    {
      source: 'warehouse',
      stream: 'orders',
      target: 'archive',
      object: 'order_history',
      mode: 'incremental',
      primary_key: ['_fluss_partition', '_fluss_bucket', '_fluss_offset'],
    },
    { connectors: { warehouse, archive } },
  );
  // Replaying the same keys is safe if a reply is lost after the target commits.
  await orders.commit(group, until, checkpoint ?? null);
  return result;
}
