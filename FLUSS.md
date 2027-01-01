# Read Fluss tables with Sling

[Project overview](README.md) · [Quick start](README.md#try-it-locally) · [CLI](README.md#run-the-local-cli) · [Features](FEATURES.md) · [Guide](GUIDE.md)

Pass an embedded Fluss table or an HTTP table handle to `fluss`. Your application manages the connection,
and Sling uses the registered name for stream selection and wildcard discovery.

```ts
import { Client } from 'fluss-typescript';
import { fluss, runTask } from 'sling-typescript';

const client = new Client('http://127.0.0.1:8080');
const orders = await client.table('orders');
await runTask(
  { source: 'warehouse', stream: 'orders', object: 'orders.parquet' },
  { connectors: { warehouse: fluss({ orders }) } },
);
```

For a keyed table, the default view loads the current rows in one atomic snapshot. For an append table, it
reads the retained log in pages of 1,000 records by default. Each read captures its end at the start, so
later writes belong to the next run. Decimal values keep their original digits as text, timestamps use ISO
8601, and binary data stays binary.

## Archive a repeatable range

Use `view: 'changes'` for individual inserts, updates, deletes and appends. Pass `from` and `until` by
registered stream name to read from a saved cursor up to an exclusive end. The same two cursors select the
same range while the log is retained.

```ts
const from = (await orders.committed('order-history')) ?? (await orders.cursor('earliest'));
const until = await orders.cursor();
const warehouse = fluss(
  { orders },
  { view: 'changes', pageSize: 500, from: { orders: from }, until: { orders: until } },
);
```

Each change includes `_fluss_kind`, `_fluss_partition`, `_fluss_bucket`, `_fluss_offset`, `_fluss_timestamp`
and `_fluss_schema_id`. Offsets advance independently in each bucket. Use partition, bucket and offset
together as the archive's primary key for one source table.

[The archive example](examples/fluss.mjs) writes those keys in incremental mode and commits the end cursor
to the Fluss consumer group after the target confirms the write. A retry can then safely upsert the same
range after a lost reply.

With the sibling `fluss-typescript` package built, run `npm run test:fluss` to check both table interfaces
and exercise snapshot reads, bounded replay and recovery against SQLite.
