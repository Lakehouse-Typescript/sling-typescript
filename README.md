# Sling TypeScript - Replicate data across files, databases and lakehouses

Move data between files, object storage, SQL databases and lakehouse tables from a terminal or a Node.js
process. Use the same replication settings for a one-off copy, a scheduled incremental load and a historical
backfill.

Node.js 22.18+ · ESM · [Quick start](#try-it-locally) · [Install from source](#install-from-source) · [CLI](#run-the-local-cli) ·
[Guide](GUIDE.md) · [Object storage](GUIDE.md#object-storage) · [Connector and recovery matrix](FEATURES.md)
· [Example replication](examples/orders.yaml)

## Try it locally

From this checkout, run

```sh
npm ci
npm run demo
```

The demo reads three order changes, keeps the two latest orders in SQLite, reruns the load and prints the
result after a Parquet round trip. It uses a temporary directory and cleans up on exit.

To keep the database and inspect the results yourself, run

```sh
node dist/cli.js run -r examples/orders.yaml --dry-run
node dist/cli.js run -r examples/orders.yaml --json
node dist/cli.js run -r examples/orders.yaml --json
node dist/cli.js run --src-conn sqlite://examples/output/shop.sqlite --src-stream orders --stdout
```

The first load into an empty database writes two rows. The next run sees the committed timestamp and writes
zero rows. The final command prints CSV to standard output.

## Install from source

### Run the local CLI

After `npm install` and `npm run build` in the repository root, use these commands to see the options and version for `sling`.

```sh
npm run --silent cli -- --help
npm run --silent cli -- --version
```

### Test the npm archive

From the repository root, build the package and try it in a temporary project.

```sh
npm install
app=$(mktemp -d)
npm pack --silent --pack-destination "$app"
npm --prefix "$app" install "$app"/*.tgz
(cd "$app" && node node_modules/sling-typescript/examples/demo.mjs)
```

The installed example prints `Read 3 changes, wrote 2 orders. Rerun wrote 0 rows.`

## Use the CLI

In the project where you installed the package, use `npx sling`, `npx sling-ts` or `npx sling-typescript`.

```sh
npx sling run --src-stream orders.csv --tgt-object orders.parquet
npx sling run --src-stream orders.parquet --select id,amount --stdout
npx sling run --src-stream 'inbox/*.csv' --tgt-conn sqlite://shop.db \
  --tgt-object '{stream_file_name}' --mode incremental --primary-key id
npx sling conns discover sqlite://shop.db --pattern 'main.*'
```

A replication file groups related streams. Quote glob patterns and templates so the shell and YAML parser
pass them through.

```yaml
source: sqlite://shop.db
target: iceberg://warehouse
defaults:
  mode: incremental
  primary_key: id
  update_key: updated_at
  object: 'sales.{stream_table}'
streams:
  'main.orders*':
  main.orders_archive:
    disabled: true
```

Save the job as `sales.yaml` and run `npx sling run -r sales.yaml --dry-run` to preview the tables. Run
`npx sling run -r sales.yaml` to publish them.

## Embed a transfer

```ts
import { loadReplication, planReplication, runReplication, runTask } from 'sling-typescript';

const job = await loadReplication('sales.yaml');
const options = { threads: 2, signal: AbortSignal.timeout(120_000) };
console.table(await planReplication(job, options));
const result = await runReplication(job, options);
console.log(result.rowsWritten);

await runTask({
  source: 'iceberg://warehouse',
  stream: 'sales.orders',
  object: 'exports/orders.jsonl.gz',
});
```

Use [the guide](GUIDE.md) for connections, casts, SQL queries, watermarks and recovery. The
[feature matrix](FEATURES.md) describes the tested scope of this independent TypeScript implementation. The
command names and replication layout follow [Sling's CLI](https://docs.slingdata.io/sling-cli/run) and
[replication model](https://docs.slingdata.io/concepts/replication).

## Local checks

`npm run check` checks formatting, lint, compilation, tests and a clean consumer install. The
[extended checks](FEATURES.md#extended-checks) exercise the local ecosystem, PostgreSQL, process
interruptions and large transfers.

[Apache License 2.0](LICENSE)
