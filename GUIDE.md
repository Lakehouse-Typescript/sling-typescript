# Operating guide

[Project overview](README.md) · [Quick start](README.md#try-it-locally) · [CLI](README.md#run-the-local-cli) · [Features](FEATURES.md)

[Connections](#connections) · [Replication files](#replication-files) · [Choosing a load mode](#choosing-a-load-mode) · [Transformations and schema](#transformations-and-schema) · [Files and pipes](#files-and-pipes) · [Object storage](#object-storage) · [SQL](#sql) · [APIs and embedded connectors](#apis-and-embedded-connectors)

## Connections

Paths resolve against the working directory. In TypeScript, pass `{ cwd }` to choose another directory. A
third slash starts an absolute path, as in `sqlite:///tmp/shop.sqlite`. A named connection can come from the
replication's `connections` block, from an environment variable or from the CLI profile file
`~/.sling/env.yaml`. Set `SLING_HOME_DIR` or pass `--home-dir` to select the profile directory.

```yaml
connections:
  SHOP:
    type: postgres
    url: ${SHOP_URL}
  STAGE: sqlite://work/stage.db
  EXPORTS:
    type: local
    path: exports
  LAKE: iceberg://work/warehouse
```

Use `sling conns list`, `sling conns test SHOP` and `sling conns discover SHOP --pattern 'public.*'`.
Listing prints profile names. Supply credentials through the environment and keep the profile private.
Configuration values are expanded after YAML parsing. The library exposes `loadConnections(path)` and
accepts the resulting map as `RunOptions.connections`.

## Replication files

`parseReplication(text)` accepts YAML and JSON. `loadReplication(path)` reads and validates a file.
`planReplication(job)` resolves stream names, templates and conflicts through discovery.
`runReplication(job)` executes the plan. For an individual transfer, `runTask` accepts the `source`,
`target`, `stream` and `object` alongside the stream settings.

```yaml
source: SHOP
target: STAGE
env:
  SLING_THREADS: 2
  SLING_RETRIES: 1
defaults:
  object: 'copy_{stream_table_lower}'
  mode: incremental
  primary_key: [shop_id, order_id]
  update_key: updated_at
  tags: [daily]
streams:
  'public.orders_*':
  'public.orders_tmp*':
    disabled: true
  public.orders_eu:
    object: eu_orders
    tags: [europe]
    where: 'paid = true'
```

An explicit stream takes precedence over a wildcard. Disabled patterns exclude matching inputs. Wildcards
expand in declaration order, with sorted matches inside each pattern. Use `--streams 'tag:daily'` to select
a tag or `--streams 'public.*,-public.orders_legacy'` to include and exclude names. Each expanded stream
gets a distinct target. Set `single: true` and a shared `object` to combine inputs in a single publication.
Use a common update sequence for a combined incremental stream. Independent sequences work best with
separate objects.

Templates accept `{stream_name}`, `{stream_schema}`, `{stream_table}`, `{stream_file_name}`,
`{stream_file_folder}`, `{stream_file_ext}`, `{stream_file_path}` and values from `env`. The file name is
the stem with format and gzip extensions removed. Append `_upper` or `_lower` to a stream variable for case
conversion. UTC date tokens include `{YYYY}`, `{MM}`, `{DD}`, `{HH}`, `{mm}` and `{ss}`. Use
`{run_timestamp}` for a UTC value like `2026_12_31_235959`. The job clock is sampled once. Supply
`RunOptions.now` for deterministic snapshot times.

## Choosing a load mode

| Mode              | Result                                                                                                          |
| ----------------- | --------------------------------------------------------------------------------------------------------------- |
| `full-refresh`    | Replace target data. This is the default. SQL targets are recreated.                                            |
| `truncate`        | Replace the rows and keep the existing table definition.                                                        |
| `definition-only` | Create an empty structure or extend an existing schema. Use SQL, Parquet or a lake table for typed definitions. |
| `append`          | Add all incoming rows on each run.                                                                              |
| `snapshot`        | Append all rows with the same UTC `_sling_loaded_at` value for this run.                                        |
| `incremental`     | Read changes above the committed update key, upsert by primary key, or combine both.                            |
| `backfill`        | Load an inclusive interval of the update key with an optional keyed merge.                                      |

With `primary_key` alone, incremental mode reads the full input and upserts each key. With `update_key`
alone, it appends rows strictly above the target maximum. With both, it upserts those newer rows. Within one
input batch the greatest revision wins, with the last input breaking ties. For primary-key-only merges the
last row wins. Choose keys that have a value on every incoming row.

A successful target commit also advances the observed maximum. Choose a monotonically increasing update key
for every newly visible change. Use a keyed backfill to include late corrections and equal timestamps. A
backfill intentionally reapplies rows inside the requested interval, including older revisions for existing
keys. Supply both bounds via `range`, `source_options.range` or `--range`.

```sh
sling run --src-conn SHOP --src-stream public.orders --tgt-conn STAGE \
  --tgt-object orders --mode backfill --primary-key id --update-key updated_at \
  --range '2026-12-01T00:00:00Z,2026-12-31T23:59:59.999999Z'
```

Use `limit` and `offset` in `source_options` for previews. Use ranges to split work with a watermark, so
each committed interval covers every eligible source row.

## Transformations and schema

Selection accepts a list or comma-separated names. Prefix exclusions with `-`. Set `source_options.flatten`
to flatten nested objects with underscores. Arrays remain nested. Use ordered transforms and explicit types
for identifiers, fixed decimals and timestamps.

```yaml
select: [order_id, buyer, amount, updated_at]
transforms:
  '*': [trim_space]
  buyer: [remove_diacritics, upper]
columns:
  order_id: string
  amount: decimal
  updated_at: timestamp
target_options:
  column_casing: snake
  add_new_columns: true
  adjust_column_type: true
```

The transform list applies to text values. Supported names include `trim_space`, `upper`, `lower`,
`remove_diacritics`, `replace_non_printable`, `empty_as_null` and `parse_json`. Casts include `integer`,
`bigint`, `float`, `decimal`, `boolean`, `date`, `timestamp`, `string`, `json` and `binary`. Binary casts
use canonical base64. Timestamps use UTC and preserve up to nine fractional digits. Decimal casts preserve
digits as text. Use strings for exact decimals in JSON. Parsing a CSV column declared as `decimal` or
`string` keeps its original digits. Integer JSON literals beyond the safe number range use bigint. SQL and
Parquet integer columns support signed 64-bit values.

Input columns keep their original names through projection, transformation and casts. Target casing applies
last, including to the configured key names. Set `column_casing` to `source`, `snake`, `lower` or `upper`.
Set `add_new_columns` or `adjust_column_type` to `false` for stricter evolution checks. Use
`SLING_LOADED_AT_COLUMN: true` or `SLING_STREAM_URL_COLUMN: true` in `env` for ingestion metadata.

## Files and pipes

Use `local` for files. Set `format` in source or target options to override the extension. Standard input
and output default to CSV. Gzip follows the `.gz` or `.gzip` suffix. CSV and TSV accept `header` and
`delimiter`. Headerless input fields are named `col_001`, `col_002` and so on. Unquoted empty fields become
null by default. Configure `empty_as_null` and `null_if` to match the producer. Keep a header for file
merges. Use a readable persistent target for watermarks.

```sh
printf '%s\n' '{"id":7,"buyer":"Bo"}' | sling run \
  --src-options 'format: jsonlines' --tgt-object orders.parquet
sling run --src-stream orders.parquet --stdout --tgt-options 'format: json'
```

The CLI sends progress to stderr. With `--json`, the result goes to stdout unless stdout carries rows. In
that case stderr carries the result. A failed transfer returns a nonzero exit code. For machine-readable
stderr on Node.js 22, launch the CLI with `NODE_REDIRECT_WARNINGS=warnings.log` to collect runtime warnings
in a separate file.

## Object storage

Use `s3://`, `gcs://` (also `gs://`) or `azblob://` for a storage connection. Supply the bucket or container
and a shared prefix in the URL. Streams and objects are relative to that prefix. Install
`opendal-typescript` with the SDK for the service you use.

| Service              | SDK                     | Authentication                                                                            |
| -------------------- | ----------------------- | ----------------------------------------------------------------------------------------- |
| S3                   | `@aws-sdk/client-s3`    | AWS credential chain or `access_key_id`, `secret_access_key` and optional `session_token` |
| Azure Blob           | `@azure/storage-blob`   | `account_name` and `account_key`, or an endpoint and `sas_token`                          |
| Google Cloud Storage | `@google-cloud/storage` | Application Default Credentials or `credential_path`                                      |

For example, point a named connection at an S3-compatible service. Pass provider settings under `options`.

```yaml
source: local
target: ARCHIVE
connections:
  ARCHIVE:
    type: s3
    url: s3://sales-archive/warehouse
    options:
      region: us-east-1
      endpoint: ${S3_ENDPOINT}
      access_key_id: ${S3_ACCESS_KEY_ID}
      secret_access_key: ${S3_SECRET_ACCESS_KEY}
defaults:
  mode: incremental
  primary_key: id
  update_key: revision
  object: '{stream_file_name}.parquet'
streams:
  'incoming/*.csv':
```

With a provider's default credentials, a URL can also go directly on the command line.

```sh
sling conns discover s3://sales-archive/warehouse --pattern '**/*.parquet'
sling run --src-conn s3://sales-archive/warehouse --src-stream orders.parquet --tgt-object orders.csv.gz
```

A transfer downloads each source object into private temporary storage. A merge reads the existing target,
builds the new file locally and streams it back with a version or ETag condition when the provider supports
one. Allow temporary disk space for the staged input, merged rows and resulting object.

## SQL

A stream can use a table name, a custom `sql` query, or a `where` expression. The CLI also accepts an inline
SELECT or a local SQL file in `--src-stream` with a SQL connection. In YAML, use `sql: file://./orders.sql`
to read a query from the working directory. Use trusted jobs and SQL hooks. The database handles predicates,
collation and expressions.

```yaml
source: SHOP
target: STAGE
streams:
  paid_orders:
    object: paid_orders
    mode: incremental
    update_key: revision
    primary_key: id
    sql: |
      SELECT id, revision, amount
      FROM public.orders
      WHERE paid AND {incremental_where_cond}
    target_options:
      post_sql: 'CREATE INDEX IF NOT EXISTS paid_revision ON {object}(revision)'
```

`{incremental_where_cond}` expands to a bound greater-than predicate, or a true condition for the first run.
`{incremental_value}` binds the previous maximum, initially SQL NULL. Use this second form with a primary
key for a custom lookback. SQL with either placeholder controls the incremental filter. `{update_key}`
quotes the source column. SQL target hooks accept `{object}` and `{object_name}`. Both hooks and the final
data change share the destination transaction.

## APIs and embedded connectors

A JSON API connection reads one page at a time. Provide a base URL, headers, named endpoint paths and
dot-separated paths to the record array and next link. The next link can be relative or absolute on the same
origin. Prefer authorization headers for credentials. The CLI masks URL credentials and common token
parameters in plans, progress messages, run summaries and generated stream metadata. Pagination stops when
the next link is empty. The default ceiling is 1,000 pages.

```yaml
source:
  type: http
  url: https://api.example.com/
  headers:
    Authorization: Bearer ${API_TOKEN}
  endpoints:
    orders: /orders
  records_path: data.orders
  next_path: links.next
target: local
streams:
  orders:
    object: orders.jsonl.gz
```

For Airbyte, install `airbyte-typescript` alongside this package and use a built-in connector name plus its
native configuration. The source reads full-refresh records. Sling can apply incremental filtering against a
native destination. Airbyte destinations use their own overwrite or append protocol.

```yaml
source:
  type: airbyte
  connector: jsonl-file
  config:
    path: input.jsonl
    stream_name: events
target: sqlite://events.db
streams:
  events:
    object: events
```

Pass a `Connector` in `RunOptions.connectors` to reuse an open operator or a live table handle. The caller
owns handles passed to `opendal` and `fluss`.

```ts
import { runTask, opendal, fluss, type OperatorLike, type FlussTable } from 'sling-typescript';

async function exportOrders(operator: OperatorLike, orders: FlussTable) {
  return runTask(
    { source: 'live', stream: 'orders', target: 'archive', object: 'orders.parquet' },
    { connectors: { live: fluss({ orders }), archive: opendal(operator, 'snapshots') } },
  );
}
```

Use `fluss({ orders }, { view: 'changes', pageSize: 500 })` to capture a bounded log. Save a Fluss cursor
per table for multi-bucket reads. The [Fluss guide](FLUSS.md) shows how to replay an exact range with `from`
and `until` and commit a checkpoint after the target confirms the write.

To store change history from Transferia, pass
`changeLogSink({ id: 'events', target: 'sqlite://history.db', object: 'events' })` in its `sinks` array. The
history keeps before and after images for inserts, updates, deletes and truncations. The combination of
transfer, source, phase, partition, offset and individual change index identifies each row on replay.
