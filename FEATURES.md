# Connectors and recovery

[Project overview](README.md) · [Quick start](README.md#try-it-locally) · [CLI](README.md#run-the-local-cli) · [Guide](GUIDE.md)

[Transfer matrix](#transfer-matrix) · [Recovery](#recovery) · [Reference comparison](#reference-comparison) · [Extended checks](#extended-checks)

[Fluss snapshots and logs](FLUSS.md)

## Transfer matrix

| Connection    | Read                                                                    | Write                                             | Commit boundary                                                                                          |
| ------------- | ----------------------------------------------------------------------- | ------------------------------------------------- | -------------------------------------------------------------------------------------------------------- |
| Local files   | CSV, TSV, JSON arrays or single objects, JSON Lines, Parquet, gzip      | All seven load modes                              | A flushed temporary file and a rename in the same directory                                              |
| Standard I/O  | Text formats, Parquet                                                   | Stream output, CSV by default                     | Each chunk reaches the pipe immediately during publication                                               |
| SQLite        | Tables, views, SELECT, filters                                          | All seven modes with schema evolution             | One transaction for hooks, schema and rows                                                               |
| PostgreSQL    | Tables, views, cursor queries, filters                                  | All seven modes with batched inserts              | One transaction for hooks, schema and rows                                                               |
| Local Iceberg | Table scans, namespace discovery                                        | All seven modes, v3 tables, keyed merges          | A table transaction publishes data and schema together. Initial creation publishes the empty table first |
| DuckLake      | Pinned scans, discovery                                                 | All seven modes with keyed replacement            | One catalog transaction                                                                                  |
| OpenDAL       | S3, Azure Blob, Google Cloud Storage and application-provided operators | File modes using the operator's streaming upload  | Version or ETag conditions where available, a final change check on other stores                         |
| JSON APIs     | HTTP GET, endpoints, field paths and linked pages                       | Use a separate destination                        | Each page is held in memory while its rows are read                                                      |
| Airbyte       | Built-in source discovery and full reads                                | Full refresh, append and snapshot                 | The selected connector's protocol and destination semantics                                              |
| Fluss         | Embedded or HTTP tables, keyed snapshots and bounded logs               | Use a separate destination                        | The caller can commit the captured end cursor after publication                                          |
| Transferia    | The caller supplies complete deliveries                                 | Keyed change history with before and after images | The selected Sling destination, followed by a delivery receipt                                           |

The core package includes SQLite, PostgreSQL, Parquet and Iceberg. DuckLake, Airbyte and storage URLs load
their optional peers on demand. Applications can also pass OpenDAL and Fluss handles directly. Airbyte
access depends on the connector and its drivers. The local integration suite covers Airbyte JSON Lines,
OpenDAL memory and filesystem storage, a local S3 server with versioning, Azure Blob and Google Cloud
Storage emulators, and embedded and HTTP Fluss. The storage tests use real SDKs and local endpoints.

## Recovery

- **Staging.** An unnamed SQLite database holds the projected rows and a keyed index when merging. Inputs
  stream into it before publication. Plan temporary storage for the input, the output and any existing rows
  needed for a file merge. A forced exit can leave a hidden staging file in the output directory. Published
  files keep their last complete generation.
- **Concurrency.** The planner checks destination identities before scheduling work. Cooperating local
  processes use an OS-backed SQLite lock for the same target from watermark lookup through publication. Each
  stream commits independently. A failed stream stops new work from starting, and active streams finish
  their own commits. Coordinate writers across hosts through the destination or scheduler.
- **Retries.** Read and staging failures can retry with exponential delay. An interrupted publication
  returns an error so the caller can reconcile the destination. Keyed incremental writes converge on replay.
  Append and snapshot modes intentionally add a fresh copy each time.
- **Watermarks.** The committed maximum is the checkpoint. Numeric keys use numeric ordering. Decimal text
  comparisons preserve significant digits. ISO timestamps with explicit zones compare by instant. Text
  watermarks can require a scan of the target column. A source SQL predicate can reduce the rows
  transferred. Use the same units and representation on both sides.
- **Schema changes.** SQL targets add columns and support type widening. SQLite rebuilds managed
  declarations it can reproduce and protects referenced tables. Lake tables support added fields,
  null-to-typed promotion and integer widening. Choose explicit casts for cross-type conversions.
- **Change streams.** The batch CLI runs once. For ongoing capture, connect a Transferia source to
  `changeLogSink` or read successive Fluss ranges. The Transferia integration exercises a restart after a
  lost reply inside a single source offset. The upstream hosted service and its proprietary transaction-log
  capture are separate products.

## Reference comparison

The local comparison runs matching jobs against both CLIs using fresh fixtures. With
[Sling 1.6.10](https://github.com/slingdata-io/sling-cli/releases/tag/v1.6.10), 21 of 23 results matched,
including every SQLite case. Two file selections intentionally differ. For a four-row CSV with revisions 10,
20, 30 and 40, TypeScript returns IDs 2 and 3 for both `--offset 1 --limit 2` and an inclusive backfill of
revisions 20 through 30. The reference returned IDs 1 and 2 for the offset and all four IDs for the
backfill. These comparisons cover the fixtures in the test, with separate integration checks for other
connectors.

To repeat the comparison, set `SLING_REFERENCE` to an absolute path to the Go executable and run
`npm run test:reference`.

## Extended checks

These commands run locally. The standard build and consumer test use dependencies from npm. For sibling
integrations, build the participating packages in the same parent directory, including `s3-platform` for the
local S3 server. The storage tests use the SDK dependencies from the OpenDAL checkout. Link the optional
DuckLake, OpenDAL and Airbyte peers after `npm ci` with
`npm install --no-save --package-lock=false ../ducklake-typescript ../airbyte-typescript ../opendal-typescript`.

| Command                  | What it exercises                                                                                                    |
| ------------------------ | -------------------------------------------------------------------------------------------------------------------- |
| `npm run check`          | Formatting, lint, compilation, local tests and a packed consumer install                                             |
| `npm run test:postgres`  | Temporary PostgreSQL cluster on a private Unix socket, with binaries selected by `pg_config` or `PG_BINDIR`          |
| `npm run test:ecosystem` | DuckLake, Iceberg, Parquet, OpenDAL, local S3, Fluss, Airbyte, SeaTunnel, Transferia and Lakecheckpoints             |
| `npm run test:cloud`     | Azure Blob and Google Cloud Storage with `azurite-blob` and `fake-gcs-server` on PATH                                |
| `npm run test:fluss`     | Compile-time handle compatibility plus real embedded and HTTP reads                                                  |
| `npm run test:recovery`  | Process termination during and after publication, writer exclusion and seeded Lakereplay workloads                   |
| `npm run test:stress`    | 200,000 keyed rows through gzip CSV, SQLite, incremental replay and gzip JSON Lines with a 48 MiB V8 old-space limit |

The stress count is configurable through `SLING_STRESS_ROWS`. V8 old space covers part of total process
memory. The runtime, SQLite, compression and I/O buffers also use memory.
