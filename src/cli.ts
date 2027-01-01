#!/usr/bin/env node
import { existsSync } from 'node:fs';
import { readFile } from 'node:fs/promises';
import { createRequire } from 'node:module';
import { homedir } from 'node:os';
import { basename, resolve } from 'node:path';
import { text } from 'node:stream/consumers';
import { fileURLToPath } from 'node:url';
import { parseArgs } from 'node:util';
import { loadConnections, mapping, parseReplication, parseYaml } from './config.js';
import { displayTask, safeLabel } from './diagnostics.js';
import type { Connection, Mode, Replication, Row, RunOptions, StreamConfig } from './types.js';
import { json } from './values.js';

const bin = basename(process.argv[1] ?? 'sling').replace(/^cli\.js$/, 'sling');
const usage = `Usage: ${bin} run [options]
       ${bin} run -r replication.yaml [--streams pattern,tag:name] [--dry-run]
       ${bin} conns list | test NAME | discover NAME [--pattern glob]

Move data between files, SQL databases and lakehouse tables.

  --src-conn NAME|URL    Source connection (default local)
  --src-stream STREAM    File, table, SQL query or wildcard (default stdin)
  --tgt-conn NAME|URL    Target connection (default local)
  --tgt-object OBJECT    File path or table template
  --stdout               Stream data to standard output
  -r, --replication FILE YAML or JSON replication, use - for stdin
  --mode MODE            full-refresh, incremental, backfill, snapshot,
                         truncate, definition-only or append
  --primary-key COLUMNS  Comma-separated merge keys
  --update-key COLUMN    Incremental watermark or backfill column
  --range START,END      Inclusive backfill interval
  --select COLUMNS       Columns to include, prefix exclusions with -
  --where EXPR           SQL filter
  --columns MAP          Explicit column types in JSON or YAML
  --transforms RULES     Transform list or column mapping in JSON or YAML
  --src-options MAP      Source options in JSON or YAML
  --tgt-options MAP      Target options in JSON or YAML
  -l, --limit N          Maximum accepted rows
  -o, --offset N         Skip input rows
  --streams LIST         Match stream globs or tag:name
  --single               Combine wildcard matches into one object
  --threads N            Maximum concurrent streams
  --retries N            Retry failed reads before publication
  --home-dir DIR         Directory containing env.yaml
  --env MAP              Inline environment values
  --dry-run              Print the plan without writing data
  --json                 Emit machine-readable results
                         Set NODE_REDIRECT_WARNINGS=warnings.log to keep
                         Node runtime warnings in a separate file
  -h, --help             Show this help
  -v, --version          Print the installed version

Examples
  ${bin} run --src-stream orders.csv --tgt-object orders.parquet
  ${bin} run --src-conn sqlite://shop.db --src-stream orders --stdout
  ${bin} run -r replication.yaml --streams 'sales.*' --json`;

const str = { type: 'string' } as const,
  bool = { type: 'boolean' } as const;
function readArgs() {
  const args = process.argv.slice(2);
  for (let i = 0; i < args.length - 1; i++) {
    if (['--select', '--streams', '--range'].includes(args[i]!) && /^-[^-]/.test(args[i + 1]!)) {
      args[i] += '=' + args.splice(i + 1, 1)[0];
    }
  }
  try {
    return parseArgs({
      args,
      allowPositionals: true,
      strict: true,
      options: {
        'src-conn': str,
        'tgt-conn': str,
        'src-stream': str,
        'tgt-object': str,
        'primary-key': str,
        'update-key': str,
        'src-options': str,
        'tgt-options': str,
        'home-dir': str,
        'dry-run': bool,
        mode: str,
        range: str,
        select: str,
        where: str,
        columns: str,
        transforms: str,
        streams: str,
        threads: str,
        retries: str,
        env: str,
        stdout: bool,
        json: bool,
        single: bool,
        pattern: { ...str, short: 'p' },
        replication: { ...str, short: 'r' },
        limit: { ...str, short: 'l' },
        offset: { ...str, short: 'o' },
        help: { ...bool, short: 'h' },
        version: { ...bool, short: 'v' },
      },
    });
  } catch (error) {
    report(error, args.includes('--json'));
    process.exit(1);
  }
}
const { values: flags, positionals } = readArgs();

function map(raw: string | undefined, label: string) {
  const values = raw === undefined ? {} : parseYaml(raw);
  mapping(values, label);
  return values;
}

function overrides(): StreamConfig {
  const item: StreamConfig = {};
  if (flags.mode !== undefined) item.mode = flags.mode as Mode;
  if (flags.single) item.single = true;
  if (flags['primary-key'] !== undefined) item.primary_key = flags['primary-key'];
  if (flags['update-key'] !== undefined) item.update_key = flags['update-key'];
  if (flags.range !== undefined) item.range = flags.range;
  if (flags.select !== undefined) item.select = flags.select;
  if (flags.where !== undefined) item.where = flags.where;
  if (flags.columns !== undefined) item.columns = map(flags.columns, 'columns') as Record<string, string>;
  if (flags.transforms !== undefined)
    item.transforms = parseYaml(flags.transforms) as NonNullable<StreamConfig['transforms']>;
  if (flags['src-options'] !== undefined) item.source_options = map(flags['src-options'], 'src-options');
  if (flags['tgt-options'] !== undefined) item.target_options = map(flags['tgt-options'], 'tgt-options');
  if (flags.limit !== undefined) (item.source_options ??= {}).limit = Number(flags.limit);
  if (flags.offset !== undefined) (item.source_options ??= {}).offset = Number(flags.offset);
  return item;
}

async function replication(env: Record<string, string | undefined>): Promise<Replication> {
  const file = flags.replication;
  const overridesForRun = overrides();
  if (file) {
    if (flags['src-stream'] || flags['tgt-object'] || flags.stdout)
      throw new Error('Use --streams with a replication and set object in its YAML');
    const doc = file === '-' ? await text(process.stdin) : await readFile(file, 'utf8');
    const job = parseReplication(doc, env);
    if (file === '-' && Object.hasOwn(job.streams, '-'))
      throw new Error('Use separate inputs for replication YAML and data on stdin');
    if (flags['src-conn']) job.source = flags['src-conn'];
    if (flags['tgt-conn']) job.target = flags['tgt-conn'];
    for (const [name, settings] of Object.entries(job.streams)) {
      job.streams[name] = {
        ...settings,
        ...overridesForRun,
        source_options: { ...settings?.source_options, ...overridesForRun.source_options },
        target_options: { ...settings?.target_options, ...overridesForRun.target_options },
      };
    }
    return job;
  }
  if (flags.stdout && (flags['tgt-object'] || flags['tgt-conn']))
    throw new Error('Choose --stdout or a target');
  const object = flags.stdout ? '-' : flags['tgt-object'];
  if (!object) throw new Error('Specify --tgt-object or --stdout');
  let stream = flags['src-stream'] ?? '-';
  if (flags['src-conn'] && !flags['src-stream']) throw new Error('Specify --src-stream with --src-conn');
  if (flags['src-conn'] && /^\s*(select|with|values)\b/i.test(stream)) {
    overridesForRun.sql = stream;
    stream = 'query';
  } else if (flags['src-conn'] && /\.sql$/i.test(stream)) {
    overridesForRun.sql = await readFile(
      stream.startsWith('file:///') ? fileURLToPath(stream) : stream.replace(/^file:\/\//, ''),
      'utf8',
    );
    stream = 'query';
  }
  return {
    source: flags['src-conn'] ?? 'local',
    target: flags['tgt-conn'] ?? 'local',
    streams: { [stream]: { object, ...overridesForRun } },
  };
}

function environment() {
  const env = { ...process.env };
  for (const [k, v] of Object.entries(map(flags.env, 'env'))) {
    if (!['boolean', 'number', 'string'].includes(typeof v))
      throw new Error('Environment values must be scalars');
    env[k] = String(v);
  }
  return env;
}

async function profiles(env: Record<string, string | undefined>) {
  const dir = flags['home-dir'] ?? env.SLING_HOME_DIR ?? resolve(homedir(), '.sling');
  for (const suffix of ['yaml', 'yml']) {
    const file = resolve(dir, 'env.' + suffix);
    if (existsSync(file)) return loadConnections(file, env);
  }
  return {};
}

async function conns(options: RunOptions, connections: Record<string, Connection>) {
  const [, verb = 'list', name] = positionals;
  if (verb === 'list' && positionals.length <= 2) {
    const names = Object.keys(connections).sort();
    console.log(flags.json ? json(names) : names.join('\n') || 'No saved connections');
    return;
  }
  if (!name || !['discover', 'test'].includes(verb) || positionals.length > 3)
    throw new Error('Use conns list, test NAME or discover NAME');
  const { connect, discover } = await import('./connections.js');
  const adapter = connect(name, options);
  let names: string[] = [];
  if (verb === 'test' && adapter.test) await adapter.test(options.signal!);
  else names = await discover(name, flags.pattern ?? '*', options);
  if (verb === 'test') console.log(flags.json ? '{"ok":true}' : 'Connection ready');
  else console.log(flags.json ? json(names) : names.join('\n'));
}

async function main() {
  if (flags.version) return console.log(createRequire(import.meta.url)('../package.json').version);
  if (flags.help || !process.argv.slice(2).length || positionals[0] === 'help') return console.log(usage);
  const controller = new AbortController();
  const cancel = () => controller.abort(new Error('Transfer interrupted'));
  process.once('SIGINT', cancel);
  process.once('SIGTERM', cancel);
  const env = environment();
  const connections = await profiles(env);
  const options: RunOptions = { connections, env, signal: controller.signal };
  if (positionals[0] === 'conns') return conns(options, connections);
  if (positionals[0] !== 'run' || positionals.length !== 1)
    throw new Error(`Expected "${bin} run" or "${bin} conns". See --help`);
  if (flags.streams !== undefined) options.streams = flags.streams;
  if (flags.threads !== undefined) options.threads = Number(flags.threads);
  if (flags.retries !== undefined) options.retries = Number(flags.retries);
  const job = await replication(env);
  options.connections = { ...connections, ...job.connections };
  if (flags['dry-run']) {
    const { planReplication } = await import('./plan.js');
    const plan = (await planReplication(job, options)).map(displayTask);
    return console.log(
      flags.json
        ? json(plan)
        : plan.map((t) => `${t.inputs.join(', ')} -> ${t.object} (${t.mode})`).join('\n'),
    );
  }
  if (!flags.json)
    options.onEvent = (event) => {
      if (event.type === 'retry')
        console.error(`Retrying ${safeLabel(event.task.stream)} after attempt ${event.attempt}`);
      if (event.type === 'finish')
        console.error(
          `${safeLabel(event.result.stream)} -> ${safeLabel(event.result.object)}  ${event.result.rowsWritten} rows  ${event.result.durationMs} ms`,
        );
    };
  const { runReplication } = await import('./engine.js');
  const result = await runReplication(job, options);
  if (flags.json) {
    const out = result.streams.some((r) => r.object === '-') ? process.stderr : process.stdout;
    out.write(json({ ...result, streams: result.streams.map(displayTask) }) + '\n');
  }
}

function report(error: unknown, asJson = false) {
  const message = safeLabel(error instanceof Error ? error.message : String(error));
  console.error(asJson ? json({ error: message } satisfies Row) : `${bin}: ${message}`);
  process.exitCode = 1;
}
main().catch((error) => report(error, flags.json));
