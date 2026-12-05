// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Storage-destination concurrency sweep: how many dashboard reads a second
// Publisher answers from ONE DuckLake storage destination, as client
// concurrency grows, with `PUBLISHER_DUCKDB_SESSIONS_PER_DESTINATION` at 1
// (one session per destination, the behaviour before the session pool) and
// at its default, and with `UV_THREADPOOL_SIZE` unset and at 16.
//
//   bun perf/destination_sweep.ts [options]      (bun run perf:destination)
//
// It builds nothing: run `bun run build` at the repo root first. It needs
// Docker for the throwaway Postgres (unless --pg-url) and for --cpus. See
// docs/performance.md, "Storage destinations: concurrency".
//
// What it does, once:
// - starts a throwaway postgres:16-alpine (or uses --pg-url), and in it a
//   warehouse database with a fact table of --rows rows and an empty catalog
//   database for the destination;
// - starts a delay proxy in front of the catalog (--catalog-latency-ms each
//   way), so each of a statement's ~25 catalog round trips pays a hosted RTT;
// - writes a package whose fact source is `#(materialize) storage="lake"`,
//   and a config whose one storage destination `lake` is a DuckLake with
//   that catalog and a local data path.
// Then, per configuration (sessions × UV_THREADPOOL_SIZE), it boots a server
// (in Docker with --cpus, under taskset with --taskset, else unconstrained),
// builds the table once (the materialize API) if it is not already served,
// and for each client concurrency runs a closed loop of dashboard aggregates
// for --duration seconds. Every answer must say `servedFrom: storage`: a live
// answer fails the run.
//
// Output: results/destination-<ts>/{runs.csv,report.md,server-*.log}.

import { spawn, spawnSync, type Subprocess } from "bun";
import {
   chmodSync,
   existsSync,
   readdirSync,
   mkdirSync,
   mkdtempSync,
   readFileSync,
   realpathSync,
   rmSync,
   writeFileSync,
} from "fs";
import os from "os";
import path from "path";
import { Client } from "pg";

const K6_DIR = path.resolve(import.meta.dir, "..");
const SERVER_DIR = path.resolve(K6_DIR, "..");
const DIST = path.join(SERVER_DIR, "dist");
const SERVER_ENTRY = path.join(DIST, "server.mjs");
const PROXY = path.join(import.meta.dir, "lib", "delay_proxy.ts");
const ENV_NAME = "perf";
const PACKAGE = "dest";
const DESTINATION = "lake";
const RESERVED_PORTS = new Set([4000, 4040, 4100, 4140]);

// ── CLI ───────────────────────────────────────────────────────────────────

type Sessions = "1" | "default" | `${number}`;
type Uv = "unset" | `${number}`;

interface Options {
   cpus?: number;
   taskset?: string;
   catalogLatencyMs: number;
   concurrency: number[];
   durationS: number;
   warmupRounds: number;
   rows: number;
   sessions: Sessions[];
   uv: Uv[];
   pgUrl?: string;
   image: string;
   port: number;
   out: string;
   serverEnv: Record<string, string>;
   keepTemp: boolean;
}

const USAGE = `usage: bun perf/destination_sweep.ts [options]

  --cpus N                  run the server in Docker with --cpus=N, so Bun sizes
                            its native pool from the cgroup, as on a pod
  --taskset CPUS            (Linux, no Docker) run the server under taskset -c CPUS
  --image IMG               image for --cpus (default ms2data/malloy-publisher:<server version>);
                            this checkout's dist/ is mounted over the image's, so the image must
                            come from the same externals.ts: only those packages are in its node_modules
  --catalog-latency-ms D    delay each way between the server and the catalog (default 0)
  --query-concurrency LIST  client concurrency (default 1,2,4,8,16,32)
  --duration S              seconds per measured cell (default 20)
  --warmup-rounds N         dashboard rounds per client before each cell (default 2)
  --rows N                  fact rows (default 1000000)
  --sessions LIST           sessions per destination: 1, default, or a number (default 1,default)
  --uv LIST                 UV_THREADPOOL_SIZE: unset or a number (default unset,16)
  --pg-url URL              use this Postgres (it creates and drops two databases)
                            instead of a throwaway container
  --port P                  server REST port (default 4300)
  --server-env KEY=VALUE    extra server env, repeatable
  --out DIR                 results directory (default results/destination-<timestamp>)
  --keep-temp               keep the temp directory
`;

function parseArgs(argv: string[]): Options {
   const flags = new Map<string, string[]>();
   for (let i = 0; i < argv.length; i++) {
      const a = argv[i]!;
      if (a === "--help" || a === "-h") {
         console.log(USAGE);
         process.exit(0);
      }
      if (a === "--keep-temp") {
         flags.set("keep-temp", ["true"]);
         continue;
      }
      if (!a.startsWith("--")) throw new Error(`unexpected "${a}"\n\n${USAGE}`);
      const value = argv[++i];
      if (value === undefined) throw new Error(`${a} needs a value`);
      flags.set(a.slice(2), [...(flags.get(a.slice(2)) ?? []), value]);
   }
   const known = new Set([
      "cpus",
      "taskset",
      "image",
      "catalog-latency-ms",
      "query-concurrency",
      "duration",
      "warmup-rounds",
      "rows",
      "sessions",
      "uv",
      "pg-url",
      "port",
      "server-env",
      "out",
      "keep-temp",
   ]);
   for (const k of flags.keys()) {
      if (!known.has(k)) throw new Error(`unknown option --${k}\n\n${USAGE}`);
   }
   const one = (k: string) => flags.get(k)?.at(-1);
   const num = (k: string, fallback: number, min: number): number => {
      const raw = one(k);
      const n = raw === undefined ? fallback : Number(raw);
      if (!Number.isFinite(n) || n < min) {
         throw new Error(`--${k} must be a number >= ${min}, got ${raw}`);
      }
      return n;
   };
   const list = (k: string, d: string) =>
      (one(k) ?? d)
         .split(",")
         .map((s) => s.trim())
         .filter(Boolean);
   const concurrency = list("query-concurrency", "1,2,4,8,16,32").map(Number);
   if (concurrency.some((n) => !Number.isInteger(n) || n < 1)) {
      throw new Error("--query-concurrency takes positive integers");
   }
   const sessions = list("sessions", "1,default").map((s) => {
      if (s !== "default" && !(Number.isInteger(Number(s)) && Number(s) >= 1)) {
         throw new Error(`--sessions: "${s}" is not 1, default or a count`);
      }
      return s as Sessions;
   });
   const uv = list("uv", "unset,16").map((s) => {
      if (s !== "unset" && !(Number.isInteger(Number(s)) && Number(s) >= 1)) {
         throw new Error(`--uv: "${s}" is not unset or a size`);
      }
      return s as Uv;
   });
   const serverEnv: Record<string, string> = {};
   for (const kv of flags.get("server-env") ?? []) {
      const eq = kv.indexOf("=");
      if (eq < 1) throw new Error(`--server-env expects KEY=VALUE, got ${kv}`);
      serverEnv[kv.slice(0, eq)] = kv.slice(eq + 1);
   }
   const port = num("port", 4300, 1);
   if (RESERVED_PORTS.has(port) || RESERVED_PORTS.has(port + 40)) {
      throw new Error(`port ${port} is reserved on this machine; pick another`);
   }
   const cpus = one("cpus") === undefined ? undefined : num("cpus", 4, 1);
   const taskset = one("taskset");
   if (cpus !== undefined && taskset !== undefined) {
      throw new Error("--cpus and --taskset are alternatives; pass one");
   }
   if (taskset !== undefined && process.platform !== "linux") {
      throw new Error("--taskset is Linux only; use --cpus (Docker) here");
   }
   const version = (
      JSON.parse(
         readFileSync(path.join(SERVER_DIR, "package.json"), "utf8"),
      ) as { version: string }
   ).version;
   const stamp = new Date().toISOString().replace(/[:.]/g, "-").slice(0, 19);
   return {
      cpus,
      taskset,
      catalogLatencyMs: num("catalog-latency-ms", 0, 0),
      concurrency,
      durationS: num("duration", 20, 1),
      warmupRounds: num("warmup-rounds", 2, 0),
      rows: num("rows", 1_000_000, 1),
      sessions,
      uv,
      pgUrl: one("pg-url"),
      image: one("image") ?? `ms2data/malloy-publisher:${version}`,
      port,
      out: path.resolve(
         one("out") ?? path.join(K6_DIR, "results", `destination-${stamp}`),
      ),
      serverEnv,
      keepTemp: flags.has("keep-temp"),
   };
}

// ── Helpers ───────────────────────────────────────────────────────────────

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
const token = Math.random().toString(36).slice(2, 8);

function run(cmd: string[], what: string): string {
   const r = spawnSync(cmd, { stdout: "pipe", stderr: "pipe" });
   if (r.exitCode !== 0) {
      throw new Error(`${what} failed: ${r.stderr.toString().trim()}`);
   }
   return r.stdout.toString().trim();
}

/** The value at fraction `q` of sorted `xs`. */
function quantile(xs: number[], q: number): number | undefined {
   if (xs.length === 0) return undefined;
   const sorted = [...xs].sort((a, b) => a - b);
   return sorted[Math.min(sorted.length - 1, Math.floor(q * sorted.length))];
}

const fmt = (n: number | undefined, digits = 0): string =>
   n === undefined ? "" : n.toFixed(digits);

// ── Postgres ──────────────────────────────────────────────────────────────

interface Postgres {
   /** As this process reaches it. */
   host: string;
   port: number;
   user: string;
   password: string;
   adminDb: string;
   /** As the server reaches it directly (the warehouse). */
   serverHost: string;
   serverPort: number;
   stop(): Promise<void>;
}

async function startPostgres(
   opts: Options,
   inDocker: boolean,
): Promise<Postgres> {
   if (opts.pgUrl) {
      const u = new URL(opts.pgUrl);
      const host = u.hostname;
      const port = Number(u.port || 5432);
      const local = host === "127.0.0.1" || host === "localhost";
      return {
         host,
         port,
         user: decodeURIComponent(u.username),
         password: decodeURIComponent(u.password),
         adminDb: u.pathname.slice(1) || "postgres",
         serverHost: inDocker && local ? "host.docker.internal" : host,
         serverPort: port,
         stop: async () => {},
      };
   }
   const name = `publisher-perf-pg-${token}`;
   const password = `pw${token}`;
   // Published on every interface only when a container must reach it
   // through the host; a throwaway database with a random password.
   const bind = inDocker ? "0.0.0.0" : "127.0.0.1";
   run(
      [
         "docker",
         "run",
         "-d",
         "--rm",
         "--name",
         name,
         "-e",
         `POSTGRES_PASSWORD=${password}`,
         "-p",
         `${bind}::5432`,
         "postgres:16-alpine",
         "-c",
         "max_connections=500",
      ],
      "starting Postgres",
   );
   const stop = async () => {
      spawnSync(["docker", "rm", "-f", name], {
         stdout: "pipe",
         stderr: "pipe",
      });
   };
   try {
      const mapping = run(["docker", "port", name, "5432/tcp"], "docker port");
      const port = Number(mapping.split("\n")[0]!.split(":").at(-1));
      const deadline = Date.now() + 60_000;
      for (;;) {
         const ready = spawnSync(
            ["docker", "exec", name, "pg_isready", "-U", "postgres"],
            { stdout: "pipe", stderr: "pipe" },
         );
         if (ready.exitCode === 0) break;
         if (Date.now() > deadline) throw new Error("Postgres did not start");
         await sleep(500);
      }
      // pg_isready answers during the image's init restart; a query does not.
      await sleep(1500);
      return {
         host: "127.0.0.1",
         port,
         user: "postgres",
         password,
         adminDb: "postgres",
         serverHost: inDocker ? "host.docker.internal" : "127.0.0.1",
         serverPort: port,
         stop,
      };
   } catch (error) {
      await stop();
      throw error;
   }
}

async function pgClient(pg: Postgres, database: string): Promise<Client> {
   for (let attempt = 0; ; attempt++) {
      const client = new Client({
         host: pg.host,
         port: pg.port,
         user: pg.user,
         password: pg.password,
         database,
      });
      try {
         await client.connect();
         return client;
      } catch (error) {
         if (attempt >= 20) throw error;
         await sleep(500);
      }
   }
}

/** The warehouse (a fact table) and the empty catalog database. */
async function prepareDatabases(
   pg: Postgres,
   rows: number,
): Promise<{ warehouse: string; catalog: string; drop(): Promise<void> }> {
   const warehouse = `perf_wh_${token}`;
   const catalog = `perf_cat_${token}`;
   const admin = await pgClient(pg, pg.adminDb);
   // A binary collation, so stored string comparisons serve from the table.
   await admin.query(
      `CREATE DATABASE ${warehouse} LOCALE 'C' ENCODING 'UTF8' TEMPLATE template0`,
   );
   await admin.query(`CREATE DATABASE ${catalog}`);
   const wh = await pgClient(pg, warehouse);
   await wh.query(`
      CREATE TABLE facts AS
      SELECT i AS id,
             DATE '2024-01-01' + (i % 730) AS order_date,
             'r' || (i % 10) AS region,
             'c' || lpad((i % 20)::text, 2, '0') AS category,
             (ARRAY['new','paid','shipped','returned','cancelled'])[1 + i % 5] AS status,
             ((i::bigint * 7919) % 100000) / 100.0 AS amount,
             1 + i % 9 AS qty
      FROM generate_series(1, ${Math.floor(rows)}) AS i`);
   await wh.end();
   await admin.end();
   return {
      warehouse,
      catalog,
      drop: async () => {
         const c = await pgClient(pg, pg.adminDb);
         for (const db of [warehouse, catalog]) {
            await c
               .query(`DROP DATABASE IF EXISTS ${db} WITH (FORCE)`)
               .catch(() => undefined);
         }
         await c.end();
      },
   };
}

// ── The delay proxy ───────────────────────────────────────────────────────

async function startProxy(
   pg: Postgres,
   delayMs: number,
   inDocker: boolean,
): Promise<{ port: number; proc: Subprocess }> {
   const proc = spawn(
      [
         "bun",
         PROXY,
         inDocker ? "0.0.0.0" : "127.0.0.1",
         "0",
         pg.host,
         String(pg.port),
         String(delayMs),
      ],
      { stdout: "pipe", stderr: "inherit" },
   );
   const reader = proc.stdout.getReader();
   let text = "";
   const deadline = Date.now() + 10_000;
   while (!/DELAY_PROXY_READY (\d+)/.test(text)) {
      if (Date.now() > deadline)
         throw new Error("the delay proxy did not start");
      const { value, done } = await reader.read();
      if (done) throw new Error("the delay proxy exited");
      text += new TextDecoder().decode(value);
   }
   reader.releaseLock();
   return { port: Number(/DELAY_PROXY_READY (\d+)/.exec(text)![1]), proc };
}

// ── The package and config ────────────────────────────────────────────────

const MODEL = `source: facts_live is pg.table('public.facts') extend {
  measure:
    row_count is count()
    revenue is amount.sum()
    avg_amount is amount.avg()
    units is qty.sum()
}

#(materialize) storage="${DESTINATION}"
source: facts is facts_live extend {}
`;

/** A dashboard's tiles: GROUP BY aggregates over the stored table, ~10 rows each. */
const DASHBOARD = [
   "run: facts -> { group_by: region; aggregate: row_count, revenue; order_by: region }",
   "run: facts -> { group_by: status; aggregate: row_count, avg_amount; order_by: status }",
   "run: facts -> { group_by: category; aggregate: revenue; order_by: revenue desc; limit: 10 }",
   "run: facts -> { group_by: m is order_date.month; aggregate: revenue, units; order_by: m desc; limit: 12 }",
   "run: facts -> { where: region = 'r3'; group_by: category; aggregate: row_count; order_by: category; limit: 10 }",
   "run: facts -> { aggregate: row_count, revenue, avg_amount, units }",
];

function writePackageAndConfig(
   tmp: string,
   pg: Postgres,
   dbs: { warehouse: string; catalog: string },
   proxyHost: string,
   proxyPort: number,
): { configPath: string; lakeDir: string } {
   const pkg = path.join(tmp, "packages", PACKAGE);
   mkdirSync(pkg, { recursive: true });
   writeFileSync(
      path.join(pkg, "publisher.json"),
      JSON.stringify({ name: PACKAGE, version: "1.0.0" }),
   );
   writeFileSync(path.join(pkg, "model.malloy"), MODEL);
   const lakeDir = path.join(tmp, "lake");
   mkdirSync(lakeDir, { recursive: true });
   const credentials = { userName: pg.user, password: pg.password };
   const configPath = path.join(tmp, "publisher.config.json");
   writeFileSync(
      configPath,
      JSON.stringify(
         {
            frozenConfig: false,
            environments: [
               {
                  name: ENV_NAME,
                  packages: [{ name: PACKAGE, location: pkg }],
                  connections: [
                     {
                        name: "pg",
                        type: "postgres",
                        postgresConnection: {
                           host: pg.serverHost,
                           port: pg.serverPort,
                           databaseName: dbs.warehouse,
                           ...credentials,
                        },
                     },
                  ],
                  storageDestinations: [
                     {
                        name: DESTINATION,
                        type: "ducklake",
                        ducklakeConnection: {
                           catalog: {
                              postgresConnection: {
                                 host: proxyHost,
                                 port: proxyPort,
                                 databaseName: dbs.catalog,
                                 ...credentials,
                              },
                              metadataSchema: "perf_lake",
                           },
                           storage: { bucketUrl: lakeDir },
                           readOnly: false,
                        },
                     },
                  ],
               },
            ],
         },
         null,
         2,
      ),
   );
   return { configPath, lakeDir };
}

// ── The server ────────────────────────────────────────────────────────────

/**
 * Let the container's user (the image's uid 1000) read and write the temp
 * tree it mounts: on Linux a bind mount keeps host ownership. Throwaway data.
 * What the container wrote is its own, so this process may not chmod it (on
 * Linux); the container writes it world-writable (`umask 0000`) instead, and
 * an entry this cannot change is passed over.
 */
function openToContainer(dir: string): void {
   try {
      chmodSync(dir, 0o777);
   } catch {
      // Not ours: the container made it, open already.
   }
   for (const entry of readdirSync(dir, { withFileTypes: true })) {
      const full = path.join(dir, entry.name);
      if (entry.isDirectory()) openToContainer(full);
      else {
         try {
            chmodSync(full, 0o666);
         } catch {
            // As above.
         }
      }
   }
}

/**
 * Remove the temp tree. Files a container wrote as another user can refuse a
 * plain remove on Linux, so on failure a throwaway container of the same
 * image removes the tree's contents as root, and this tries once more. Never
 * throws: a cleanup failure is reported, and never fails or hides a run.
 */
function removeTempTree(tmp: string, image: string | undefined): void {
   try {
      rmSync(tmp, { recursive: true, force: true });
      return;
   } catch (error) {
      if (!image) {
         console.error(`[destination] could not remove ${tmp}: ${error}`);
         return;
      }
   }
   spawnSync(
      [
         "docker",
         "run",
         "--rm",
         "--user",
         "0",
         "-v",
         `${tmp}:${tmp}`,
         "--entrypoint",
         "sh",
         image,
         "-c",
         `rm -rf '${tmp.replace(/'/g, "'\\''")}'/* '${tmp.replace(/'/g, "'\\''")}'/.[!.]*`,
      ],
      { stdout: "pipe", stderr: "pipe" },
   );
   try {
      rmSync(tmp, { recursive: true, force: true });
   } catch (error) {
      console.error(`[destination] could not remove ${tmp}: ${error}`);
   }
}

interface Server {
   baseUrl: string;
   /** Every line it has printed so far. */
   lines: string[];
   nativePool?: number;
   stop(): Promise<void>;
}

async function startServer(
   opts: Options,
   tmp: string,
   configPath: string,
   serverRoot: string,
   env: Record<string, string>,
   unsetUv: boolean,
   init: boolean,
   logFile: string,
): Promise<Server> {
   const inDocker = opts.cpus !== undefined;
   const serverArgs = [
      "--server_root",
      serverRoot,
      "--config",
      configPath,
      "--port",
      String(opts.port),
      "--mcp_port",
      String(opts.port + 40),
      "--host",
      inDocker ? "0.0.0.0" : "127.0.0.1",
      "--no-mcp-config",
      ...(init ? ["--init"] : []),
   ];
   const containerName = `publisher-perf-srv-${token}`;
   let cmd: string[];
   let procEnv: Record<string, string | undefined> = { ...process.env, ...env };
   if (inDocker) {
      const envArgs = Object.entries(env).flatMap(([k, v]) => [
         "-e",
         `${k}=${v}`,
      ]);
      // The image's own user (uid 1000), whose home holds the baked DuckDB
      // extensions; the temp tree is opened to it (openToContainer).
      openToContainer(tmp);
      const inner = [
         "bun",
         "run",
         "./packages/server/dist/server.mjs",
         ...serverArgs,
      ]
         .map((a) => `'${a.replace(/'/g, "'\\''")}'`)
         .join(" ");
      cmd = [
         "docker",
         "run",
         "--rm",
         "--name",
         containerName,
         `--cpus=${opts.cpus}`,
         "--add-host",
         "host.docker.internal:host-gateway",
         "-p",
         `127.0.0.1:${opts.port}:${opts.port}`,
         "-v",
         `${DIST}:/publisher/packages/server/dist:ro`,
         "-v",
         `${tmp}:${tmp}`,
         "-e",
         "HOME=/home/bun",
         ...envArgs,
         opts.image,
         "sh",
         "-c",
         // umask 0000: what the server writes into the bind-mounted temp tree
         // stays writable by the host user, who runs the next configuration
         // and removes the tree (on Linux a bind mount keeps ownership).
         `umask 0000; ${unsetUv ? "unset UV_THREADPOOL_SIZE; " : ""}exec ${inner}`,
      ];
   } else {
      cmd = [
         ...(opts.taskset ? ["taskset", "-c", opts.taskset] : []),
         "bun",
         "run",
         SERVER_ENTRY,
         ...serverArgs,
      ];
      if (unsetUv) {
         procEnv = { ...procEnv };
         delete procEnv.UV_THREADPOOL_SIZE;
      }
   }
   const log = Bun.file(logFile).writer();
   const proc = spawn(cmd, {
      cwd: serverRoot,
      env: procEnv,
      stdout: "pipe",
      stderr: "pipe",
   });
   const lines: string[] = [];
   let ready: "ready" | "failed" | undefined;
   let exited = false;
   void proc.exited.then(() => {
      exited = true;
   });
   const pump = async (stream: ReadableStream<Uint8Array>) => {
      let partial = "";
      for await (const chunk of stream) {
         log.write(chunk);
         partial += new TextDecoder().decode(chunk);
         const parts = partial.split("\n");
         partial = parts.pop()!;
         for (const raw of parts) {
            // eslint-disable-next-line no-control-regex
            const line = raw.replace(/\x1b\[[0-9;]*m/g, "");
            lines.push(line);
            if (line.includes("PUBLISHER_READY")) ready ??= "ready";
            if (line.includes("PUBLISHER_INIT_FAILED")) ready ??= "failed";
         }
      }
   };
   const pumps = Promise.all([pump(proc.stdout), pump(proc.stderr)]);
   const stop = async () => {
      if (!exited) {
         if (inDocker) {
            spawnSync(["docker", "stop", "-t", "15", containerName], {
               stdout: "pipe",
               stderr: "pipe",
            });
         } else {
            proc.kill("SIGTERM");
         }
         const done = await Promise.race([
            proc.exited.then(() => true),
            sleep(20_000).then(() => false),
         ]);
         if (!done) {
            if (inDocker) {
               spawnSync(["docker", "rm", "-f", containerName], {
                  stdout: "pipe",
                  stderr: "pipe",
               });
            }
            proc.kill("SIGKILL");
         }
         await proc.exited;
      }
      await pumps;
      await log.flush();
      await log.end();
   };
   const deadline = Date.now() + 300_000;
   while (ready === undefined) {
      if (exited || Date.now() > deadline) {
         await stop();
         throw new Error(`server did not start; see ${logFile}`);
      }
      await sleep(200);
   }
   if (ready === "failed") {
      await stop();
      throw new Error(`server printed PUBLISHER_INIT_FAILED; see ${logFile}`);
   }
   const poolLine = lines.find((l) => l.includes("Native worker pool:"));
   const nativePool = poolLine
      ? Number(/Native worker pool: (\d+)/.exec(poolLine)?.[1])
      : undefined;
   return {
      baseUrl: `http://127.0.0.1:${opts.port}`,
      lines,
      nativePool,
      stop,
   };
}

const api = (server: Server) =>
   `${server.baseUrl}/api/v0/environments/${ENV_NAME}/packages/${PACKAGE}`;

interface Answer {
   ok: boolean;
   status: number;
   servedFrom?: string | null;
   message?: string;
}

async function query(server: Server, malloy: string): Promise<Answer> {
   try {
      const res = await fetch(`${api(server)}/models/model.malloy/query`, {
         method: "POST",
         headers: { "content-type": "application/json" },
         body: JSON.stringify({ query: malloy, compactJson: true }),
      });
      const body = (await res.json()) as {
         result?: string;
         servedFrom?: string | null;
         message?: string;
      };
      return {
         ok: res.ok && body.result !== undefined,
         status: res.status,
         servedFrom: body.servedFrom,
         message: body.message,
      };
   } catch (error) {
      return { ok: false, status: 0, message: String(error) };
   }
}

/** Build the stored table unless every tile already answers from it. */
async function ensureStored(server: Server): Promise<void> {
   const stored = async () =>
      (await Promise.all(DASHBOARD.map((q) => query(server, q)))).every(
         (a) => a.ok && a.servedFrom === "storage",
      );
   if (await stored()) return;
   console.log("[destination] building the stored table");
   const started = Date.now();
   const created = (await (
      await fetch(`${api(server)}/materializations`, {
         method: "POST",
         headers: { "content-type": "application/json" },
         body: "{}",
      })
   ).json()) as { id?: string; message?: string };
   if (!created.id) throw new Error(`materialize: ${created.message}`);
   const deadline = Date.now() + 900_000;
   for (;;) {
      const run = (await (
         await fetch(`${api(server)}/materializations/${created.id}`)
      ).json()) as { status: string; error?: string };
      if (["MANIFEST_FILE_READY", "FAILED", "CANCELLED"].includes(run.status)) {
         if (run.status !== "MANIFEST_FILE_READY") {
            throw new Error(`build ${run.status}: ${run.error}`);
         }
         break;
      }
      if (Date.now() > deadline) throw new Error("the build did not settle");
      await sleep(1000);
   }
   console.log(`[destination] built in ${Date.now() - started}ms`);
   const until = Date.now() + 60_000;
   while (!(await stored())) {
      if (Date.now() > until) {
         const answers = await Promise.all(
            DASHBOARD.map((q) => query(server, q)),
         );
         throw new Error(
            `built, but not every tile answers from storage: ${JSON.stringify(answers)}`,
         );
      }
      await sleep(1000);
   }
}

// ── A cell ────────────────────────────────────────────────────────────────

interface Cell {
   mode: string;
   uv: Uv;
   sessions: string;
   nativePool?: number;
   concurrency: number;
   requests: number;
   errors: number;
   live: number;
   throughput: number;
   p50?: number;
   p95?: number;
   p99?: number;
   gateWaitP50?: number;
   gateWaitP95?: number;
   execP50?: number;
   execP95?: number;
   maxNativeInFlight?: number;
   peakCatalogBackends?: number;
   firstError?: string;
}

type Usage = Record<string, unknown>;

function usageRecords(lines: string[], from: number, to: number): Usage[] {
   const out: Usage[] = [];
   for (const line of lines.slice(from, to)) {
      const at = line.indexOf("statement_usage {");
      if (at < 0) continue;
      try {
         out.push(JSON.parse(line.slice(at + "statement_usage ".length)));
      } catch {
         // A line cut by the pipe; the record is skipped.
      }
   }
   return out.filter(
      (r) => r.connection === DESTINATION && r.surface === "serve",
   );
}

async function runCell(
   server: Server,
   opts: Options,
   catalogStats: Client,
   catalogDb: string,
   base: Omit<
      Cell,
      "concurrency" | "requests" | "errors" | "live" | "throughput"
   >,
   concurrency: number,
): Promise<Cell> {
   // Warm-up: every client runs the whole dashboard, so each session has
   // joined and each statement's plan and file metadata are cached.
   await Promise.all(
      Array.from({ length: concurrency }, async () => {
         for (let r = 0; r < opts.warmupRounds; r++) {
            for (const q of DASHBOARD) await query(server, q);
         }
      }),
   );
   await sleep(500);
   let peakBackends = 0;
   let sampling = true;
   const sampler = (async () => {
      while (sampling) {
         try {
            const r = await catalogStats.query(
               "SELECT count(*)::int AS n FROM pg_stat_activity WHERE datname = $1",
               [catalogDb],
            );
            peakBackends = Math.max(peakBackends, r.rows[0].n as number);
         } catch {
            // A missed sample.
         }
         await sleep(100);
      }
   })();
   const fromLine = server.lines.length;
   const latencies: number[] = [];
   let errors = 0;
   let live = 0;
   let firstError: string | undefined;
   const started = performance.now();
   const end = started + opts.durationS * 1000;
   await Promise.all(
      Array.from({ length: concurrency }, async (_, client) => {
         let i = client;
         while (performance.now() < end) {
            const q = DASHBOARD[i++ % DASHBOARD.length]!;
            const t0 = performance.now();
            const answer = await query(server, q);
            const ms = performance.now() - t0;
            if (!answer.ok) {
               errors++;
               firstError ??= `${answer.status} ${answer.message}`;
            } else if (answer.servedFrom !== "storage") {
               live++;
               firstError ??= `servedFrom ${answer.servedFrom}`;
            } else {
               latencies.push(ms);
            }
         }
      }),
   );
   const elapsedS = (performance.now() - started) / 1000;
   sampling = false;
   await sampler;
   await sleep(300); // the log catches up
   const usage = usageRecords(server.lines, fromLine, server.lines.length);
   const field = (k: string) =>
      usage.map((r) => r[k]).filter((v): v is number => typeof v === "number");
   const inFlight = field("native_in_flight");
   return {
      ...base,
      concurrency,
      requests: latencies.length,
      errors,
      live,
      throughput: latencies.length / elapsedS,
      p50: quantile(latencies, 0.5),
      p95: quantile(latencies, 0.95),
      p99: quantile(latencies, 0.99),
      gateWaitP50: quantile(field("gate_wait_ms"), 0.5),
      gateWaitP95: quantile(field("gate_wait_ms"), 0.95),
      execP50: quantile(field("exec_ms"), 0.5),
      execP95: quantile(field("exec_ms"), 0.95),
      maxNativeInFlight: inFlight.length ? Math.max(...inFlight) : undefined,
      peakCatalogBackends: peakBackends,
      firstError,
   };
}

// ── Output ────────────────────────────────────────────────────────────────

const CSV_COLUMNS: (keyof Cell)[] = [
   "mode",
   "uv",
   "sessions",
   "nativePool",
   "concurrency",
   "requests",
   "errors",
   "live",
   "throughput",
   "p50",
   "p95",
   "p99",
   "gateWaitP50",
   "gateWaitP95",
   "execP50",
   "execP95",
   "maxNativeInFlight",
   "peakCatalogBackends",
];

function csv(cells: Cell[]): string {
   const rows = cells.map((c) =>
      CSV_COLUMNS.map((k) => {
         const v = c[k];
         return typeof v === "number"
            ? fmt(v, k === "throughput" ? 2 : 0)
            : (v ?? "");
      }).join(","),
   );
   return [CSV_COLUMNS.join(","), ...rows].join("\n") + "\n";
}

function table(cells: Cell[]): string {
   const head =
      "| UV_THREADPOOL_SIZE | sessions | native pool | clients | stmts/s | p50 ms | p95 ms | p99 ms | gate wait p50/p95 ms | exec p50/p95 ms | max native in flight | peak catalog backends | errors |";
   const rule = `|${"---|".repeat(13)}`;
   const rows = cells.map(
      (c) =>
         `| ${c.uv} | ${c.sessions} | ${c.nativePool ?? "?"} | ${c.concurrency} | ${fmt(c.throughput, 1)} | ${fmt(c.p50)} | ${fmt(c.p95)} | ${fmt(c.p99)} | ${fmt(c.gateWaitP50)} / ${fmt(c.gateWaitP95)} | ${fmt(c.execP50)} / ${fmt(c.execP95)} | ${c.maxNativeInFlight ?? ""} | ${c.peakCatalogBackends ?? ""} | ${c.errors + c.live} |`,
   );
   return [head, rule, ...rows].join("\n");
}

function report(opts: Options, mode: string, cells: Cell[]): string {
   const command = ["bun run perf:destination", ...process.argv.slice(2)].join(
      " ",
   );
   return `# Storage destination concurrency sweep

- Command: \`${command}\`
- CPU limit: ${mode}
- Catalog latency: ${opts.catalogLatencyMs} ms each way
- Fact rows: ${opts.rows}; ${opts.durationS} s per cell after ${opts.warmupRounds} warm-up rounds per client
- Dashboard: ${DASHBOARD.length} GROUP BY aggregates over the stored table, each asserted \`servedFrom: storage\`
- Host: ${os.cpus().length} CPUs, ${os.platform()} ${os.arch()}; server image ${opts.cpus !== undefined ? opts.image : "(local bun)"}

"sessions default" is \`PUBLISHER_DUCKDB_SESSIONS_PER_DESTINATION\` unset: half the native pool.
gate wait and exec are \`statement_usage\`'s \`gate_wait_ms\` and \`exec_ms\` for the destination's serve statements in the window.

${table(cells)}
`;
}

// ── Main ──────────────────────────────────────────────────────────────────

async function main(): Promise<void> {
   const opts = parseArgs(process.argv.slice(2));
   if (!existsSync(SERVER_ENTRY)) {
      throw new Error(
         `${SERVER_ENTRY} not found — run \`bun run build\` at the repo root first`,
      );
   }
   const inDocker = opts.cpus !== undefined;
   const mode = inDocker
      ? `docker --cpus=${opts.cpus} (${opts.image})`
      : opts.taskset
        ? `taskset -c ${opts.taskset}`
        : "unconstrained";
   mkdirSync(opts.out, { recursive: true });
   const tmp = realpathSync(
      mkdtempSync(path.join(os.tmpdir(), "publisher-dest-")),
   );
   const cleanups: (() => Promise<void>)[] = [];
   const cleanup = async () => {
      for (const step of cleanups.splice(0).reverse()) {
         await step().catch((e) =>
            console.error(`[destination] cleanup: ${e}`),
         );
      }
      if (!opts.keepTemp) {
         removeTempTree(tmp, inDocker ? opts.image : undefined);
      }
   };
   const onSignal = () => {
      console.error("\ninterrupted — cleaning up");
      void cleanup().finally(() => process.exit(130));
   };
   process.on("SIGINT", onSignal);
   process.on("SIGTERM", onSignal);

   const cells: Cell[] = [];
   try {
      if (inDocker) {
         const has = spawnSync(["docker", "image", "inspect", opts.image], {
            stdout: "pipe",
            stderr: "pipe",
         });
         if (has.exitCode !== 0)
            run(["docker", "pull", opts.image], "docker pull");
      }
      console.log(`[destination] temp ${tmp}; ${mode}`);
      const pg = await startPostgres(opts, inDocker);
      cleanups.push(pg.stop);
      console.log(
         `[destination] generating ${opts.rows} fact rows in Postgres`,
      );
      const dbs = await prepareDatabases(pg, opts.rows);
      cleanups.push(dbs.drop);
      const proxy = await startProxy(pg, opts.catalogLatencyMs, inDocker);
      cleanups.push(async () => {
         proxy.proc.kill();
         await proxy.proc.exited;
      });
      const { configPath } = writePackageAndConfig(
         tmp,
         pg,
         dbs,
         inDocker ? "host.docker.internal" : "127.0.0.1",
         proxy.port,
      );
      const catalogStats = await pgClient(pg, pg.adminDb);
      cleanups.push(() => catalogStats.end());
      const serverRoot = path.join(tmp, "server-root");
      mkdirSync(serverRoot, { recursive: true });

      let first = true;
      for (const uv of opts.uv) {
         for (const sessions of opts.sessions) {
            const env: Record<string, string> = {
               NODE_ENV: "production",
               DISABLE_RESPONSE_LOGGING: "true",
               PUBLISHER_LOGGING_LEVEL: "info",
               // No per-pod slot cap: the sweep measures the destination.
               PUBLISHER_MAX_CONCURRENT_QUERIES: "0",
               ...(uv === "unset" ? {} : { UV_THREADPOOL_SIZE: uv }),
               ...(sessions === "default"
                  ? {}
                  : { PUBLISHER_DUCKDB_SESSIONS_PER_DESTINATION: sessions }),
               ...opts.serverEnv,
            };
            const label = `uv-${uv}_sessions-${sessions}`;
            console.log(`[destination] booting: ${label}`);
            const server = await startServer(
               opts,
               tmp,
               configPath,
               serverRoot,
               env,
               uv === "unset",
               first,
               path.join(opts.out, `server-${label}.log`),
            );
            first = false;
            try {
               await ensureStored(server);
               const resolvedSessions =
                  sessions === "default" && server.nativePool
                     ? `default (${Math.max(1, Math.floor(server.nativePool / 2))})`
                     : sessions;
               for (const concurrency of opts.concurrency) {
                  const cell = await runCell(
                     server,
                     opts,
                     catalogStats,
                     dbs.catalog,
                     {
                        mode,
                        uv,
                        sessions: resolvedSessions,
                        nativePool: server.nativePool,
                     },
                     concurrency,
                  );
                  cells.push(cell);
                  console.log(
                     `[destination] ${label} c=${concurrency}: ${fmt(cell.throughput, 1)}/s p50 ${fmt(cell.p50)}ms p95 ${fmt(cell.p95)}ms gate p50 ${fmt(cell.gateWaitP50)}ms exec p50 ${fmt(cell.execP50)}ms native<=${cell.maxNativeInFlight ?? "?"} backends ${cell.peakCatalogBackends}${cell.errors + cell.live ? ` ERRORS ${cell.errors + cell.live}: ${cell.firstError}` : ""}`,
                  );
                  writeFileSync(path.join(opts.out, "runs.csv"), csv(cells));
               }
            } finally {
               // A stop that fails is reported; it must not hide the cell's
               // own outcome or stop the next configuration.
               await server
                  .stop()
                  .catch((e) => console.error(`[destination] stop: ${e}`));
            }
         }
      }
      writeFileSync(
         path.join(opts.out, "report.md"),
         report(opts, mode, cells),
      );
      console.log(`\n${table(cells)}\n\n[destination] results in ${opts.out}`);
      const live = cells.reduce((n, c) => n + c.live, 0);
      if (live > 0) {
         throw new Error(`${live} answers were not served from storage`);
      }
   } finally {
      await cleanup();
   }
}

main().catch((error) => {
   console.error(
      `[destination] ${error instanceof Error ? error.message : error}`,
   );
   process.exit(1);
});
