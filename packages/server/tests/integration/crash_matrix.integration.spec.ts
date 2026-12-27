// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/// <reference types="bun-types" />

import {
   afterAll,
   afterEach,
   beforeAll,
   beforeEach,
   describe,
   expect,
   it,
   setDefaultTimeout,
} from "bun:test";
import { type ChildProcess, spawn } from "child_process";
import fs from "fs";
import os from "os";
import path from "path";
import { fileURLToPath, pathToFileURL } from "url";
import { getFreePort, pollUntil } from "../harness/spawn_server";

/**
 * The crash matrix: for each persistence boundary of a publish, a delete and a
 * run, a real server process is held at the boundary, killed with SIGKILL (or,
 * for `run-sigterm`, stopped with SIGTERM, and for `run-interrupt`, with
 * Ctrl+C: SIGINT, or SIGBREAK on Windows) and restarted on the same root, and what the restart left is checked against
 * the recovery contract (docs/local-state.md):
 *
 *  - every catalog row has its content, or its content is cleaned up;
 *  - nothing half-made is served;
 *  - `.staging/` and `.legacy/` are empty;
 *  - retrying the operation succeeds, as a no-op where the crash came after
 *    the commit.
 *
 * Boundaries are reached by the preload in crash_matrix/hold_preload.ts (a
 * test-only module; no production code is touched), never by a sleep. A
 * boundary the hold never reaches fails the reachability test, so the matrix
 * cannot go green by listing a boundary nothing stops at.
 *
 * Servers are shared: the server that recovers from boundary N is the one
 * held at boundary N+1, so the matrix costs one boot per boundary. Each
 * boundary has its own package, so one boundary's leftovers cannot satisfy
 * another's oracle.
 *
 * Debugging: CRASH_ONLY=<id>,<id> runs those boundaries only (the tests of
 * the others then fail for want of an observation), and
 * CRASH_MATRIX_LOG_DIR=<dir> keeps each held server's output and the
 * observations as JSON.
 */

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const SERVER_DIR = path.resolve(__dirname, "../..");
const PRELOAD = path.join(__dirname, "crash_matrix", "hold_preload.ts");
const ENV_NAME = "crash-env";
/**
 * A Postgres server the spec may create a database on, for the DuckLake
 * catalog of `run-extract-before-manifest`; without one that boundary is not
 * run.
 */
const LAKE_URL = process.env.PUBLISHER_TEST_POSTGRES_URL;
/**
 * With `PUBLISHER_TEST_CATALOG=postgres` (and `PUBLISHER_TEST_POSTGRES_URL`),
 * every server keeps its store in a Postgres database of its own instead of
 * `publisher.db`, as the storage suite does (test_helpers/spec_catalog.ts).
 */
const STORE_ON_POSTGRES = process.env.PUBLISHER_TEST_CATALOG === "postgres";
if (STORE_ON_POSTGRES && !LAKE_URL) {
   throw new Error(
      "PUBLISHER_TEST_CATALOG=postgres needs PUBLISHER_TEST_POSTGRES_URL",
   );
}
const json = { "Content-Type": "application/json" };

setDefaultTimeout(900_000);

// ---------------------------------------------------------------------------
// A real server process

function inheritedEnv(): NodeJS.ProcessEnv {
   const env = { ...process.env };
   for (const key of Object.keys(env)) {
      if (
         key === "INITIALIZE_STORAGE" ||
         key === "PUBLISHER_INITIALIZE_STORAGE" ||
         key === "PUBLISHER_CONFIG" ||
         key === "PUBLISHER_CONFIG_PATH" ||
         key.startsWith("PUBLISHER_STORE_") ||
         key.startsWith("SHUTDOWN_") ||
         key.startsWith("PUBLISHER_SHUTDOWN_") ||
         key.startsWith("CRASH_")
      ) {
         delete env[key];
      }
   }
   return env;
}

class Server {
   private proc: ChildProcess | undefined;
   private exited = false;
   log = "";
   baseUrl = "";
   /** How the last {@link interrupt} ended the process: its exit code, or the signal it died of. */
   exitCode: number | null = null;
   exitSignal: string | null = null;
   /** The packages `/status` reported a load error for, once serving. */
   loadErrors: string[] = [];

   constructor(
      private root: string,
      private armFile: string,
      /** Where this server keeps its store ({@link storeEnv}). */
      private store: Record<string, string>,
   ) {}

   /**
    * Start on the root, preloaded; with `hold`, to stop at that boundary;
    * with `extra`, more of the preload's settings (`CRASH_PAUSE_AT`).
    */
   async start(
      hold?: string,
      extra: Record<string, string> = {},
   ): Promise<void> {
      const port = await getFreePort();
      const mcpPort = await getFreePort();
      this.baseUrl = `http://127.0.0.1:${port}`;
      this.exited = false;
      this.log = "";
      this.proc = spawn("bun", ["--preload", PRELOAD, "src/boot/server.ts"], {
         cwd: SERVER_DIR,
         env: {
            ...inheritedEnv(),
            ...this.store,
            PUBLISHER_ROOT: this.root,
            PUBLISHER_HOST: "127.0.0.1",
            PUBLISHER_PORT: String(port),
            PUBLISHER_MCP_PORT: String(mcpPort),
            PUBLISHER_VERSION_PROMOTION: "on-publish",
            PUBLISHER_MCP_CONFIG_FILE_ENABLED: "false",
            // A DuckDB connection with a file needs a `setupSQL` to be valid.
            PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "true",
            // These rows pin what the repair leaves of an interrupted run;
            // its resume has rows of its own
            // (crash_matrix_resume.integration.spec.ts).
            PUBLISHER_MATERIALIZATION_RESUME_ON_BOOT: "false",
            CRASH_SEED_UNVERSIONED: `${ENV_NAME}:${UNVERSIONED.map(([name]) => name).join(",")}`,
            ...(hold
               ? {
                    CRASH_HOLD_AT: hold,
                    CRASH_ARM_FILE: this.armFile,
                    CRASH_INTERRUPT_FILE: interruptFile(this.root),
                 }
               : {}),
            ...(Object.keys(extra).length > 0
               ? { CRASH_ARM_FILE: this.armFile, ...extra }
               : {}),
         },
         stdio: ["ignore", "pipe", "pipe"],
      });
      const keep = (d: Buffer) => {
         this.log = (this.log + d.toString()).slice(-20000);
      };
      this.proc.stdout?.on("data", keep);
      this.proc.stderr?.on("data", keep);
      this.proc.on("exit", () => {
         this.exited = true;
      });
      const serving = await pollUntil(async () => {
         if (this.exited) throw new Error(`server exited:\n${this.log}`);
         try {
            const res = await fetch(`${this.baseUrl}/api/v0/status`);
            if (!res.ok) return false;
            const body = (await res.json()) as {
               operationalState?: string;
               loadErrors?: unknown[];
            };
            this.loadErrors = (
               (body.loadErrors ?? []) as { package?: string }[]
            ).map((e) => e.package ?? "?");
            return body.operationalState === "serving";
         } catch {
            return false;
         }
      }, 150_000);
      if (!serving) throw new Error(`server did not serve:\n${this.log}`);
   }

   /** Whether the hold line for `boundary` was printed within `ms`. */
   async held(boundary: string, ms: number): Promise<boolean> {
      return pollUntil(
         () => this.log.includes(`CRASH_HELD ${boundary}`),
         ms,
         50,
      );
   }

   private waitExit(signal: NodeJS.Signals): Promise<void> {
      const proc = this.proc;
      if (!proc || this.exited) return Promise.resolve();
      return new Promise<void>((resolve) => {
         const backstop = setTimeout(() => proc.kill("SIGKILL"), 15_000);
         proc.on("exit", () => {
            clearTimeout(backstop);
            resolve();
         });
         proc.kill(signal);
      });
   }

   /** The crash: no handler runs, nothing is flushed or closed. */
   kill(): Promise<void> {
      return this.waitExit("SIGKILL");
   }

   /** A clean stop. */
   stop(): Promise<void> {
      return this.waitExit("SIGTERM");
   }

   /**
    * Ctrl+C. Elsewhere SIGINT, sent twice a millisecond apart as a terminal
    * and an `npm run` wrapper deliver one keypress: the second must not cut
    * the shutdown short. Windows cannot send a child a signal it can catch
    * (kill() ends it at once), so there hold_preload.ts emits SIGBREAK, the
    * Ctrl+Break event, in the process when `<root>.interrupt` appears.
    */
   interrupt(): Promise<void> {
      const proc = this.proc;
      if (!proc || this.exited) return Promise.resolve();
      return new Promise<void>((resolve) => {
         const backstop = setTimeout(() => proc.kill("SIGKILL"), 15_000);
         proc.on("exit", (code, signal) => {
            clearTimeout(backstop);
            this.exitCode = code;
            this.exitSignal = signal;
            resolve();
         });
         if (process.platform === "win32") {
            fs.writeFileSync(interruptFile(this.root), "");
         } else {
            proc.kill("SIGINT");
            setTimeout(() => proc.kill("SIGINT"), 1);
         }
      });
   }
}

/** The file whose appearance makes hold_preload.ts emit SIGBREAK (Windows). */
const interruptFile = (root: string) => `${root}.interrupt`;

// ---------------------------------------------------------------------------
// The scenario

let root = "";
let srcRoot = "";
let armFile = "";
let server: Server;

const envDir = () => path.join(root, "publisher_data", ENV_NAME);
const pkgApi = (name: string) =>
   `${server.baseUrl}/api/v0/environments/${ENV_NAME}/packages/${name}`;

/** The table the `*-file-db` packages build, at the author's `name=`. */
const FILE_DB_TABLE = "file_summary";

/**
 * `run-delta-before-commit`'s source: one row in the file-backed connection,
 * its watermark written by the test while no server runs
 * ({@link bumpDeltaWatermark}), so it is the same for every read of one run
 * and newer for each boot's. A delta reads its range's end before its
 * statement, so a watermark that moved between the two (one drawn from the
 * clock, across a second) would leave the row past the range and the delta
 * empty.
 */
let deltaWatermark = 0;
/** Give `run-delta-before-commit`'s row a newer watermark; no server runs. */
async function bumpDeltaWatermark(): Promise<void> {
   deltaWatermark += 1;
   fs.mkdirSync(envDir(), { recursive: true });
   const { DuckDBInstance } = await import("@duckdb/node-api");
   const instance = await DuckDBInstance.create(
      path.join(envDir(), "filedb.duckdb"),
   );
   const w = await instance.connect();
   await w.run(
      `CREATE OR REPLACE TABLE delta_src AS SELECT 1 AS k, ${deltaWatermark}::BIGINT AS id`,
   );
   w.closeSync();
   instance.closeSync();
}

/**
 * The models of the packages whose run boundaries need more than one
 * table answering `n`.
 */
const MODELS: Record<string, string[]> = {
   // Two targets, the second built from the first, in the file-backed
   // connection so what each holds outlives the process. Each build draws a
   // new value, so which build a table came from shows in its rows.
   "run-between-targets": [
      "##! experimental.persistence",
      'source: base is filedb.sql("SELECT random() AS r")',
      '#(materialize) name="between_a"',
      "source: a is base -> { select: r }",
      '#(materialize) name="between_b"',
      "source: b is a -> { select: r }",
   ],
   // One target in the file-backed connection, its swap cut short as a
   // two-rename swap is (crash_matrix/hold_preload.ts moves the served table
   // aside and holds before the new one is renamed in).
   "run-mid-swap-aside": [
      "##! experimental.persistence",
      'source: base is filedb.sql("SELECT random() AS r")',
      '#(materialize) name="aside_t"',
      "source: aside is base -> { select: r }",
   ],
   // An incremental table whose source holds one row, its watermark the
   // value the test last wrote ({@link bumpDeltaWatermark}), so each later
   // boot's run is a delta that merges it.
   get "run-delta-before-commit"() {
      return [
         "##! experimental.persistence",
         'source: base is filedb.table("delta_src")',
         '#(materialize) name="delta_t" refresh="incremental" watermark="id" merge_key="k"',
         "source: delta is base -> { select: k, id }",
      ];
   },
   // An extract generation into a DuckLake destination (on Postgres).
   "run-extract-before-manifest": [
      "##! experimental.persistence",
      '#(extract) into="lake.gens"',
      'query: gens is duckdb.sql("SELECT random() AS r") -> { select: r }',
   ],
   // A build statement that runs for minutes unless it is interrupted
   // (crash_matrix/hold_preload.ts finds it by its `range(…)`).
   "run-sigterm": [
      "##! experimental.persistence",
      'source: base is duckdb.sql("SELECT sum(range) AS n FROM range(987654321987)")',
      '#(materialize) name="sigterm_summary"',
      "source: summary is base -> { group_by: n }",
   ],
   "run-interrupt": [
      "##! experimental.persistence",
      'source: base is duckdb.sql("SELECT sum(range) AS n FROM range(987654321987)")',
      '#(materialize) name="interrupt_summary"',
      "source: summary is base -> { group_by: n }",
   ],
};

/** A package folder whose model answers `n`. */
function packageDir(
   name: string,
   version: string,
   n: number,
   description?: string,
): string {
   const dir = fs.mkdtempSync(path.join(srcRoot, `${name}-`));
   fs.writeFileSync(
      path.join(dir, "publisher.json"),
      JSON.stringify({
         name,
         version,
         ...(description ? { description } : {}),
      }),
   );
   // The packages named `*-file-db` build into the environment's file-backed
   // DuckDB connection; every other one into its own in-memory sandbox. Their
   // table has a name of its own: a reclaim keeps any table whose name a
   // loaded copy of any package is bound to, wherever that copy's table is.
   const fileDb = name.endsWith("-file-db");
   const connection = fileDb ? "filedb" : "duckdb";
   fs.writeFileSync(
      path.join(dir, "model.malloy"),
      (
         MODELS[name] ?? [
            "##! experimental.persistence",
            `source: base is ${connection}.sql("SELECT ${n} as n")`,
            `#(materialize) name="${fileDb ? FILE_DB_TABLE : "summary"}"`,
            "source: summary is base -> { group_by: n }",
         ]
      ).join("\n") + "\n",
   );
   return dir;
}

async function publish(
   name: string,
   version: string,
   n: number,
   description?: string,
   signal?: AbortSignal,
): Promise<number> {
   const res = await fetch(
      `${server.baseUrl}/api/v0/environments/${ENV_NAME}/packages`,
      {
         method: "POST",
         headers: json,
         body: JSON.stringify({
            name,
            location: packageDir(name, version, n, description),
            ...(description ? { description } : {}),
         }),
         signal,
      },
   );
   await res.text();
   return res.status;
}

/** The answer a version serves, or the HTTP status that refused the query. */
async function answer(name: string, versionId?: string): Promise<number> {
   const res = await fetch(`${pkgApi(name)}/models/model.malloy/query`, {
      method: "POST",
      headers: json,
      body: JSON.stringify({
         query: "run: base -> { select: n }",
         compactJson: true,
         ...(versionId ? { versionId } : {}),
      }),
   });
   if (res.status !== 200) return -res.status;
   return JSON.parse(((await res.json()) as { result: string }).result)[0].n;
}

/** What the server answers for `aside`, or the HTTP status that refused it. */
async function answerAside(name: string): Promise<unknown> {
   const res = await fetch(`${pkgApi(name)}/models/model.malloy/query`, {
      method: "POST",
      headers: json,
      body: JSON.stringify({
         query: "run: aside -> { select: r }",
         compactJson: true,
      }),
   });
   if (res.status !== 200) return -res.status;
   return JSON.parse(((await res.json()) as { result: string }).result)[0].r;
}

async function listVersions(
   name: string,
): Promise<{ status: number; ids: string[]; latest: string | null }> {
   const res = await fetch(`${pkgApi(name)}/versions`);
   if (res.status !== 200) {
      await res.text();
      return { status: res.status, ids: [], latest: null };
   }
   const rows = (await res.json()) as { id: string; latest: boolean }[];
   return {
      status: 200,
      ids: rows.map((r) => r.id).sort(),
      latest: rows.find((r) => r.latest)?.id ?? null,
   };
}

async function description(name: string): Promise<string | null | number> {
   const res = await fetch(pkgApi(name));
   if (res.status !== 200) {
      await res.text();
      return res.status;
   }
   return ((await res.json()) as { description?: string }).description ?? null;
}

const entries = (dir: string): string[] =>
   fs.existsSync(dir) ? fs.readdirSync(dir).sort() : [];

/** What the root holds for one package, as a restart left it. */
function onDisk(name: string) {
   return {
      folders: entries(path.join(envDir(), name)),
      staging: entries(path.join(envDir(), ".staging")),
      legacy: entries(path.join(envDir(), ".legacy")),
   };
}

/** The tables in the environment's file-backed DuckDB connection. */
async function fileDbTables(): Promise<string[]> {
   const res = await fetch(
      `${server.baseUrl}/api/v0/environments/${ENV_NAME}/connections/filedb/sqlQuery`,
      {
         method: "POST",
         headers: json,
         body: JSON.stringify({
            sqlStatement: "select table_name from information_schema.tables",
         }),
      },
   );
   const body = (await res.json()) as { data: string };
   return (JSON.parse(body.data).rows as { table_name: string }[]).map(
      (r) => r.table_name,
   );
}

async function startBuild(
   name: string,
): Promise<{ status: number; id?: string }> {
   const res = await fetch(`${pkgApi(name)}/materializations`, {
      method: "POST",
      headers: json,
      body: JSON.stringify({}),
   });
   const body = (await res.json()) as { id?: string };
   return { status: res.status, id: body.id };
}

async function runStatus(
   name: string,
   id: string,
): Promise<{ status: string; error?: string }> {
   const res = await fetch(`${pkgApi(name)}/materializations/${id}`);
   return (await res.json()) as { status: string; error?: string };
}

async function settleBuild(name: string, id: string): Promise<string> {
   let status = "PENDING";
   await pollUntil(
      async () => {
         status = (await runStatus(name, id)).status;
         return ["MANIFEST_FILE_READY", "FAILED", "CANCELLED"].includes(status);
      },
      120_000,
      250,
   );
   return status;
}

type Listing = { status: number; ids: string[]; latest: string | null };
type Disk = { folders: string[]; staging: string[]; legacy: string[] };

/** What `observe` records after a restart; each boundary fills in its own fields. */
interface Observed {
   versions: Listing;
   versionsAfterRetry: Listing;
   disk: Disk;
   diskAfterRetry: Disk;
   served: number;
   retried: number;
   retry: number;
   again: number;
   description: string | null | number;
   descriptionAfterRetry: string | null | number;
   package: string | null | number;
   deletedServes: number;
   keptServes: number;
   retryStatus: number;
   republished: number;
   servedAfter: number;
   interrupted: { id: string; status: string }[];
   error: string | null;
   tables?: string[];
   rebuildStatus: number;
   rebuilt: string;
   /** The interrupted run's record, as the restart left it. */
   run: RunRecord;
   /** What each target of `run-between-targets` served after the restart, and after a retry. */
   values: { a: unknown; b: unknown };
   valuesAfterRetry: { a: unknown; b: unknown };
   /** How the SIGTERM of `run-sigterm` (or the Ctrl+C of `run-interrupt`) went: how long the exit took, and the log. */
   stop: {
      ms: number;
      log: string;
      exitCode?: number | null;
      exitSignal?: string | null;
   };
   /** The interrupted run's targets, as `get-materialization` answers them. */
   targets: Awaited<ReturnType<typeof runTargets>>;
   /** `delta_t`'s rows after the restart, and after a retry. */
   deltaBefore: Awaited<ReturnType<typeof deltaRows>>;
   deltaAfter: Awaited<ReturnType<typeof deltaRows>>;
   /** The watermark of the row the retry's boot read. */
   deltaWatermark: number;
   /** The generation the retry of `run-extract-before-manifest` committed. */
   retriedGeneration: number | undefined;
   /** What `run-mid-swap-aside`'s table served after the restart. */
   servedValue: unknown;
   /** What the server answered for it, through the query path. */
   queriedValue: unknown;
}

/** A run's record, as the run routes answer it. */
interface RunRecord {
   id: string;
   status: string;
   error?: string | null;
   metadata?: Record<string, unknown> | null;
   manifest?: {
      entries?: Record<string, { generation?: number; reused?: string }>;
   } | null;
}

interface Boundary {
   id: string;
   /** What this boundary persists between, for the report and the docs. */
   between: string;
   /** Send the request that reaches the boundary; it never answers. */
   trigger(signal: AbortSignal): Promise<unknown>;
   /** After the restart: what the root and the API show, then the retry. */
   observe(): Promise<Partial<Observed>>;
   /** How the held server ends: SIGKILL, the crash (the default), SIGTERM, a clean stop, or Ctrl+C ({@link Server.interrupt}). */
   end?: "SIGTERM" | "interrupt";
}

const boundaries: Boundary[] = [
   {
      id: "publish-staged",
      between: "the download into .staging/ and the placement",
      trigger: (signal) =>
         publish("pub-staged", "1.0.0", 11, undefined, signal),
      async observe() {
         const afterRestart = {
            versions: await listVersions("pub-staged"),
            disk: onDisk("pub-staged"),
            served: await answer("pub-staged"),
         };
         const retry = await publish("pub-staged", "1.0.0", 11);
         return {
            ...afterRestart,
            retry,
            retried: await answer("pub-staged"),
            again: await publish("pub-staged", "1.0.0", 11),
         };
      },
   },
   {
      id: "publish-placed",
      between: "the placement of the version folder and the compile",
      trigger: (signal) =>
         publish("pub-placed", "1.0.0", 12, undefined, signal),
      async observe() {
         const afterRestart = {
            versions: await listVersions("pub-placed"),
            disk: onDisk("pub-placed"),
            served: await answer("pub-placed"),
         };
         const retry = await publish("pub-placed", "1.0.0", 12);
         return { ...afterRestart, retry, retried: await answer("pub-placed") };
      },
   },
   {
      id: "publish-committed",
      between: "commitPublish and the package description write",
      trigger: (signal) =>
         publish("pub-committed", "1.0.0", 13, "described", signal),
      async observe() {
         const afterRestart = {
            versions: await listVersions("pub-committed"),
            disk: onDisk("pub-committed"),
            served: await answer("pub-committed"),
         };
         const retry = await publish("pub-committed", "1.0.0", 13, "described");
         return {
            ...afterRestart,
            retry,
            versionsAfterRetry: await listVersions("pub-committed"),
            descriptionAfterRetry: await description("pub-committed"),
         };
      },
   },
   {
      id: "publish-before-description",
      between:
         "commitPublish of a further version that sets the package description, and the end of the publish",
      trigger: (signal) =>
         publish("pub-desc", "1.1.0", 22, "new description", signal),
      async observe() {
         const afterRestart = {
            versions: await listVersions("pub-desc"),
            served: await answer("pub-desc"),
            description: await description("pub-desc"),
         };
         const retry = await publish(
            "pub-desc",
            "1.1.0",
            22,
            "new description",
         );
         return {
            ...afterRestart,
            retry,
            versionsAfterRetry: await listVersions("pub-desc"),
            descriptionAfterRetry: await description("pub-desc"),
         };
      },
   },
   {
      id: "publish-legacy-held",
      between:
         "holdLegacy (the unversioned tree moved to .legacy/) and the placement",
      trigger: (signal) =>
         publish("legacy-held", "1.0.0", 31, undefined, signal),
      async observe() {
         const afterRestart = {
            versions: await listVersions("legacy-held"),
            disk: onDisk("legacy-held"),
            served: await answer("legacy-held"),
            description: await description("legacy-held"),
         };
         const retry = await publish("legacy-held", "1.0.0", 31);
         return {
            ...afterRestart,
            retry,
            retried: await answer("legacy-held"),
            versionsAfterRetry: await listVersions("legacy-held"),
            diskAfterRetry: onDisk("legacy-held"),
         };
      },
   },
   {
      id: "publish-committed-legacy",
      between:
         "commitPublish and dropLegacy (the held tree is still in .legacy/)",
      trigger: (signal) =>
         publish("legacy-committed", "1.0.0", 32, undefined, signal),
      async observe() {
         const afterRestart = {
            versions: await listVersions("legacy-committed"),
            disk: onDisk("legacy-committed"),
            served: await answer("legacy-committed"),
         };
         const retry = await publish("legacy-committed", "1.0.0", 32);
         return {
            ...afterRestart,
            retry,
            diskAfterRetry: onDisk("legacy-committed"),
         };
      },
   },
   {
      id: "publish-legacy-dropped",
      between: "dropLegacy and retireUnversioned / setPackageDescription",
      trigger: (signal) =>
         publish("legacy-dropped", "1.0.0", 33, undefined, signal),
      async observe() {
         const afterRestart = {
            versions: await listVersions("legacy-dropped"),
            disk: onDisk("legacy-dropped"),
            served: await answer("legacy-dropped"),
            description: await description("legacy-dropped"),
         };
         const retry = await publish("legacy-dropped", "1.0.0", 33);
         return { ...afterRestart, retry };
      },
   },
   {
      id: "delete-version-row",
      between: "registry.deleteVersion and the removal of the version folder",
      trigger: (signal) =>
         fetch(`${pkgApi("del-version")}/versions/1.0.0`, {
            method: "DELETE",
            signal,
         }),
      async observe() {
         const afterRestart = {
            versions: await listVersions("del-version"),
            disk: onDisk("del-version"),
            deletedServes: await answer("del-version", "1.0.0"),
            keptServes: await answer("del-version", "1.1.0"),
         };
         const retry = await fetch(`${pkgApi("del-version")}/versions/1.0.0`, {
            method: "DELETE",
         });
         await retry.text();
         return { ...afterRestart, retryStatus: retry.status };
      },
   },
   {
      id: "delete-last-version-row",
      between:
         "the transaction that deletes a package's last version row and its package row, and the removal of the folder",
      trigger: (signal) =>
         fetch(`${pkgApi("del-last")}/versions/1.0.0`, {
            method: "DELETE",
            signal,
         }),
      async observe() {
         const afterRestart = {
            versions: await listVersions("del-last"),
            disk: onDisk("del-last"),
            served: await answer("del-last"),
            package: await description("del-last"),
         };
         const retry = await fetch(`${pkgApi("del-last")}/versions/1.0.0`, {
            method: "DELETE",
         });
         await retry.text();
         const republished = await publish("del-last", "1.0.0", 53);
         return {
            ...afterRestart,
            retryStatus: retry.status,
            republished,
            servedAfter: await answer("del-last"),
         };
      },
   },
   {
      id: "delete-package-row",
      between: "the package row's delete and the removal of the package folder",
      trigger: (signal) =>
         fetch(`${pkgApi("del-package")}/versions/1.0.0`, {
            method: "DELETE",
            signal,
         }),
      async observe() {
         const afterRestart = {
            versions: await listVersions("del-package"),
            disk: onDisk("del-package"),
            served: await answer("del-package"),
            description: await description("del-package"),
         };
         const retry = await fetch(`${pkgApi("del-package")}/versions/1.0.0`, {
            method: "DELETE",
         });
         await retry.text();
         const republished = await publish("del-package", "1.0.0", 52);
         return {
            ...afterRestart,
            retryStatus: retry.status,
            republished,
            servedAfter: await answer("del-package"),
         };
      },
   },
   ...(
      [
         "run-pending",
         "run-rows-ready",
         "run-file-ready",
         "run-rows-ready-file-db",
      ] as const
   ).map(
      (id): Boundary => ({
         id,
         between:
            id === "run-pending"
               ? "the PENDING run row and the build"
               : id.startsWith("run-rows-ready")
                 ? "MANIFEST_ROWS_READY and MANIFEST_FILE_READY"
                 : "MANIFEST_FILE_READY and the end of the request",
         trigger: (signal) =>
            fetch(`${pkgApi(id)}/materializations`, {
               method: "POST",
               headers: json,
               body: JSON.stringify({}),
               signal,
            }),
         async observe() {
            const listed = (await (
               await fetch(`${pkgApi(id)}/materializations`)
            ).json()) as { id: string; status: string }[];
            const interrupted = listed.map((r) => ({
               id: r.id,
               status: r.status,
            }));
            const settled = await runStatus(id, interrupted[0]?.id ?? "none");
            // A query loads the version, which derives its build plan.
            const served = await answer(id);
            // What the run's build left in a file-backed connection, once
            // the reclaim of swept runs that load starts in the background
            // has had its time.
            let tables: string[] | undefined;
            if (id.endsWith("-file-db")) {
               await pollUntil(
                  async () =>
                     !(tables = (await fileDbTables()).filter(
                        // Other run boundaries build in the same connection.
                        (t) => t.startsWith(FILE_DB_TABLE),
                     )).includes(FILE_DB_TABLE),
                  30_000,
               );
            }
            const rebuild = await startBuild(id);
            const rebuilt = rebuild.id
               ? await settleBuild(id, rebuild.id)
               : "not started";
            return {
               interrupted,
               error: settled.error ?? null,
               served,
               tables,
               rebuildStatus: rebuild.status,
               rebuilt,
               disk: onDisk(id),
            };
         },
      }),
   ),
   {
      id: "run-between-targets",
      between:
         "the swap of a run's first target onto its name and the build of its second",
      trigger: (signal) =>
         fetch(`${pkgApi("run-between-targets")}/materializations`, {
            method: "POST",
            headers: json,
            body: JSON.stringify({ forceRefresh: true }),
            signal,
         }),
      async observe() {
         const id = "run-between-targets";
         const [run] = await listRuns(id);
         const values = await betweenValues();
         // A retry that rebuilds every target puts both from one build.
         const retry = await fetch(`${pkgApi(id)}/materializations`, {
            method: "POST",
            headers: json,
            body: JSON.stringify({ forceRefresh: true }),
         });
         const retried = ((await retry.json()) as { id?: string }).id;
         const rebuilt = retried
            ? await settleBuild(id, retried)
            : "not started";
         return {
            run,
            values,
            rebuildStatus: retry.status,
            rebuilt,
            valuesAfterRetry: await betweenValues(),
         };
      },
   },
   {
      id: "run-mid-swap-aside",
      between:
         "the two renames of a swap where the swap is not one transaction: the served table moved aside, the new one not yet in",
      trigger: (signal) =>
         fetch(`${pkgApi("run-mid-swap-aside")}/materializations`, {
            method: "POST",
            headers: json,
            body: JSON.stringify({ forceRefresh: true }),
            signal,
         }),
      async observe() {
         const id = "run-mid-swap-aside";
         const [run] = await listRuns(id);
         // Settled once its target is (the repair's last write), not once the
         // restored value reads.
         const targets = await repairedTargets(id, run.id);
         const served = await fileDbValue("aside_t");
         // What the server answers, before any rebuild: the restored table,
         // bound again once the repair settled (the load, before the repair,
         // found the name empty). The live source answers a fresh random().
         let queried: unknown;
         await pollUntil(
            async () => (queried = await answerAside(id)) === served,
            30_000,
         ).catch(() => {});
         const tables = (await fileDbTables()).filter((t) =>
            t.startsWith("aside_t"),
         );
         const retry = await startBuild(id);
         return {
            run,
            servedValue: served,
            queriedValue: queried,
            targets,
            tables,
            rebuildStatus: retry.status,
            rebuilt: retry.id ? await settleBuild(id, retry.id) : "not started",
         };
      },
   },
   {
      id: "run-delta-before-commit",
      between:
         "a delta's range recorded on its target and the delta's statement",
      trigger: async (signal) => {
         // This boot's row is newer than the build before's: a delta.
         return fetch(`${pkgApi("run-delta-before-commit")}/materializations`, {
            method: "POST",
            headers: json,
            body: JSON.stringify({}),
            signal,
         });
      },
      async observe() {
         const id = "run-delta-before-commit";
         const [run] = await listRuns(id);
         const targets = await repairedTargets(id, run.id);
         const before = await deltaRows();
         const retry = await startBuild(id);
         const rebuilt = retry.id
            ? await settleBuild(id, retry.id)
            : "not started";
         return {
            run,
            targets,
            deltaBefore: before,
            deltaAfter: await deltaRows(),
            deltaWatermark,
            rebuildStatus: retry.status,
            rebuilt,
         };
      },
   },
   ...(LAKE_URL
      ? [
           {
              id: "run-extract-before-manifest",
              between:
                 "an extract generation written and recorded on its target, and the run's manifest",
              trigger: (signal: AbortSignal) =>
                 fetch(
                    `${pkgApi("run-extract-before-manifest")}/materializations`,
                    {
                       method: "POST",
                       headers: json,
                       body: JSON.stringify({ forceRefresh: true }),
                       signal,
                    },
                 ),
              async observe() {
                 const id = "run-extract-before-manifest";
                 const [run] = await listRuns(id);
                 const targets = await repairedTargets(id, run.id);
                 const retry = await startBuild(id);
                 const rebuilt = retry.id
                    ? await settleBuild(id, retry.id)
                    : "not started";
                 const [after] = await listRuns(id);
                 return {
                    run,
                    targets,
                    rebuildStatus: retry.status,
                    rebuilt,
                    retriedGeneration: Object.values(
                       after.manifest?.entries ?? {},
                    )[0]?.generation,
                 };
              },
           } satisfies Boundary,
        ]
      : []),
   {
      id: "run-sigterm",
      between:
         "a run's build statement starting and its end, stopped by SIGTERM",
      end: "SIGTERM",
      trigger: (signal) =>
         fetch(`${pkgApi("run-sigterm")}/materializations`, {
            method: "POST",
            headers: json,
            body: JSON.stringify({}),
            signal,
         }),
      async observe() {
         const [run] = await listRuns("run-sigterm");
         return { run, stop: stops["run-sigterm"] };
      },
   },
   {
      id: "run-interrupt",
      between:
         "a run's build statement starting and its end, stopped by Ctrl+C (SIGINT; SIGBREAK on Windows)",
      end: "interrupt",
      trigger: (signal) =>
         fetch(`${pkgApi("run-interrupt")}/materializations`, {
            method: "POST",
            headers: json,
            body: JSON.stringify({}),
            signal,
         }),
      async observe() {
         const [run] = await listRuns("run-interrupt");
         return { run, stop: stops["run-interrupt"] };
      },
   },
];

/** A package's runs, newest first. */
async function listRuns(name: string): Promise<RunRecord[]> {
   return (await (
      await fetch(`${pkgApi(name)}/materializations`)
   ).json()) as RunRecord[];
}

/** A run's targets, as `get-materialization` answers them. */
async function runTargets(
   name: string,
   runId: string,
): Promise<
   {
      sourceEntityId: string;
      phase: string;
      kind: string;
      generation?: number;
      deltaRange?: unknown;
      stagingTableName?: string;
   }[]
> {
   const res = await fetch(`${pkgApi(name)}/materializations/${runId}`);
   return ((await res.json()) as { targets?: [] }).targets ?? [];
}

/**
 * An interrupted run's targets once their repair is over: the boot records the
 * run `FAILED`, and repairs its targets later, once the package has loaded.
 */
async function repairedTargets(
   name: string,
   runId: string,
): ReturnType<typeof runTargets> {
   let targets: Awaited<ReturnType<typeof runTargets>> = [];
   await pollUntil(async () => {
      targets = await runTargets(name, runId);
      return targets.every(
         (t) => t.phase === "failed" || t.phase === "swapped",
      );
   }, 60_000);
   return targets;
}

/** The one `r` a file-backed table holds, or why it could not be read. */
async function fileDbValue(table: string): Promise<unknown> {
   const res = await fetch(
      `${server.baseUrl}/api/v0/environments/${ENV_NAME}/connections/filedb/sqlQuery`,
      {
         method: "POST",
         headers: json,
         body: JSON.stringify({ sqlStatement: `select r from ${table}` }),
      },
   );
   const body = (await res.json()) as { data?: string };
   return body.data ? JSON.parse(body.data).rows[0]?.r : `HTTP ${res.status}`;
}

/** How many rows `delta_t` holds, how many distinct keys, and its newest watermark. */
async function deltaRows(): Promise<
   { n: number; keys: number; newest: number } | string
> {
   const res = await fetch(
      `${server.baseUrl}/api/v0/environments/${ENV_NAME}/connections/filedb/sqlQuery`,
      {
         method: "POST",
         headers: json,
         body: JSON.stringify({
            sqlStatement:
               "select count(*)::INT as n, count(distinct k)::INT as keys, max(id)::DOUBLE as newest from delta_t",
         }),
      },
   );
   const body = (await res.json()) as { data?: string };
   return body.data ? JSON.parse(body.data).rows[0] : `HTTP ${res.status}`;
}

/** The value each `run-between-targets` table holds now. */
async function betweenValues(): Promise<{ a: unknown; b: unknown }> {
   const read = async (table: string) => {
      const res = await fetch(
         `${server.baseUrl}/api/v0/environments/${ENV_NAME}/connections/filedb/sqlQuery`,
         {
            method: "POST",
            headers: json,
            body: JSON.stringify({ sqlStatement: `select r from ${table}` }),
         },
      );
      const body = (await res.json()) as { data?: string };
      return body.data
         ? JSON.parse(body.data).rows[0]?.r
         : `HTTP ${res.status}`;
   };
   return { a: await read("between_a"), b: await read("between_b") };
}

/** How each boundary stopped with SIGTERM or Ctrl+C ended: how long, and its log. */
const stops: Record<
   string,
   {
      ms: number;
      log: string;
      exitCode?: number | null;
      exitSignal?: string | null;
   }
> = {};

const ONLY = process.env.CRASH_ONLY?.split(",");
if (ONLY) {
   for (let i = boundaries.length - 1; i >= 0; i--) {
      if (!ONLY.includes(boundaries[i].id)) boundaries.splice(i, 1);
   }
}

/** Packages an earlier release left with no versions: [name, the answer of its tree]. */
const UNVERSIONED = [
   ["legacy-held", 30],
   ["legacy-committed", 30],
   ["legacy-dropped", 30],
] as const;

/** The tree of an unversioned package; its row is written by hold_preload.ts at the next boot. */
function layDownUnversionedTree(name: string, n: number): void {
   const dir = path.join(envDir(), name);
   fs.mkdirSync(dir, { recursive: true });
   fs.writeFileSync(
      path.join(dir, "publisher.json"),
      JSON.stringify({ name, description: "unversioned description" }),
   );
   fs.writeFileSync(
      path.join(dir, "model.malloy"),
      `source: base is duckdb.sql("SELECT ${n} as n")\n`,
   );
}

/** What `aside_t` served before the boundary that cuts its swap short. */
let asideBefore: unknown;

/**
 * The databases {@link lakeConfig} and {@link storeEnv} created, dropped at
 * teardown.
 */
const databases: string[] = [];

/**
 * The settings that put a server's store in a new, empty Postgres database;
 * none when the store is `publisher.db`.
 */
async function storeEnv(name: string): Promise<Record<string, string>> {
   if (!STORE_ON_POSTGRES) return {};
   const databaseName = `crash_store_${name}_${Date.now()}`;
   const { Client } = await import("pg");
   const admin = new Client({ connectionString: LAKE_URL });
   await admin.connect();
   try {
      await admin.query(`CREATE DATABASE ${databaseName}`);
      databases.push(databaseName);
   } finally {
      await admin.end();
   }
   const url = new URL(LAKE_URL!);
   url.pathname = `/${databaseName}`;
   return {
      PUBLISHER_STORE_BACKEND: "postgres",
      PUBLISHER_STORE_POSTGRES_URL: url.toString(),
   };
}

/**
 * A DuckLake connection and storage destination over a catalog database of
 * its own on {@link LAKE_URL}, its data under `root`.
 */
async function lakeConfig(root: string): Promise<{
   connection: Record<string, unknown>;
   destination: Record<string, unknown>;
}> {
   const url = new URL(LAKE_URL!);
   const databaseName = `crash_lake_${Date.now()}`;
   const { Client } = await import("pg");
   const admin = new Client({ connectionString: LAKE_URL });
   await admin.connect();
   try {
      await admin.query(`CREATE DATABASE ${databaseName}`);
      databases.push(databaseName);
   } finally {
      await admin.end();
   }
   const catalog = {
      postgresConnection: {
         host: url.hostname,
         port: Number(url.port || 5432),
         userName: decodeURIComponent(url.username),
         password: decodeURIComponent(url.password),
         databaseName,
      },
   };
   const bucketUrl = path.join(root, "lake-data") + "/";
   fs.mkdirSync(bucketUrl, { recursive: true });
   // The DuckLake exists before the server attaches it, with the schema its
   // destination writes into, as a managed database's is.
   const { DuckDBInstance } = await import("@duckdb/node-api");
   const instance = await DuckDBInstance.create(":memory:");
   const w = await instance.connect();
   const pg = catalog.postgresConnection;
   await w.run(
      "INSTALL ducklake; LOAD ducklake; INSTALL postgres; LOAD postgres;",
   );
   await w.run(
      `ATTACH 'ducklake:postgres:host=${pg.host} port=${pg.port} dbname=${databaseName} user=${pg.userName} password=${pg.password}' AS lake (DATA_PATH '${bucketUrl}')`,
   );
   await w.run("CREATE SCHEMA lake.materialized");
   w.closeSync();
   instance.closeSync();
   return {
      connection: {
         name: "lake",
         type: "ducklake",
         managed: true,
         ducklakeConnection: { catalog, storage: { bucketUrl } },
      },
      destination: {
         name: "lake",
         type: "ducklake",
         ducklakeConnection: {
            catalog,
            storage: { bucketUrl },
            destinationSchema: "materialized",
         },
      },
   };
}

const reached: Record<string, boolean> = {};
/** What a trigger answered, for a boundary whose hold it did not reach. */
const answers: Record<string, string> = {};
const seen: Record<string, Observed> = {};
const failures: Record<string, string> = {};
/** The packages `/status` reported as not loaded when the boot after each boundary came up. */
const bootLoadErrors: Record<string, string[]> = {};
let finalState:
   | {
        versions: Record<string, string[]>;
        staging: string[];
        legacy: string[];
        orphans: string[];
     }
   | undefined;

beforeAll(async () => {
   root = fs.realpathSync(
      fs.mkdtempSync(path.join(os.tmpdir(), "crash-matrix-")),
   );
   srcRoot = fs.mkdtempSync(path.join(os.tmpdir(), "crash-matrix-src-"));
   armFile = path.join(root, ".crash-arm");
   const anchor = fs.mkdtempSync(path.join(srcRoot, "anchor-"));
   fs.writeFileSync(
      path.join(anchor, "publisher.json"),
      JSON.stringify({ name: "anchor", version: "1.0.0" }),
   );
   fs.writeFileSync(
      path.join(anchor, "anchor.malloy"),
      'source: anchor is duckdb.sql("SELECT 1 as n")\n',
   );
   const lake = LAKE_URL ? await lakeConfig(root) : undefined;
   fs.writeFileSync(
      path.join(root, "publisher.config.json"),
      JSON.stringify({
         frozenConfig: false,
         environments: [
            {
               name: ENV_NAME,
               packages: [{ name: "anchor", location: anchor }],
               connections: [
                  {
                     name: "filedb",
                     type: "duckdb",
                     duckdbConnection: { setupSQL: "SELECT 1;" },
                  },
                  ...(lake ? [lake.connection] : []),
               ],
               ...(lake ? { storageDestinations: [lake.destination] } : {}),
            },
         ],
      }),
   );
   const store = await storeEnv("matrix");
   server = new Server(root, armFile, store);
   await bumpDeltaWatermark();

   // ---- Setup boot: what the boundaries start from, then a clean stop. ----
   await server.start();
   expect(await publish("pub-desc", "1.0.0", 21, "old description")).toBe(200);
   expect(await publish("del-version", "1.0.0", 41)).toBe(200);
   expect(await publish("del-version", "1.1.0", 42)).toBe(200);
   expect(await publish("del-package", "1.0.0", 51)).toBe(200);
   expect(await publish("del-last", "1.0.0", 54)).toBe(200);
   for (const id of [
      "run-pending",
      "run-rows-ready",
      "run-file-ready",
      "run-rows-ready-file-db",
      "run-between-targets",
      "run-sigterm",
      "run-interrupt",
      "run-mid-swap-aside",
      "run-delta-before-commit",
      ...(LAKE_URL ? ["run-extract-before-manifest"] : []),
   ]) {
      expect(await publish(id, "1.0.0", 60)).toBe(200);
   }
   // The previous good build, which the interrupted one partly replaces.
   for (const id of [
      "run-between-targets",
      "run-mid-swap-aside",
      "run-delta-before-commit",
      ...(LAKE_URL ? ["run-extract-before-manifest"] : []),
   ]) {
      const first = await startBuild(id);
      expect(await settleBuild(id, first.id!)).toBe("MANIFEST_FILE_READY");
   }
   asideBefore = await fileDbValue("aside_t");
   await server.stop();
   if (STORE_ON_POSTGRES) {
      // The server used the Postgres store it was given, not publisher.db.
      const { Client } = await import("pg");
      const client = new Client({
         connectionString: store.PUBLISHER_STORE_POSTGRES_URL,
      });
      await client.connect();
      try {
         const { rows } = await client.query(
            "SELECT count(*)::int AS n FROM versions",
         );
         expect(rows[0].n).toBeGreaterThan(0);
      } finally {
         await client.end();
      }
   }
   for (const [name, n] of UNVERSIONED) layDownUnversionedTree(name, n);

   // ---- One held boot per boundary; each also recovers from the last. ----
   let previous: Boundary | undefined;
   const crashed = new AbortController();
   for (const boundary of boundaries) {
      await bumpDeltaWatermark();
      await server.start(boundary.id);
      if (previous) bootLoadErrors[previous.id] = [...server.loadErrors];
      try {
         if (previous)
            seen[previous.id] = (await previous.observe()) as Observed;
      } catch (error) {
         failures[previous!.id] = String(error);
      }
      fs.writeFileSync(armFile, "");
      // The request never answers at a boundary that is reached; one that
      // does answer says why it was not (see the reachability test).
      boundary
         .trigger(crashed.signal)
         .then(async (answered) => {
            answers[boundary.id] =
               answered instanceof Response
                  ? `${answered.status} ${(await answered.text()).slice(0, 300)} | ${server.log.slice(-1200)}`
                  : String(answered);
         })
         .catch(() => {});
      reached[boundary.id] = await server.held(boundary.id, 60_000);
      fs.rmSync(armFile, { force: true });
      // CRASH_MATRIX_LOG_DIR keeps each held server's output, to read why a
      // boundary was not reached.
      if (process.env.CRASH_MATRIX_LOG_DIR) {
         fs.mkdirSync(process.env.CRASH_MATRIX_LOG_DIR, { recursive: true });
         fs.writeFileSync(
            path.join(process.env.CRASH_MATRIX_LOG_DIR, `${boundary.id}.log`),
            server.log,
         );
      }
      if (boundary.end) {
         const began = Date.now();
         await (boundary.end === "SIGTERM"
            ? server.stop()
            : server.interrupt());
         stops[boundary.id] = {
            ms: Date.now() - began,
            log: server.log,
            exitCode: server.exitCode,
            exitSignal: server.exitSignal,
         };
      } else {
         await server.kill();
      }
      previous = boundary;
   }
   await bumpDeltaWatermark();
   await server.start();
   bootLoadErrors[previous!.id] = [...server.loadErrors];
   try {
      seen[previous!.id] = (await previous!.observe()) as Observed;
   } catch (error) {
      failures[previous!.id] = String(error);
   }

   if (process.env.CRASH_MATRIX_LOG_DIR) {
      fs.writeFileSync(
         path.join(process.env.CRASH_MATRIX_LOG_DIR, "observations.json"),
         JSON.stringify({ seen, bootLoadErrors, reached }, null, 2),
      );
   }

   // ---- After every boundary: the root against the catalog. ----
   const versions: Record<string, string[]> = {};
   const names = new Set<string>();
   for (const boundary of boundaries) {
      names.add(
         boundary.id.startsWith("run-")
            ? boundary.id
            : (
                 {
                    "publish-staged": "pub-staged",
                    "publish-placed": "pub-placed",
                    "publish-committed": "pub-committed",
                    "publish-before-description": "pub-desc",
                    "publish-legacy-held": "legacy-held",
                    "publish-committed-legacy": "legacy-committed",
                    "publish-legacy-dropped": "legacy-dropped",
                    "delete-version-row": "del-version",
                    "delete-last-version-row": "del-last",
                    "delete-package-row": "del-package",
                 } as Record<string, string>
              )[boundary.id],
      );
   }
   const orphans: string[] = [];
   for (const name of names) {
      const listed = await listVersions(name);
      versions[name] = listed.ids;
      for (const dir of entries(path.join(envDir(), name))) {
         if (
            /^\d/.test(dir) &&
            !listed.ids.some((id) => id.startsWith(dir.split("+")[0]))
         ) {
            orphans.push(`${name}/${dir}`);
         }
      }
   }
   finalState = {
      versions,
      staging: entries(path.join(envDir(), ".staging")),
      legacy: entries(path.join(envDir(), ".legacy")),
      orphans,
   };
}, 1_800_000);

afterAll(async () => {
   await server?.kill();
   for (const dir of [root, srcRoot]) {
      if (dir) fs.rmSync(dir, { recursive: true, force: true });
   }
   if (databases.length > 0) {
      const { Client } = await import("pg");
      const admin = new Client({ connectionString: LAKE_URL });
      try {
         await admin.connect();
         for (const name of databases) {
            await admin
               .query(`DROP DATABASE IF EXISTS ${name} WITH (FORCE)`)
               .catch(() => {});
         }
      } catch {
         // Best-effort: a teardown that cannot reach the server leaves them.
      } finally {
         await admin.end().catch(() => {});
      }
   }
});

// ---------------------------------------------------------------------------
// The oracle

describe("crash matrix: reachability", () => {
   it("holds a real server at every listed boundary", () => {
      const missed = boundaries
         .filter((b) => !reached[b.id])
         .map((b) => `${b.id}: ${answers[b.id] ?? "no answer"}`);
      expect(missed).toEqual([]);
      expect(Object.keys(reached).length).toBe(boundaries.length);
   });

   it("observed the recovery of every boundary without a harness error", () => {
      expect(failures).toEqual({});
      expect(Object.keys(seen).sort()).toEqual(
         boundaries.map((b) => b.id).sort(),
      );
   });
});

describe("crash matrix: publish", () => {
   it.each(["publish-staged", "publish-placed"])(
      "%s: nothing half-made survives, and the retry publishes it",
      (id) => {
         const s = seen[id];
         expect(s.versions.status).toBe(404);
         expect(s.disk).toEqual({ folders: [], staging: [], legacy: [] });
         expect(s.served).toBeLessThan(0);
         expect(s.retry).toBe(200);
         expect(s.retried).toBe(id === "publish-staged" ? 11 : 12);
         if (id === "publish-staged") expect(s.again).toBe(200);
      },
   );

   it("publish-committed: the version is kept and serves, and the same publish again is a no-op", () => {
      const s = seen["publish-committed"];
      expect(s.versions).toEqual({
         status: 200,
         ids: ["1.0.0"],
         latest: "1.0.0",
      });
      expect(s.disk).toEqual({ folders: ["1.0.0"], staging: [], legacy: [] });
      expect(s.served).toBe(13);
      expect(s.retry).toBe(200);
      expect(s.versionsAfterRetry).toEqual(s.versions);
      expect(s.descriptionAfterRetry).toBe("described");
   });

   it("publish-before-description: the version is committed and a retry applies the description", () => {
      const s = seen["publish-before-description"];
      expect(s.versions.ids).toEqual(["1.0.0", "1.1.0"]);
      expect(s.versions.latest).toBe("1.1.0");
      expect(s.served).toBe(22);
      expect(s.retry).toBe(200);
      expect(s.versionsAfterRetry).toEqual(s.versions);
      expect(s.descriptionAfterRetry).toBe("new description");
   });

   // F11: the description used to be a separate write after commitPublish.
   it("publish-before-description (F11): the committed version's description is what the package reads after the crash", () => {
      const s = seen["publish-before-description"];
      expect(s.description).toBe("new description");
   });

   it("publish-legacy-held: the unversioned tree is put back, whole, and the retry versions it", () => {
      const s = seen["publish-legacy-held"];
      expect(s.versions).toEqual({ status: 200, ids: [], latest: null });
      expect(s.disk.legacy).toEqual([]);
      expect(s.disk.staging).toEqual([]);
      expect(s.disk.folders).toEqual(["model.malloy", "publisher.json"]);
      expect(s.served).toBe(30);
      expect(s.description).toBe("unversioned description");
      expect(s.retry).toBe(200);
      expect(s.retried).toBe(31);
      expect(s.versionsAfterRetry.ids).toEqual(["1.0.0"]);
      expect(s.diskAfterRetry).toEqual({
         folders: ["1.0.0"],
         staging: [],
         legacy: [],
      });
   });

   it.each(["publish-committed-legacy", "publish-legacy-dropped"])(
      "%s: the version is kept, the held tree is gone, and the same publish again is a no-op",
      (id) => {
         const s = seen[id];
         expect(s.versions.ids).toEqual(["1.0.0"]);
         expect(s.versions.latest).toBe("1.0.0");
         expect(s.disk).toEqual({
            folders: ["1.0.0"],
            staging: [],
            legacy: [],
         });
         expect(s.served).toBe(id === "publish-committed-legacy" ? 32 : 33);
         expect(s.retry).toBe(200);
      },
   );
});

describe("crash matrix: delete", () => {
   it("delete-version-row: the deleted version stays deleted and its folder is cleaned", () => {
      const s = seen["delete-version-row"];
      expect(s.versions.ids).toEqual(["1.1.0"]);
      expect(s.disk.folders).toEqual(["1.1.0"]);
      expect(s.deletedServes).toBeLessThan(0);
      expect(s.keptServes).toBe(42);
      expect(s.retryStatus).toBe(404);
   });

   it("delete-package-row: the package stays deleted, and can be published again", () => {
      const s = seen["delete-package-row"];
      expect(s.versions.status).toBe(404);
      expect(s.served).toBeLessThan(0);
      expect(s.disk.staging).toEqual([]);
      expect(s.retryStatus).toBe(404);
      expect(s.republished).toBe(200);
      expect(s.servedAfter).toBe(52);
   });
});

describe("crash matrix: the boot after each boundary", () => {
   it("loads every package the boundary left", () => {
      for (const boundary of boundaries) {
         expect([boundary.id, bootLoadErrors[boundary.id]]).toEqual([
            boundary.id,
            [],
         ]);
      }
   });

   // F13 (fixed): the last version row and the package row are deleted in
   // one transaction, so a crash after the delete leaves no package with no
   // versions, and the boot sweeps its folder.
   it("delete-last-version-row (F13): the package is gone, its folder swept, and the boot reports no error", () => {
      expect(bootLoadErrors["delete-last-version-row"]).toEqual([]);
      const s = seen["delete-last-version-row"];
      expect(s.package).toBe(404);
      expect(s.disk.folders).toEqual([]);
   });
});

describe("crash matrix: run", () => {
   it.each(["run-pending", "run-rows-ready", "run-rows-ready-file-db"])(
      "%s: the interrupted run is FAILED and the slot is free",
      (id) => {
         const s = seen[id];
         expect(s.interrupted.map((r) => r.status)).toContain("FAILED");
         expect(s.error).toContain("Interrupted");
         expect(s.rebuildStatus).toBe(201);
         expect(s.rebuilt).toBe("MANIFEST_FILE_READY");
         expect(s.served).toBe(60);
      },
   );

   // F10 (fixed): a crash between MANIFEST_ROWS_READY and MANIFEST_FILE_READY
   // fails the run at the next open. Its table sits at the author's `name=`,
   // and its manifest names it, so the reclaim of swept runs the package's
   // load starts drops it (Reclaimer.reclaimSweptRunTables): no committed
   // run names it.
   it("run-rows-ready-file-db (F10): the interrupted run's tables are reclaimed", () => {
      const s = seen["run-rows-ready-file-db"];
      expect(s.tables).toEqual([]);
   });

   it("run-file-ready: a run that reached MANIFEST_FILE_READY stays so, and the next build is accepted", () => {
      const s = seen["run-file-ready"];
      expect(s.interrupted.map((r) => r.status)).toContain(
         "MANIFEST_FILE_READY",
      );
      expect(s.rebuildStatus).toBe(201);
      expect(s.rebuilt).toBe("MANIFEST_FILE_READY");
      expect(s.served).toBe(60);
   });
});

describe("crash matrix: a run interrupted part way", () => {
   it("run-between-targets: the run is FAILED as interrupted and retryable, its swapped target serves its rows while the next serves the previous build's, and a retry makes them one build again", () => {
      const s = seen["run-between-targets"];
      expect(s.run).toMatchObject({
         status: "FAILED",
         error: "Interrupted: the server restarted during this run",
         metadata: { errorCode: "RUN_INTERRUPTED", errorRetryable: true },
      });
      // docs/local-state.md, "What a name serves after an interrupted run":
      // the first target was swapped before the kill, the second never was.
      expect(typeof s.values.a).toBe("number");
      expect(typeof s.values.b).toBe("number");
      expect(s.values.a).not.toBe(s.values.b);
      expect(s.rebuildStatus).toBe(201);
      expect(s.rebuilt).toBe("MANIFEST_FILE_READY");
      expect(s.valuesAfterRetry.a).toBe(s.valuesAfterRetry.b);
   });

   // On Windows a child process cannot be sent SIGTERM: kill() ends it at
   // once, as SIGKILL does, so no shutdown runs and the next boot's sweep
   // records the run (FAILED, RUN_INTERRUPTED, retryable) instead.
   it.skipIf(process.platform === "win32")(
      "run-sigterm: the shutdown interrupts the run, records it FAILED as interrupted and retryable, and exits with nothing left running",
      () => {
         const s = seen["run-sigterm"];
         expect(s.run).toMatchObject({
            status: "FAILED",
            // Recorded by the shutdown itself, not by the next boot's sweep.
            error: "Interrupted: the server shut down",
            metadata: { errorCode: "RUN_INTERRUPTED", errorRetryable: true },
         });
         expect(s.stop.log).toContain(
            "Shutdown: interrupted the materialization runs in flight",
         );
         expect(s.stop.log).not.toContain("had not unwound");
         expect(s.stop.log).toContain("Publisher's own database closed");
         // It exited on its own, within shutdown.runCancelSeconds, never by
         // the spec's SIGKILL backstop (15 s).
         expect(s.stop.ms).toBeLessThan(12_000);
      },
   );

   /** What Ctrl+C's shutdown left: the same as SIGTERM's. */
   function expectInterruptedByShutdown(
      signal: string,
      end: { exitCode: number | null; exitSignal: string | null },
   ): void {
      const s = seen["run-interrupt"];
      expect(s.run).toMatchObject({
         status: "FAILED",
         // Recorded by the shutdown itself, not by the next boot's sweep.
         error: "Interrupted: the server shut down",
         metadata: { errorCode: "RUN_INTERRUPTED", errorRetryable: true },
      });
      expect(s.stop.log).toContain(`========== ${signal} RECEIVED ==========`);
      expect(s.stop.log).toContain(
         "Shutdown: interrupted the materialization runs in flight",
      );
      expect(s.stop.log).not.toContain("had not unwound");
      // The repeated signal was the same keypress: no forced exit.
      expect(s.stop.log).not.toContain("exiting at once");
      expect(s.stop.log).toContain("Publisher's own database closed");
      expect(s.stop.ms).toBeLessThan(12_000);
      // Ended by the interrupt itself, after the shutdown, so a shell or
      // service manager reads it as before: death by SIGINT on POSIX.
      expect({
         exitCode: s.stop.exitCode,
         exitSignal: s.stop.exitSignal,
      }).toEqual(end);
   }

   it.skipIf(process.platform === "win32")(
      "run-interrupt (SIGINT, twice as npm forwards it): the shutdown interrupts the run and records it FAILED as interrupted and retryable",
      () =>
         expectInterruptedByShutdown("SIGINT", {
            exitCode: null,
            exitSignal: "SIGINT",
         }),
   );

   // SIGBREAK is Ctrl+Break, which only Windows has. An emulation: the
   // preload emits the event in the process, so this proves the handler and
   // the shutdown, not that the runtime turns a console Ctrl+Break into it.
   it.skipIf(process.platform !== "win32")(
      "run-interrupt (SIGBREAK): the shutdown interrupts the run and records it FAILED as interrupted and retryable",
      () =>
         expectInterruptedByShutdown("SIGBREAK", {
            exitCode: 149,
            exitSignal: null,
         }),
   );
});

describe("crash matrix: a run's recorded targets", () => {
   it("run-mid-swap-aside: the previous table is put back under its name, never the cut-short build's, and the staging table is dropped", () => {
      const s = seen["run-mid-swap-aside"];
      expect(s.run).toMatchObject({
         status: "FAILED",
         metadata: { errorCode: "RUN_INTERRUPTED", errorRetryable: true },
      });
      expect(typeof asideBefore).toBe("number");
      // docs/local-state.md: restored, not rolled forward.
      expect(s.servedValue).toBe(asideBefore);
      // And served: the server answers from it, not live, before any
      // rebuild (the package's load, before the repair, left it unbound).
      expect(s.queriedValue).toBe(asideBefore);
      expect(s.targets.map((t) => [t.kind, t.phase])).toEqual([
         ["stored", "failed"],
      ]);
      expect(s.tables).toEqual(["aside_t"]);
      expect(s.rebuildStatus).toBe(201);
      expect(s.rebuilt).toBe("MANIFEST_FILE_READY");
   });

   it("run-delta-before-commit: the delta's range was recorded before its statement, the table is as before, and the retry's delta writes no key twice", () => {
      const s = seen["run-delta-before-commit"];
      expect(s.run).toMatchObject({
         status: "FAILED",
         metadata: { errorCode: "RUN_INTERRUPTED", errorRetryable: true },
      });
      expect(s.targets).toHaveLength(1);
      expect(s.targets[0]).toMatchObject({ kind: "stored", phase: "failed" });
      expect(s.targets[0].deltaRange).toBeDefined();
      expect(s.targets[0].generation).toBeGreaterThan(1);
      const before = s.deltaBefore as {
         n: number;
         keys: number;
         newest: number;
      };
      const after = s.deltaAfter as { n: number; keys: number; newest: number };
      expect([before.n, before.keys]).toEqual([1, 1]);
      expect(s.rebuilt).toBe("MANIFEST_FILE_READY");
      // The retry's delta advanced the table, and holds its key once.
      expect([after.n, after.keys]).toEqual([1, 1]);
      expect(after.newest).toBeGreaterThan(before.newest);
      expect(after.newest).toBe(s.deltaWatermark);
   });

   it.skipIf(!LAKE_URL)(
      "run-extract-before-manifest: the written generation is recorded on the interrupted run, and the retry commits a later one",
      () => {
         const s = seen["run-extract-before-manifest"];
         expect(s.run).toMatchObject({
            status: "FAILED",
            metadata: { errorCode: "RUN_INTERRUPTED", errorRetryable: true },
         });
         expect(s.targets.map((t) => [t.kind, t.phase])).toEqual([
            ["extract", "swapped"],
         ]);
         expect(s.rebuilt).toBe("MANIFEST_FILE_READY");
         expect(s.retriedGeneration).toBeGreaterThan(s.targets[0].generation!);
      },
   );
});

describe("crash matrix: the root after every boundary", () => {
   it("has an empty .staging/ and .legacy/", () => {
      expect(finalState?.staging).toEqual([]);
      expect(finalState?.legacy).toEqual([]);
   });

   it("has no version folder without a catalog row", () => {
      expect(finalState?.orphans).toEqual([]);
   });
});

// ---------------------------------------------------------------------------
// Two runners on one warehouse: a host re-sends a build whose swap one
// runner cut short to another runner, which shares the build's staging name
// (it depends only on the address and generation) and none of the first
// runner's locks. Runner A cuts a two-rename swap after its second rename
// (crash_matrix/hold_preload.ts, `race-cut`) and dies; runner B takes the
// re-send; A restarts and repairs. Each case interleaves A's repair with B's
// build at one point (the preload's pauses), on a Postgres warehouse both
// reach. Needs PUBLISHER_TEST_POSTGRES_URL.

describe.skipIf(!LAKE_URL)("crash matrix: two runners on one warehouse", () => {
   const RACE_ENV = "race-env";
   const roots: string[] = [];
   let a: Server;
   let b: Server;
   let warehouseDb = "";
   const armOf = new Map<Server, string>();

   /**
    * Start `s` with its Postgres swaps renaming aside, as a warehouse whose
    * DDL is not transactional (crash_matrix/hold_preload.ts).
    */
   const startOn = (
      s: Server,
      hold?: string,
      extra: Record<string, string> = {},
   ) => s.start(hold, { CRASH_RENAME_ASIDE: "1", ...extra });

   const raceApi = (s: Server) =>
      `${s.baseUrl}/api/v0/environments/${RACE_ENV}/packages/race`;

   async function admin(sql: string): Promise<void> {
      const { Client } = await import("pg");
      const c = new Client({ connectionString: LAKE_URL });
      await c.connect();
      try {
         await c.query(sql);
      } finally {
         await c.end();
      }
   }

   function runnerRoot(name: string): string {
      const dir = fs.realpathSync(
         fs.mkdtempSync(path.join(os.tmpdir(), `crash-race-${name}-`)),
      );
      roots.push(dir);
      const url = new URL(LAKE_URL!);
      // An environment is made with a package: an anchor that builds nothing.
      const anchor = fs.mkdtempSync(path.join(dir, "anchor-"));
      fs.writeFileSync(
         path.join(anchor, "publisher.json"),
         JSON.stringify({ name: "anchor", version: "1.0.0" }),
      );
      fs.writeFileSync(
         path.join(anchor, "anchor.malloy"),
         'source: anchor is duckdb.sql("SELECT 1 as n")\n',
      );
      fs.writeFileSync(
         path.join(dir, "publisher.config.json"),
         JSON.stringify({
            frozenConfig: false,
            environments: [
               {
                  name: RACE_ENV,
                  packages: [{ name: "anchor", location: anchor }],
                  connections: [
                     {
                        name: "pgwh",
                        type: "postgres",
                        postgresConnection: {
                           host: url.hostname,
                           port: Number(url.port || 5432),
                           userName: decodeURIComponent(url.username),
                           password: decodeURIComponent(url.password),
                           databaseName: warehouseDb,
                        },
                     },
                  ],
               },
            ],
         }),
      );
      return dir;
   }

   async function publishRace(s: Server): Promise<void> {
      const dir = fs.mkdtempSync(path.join(os.tmpdir(), "crash-race-pkg-"));
      roots.push(dir);
      fs.writeFileSync(
         path.join(dir, "publisher.json"),
         JSON.stringify({ name: "race", version: "1.0.0" }),
      );
      fs.writeFileSync(
         path.join(dir, "model.malloy"),
         [
            "##! experimental.persistence",
            'source: base is pgwh.sql("SELECT random() AS r")',
            "#(materialize)",
            "source: cut is base -> { select: r }",
            "",
         ].join("\n"),
      );
      const res = await fetch(
         `${s.baseUrl}/api/v0/environments/${RACE_ENV}/packages`,
         {
            method: "POST",
            headers: json,
            body: JSON.stringify({ name: "race", location: dir }),
         },
      );
      expect([res.status, await res.text()]).toEqual([200, expect.anything()]);
   }

   /** A host's build of `cut` into `table` at `generation` on `s`: its run's id. */
   async function hostBuild(
      s: Server,
      table: string,
      generation: number,
   ): Promise<string> {
      const plan = (await (await fetch(`${raceApi(s)}/build-plan`)).json()) as {
         sources: Record<
            string,
            { name: string; sourceID: string; sourceEntityId: string }
         >;
      };
      const cut = Object.values(plan.sources).find((p) => p.name === "cut")!;
      const res = await fetch(`${raceApi(s)}/materializations`, {
         method: "POST",
         headers: json,
         body: JSON.stringify({
            buildInstructions: {
               sources: [
                  {
                     sourceID: cut.sourceID,
                     sourceEntityId: cut.sourceEntityId,
                     materializedTableId: `mt-${table}`,
                     generation,
                     physicalTableName: table,
                     realization: "COPY",
                  },
               ],
            },
         }),
      });
      const body = (await res.json()) as { id?: string; message?: string };
      if (!body.id)
         throw new Error(`build refused: ${res.status} ${body.message}`);
      return body.id;
   }

   async function settled(s: Server, id: string): Promise<string> {
      let status = "";
      let body: { status: string } = { status };
      await pollUntil(
         async () => {
            body = (await (
               await fetch(`${raceApi(s)}/materializations/${id}`)
            ).json()) as { status: string };
            status = body.status;
            return ["MANIFEST_FILE_READY", "FAILED", "CANCELLED"].includes(
               status,
            );
         },
         120_000,
         250,
      );
      // A failure names its reason in the test's output.
      if (status === "FAILED") {
         process.stderr.write(`RACE_RUN_FAILED ${JSON.stringify(body)}\n`);
      }
      return status;
   }

   async function warehouse(sql: string): Promise<Record<string, unknown>[]> {
      const { Client } = await import("pg");
      const url = new URL(LAKE_URL!);
      url.pathname = `/${warehouseDb}`;
      const c = new Client({ connectionString: url.toString() });
      await c.connect();
      try {
         return (await c.query(sql)).rows;
      } catch {
         return [];
      } finally {
         await c.end();
      }
   }

   const valueOf = async (table: string) =>
      (await warehouse(`SELECT r FROM "${table}"`))[0]?.r;
   const tablesLike = async (prefix: string) =>
      (
         await warehouse(
            `SELECT tablename FROM pg_tables WHERE schemaname = 'public' AND tablename LIKE '${prefix}%' ORDER BY 1`,
         )
      ).map((r) => r.tablename);

   const release = (s: Server, point: string) =>
      fs.writeFileSync(`${armOf.get(s)}.release-${point}`, "");

   /** The manifest entry run `id` on `s` committed for `table`. */
   async function entryOf(
      s: Server,
      id: string,
      table: string,
   ): Promise<Record<string, unknown> | undefined> {
      const run = (await (
         await fetch(`${raceApi(s)}/materializations/${id}`)
      ).json()) as {
         manifest?: { entries?: Record<string, Record<string, unknown>> };
      };
      return Object.values(run.manifest?.entries ?? {}).find(
         (e) => e.physicalTableName === table,
      );
   }

   /** The targets run `id` on `s` recorded. */
   async function targetsOf(
      s: Server,
      id: string,
   ): Promise<{ phase: string; owes?: string[]; stagingTableName?: string }[]> {
      return (
         (
            (await (
               await fetch(`${raceApi(s)}/materializations/${id}`)
            ).json()) as { targets?: [] }
         ).targets ?? []
      );
   }

   /** Runner A builds `table` (generation 1), then cuts the swap of generation 2 and dies. */
   async function cutOnA(table: string): Promise<{
      before: unknown;
      cut: unknown;
      first: Record<string, unknown>;
   }> {
      const firstId = await hostBuild(a, table, 1);
      expect(await settled(a, firstId)).toBe("MANIFEST_FILE_READY");
      const first = (await entryOf(a, firstId, table))!;
      const before = await valueOf(table);
      await a.stop();
      await startOn(a, "race-cut");
      fs.writeFileSync(armOf.get(a)!, "");
      void hostBuild(a, table, 2).catch(() => {});
      expect(await a.held("race-cut", 60_000)).toBe(true);
      fs.rmSync(armOf.get(a)!, { force: true });
      await a.kill();
      return { before, cut: await valueOf(table), first };
   }

   /**
    * A host's build on `s` of another table, whose plan derivation repairs
    * the package's swept runs first (a host-built version takes no auto-run).
    */
   let kicks = 0;
   const autoRun = (s: Server) => hostBuild(s, "race_kick_t", ++kicks);

   beforeAll(async () => {
      warehouseDb = `crash_race_${Date.now()}`;
      await admin(`CREATE DATABASE ${warehouseDb}`);
      const rootA = runnerRoot("a");
      const rootB = runnerRoot("b");
      a = new Server(
         rootA,
         path.join(rootA, ".crash-arm"),
         await storeEnv("race_a"),
      );
      b = new Server(
         rootB,
         path.join(rootB, ".crash-arm"),
         await storeEnv("race_b"),
      );
      armOf.set(a, path.join(rootA, ".crash-arm"));
      armOf.set(b, path.join(rootB, ".crash-arm"));
      await startOn(a);
      await startOn(b, undefined, {
         CRASH_PAUSE_AT:
            "b-before-swap,b-after-start-drop:race2_t,b-after-start-drop:race6_t",
      });
      await publishRace(a);
      await publishRace(b);
   }, 300_000);

   const POINTS = [
      "b-before-swap",
      "b-after-start-drop:race2_t",
      "b-after-start-drop:race6_t",
      "a-in-repair:race2_t",
      "a-in-repair:race5_t",
      "a-in-repair:race6_t",
   ];
   // Each case starts with every pause armed again.
   beforeEach(() => {
      for (const s of [a, b]) {
         for (const point of POINTS) {
            fs.rmSync(`${armOf.get(s)}.release-${point}`, { force: true });
         }
      }
   });

   // A case that fails part way leaves no runner stopped at a pause.
   afterEach(() => {
      for (const s of [a, b]) {
         for (const point of POINTS) {
            if (armOf.get(s)) release(s, point);
         }
      }
   });

   afterAll(async () => {
      await a?.kill();
      await b?.kill();
      if (warehouseDb) {
         await admin(
            `DROP DATABASE IF EXISTS ${warehouseDb} WITH (FORCE)`,
         ).catch(() => {});
      }
      for (const dir of roots) fs.rmSync(dir, { recursive: true, force: true });
   });

   it("A's repair changes nothing of a host's table, not even the staging table B is building under the same name: B swaps in and commits, and the previous build stays until it does", async () => {
      const { before, cut } = await cutOnA("race1_t");
      expect(typeof before).toBe("number");
      expect(cut).not.toBe(before);
      // B takes the re-send: it settles the cut (the backup back over A's
      // uncommitted build), builds under the shared staging name, and stops
      // before its swap.
      const resend = hostBuild(b, "race1_t", 2);
      expect(await b.held("b-before-swap", 60_000)).toBe(true);
      expect(await valueOf("race1_t")).toBe(before);
      expect(b.log).toContain(
         "Put back the table a cut-short swap had moved aside",
      );
      // A restarts; a run of its own repairs the swept run first, and only
      // records what it finds.
      await startOn(a);
      expect(await settled(a, await autoRun(a))).toBe("MANIFEST_FILE_READY");
      // The previous good build still serves, and B's staging table stands,
      // reported owed on A's interrupted run.
      expect(await valueOf("race1_t")).toBe(before);
      const cutRun = (await (
         await fetch(`${raceApi(a)}/materializations`)
      ).json()) as {
         id: string;
         status: string;
      }[];
      const interrupted = cutRun.find((r) => r.status === "FAILED")!;
      const [owed] = await targetsOf(a, interrupted.id);
      expect(owed.owes).toEqual([owed.stagingTableName!]);
      expect(
         (await tablesLike("race1_t_")).filter((t) => /g002$/.test(String(t))),
      ).toHaveLength(1);
      release(b, "b-before-swap");
      expect(await settled(b, await resend)).toBe("MANIFEST_FILE_READY");
      const built = await valueOf("race1_t");
      expect(typeof built).toBe("number");
      expect([before, cut]).not.toContain(built);
      // Nothing of either run is left.
      expect(await settled(a, await autoRun(a))).toBe("MANIFEST_FILE_READY");
      expect(await tablesLike("race1_t")).toEqual(["race1_t"]);
   }, 600_000);

   /**
    * A's repair and B's re-send of the same cut, interleaved: A's repair
    * holds as it reads the cut's backup, B's re-send settles the cut and
    * holds after its first drop of the staging name, and then `first` is
    * released before the other. Either way only B changes the table: the
    * name is never empty, B commits its build, and A records what it found.
    */
   async function interleaved(table: string, first: "a" | "b") {
      await a.stop();
      await startOn(a);
      const { before, cut } = await cutOnA(table);
      await startOn(a, undefined, { CRASH_PAUSE_AT: `a-in-repair:${table}` });
      const repairing = autoRun(a);
      expect(await a.held(`a-in-repair:${table}`, 60_000)).toBe(true);
      const resend = hostBuild(b, table, 2);
      expect(await b.held(`b-after-start-drop:${table}`, 60_000)).toBe(true);
      // B put the backup back over A's uncommitted build: never empty.
      expect(await valueOf(table)).toBe(before);
      const finishB = async () => {
         release(b, `b-after-start-drop:${table}`);
         expect(await settled(b, await resend)).toBe("MANIFEST_FILE_READY");
      };
      const finishA = async () => {
         release(a, `a-in-repair:${table}`);
         expect(await settled(a, await repairing)).toBe("MANIFEST_FILE_READY");
      };
      if (first === "a") {
         await finishA();
         expect(await valueOf(table)).toBe(before);
         await finishB();
      } else {
         await finishB();
         await finishA();
      }
      const built = await valueOf(table);
      expect(typeof built).toBe("number");
      expect([before, cut]).not.toContain(built);
      // A's repair changed nothing, and nothing of either run is left.
      expect(a.log).not.toContain("Put back the table");
      expect(await tablesLike(table)).toEqual([table]);
   }

   it("A's repair, released before B's re-send, changes nothing: B settles the cut, builds and commits, and the name is never empty", async () => {
      await interleaved("race2_t", "a");
   }, 600_000);

   it("A's repair, released after B's re-send commits, changes nothing: B's build serves, and the name is never empty", async () => {
      await interleaved("race6_t", "b");
   }, 600_000);

   it("A's repair, reaching the table after B's re-send settled and committed it, never parks or empties B's committed build", async () => {
      await a.stop();
      await startOn(a);
      const { before, cut } = await cutOnA("race5_t");
      await startOn(a, undefined, { CRASH_PAUSE_AT: "a-in-repair:race5_t" });
      const repairing = autoRun(a);
      expect(await a.held("a-in-repair:race5_t", 60_000)).toBe(true);
      const id = await hostBuild(b, "race5_t", 2);
      expect(await settled(b, id)).toBe("MANIFEST_FILE_READY");
      const built = await valueOf("race5_t");
      expect([before, cut, undefined]).not.toContain(built);
      release(a, "a-in-repair:race5_t");
      expect(await settled(a, await repairing)).toBe("MANIFEST_FILE_READY");
      expect(await valueOf("race5_t")).toBe(built);
      expect(await tablesLike("race5_t")).toEqual(["race5_t"]);
      // The host's re-send of the same build is then the build already done.
      const again = await hostBuild(b, "race5_t", 2);
      expect(await settled(b, again)).toBe("MANIFEST_FILE_READY");
      expect((await entryOf(b, again, "race5_t"))?.reused).toBe(
         "already_built",
      );
      expect(await valueOf("race5_t")).toBe(built);
   }, 600_000);

   it("a cut at generation 2 is settled by the host's re-send at generation 3: the uncommitted cut build is never served, nothing of the cut is left, and the name is never empty", async () => {
      await a.stop();
      await startOn(a);
      const { before, cut } = await cutOnA("race7_t");
      // A restarts, and its repair only records the cut.
      await startOn(a);
      expect(await settled(a, await autoRun(a))).toBe("MANIFEST_FILE_READY");
      expect(await valueOf("race7_t")).toBe(cut);
      // The host has moved on: it sends generation 3, to B.
      const id = await hostBuild(b, "race7_t", 3);
      expect(await settled(b, id)).toBe("MANIFEST_FILE_READY");
      // A's backup is settled, not left beside the name: a build that only
      // swapped over the cut would leave it.
      const built = await valueOf("race7_t");
      expect([before, cut, undefined]).not.toContain(built);
      expect(await tablesLike("race7_t")).toEqual(["race7_t"]);
   }, 600_000);

   it("one runner: a re-send after its own cut-short swap builds once its repair has put the previous build back, adopts nothing, and leaves nothing", async () => {
      await a.stop();
      await startOn(a);
      const { before, cut } = await cutOnA("race3_t");
      expect(cut).not.toBe(before);
      await startOn(a);
      // The re-send's own run records the swept run first (a host's tables
      // are only its re-send's to change), then settles the cut and builds.
      const firstId = await hostBuild(a, "race3_t", 2);
      expect(await settled(a, firstId)).toBe("MANIFEST_FILE_READY");
      expect((await entryOf(a, firstId, "race3_t"))?.reused).toBeUndefined();
      const built = await valueOf("race3_t");
      expect([before, cut]).not.toContain(built);
      expect(await tablesLike("race3_t")).toEqual(["race3_t"]);
      // The same re-send again is the build already done.
      const againId = await hostBuild(a, "race3_t", 2);
      expect(await settled(a, againId)).toBe("MANIFEST_FILE_READY");
      expect((await entryOf(a, againId, "race3_t"))?.reused).toBe(
         "already_built",
      );
      expect(await valueOf("race3_t")).toBe(built);
   }, 600_000);

   it("a host committed the cut-short build, which B's run store does not know: B's re-send reads the host's manifest, drops the older backup, and builds", async () => {
      await a.stop();
      await startOn(a);
      const { cut, first } = await cutOnA("race4_t");
      // The host committed generation 2, the build A swapped in, and binds
      // it on B: B's own store has no run that built it.
      const manifestDir = fs.mkdtempSync(
         path.join(os.tmpdir(), "crash-race-mf-"),
      );
      roots.push(manifestDir);
      const manifestPath = path.join(manifestDir, "manifest.json");
      fs.writeFileSync(
         manifestPath,
         JSON.stringify({
            entries: {
               [first.sourceEntityId as string]: { ...first, generation: 2 },
            },
         }),
      );
      const bind = await fetch(`${raceApi(b)}/versions/1.0.0/manifest`, {
         method: "PUT",
         headers: json,
         body: JSON.stringify({
            manifestLocation: pathToFileURL(manifestPath).href,
         }),
      });
      expect([bind.status, await bind.text()]).toEqual([
         200,
         expect.anything(),
      ]);
      const logFrom = b.log.length;
      const id = await hostBuild(b, "race4_t", 2);
      expect(await settled(b, id)).toBe("MANIFEST_FILE_READY");
      // The committed branch: the backup dropped, never put back.
      expect(b.log.slice(logFrom)).not.toContain(
         "Put back the table a cut-short swap had moved aside",
      );
      expect((await entryOf(b, id, "race4_t"))?.reused).toBeUndefined();
      // The backup is gone, never put back over the committed build.
      expect(await tablesLike("race4_t")).toEqual(["race4_t"]);
      expect(await valueOf("race4_t")).not.toBe(cut);
   }, 600_000);

   it("B's re-send stopped between parking the cut build and putting the backup back: B's next boot finishes the settle it recorded, and the name serves the previous build again", async () => {
      await a.stop();
      await startOn(a);
      const { before, cut } = await cutOnA("race8_t");
      expect(cut).not.toBe(before);
      // B takes the re-send, parks A's uncommitted build under its scratch
      // name and dies before the backup is renamed back: the name is empty.
      await b.kill();
      await startOn(b, "race-settle-parked");
      fs.writeFileSync(armOf.get(b)!, "");
      void hostBuild(b, "race8_t", 2).catch(() => {});
      expect(await b.held("race-settle-parked", 60_000)).toBe(true);
      fs.rmSync(armOf.get(b)!, { force: true });
      await b.kill();
      expect(await valueOf("race8_t")).toBeUndefined();
      // B restarts; a run of its own repairs the swept re-send first, and
      // finishes the settle its record names: the backup goes back under
      // the name and the parked build is dropped.
      await startOn(b);
      expect(await settled(b, await autoRun(b))).toBe("MANIFEST_FILE_READY");
      expect(await valueOf("race8_t")).toBe(before);
      expect(await tablesLike("race8_t")).toEqual(["race8_t"]);
      // The host's next re-send builds over it.
      const id = await hostBuild(b, "race8_t", 2);
      expect(await settled(b, id)).toBe("MANIFEST_FILE_READY");
      const built = await valueOf("race8_t");
      expect([before, cut, undefined]).not.toContain(built);
      expect(await tablesLike("race8_t")).toEqual(["race8_t"]);
   }, 600_000);
});
