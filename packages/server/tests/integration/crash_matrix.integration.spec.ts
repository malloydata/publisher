// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/// <reference types="bun-types" />

import {
   afterAll,
   beforeAll,
   describe,
   expect,
   it,
   setDefaultTimeout,
} from "bun:test";
import { type ChildProcess, spawn } from "child_process";
import fs from "fs";
import os from "os";
import path from "path";
import { fileURLToPath } from "url";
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
   /** The code the last {@link interrupt} ended the process with. */
   exitCode: number | null = null;
   /** The packages `/status` reported a load error for, once serving. */
   loadErrors: string[] = [];

   constructor(
      private root: string,
      private armFile: string,
   ) {}

   /** Start on the root, preloaded; with `hold`, to stop at that boundary. */
   async start(hold?: string): Promise<void> {
      const port = await getFreePort();
      const mcpPort = await getFreePort();
      this.baseUrl = `http://127.0.0.1:${port}`;
      this.exited = false;
      this.log = "";
      this.proc = spawn("bun", ["--preload", PRELOAD, "src/server.ts"], {
         cwd: SERVER_DIR,
         env: {
            ...inheritedEnv(),
            PUBLISHER_ROOT: this.root,
            PUBLISHER_HOST: "127.0.0.1",
            PUBLISHER_PORT: String(port),
            PUBLISHER_MCP_PORT: String(mcpPort),
            PUBLISHER_VERSION_PROMOTION: "on-publish",
            PUBLISHER_MCP_CONFIG_FILE_ENABLED: "false",
            // A DuckDB connection with a file needs a `setupSQL` to be valid.
            PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "true",
            CRASH_SEED_UNVERSIONED: `${ENV_NAME}:${UNVERSIONED.map(([name]) => name).join(",")}`,
            ...(hold
               ? {
                    CRASH_HOLD_AT: hold,
                    CRASH_ARM_FILE: this.armFile,
                    CRASH_INTERRUPT_FILE: interruptFile(this.root),
                 }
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
         proc.on("exit", (code) => {
            clearTimeout(backstop);
            this.exitCode = code;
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
      '#@ persist name="between_a"',
      "source: a is base -> { select: r }",
      '#@ persist name="between_b"',
      "source: b is a -> { select: r }",
   ],
   // A build statement that runs for minutes unless it is interrupted
   // (crash_matrix/hold_preload.ts finds it by its `range(…)`).
   "run-sigterm": [
      "##! experimental.persistence",
      'source: base is duckdb.sql("SELECT sum(range) AS n FROM range(987654321987)")',
      '#@ persist name="sigterm_summary"',
      "source: summary is base -> { group_by: n }",
   ],
   "run-interrupt": [
      "##! experimental.persistence",
      'source: base is duckdb.sql("SELECT sum(range) AS n FROM range(987654321987)")',
      '#@ persist name="interrupt_summary"',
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
            `#@ persist name="${fileDb ? FILE_DB_TABLE : "summary"}"`,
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
   stop: { ms: number; log: string; exitCode?: number | null };
}

/** A run's record, as the run routes answer it. */
interface RunRecord {
   id: string;
   status: string;
   error?: string | null;
   metadata?: Record<string, unknown> | null;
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
                        // `run-between-targets` builds in the same connection.
                        (t) => !t.startsWith("between_"),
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
   { ms: number; log: string; exitCode?: number | null }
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
               ],
            },
         ],
      }),
   );
   server = new Server(root, armFile);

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
   ]) {
      expect(await publish(id, "1.0.0", 60)).toBe(200);
   }
   // The previous good build, which the interrupted one partly replaces.
   const first = await startBuild("run-between-targets");
   expect(await settleBuild("run-between-targets", first.id!)).toBe(
      "MANIFEST_FILE_READY",
   );
   await server.stop();
   for (const [name, n] of UNVERSIONED) layDownUnversionedTree(name, n);

   // ---- One held boot per boundary; each also recovers from the last. ----
   let previous: Boundary | undefined;
   const crashed = new AbortController();
   for (const boundary of boundaries) {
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
         };
      } else {
         await server.kill();
      }
      previous = boundary;
   }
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
      exitCode: number,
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
      // The interrupt's own code, after the shutdown, so a shell still reads it as interrupted.
      expect(s.stop.exitCode).toBe(exitCode);
   }

   it.skipIf(process.platform === "win32")(
      "run-interrupt (SIGINT, twice as npm forwards it): the shutdown interrupts the run and records it FAILED as interrupted and retryable",
      () => expectInterruptedByShutdown("SIGINT", 130),
   );

   // SIGBREAK is Ctrl+Break, which only Windows has. An emulation: the
   // preload emits the event in the process, so this proves the handler and
   // the shutdown, not that the runtime turns a console Ctrl+Break into it.
   it.skipIf(process.platform !== "win32")(
      "run-interrupt (SIGBREAK): the shutdown interrupts the run and records it FAILED as interrupted and retryable",
      () => expectInterruptedByShutdown("SIGBREAK", 149),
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
