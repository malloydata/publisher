// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/// <reference types="bun-types" />

import type { Connection } from "@malloydata/malloy";
import {
   afterAll,
   afterEach,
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
import { Environment } from "../../src/service/environment/environment";
import { PUBLISHER_RUN_PROPERTY as RUN_PROPERTY } from "../../src/service/materialization/run/build_query_tag";
import {
   createScratch,
   type Dialect,
   discoverTargets,
   dropScratch,
   type Scratch,
   scratchName,
   WAREHOUSE_CONNECTION,
   type WarehouseTarget,
} from "../component/r4/conformance/warehouse/targets";
import { getFreePort, pollUntil } from "../harness/spawn_server";

/**
 * The crash matrix's rows on a real BigQuery and Snowflake: what the DuckDB
 * and Postgres rows (crash_matrix.integration.spec.ts,
 * crash_matrix_resume.integration.spec.ts) cannot show, because only a
 * remote warehouse keeps running a statement whose process died, and only a
 * warehouse whose DDL is not transactional swaps by two renames:
 *
 *  - **orphan**: a server killed while a stored table's build statement runs
 *    in the warehouse. On the next load the statement is found by the run's
 *    tag (a BigQuery job label, a Snowflake `QUERY_TAG`) and cancelled, no
 *    staging table is left, and the previous build still serves.
 *  - **aside**: killed between the two renames of a swap. The previous table
 *    is put back under the served name, never empty, and nothing of the
 *    cut-short build is left.
 *  - **sigterm**: stopped with SIGTERM while the build statement runs. The
 *    shutdown records the run FAILED `RUN_INTERRUPTED`, retryable, and its
 *    in-process cancel ends the statement in the warehouse.
 *  - **resume**: a standalone run of two targets killed while the second
 *    builds. The next boot resumes it once, keeps the first and commits.
 *
 * Opt-in: runs only with `WAREHOUSE_CRASH_MATRIX=1` and a warehouse's
 * credentials (conformance/warehouse/targets.ts names them), so a PR job that
 * holds BigQuery credentials for other suites never runs it. The workflow
 * `warehouse-conformance.yml` runs it nightly, on dispatch (`suites`), and on
 * a pull request carrying the `warehouse-crash-matrix` label.
 *
 * The seam is crash_matrix/warehouse_hold_preload.ts, preloaded into a real
 * server process: the warehouse driver's `runSQL`, where the statement text
 * says how far a build has got, and the run's target record. A slow build
 * statement (a JavaScript UDF that spins on BigQuery, `SYSTEM$WAIT` on
 * Snowflake, behind a view the model reads) keeps the statement running
 * until it is cancelled; the spec confirms in the warehouse that it is
 * running under the run's tag before it kills the server.
 *
 * Each dialect's run creates its own schema or dataset and drops it in
 * `afterAll`, failures included; any statement it saw running is cancelled
 * there too. Every table is a row or two.
 */

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const SERVER_DIR = path.resolve(__dirname, "../..");
const PRELOAD = path.join(
   __dirname,
   "crash_matrix",
   "warehouse_hold_preload.ts",
);
const ENV_NAME = "whcrash-env";
const ENABLED = process.env.WAREHOUSE_CRASH_MATRIX === "1";
const json = { "Content-Type": "application/json" };
/**
 * How long a slow build statement runs unless it is cancelled: long enough
 * that a row's own waits cannot outlast it, so a statement seen ended was
 * cancelled. A BigQuery JavaScript UDF may time out from about five minutes.
 */
const SLOW_SECONDS: Record<string, number> = { bigquery: 240, snowflake: 600 };

setDefaultTimeout(1_500_000);

function childEnv(extra: Record<string, string>): NodeJS.ProcessEnv {
   const env = { ...process.env };
   for (const key of Object.keys(env)) {
      if (
         key === "INITIALIZE_STORAGE" ||
         key === "PUBLISHER_INITIALIZE_STORAGE" ||
         key === "PUBLISHER_CONFIG" ||
         key === "PUBLISHER_CONFIG_PATH" ||
         key.startsWith("PUBLISHER_STORE_") ||
         key.startsWith("PUBLISHER_MATERIALIZATION_") ||
         key.startsWith("PUBLISHER_SHUTDOWN_") ||
         key.startsWith("CRASH_")
      ) {
         delete env[key];
      }
   }
   return { ...env, ...extra };
}

/** A server process on one root, preloaded with the warehouse holds. */
class Server {
   private proc: ChildProcess | undefined;
   private exited = false;
   log = "";
   /** Each `CRASH_HELD <point>` line seen on stderr, whole. */
   private heldLines = new Set<string>();
   private stderrTail = "";
   baseUrl = "";

   constructor(
      private readonly root: string,
      private readonly armFile: string,
      private readonly env: Record<string, string>,
   ) {}

   async start(hold?: string, opts: { resume?: boolean } = {}): Promise<void> {
      fs.rmSync(this.armFile, { force: true });
      const port = await getFreePort();
      const mcpPort = await getFreePort();
      this.baseUrl = `http://127.0.0.1:${port}`;
      this.exited = false;
      this.log = "";
      this.heldLines.clear();
      this.stderrTail = "";
      this.proc = spawn("bun", ["--preload", PRELOAD, "src/boot/server.ts"], {
         cwd: SERVER_DIR,
         env: childEnv({
            ...this.env,
            PUBLISHER_ROOT: this.root,
            PUBLISHER_HOST: "127.0.0.1",
            PUBLISHER_PORT: String(port),
            PUBLISHER_MCP_PORT: String(mcpPort),
            PUBLISHER_VERSION_PROMOTION: "on-publish",
            PUBLISHER_MCP_CONFIG_FILE_ENABLED: "false",
            PUBLISHER_MATERIALIZATION_RESUME_ON_BOOT: opts.resume
               ? "true"
               : "false",
            ...(hold
               ? { CRASH_HOLD_AT: hold, CRASH_ARM_FILE: this.armFile }
               : {}),
         }),
         stdio: ["ignore", "pipe", "pipe"],
      });
      const keep = (d: Buffer) => {
         this.log = (this.log + d.toString()).slice(-40000);
      };
      this.proc.stdout?.on("data", keep);
      this.proc.stderr?.on("data", (d: Buffer) => {
         keep(d);
         // Whole lines only: a chunk may end mid-line.
         const lines = (this.stderrTail + d.toString()).split(/\r?\n/);
         this.stderrTail = lines.pop() ?? "";
         for (const line of lines) {
            if (line.startsWith("CRASH_HELD ")) this.heldLines.add(line.trim());
         }
      });
      this.proc.on("exit", () => {
         this.exited = true;
      });
      const serving = await pollUntil(async () => {
         if (this.exited) throw new Error(`server exited:\n${this.tail()}`);
         try {
            const res = await fetch(`${this.baseUrl}/api/v0/status`);
            if (!res.ok) return false;
            const body = (await res.json()) as { operationalState?: string };
            return body.operationalState === "serving";
         } catch {
            return false;
         }
      }, 240_000);
      if (!serving) throw new Error(`server did not serve:\n${this.tail()}`);
   }

   arm(): void {
      fs.writeFileSync(this.armFile, "");
   }

   async held(point: string, ms = 300_000): Promise<boolean> {
      return pollUntil(
         () => this.heldLines.has(`CRASH_HELD ${point}`),
         ms,
         100,
      );
   }

   /** The end of the log; the server never logs a connection's secrets. */
   tail(): string {
      return this.log.slice(-4000);
   }

   private waitExit(signal: NodeJS.Signals): Promise<number> {
      const proc = this.proc;
      if (!proc || this.exited) return Promise.resolve(0);
      const started = Date.now();
      return new Promise<number>((resolve) => {
         const backstop = setTimeout(() => proc.kill("SIGKILL"), 30_000);
         proc.on("exit", () => {
            clearTimeout(backstop);
            resolve(Date.now() - started);
         });
         proc.kill(signal);
      });
   }

   kill(): Promise<number> {
      return this.waitExit("SIGKILL");
   }

   /** SIGTERM; resolves with how long the exit took. */
   stop(): Promise<number> {
      return this.waitExit("SIGTERM");
   }
}

interface Run {
   id: string;
   status: string;
   error?: string | null;
   metadata?: Record<string, unknown> | null;
   manifest?: {
      entries?: Record<
         string,
         { sourceName?: string; generation?: number; reused?: string }
      >;
   } | null;
}

/** A build statement as the warehouse lists it. */
interface Statement {
   id: string;
   running: boolean;
   /** Ended by a cancel (BigQuery `stopped`, Snowflake 000604). */
   cancelled: boolean;
   detail: string;
}

/** A column of a result row, whatever case the driver reports it in. */
function column(row: Record<string, unknown>, name: string): unknown {
   const key = Object.keys(row).find((k) => k.toLowerCase() === name);
   return key === undefined ? undefined : row[key];
}

/**
 * The connection as `publisher.config.json` holds it: every string under
 * its type's block a `${VAR}` reference, the values passed in the server's
 * environment only, so the file holds no key or account.
 */
function referencedConnection(connection: Record<string, unknown>): {
   config: Record<string, unknown>;
   env: Record<string, string>;
} {
   const env: Record<string, string> = {};
   const config: Record<string, unknown> = {};
   for (const [key, value] of Object.entries(connection)) {
      if (value === null || typeof value !== "object") {
         config[key] = value;
         continue;
      }
      const block: Record<string, unknown> = {};
      for (const [field, v] of Object.entries(
         value as Record<string, unknown>,
      )) {
         if (typeof v !== "string") {
            block[field] = v;
            continue;
         }
         const name = `WHC_CRASH_${field.replace(/[A-Z]/g, (c) => `_${c}`).toUpperCase()}`;
         env[name] = v;
         block[field] = `\${${name}}`;
      }
      config[key] = block;
   }
   return { config, env };
}

const SCENARIOS = ["orphan", "aside", "sigterm", "resume"] as const;
type Scenario = (typeof SCENARIOS)[number];

const { targets, skipped } = discoverTargets();
const warehouses = targets.filter(
   (t) => t.dialect === "bigquery" || t.dialect === "snowflake",
);

if (!ENABLED) {
   describe("crash matrix on real warehouses", () => {
      it.skip("[skipped: set WAREHOUSE_CRASH_MATRIX=1, with a warehouse's credentials]", () => {});
   });
} else {
   for (const s of skipped) {
      describe(`crash matrix on ${s.dialect}`, () => {
         it.skip(`[skipped: ${s.reason}]`, () => {});
      });
   }
}

for (const target of ENABLED ? warehouses : []) {
   describeWarehouse(target);
}

function describeWarehouse(target: WarehouseTarget): void {
   const dialect: Dialect = target.dialect;
   describe(`crash matrix on ${dialect}`, () => {
      let root = "";
      let srcRoot = "";
      let server: Server;
      let setupRoot = "";
      let setupEnv: Environment | undefined;
      let wh: Connection;
      let scratch: Scratch;
      /** Every run id this suite sent a slow statement for: cancelled at the end. */
      const slowRuns = new Set<string>();
      const notes: string[] = [];

      // ---- The warehouse, read and written by the spec itself ----

      const run = (sql: string) =>
         wh.runSQL(sql, { rowLimit: 10_000 }) as Promise<{
            rows: Record<string, unknown>[];
         }>;

      const project = () => process.env.BIGQUERY_TEST_PROJECT_ID ?? "";
      const location = () =>
         (process.env.WAREHOUSE_CONFORMANCE_BQ_LOCATION || "US").toLowerCase();
      const database = () =>
         (process.env.SNOWFLAKE_DATABASE ?? "").toUpperCase();

      /** A table or view in the scratch area, as SQL names it. */
      function qualified(name: string): string {
         return dialect === "bigquery"
            ? `\`${project()}.${scratch.container}.${name}\``
            : `"${database()}"."${scratch.container}"."${name}"`;
      }

      /** A lower-case column name, quoted where the warehouse folds case. */
      const col = (name: string) =>
         dialect === "snowflake" ? `"${name}"` : name;

      /** A fixture view's path, as `wh.table('…')` takes it. */
      function viewPath(name: string): string {
         return dialect === "bigquery"
            ? `${project()}.${scratch.container}.${name}`
            : `${database()}.${scratch.container}.${name.toUpperCase()}`;
      }

      /** A view the model reads: fast, or slow until cancelled. */
      async function setView(
         name: string,
         v: number,
         slow: boolean,
      ): Promise<void> {
         const view =
            dialect === "bigquery"
               ? qualified(name)
               : qualified(name.toUpperCase());
         const w =
            dialect === "bigquery"
               ? slow
                  ? `${qualified("spin")}(${SLOW_SECONDS.bigquery * 1000})`
                  : "CAST(0 AS FLOAT64)"
               : slow
                 ? `SYSTEM$WAIT(${SLOW_SECONDS.snowflake})`
                 : "CAST('0' AS VARCHAR)";
         // Lower-case column names on both: Snowflake folds an unquoted
         // alias to upper case, which the model's `v` would not name.
         await run(
            `CREATE OR REPLACE VIEW ${view} AS SELECT ${v} AS ${col("v")}, ${w} AS ${col("w")}`,
         );
      }

      /** `v` in a table, found by its name in any case. */
      async function valueOf(table: string): Promise<unknown> {
         const actual = (await tableNames()).find(
            (t) => t.toLowerCase() === table,
         );
         if (actual === undefined) return `no table ${table}`;
         const rows = (
            await run(`SELECT ${col("v")} FROM ${qualified(actual)}`)
         ).rows;
         const v = rows[0] ? column(rows[0], "v") : undefined;
         return v === undefined || v === null ? v : Number(v);
      }

      /** The scratch area's tables (not views), as the warehouse spells them. */
      async function tableNames(): Promise<string[]> {
         const rows = (
            await run(
               dialect === "bigquery"
                  ? `SELECT table_name FROM \`${project()}.${scratch.container}\`.INFORMATION_SCHEMA.TABLES WHERE table_type = 'BASE TABLE'`
                  : `SELECT table_name FROM "${database()}".INFORMATION_SCHEMA.TABLES WHERE table_schema = '${scratch.container}' AND table_type = 'BASE TABLE'`,
            )
         ).rows;
         return rows.map((r) => String(column(r, "table_name")));
      }

      /** The tables whose name starts with `prefix`, lower-cased. */
      async function tablesLike(prefix: string): Promise<string[]> {
         return (await tableNames())
            .map((t) => t.toLowerCase())
            .filter((t) => t.startsWith(prefix))
            .sort();
      }

      /** The build statements run `runId` sent, as the warehouse lists them. */
      async function statementsOf(runId: string): Promise<Statement[]> {
         if (dialect === "bigquery") {
            const label = runId
               .toLowerCase()
               .replace(/[^a-z0-9_-]/g, "_")
               .slice(0, 63);
            const rows = (
               await run(
                  `SELECT job_id, state, error_result.reason AS reason, error_result.message AS message ` +
                     `FROM \`${project()}\`.\`region-${location()}\`.INFORMATION_SCHEMA.JOBS_BY_USER ` +
                     `WHERE creation_time > TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 3 HOUR) ` +
                     `AND statement_type = 'CREATE_TABLE_AS_SELECT' ` +
                     `AND EXISTS (SELECT 1 FROM UNNEST(labels) AS l WHERE l.key = '${RUN_PROPERTY}' AND l.value = '${label}')`,
               )
            ).rows;
            return rows.map((r) => ({
               id: String(column(r, "job_id")),
               running: column(r, "state") !== "DONE",
               cancelled:
                  column(r, "state") === "DONE" &&
                  column(r, "reason") === "stopped",
               detail:
                  `${String(column(r, "state"))} ${String(column(r, "reason") ?? "")} ${String(column(r, "message") ?? "")}`.trim(),
            }));
         }
         const rows = (
            await run(
               `SELECT query_id, execution_status, error_code, error_message ` +
                  `FROM TABLE("${database()}".INFORMATION_SCHEMA.QUERY_HISTORY_BY_USER(` +
                  `END_TIME_RANGE_START => DATEADD('hour', -3, CURRENT_TIMESTAMP()), RESULT_LIMIT => 10000)) ` +
                  `WHERE query_type = 'CREATE_TABLE_AS_SELECT' ` +
                  `AND TRY_PARSE_JSON(query_tag):${RUN_PROPERTY}::STRING = '${runId.replace(/'/g, "''")}'`,
            )
         ).rows;
         return rows.map((r) => {
            const status = String(column(r, "execution_status"));
            const code = String(column(r, "error_code") ?? "");
            const message = String(column(r, "error_message") ?? "");
            return {
               id: String(column(r, "query_id")),
               running: [
                  "RUNNING",
                  "QUEUED",
                  "RESUMING_WAREHOUSE",
                  "BLOCKED",
               ].includes(status),
               cancelled:
                  status.startsWith("FAILED") &&
                  (/^0*604$/.test(code) || /cancel/i.test(message)),
               detail: `${status} ${code} ${message}`.trim(),
            };
         });
      }

      /** Wait until run `runId` has a build statement running in the warehouse. */
      async function untilRunning(runId: string): Promise<Statement[]> {
         let listed: Statement[] = [];
         const ok = await pollUntil(
            async () =>
               (listed = await statementsOf(runId)).some((s) => s.running),
            180_000,
            2000,
         );
         if (!ok) {
            throw new Error(
               `run ${runId}'s build statement was never seen running: ${JSON.stringify(listed)}\n${server.tail()}`,
            );
         }
         return listed;
      }

      /** Wait until none of run `runId`'s statements runs; what they ended as. */
      async function untilEnded(
         runId: string,
         ms: number,
      ): Promise<{ ended: boolean; statements: Statement[] }> {
         let listed: Statement[] = [];
         const ended = await pollUntil(
            async () =>
               (listed = await statementsOf(runId)).length > 0 &&
               listed.every((s) => !s.running),
            ms,
            2000,
         );
         return { ended, statements: listed };
      }

      /**
       * Cancel any statement still running that names this run's scratch
       * area, whatever run sent it: one a failed row never recorded.
       */
      async function cancelScratchStatements(): Promise<void> {
         const rows = (
            await run(
               dialect === "bigquery"
                  ? `SELECT job_id AS id FROM \`${project()}\`.\`region-${location()}\`.INFORMATION_SCHEMA.JOBS_BY_USER ` +
                       `WHERE creation_time > TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 3 HOUR) AND state != 'DONE' ` +
                       `AND job_type = 'QUERY' AND STRPOS(query, '${scratch.container}') > 0 AND STRPOS(query, 'INFORMATION_SCHEMA') = 0`
                  : `SELECT query_id AS "id" FROM TABLE("${database()}".INFORMATION_SCHEMA.QUERY_HISTORY_BY_USER(` +
                       `END_TIME_RANGE_START => DATEADD('hour', -3, CURRENT_TIMESTAMP()), RESULT_LIMIT => 10000)) ` +
                       `WHERE execution_status IN ('RUNNING', 'QUEUED', 'RESUMING_WAREHOUSE', 'BLOCKED') ` +
                       `AND CONTAINS(query_text, '${scratch.container}') AND NOT CONTAINS(query_text, 'INFORMATION_SCHEMA')`,
            ).catch(() => ({ rows: [] }))
         ).rows;
         for (const r of rows) {
            const id = String(column(r, "id"));
            await run(
               dialect === "bigquery"
                  ? `CALL BQ.JOBS.CANCEL('${id}')`
                  : `SELECT SYSTEM$CANCEL_QUERY('${id}')`,
            ).catch(() => undefined);
         }
      }

      async function cancelStatements(runId: string): Promise<void> {
         for (const s of await statementsOf(runId).catch(() => [])) {
            if (!s.running) continue;
            await run(
               dialect === "bigquery"
                  ? `CALL BQ.JOBS.CANCEL('${s.id}')`
                  : `SELECT SYSTEM$CANCEL_QUERY('${s.id}')`,
            ).catch(() => undefined);
         }
      }

      // ---- The server's packages and runs ----

      const tableOf = (scenario: Scenario, suffix = "t") =>
         `${scenario}_${suffix}`;
      const viewOf = (scenario: Scenario) => `${scenario}_v`;
      const pkgApi = (scenario: Scenario) =>
         `${server.baseUrl}/api/v0/environments/${ENV_NAME}/packages/whc-${scenario}`;

      function model(scenario: Scenario): string {
         const named = (t: string) => `name="${scratch.name(t)}"`;
         const lines = [
            `source: base is ${WAREHOUSE_CONNECTION}.table('${viewPath(viewOf(scenario))}')`,
            `#(materialize) ${named(tableOf(scenario, scenario === "resume" ? "a" : "t"))}`,
            `source: ${scenario === "resume" ? "a" : "s"} is base -> { select: v, w }`,
         ];
         if (scenario === "resume") {
            lines.push(
               `#(materialize) ${named(tableOf(scenario, "b"))}`,
               "source: b is a -> { select: v, w }",
            );
         }
         return `${lines.join("\n")}\n`;
      }

      async function publish(scenario: Scenario): Promise<void> {
         const dir = fs.mkdtempSync(path.join(srcRoot, `${scenario}-`));
         fs.writeFileSync(
            path.join(dir, "publisher.json"),
            JSON.stringify({ name: `whc-${scenario}`, version: "1.0.0" }),
         );
         fs.writeFileSync(path.join(dir, "model.malloy"), model(scenario));
         const res = await fetch(
            `${server.baseUrl}/api/v0/environments/${ENV_NAME}/packages`,
            {
               method: "POST",
               headers: json,
               body: JSON.stringify({ name: `whc-${scenario}`, location: dir }),
            },
         );
         if (res.status !== 200) {
            throw new Error(
               `publish whc-${scenario}: ${res.status} ${await res.text()}`,
            );
         }
      }

      async function runs(scenario: Scenario): Promise<Run[]> {
         return (await (
            await fetch(`${pkgApi(scenario)}/materializations`)
         ).json()) as Run[];
      }

      async function runOf(scenario: Scenario, id: string): Promise<Run> {
         const res = await fetch(`${pkgApi(scenario)}/materializations/${id}`);
         const body = (await res.json()) as Run;
         if (!res.ok || typeof body.status !== "string") {
            throw new Error(
               `run ${id} of ${scenario}: ${res.status} ${JSON.stringify(body)}`,
            );
         }
         return body;
      }

      async function targetsOf(
         scenario: Scenario,
         id: string,
      ): Promise<
         { physicalTableName: string; phase: string; kind?: string }[]
      > {
         return (
            ((await runOf(scenario, id)) as { targets?: never[] }).targets ?? []
         );
      }

      const terminal = (s: string) =>
         ["MANIFEST_FILE_READY", "FAILED", "CANCELLED"].includes(s);

      async function settle(scenario: Scenario, id: string): Promise<Run> {
         let r: Run = { id, status: "" };
         await pollUntil(
            async () => terminal((r = await runOf(scenario, id)).status),
            600_000,
            1000,
         );
         return r;
      }

      async function build(scenario: Scenario): Promise<Run> {
         const res = await fetch(`${pkgApi(scenario)}/materializations`, {
            method: "POST",
            headers: json,
            body: JSON.stringify({ forceRefresh: true }),
         });
         const created = (await res.json()) as { id?: string };
         if (!created.id) throw new Error(`build refused: ${res.status}`);
         return settle(scenario, created.id);
      }

      /**
       * `v` as the package serves it: a query through the server, so a table
       * the repair left unbound (answered live) shows. A live read of a slow
       * view does not answer in time, and fails the row.
       */
      async function servedValue(scenario: Scenario): Promise<unknown> {
         const res = await fetch(
            `${pkgApi(scenario)}/models/model.malloy/query`,
            {
               method: "POST",
               headers: json,
               body: JSON.stringify({
                  query: "run: s -> { select: v }",
                  compactJson: true,
               }),
               signal: AbortSignal.timeout(60_000),
            },
         );
         const body = (await res.json()) as { result?: string };
         if (!res.ok || typeof body.result !== "string") {
            return `query failed: ${res.status} ${JSON.stringify(body)}`;
         }
         const rows = JSON.parse(body.result) as Record<string, unknown>[];
         const value = rows[0] ? Number(column(rows[0], "v")) : "no rows";
         if (value !== 1) {
            // What answered, for the report: the path, not the rows.
            const { result: _rows, ...how } = body;
            notes.push(
               `${scenario}: served ${value}; answer ${JSON.stringify(how).slice(0, 3000)}`,
            );
         }
         return value;
      }

      /** Send a build the hold stops; it may never answer. */
      function trigger(scenario: Scenario): void {
         fetch(`${pkgApi(scenario)}/materializations`, {
            method: "POST",
            headers: json,
            body: JSON.stringify({ forceRefresh: true }),
         }).catch(() => undefined);
      }

      /** The run in flight: the newest that has not settled. */
      async function inFlight(scenario: Scenario): Promise<Run> {
         let found: Run | undefined;
         await pollUntil(
            async () =>
               (found = (await runs(scenario)).find(
                  (r) => !terminal(r.status),
               )) !== undefined,
            60_000,
            250,
         );
         if (!found) throw new Error(`no run of ${scenario} in flight`);
         return found;
      }

      /** Start held at `point`, send `scenario`'s build, and wait for the hold. */
      async function holdAt(scenario: Scenario, point: string): Promise<Run> {
         await server.start(point);
         server.arm();
         trigger(scenario);
         if (!(await server.held(point))) {
            throw new Error(`never held at ${point}:\n${server.tail()}`);
         }
         return inFlight(scenario);
      }

      /** Wait until the load after a crash has repaired the interrupted run. */
      async function repaired(scenario: Scenario, id: string): Promise<Run> {
         let r: Run = { id, status: "" };
         const ok = await pollUntil(
            async () =>
               (r = await runOf(scenario, id)).metadata?.targetsRepaired ===
               true,
            300_000,
            1000,
         );
         if (!ok) {
            throw new Error(
               `run ${id} was never repaired: ${JSON.stringify(r)}\n${server.tail()}`,
            );
         }
         return r;
      }

      /**
       * FAILED RUN_INTERRUPTED and retryable. Fields one by one: bun's
       * toMatchObject with expect.objectContaining strips the received
       * object's other keys, so a later read of `resumedBy` found none.
       */
      function expectInterrupted(r: Run): void {
         expect([
            r.status,
            r.metadata?.errorCode,
            r.metadata?.errorRetryable,
         ]).toEqual(["FAILED", "RUN_INTERRUPTED", true]);
      }

      beforeAll(async () => {
         setupRoot = fs.mkdtempSync(path.join(os.tmpdir(), `whcrash-setup-`));
         setupEnv = await Environment.create(
            `whcrash_setup_${dialect}`,
            setupRoot,
            [target.connection()],
         );
         wh = (await setupEnv.getMalloyConnection(
            WAREHOUSE_CONNECTION,
         )) as Connection;
         scratch = await createScratch(dialect, wh, scratchName());
         if (!scratch.ownsContainer) {
            throw new Error(
               "the crash matrix needs a schema or dataset of its own",
            );
         }
         notes.push(`scratch ${scratch.container}`);
         if (dialect === "bigquery") {
            await run(
               `CREATE FUNCTION ${qualified("spin")}(ms FLOAT64) RETURNS FLOAT64 LANGUAGE js AS r"""
var t = Date.now(); while (Date.now() - t < ms) {} return ms;
"""`,
            );
         }
         for (const scenario of SCENARIOS) {
            await setView(viewOf(scenario), 1, false);
         }

         root = fs.realpathSync(
            fs.mkdtempSync(path.join(os.tmpdir(), `whcrash-${dialect}-`)),
         );
         srcRoot = fs.mkdtempSync(path.join(os.tmpdir(), `whcrash-src-`));
         const anchor = fs.mkdtempSync(path.join(srcRoot, "anchor-"));
         fs.writeFileSync(
            path.join(anchor, "publisher.json"),
            JSON.stringify({ name: "anchor", version: "1.0.0" }),
         );
         fs.writeFileSync(
            path.join(anchor, "anchor.malloy"),
            'source: anchor is duckdb.sql("SELECT 1 as n")\n',
         );
         const { config, env } = referencedConnection(
            target.connection(scratch.container) as unknown as Record<
               string,
               unknown
            >,
         );
         fs.writeFileSync(
            path.join(root, "publisher.config.json"),
            JSON.stringify({
               frozenConfig: false,
               environments: [
                  {
                     name: ENV_NAME,
                     packages: [{ name: "anchor", location: anchor }],
                     connections: [config],
                  },
               ],
            }),
         );
         server = new Server(root, path.join(root, ".crash-arm"), env);
         await server.start();
         try {
            // The previous good build of each, which a crash must leave serving.
            for (const scenario of SCENARIOS) {
               await publish(scenario);
               const first = await build(scenario);
               if (first.status !== "MANIFEST_FILE_READY") {
                  throw new Error(
                     `${scenario}'s first build: ${JSON.stringify(first)}\n${server.tail()}`,
                  );
               }
            }
         } finally {
            await server.stop();
         }
      }, 1_200_000);

      // A test that fails part way leaves no server holding the root.
      afterEach(async () => {
         await server?.kill();
      });

      afterAll(async () => {
         await server?.kill();
         let dropError: unknown;
         if (wh && scratch) {
            for (const id of slowRuns) await cancelStatements(id);
            await cancelScratchStatements();
            await dropScratch(wh, scratch).catch((error) => {
               dropError = error;
            });
         }
         await setupEnv?.closeAllConnections().catch(() => undefined);
         for (const dir of [root, srcRoot, setupRoot]) {
            if (dir) fs.rmSync(dir, { recursive: true, force: true });
         }
         console.log(`crash matrix on ${dialect}:\n- ${notes.join("\n- ")}`);
         // A scratch area left behind costs money until a sweep finds it.
         if (dropError) throw dropError;
      }, 600_000);

      it("orphan: killed while its build statement runs; the next load cancels the statement by the run's tag, leaves no staging table, and the previous build serves", async () => {
         await setView(viewOf("orphan"), 2, true);
         const held = await holdAt("orphan", `statement:${viewOf("orphan")}`);
         slowRuns.add(held.id);
         await untilRunning(held.id);
         await server.kill();
         const killedAt = Date.now();

         await server.start();
         const r = await repaired("orphan", held.id);
         expectInterrupted(r);
         const { ended, statements } = await untilEnded(held.id, 120_000);
         notes.push(
            `orphan: statement ended ${Math.round((Date.now() - killedAt) / 1000)} s after the kill: ${statements.map((s) => s.detail).join("; ")}`,
         );
         expect(ended).toBe(true);
         // Cancelled, not run to its end: it would have run SLOW_SECONDS.
         expect(statements.map((s) => s.cancelled)).toEqual(
            statements.map(() => true),
         );
         expect(
            (await targetsOf("orphan", held.id)).map((t) => t.phase),
         ).toEqual(["failed"]);
         expect(await tablesLike(tableOf("orphan"))).toEqual([
            tableOf("orphan"),
         ]);
         expect(await valueOf(tableOf("orphan"))).toBe(1);
         expect(await servedValue("orphan")).toBe(1);
         // And it is retryable: a build of a fast view commits.
         await setView(viewOf("orphan"), 3, false);
         expect((await build("orphan")).status).toBe("MANIFEST_FILE_READY");
         expect(await valueOf(tableOf("orphan"))).toBe(3);
         await server.stop();
      });

      it("aside: killed between the two renames of a swap; the previous table is put back under its name, and nothing of the cut-short build is left", async () => {
         await setView(viewOf("aside"), 2, false);
         const held = await holdAt("aside", `swap-aside:${tableOf("aside")}`);
         // The state the kill leaves: nothing at the served name.
         expect(await tablesLike(tableOf("aside"))).not.toContain(
            tableOf("aside"),
         );
         await server.kill();

         await server.start();
         const r = await repaired("aside", held.id);
         expectInterrupted(r);
         expect(await valueOf(tableOf("aside"))).toBe(1);
         const asideServed = await servedValue("aside");
         if (asideServed !== 1) {
            // A binding made before the repair put the table back? A
            // reload binds again.
            try {
               const reload = await fetch(`${pkgApi("aside")}?reload=true`);
               notes.push(
                  `aside: after a reload (${reload.status}) the server answers ${JSON.stringify(await servedValue("aside"))}`,
               );
            } catch (e) {
               notes.push(`aside: the reload diagnostic failed: ${String(e)}`);
            }
         }
         expect(asideServed).toBe(1);
         expect(await tablesLike(tableOf("aside"))).toEqual([tableOf("aside")]);
         expect(
            (await targetsOf("aside", held.id)).map((t) => t.phase),
         ).toEqual(["failed"]);
         expect((await build("aside")).status).toBe("MANIFEST_FILE_READY");
         expect(await valueOf(tableOf("aside"))).toBe(2);
         await server.stop();
      });

      it("sigterm: stopped while its build statement runs; the run is FAILED RUN_INTERRUPTED and retryable, and the statement is not left running", async () => {
         await setView(viewOf("sigterm"), 2, true);
         const held = await holdAt(
            "sigterm",
            `statement-print:${viewOf("sigterm")}`,
         );
         slowRuns.add(held.id);
         await untilRunning(held.id);
         const exitMs = await server.stop();
         // Did the shutdown itself cancel it? Give the warehouse a moment.
         const afterStop = await untilEnded(held.id, 60_000);
         notes.push(
            `sigterm: exit took ${exitMs} ms; after the shutdown the statement ${
               afterStop.ended ? "had ended" : "was still running"
            }: ${afterStop.statements.map((s) => s.detail).join("; ")}`,
         );
         expect(server.log).toContain(
            "Shutdown: interrupted the materialization runs in flight",
         );
         // On its own, inside shutdown.runCancelSeconds plus the close,
         // never by the 30 s SIGKILL backstop.
         expect(exitMs).toBeLessThan(25_000);
         // The shutdown's in-process cancel ended the statement in the
         // warehouse (docs/local-state.md, "A run and a shutdown").
         expect(afterStop.ended).toBe(true);
         expect(afterStop.statements.every((s) => s.cancelled)).toBe(true);

         await server.start();
         const r = await runOf("sigterm", held.id);
         // Recorded by the shutdown itself, not by the next boot's sweep.
         expectInterrupted(r);
         expect(r.error).toBe("Interrupted: the server shut down");
         expect(await tablesLike(tableOf("sigterm"))).toEqual([
            tableOf("sigterm"),
         ]);
         expect(await valueOf(tableOf("sigterm"))).toBe(1);
         expect(await servedValue("sigterm")).toBe(1);
         await setView(viewOf("sigterm"), 3, false);
         expect((await build("sigterm")).status).toBe("MANIFEST_FILE_READY");
         await server.stop();
      });

      it("resume: a standalone run killed while its second target builds is resumed once on boot, keeps the first, builds the second and commits", async () => {
         await setView(viewOf("resume"), 2, false);
         const held = await holdAt(
            "resume",
            `building:${tableOf("resume", "b")}`,
         );
         await server.kill();

         await server.start(undefined, { resume: true });
         let listed: Run[] = [];
         let resumeId: string | undefined;
         const ok = await pollUntil(
            async () => {
               listed = await runs("resume");
               const r = listed.find((x) => x.id === held.id);
               const by = r?.metadata?.resumedBy;
               if (typeof by !== "string") return false;
               resumeId = by;
               const resume = listed.find((x) => x.id === by);
               return resume !== undefined && terminal(resume.status);
            },
            600_000,
            1000,
         );
         if (!ok) {
            throw new Error(
               `not resumed: ${JSON.stringify(listed.map((r) => [r.id, r.status, r.metadata]))}\n${server.tail()}`,
            );
         }
         const first = listed.find((x) => x.id === held.id)!;
         notes.push(
            `resume: held ${held.id}; runs ${JSON.stringify(listed.map((r) => [r.id, r.status, r.metadata]))}`,
         );
         expectInterrupted(first);
         expect(first.metadata?.resumedBy).toBe(resumeId);
         const listedResume = listed.find((x) => x.id === resumeId)!;
         const resume = await runOf("resume", resumeId!);
         // Its own read, as the list reported it.
         expect([
            listedResume.status,
            resume.status,
            resume.error ?? null,
         ]).toEqual(["MANIFEST_FILE_READY", "MANIFEST_FILE_READY", null]);
         expect(resume.metadata?.resumeOf).toBe(held.id);
         // The setup's build, the interrupted run and its one resume.
         expect(listed).toHaveLength(3);
         const entry = (name: string) =>
            Object.values(resume.manifest?.entries ?? {}).find(
               (e) => e.sourceName === name,
            );
         expect(entry("a")?.reused).toBe("resumed");
         expect(entry("b")).toBeDefined();
         expect(entry("b")?.reused).toBeUndefined();
         expect(await valueOf(tableOf("resume", "a"))).toBe(2);
         expect(await valueOf(tableOf("resume", "b"))).toBe(2);
         expect(await tablesLike(`${tableOf("resume", "")}`)).toEqual([
            tableOf("resume", "a"),
            tableOf("resume", "b"),
         ]);
         await server.stop();
      });
   });
}
