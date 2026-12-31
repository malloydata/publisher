// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/// <reference types="bun-types" />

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
import { fileURLToPath, pathToFileURL } from "url";
import { getFreePort, pollUntil } from "../harness/spawn_server";

/**
 * The crash matrix's rows for one store write of a run's claim, a run's
 * commit, a host's bind, a caller's drop and a clean-up (docs/local-state.md,
 * "A kill after one store write of a run, a bind, a drop or a clean-up"). A
 * real server process is held once one named write has returned, SIGKILLed
 * and started again on the same root, and what the restart serves and records
 * is checked.
 *
 * Each row runs on DuckDB (a file-backed connection, the catalog in
 * `publisher.db`) or, with PUBLISHER_TEST_POSTGRES_URL, on Postgres in its
 * place (a Postgres warehouse and the catalog on Postgres): the server
 * integration job runs the first, and the Postgres job the second. The holds are in
 * crash_matrix/store_writes_hold_preload.ts.
 *
 * Debugging: CRASH_TRACE=1 makes each held server print every step it passes.
 */

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const SERVER_DIR = path.resolve(__dirname, "../..");
const PRELOAD = path.join(
   __dirname,
   "crash_matrix",
   "store_writes_hold_preload.ts",
);
const ENV_NAME = "store-writes-env";
const PG_URL = process.env.PUBLISHER_TEST_POSTGRES_URL;
const json = { "Content-Type": "application/json" };

setDefaultTimeout(600_000);

function inheritedEnv(): NodeJS.ProcessEnv {
   const env = { ...process.env };
   for (const key of Object.keys(env)) {
      if (
         key === "INITIALIZE_STORAGE" ||
         key === "PUBLISHER_INITIALIZE_STORAGE" ||
         key === "PUBLISHER_CONFIG" ||
         key === "PUBLISHER_CONFIG_PATH" ||
         key.startsWith("PUBLISHER_STORE_") ||
         key.startsWith("PUBLISHER_MATERIALIZATION_") ||
         (key.startsWith("CRASH_") && key !== "CRASH_TRACE")
      ) {
         delete env[key];
      }
   }
   return env;
}

/** A server process on one root, preloaded with the holds. */
class Server {
   private proc: ChildProcess | undefined;
   private exited = false;
   log = "";
   baseUrl = "";

   constructor(
      private readonly root: string,
      private readonly armFile: string,
      private readonly env: Record<string, string>,
   ) {}

   /** Start; with `hold`, to stop at that step once {@link arm} is called. */
   async start(hold?: string): Promise<void> {
      fs.rmSync(this.armFile, { force: true });
      const port = await getFreePort();
      const mcpPort = await getFreePort();
      this.baseUrl = `http://127.0.0.1:${port}`;
      this.exited = false;
      this.log = "";
      this.proc = spawn("bun", ["--preload", PRELOAD, "src/boot/server.ts"], {
         cwd: SERVER_DIR,
         env: {
            ...inheritedEnv(),
            ...this.env,
            PUBLISHER_ROOT: this.root,
            PUBLISHER_HOST: "127.0.0.1",
            PUBLISHER_PORT: String(port),
            PUBLISHER_MCP_PORT: String(mcpPort),
            PUBLISHER_VERSION_PROMOTION: "on-publish",
            PUBLISHER_MCP_CONFIG_FILE_ENABLED: "false",
            PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "true",
            CRASH_ARM_FILE: this.armFile,
            ...(hold ? { CRASH_HOLD_AT: hold } : {}),
         },
         stdio: ["ignore", "pipe", "pipe"],
      });
      const keep = (d: Buffer) => {
         this.log = (this.log + d.toString()).slice(-40000);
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
            const body = (await res.json()) as { operationalState?: string };
            return body.operationalState === "serving";
         } catch {
            return false;
         }
      }, 150_000);
      if (!serving) throw new Error(`server did not serve:\n${this.log}`);
   }

   arm(): void {
      fs.writeFileSync(this.armFile, "");
   }

   async held(point: string, ms = 90_000): Promise<boolean> {
      return pollUntil(() => this.log.includes(`CRASH_HELD ${point}`), ms, 50);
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

   kill(): Promise<void> {
      return this.waitExit("SIGKILL");
   }

   stop(): Promise<void> {
      return this.waitExit("SIGTERM");
   }
}

interface Entry {
   sourceEntityId?: string;
   sourceName?: string;
   physicalTableName?: string;
   generation?: number;
   reused?: string;
}

interface Run {
   id: string;
   status: string;
   error?: string | null;
   metadata?: Record<string, unknown> | null;
   manifest?: { entries?: Record<string, Entry> } | null;
}

/** One package for each row, so that no row reads what another left. */
const SCENARIOS = [
   "created",
   "claimed",
   "rows",
   "file",
   "bind",
   "kept",
   "drop",
   "cleanup",
   // What /status says of a version's bind.
   "hostbound",
   "refusing",
   "ownruns",
] as const;
type Scenario = (typeof SCENARIOS)[number];

/** A table name of a scenario's: `sw_<scenario>_<suffix>`. */
const tableOf = (scenario: Scenario, suffix: string) =>
   `sw_${scenario}_${suffix}`;

/** This one builds two tables, so that a clean-up has a list to drop. */
const twoTables = (scenario: Scenario) => scenario === "cleanup";
const tablesOf = (scenario: Scenario) =>
   twoTables(scenario)
      ? [tableOf(scenario, "a"), tableOf(scenario, "b")]
      : [tableOf(scenario, "a")];

// One store a run: Postgres where its variable is set, and DuckDB elsewhere,
// which the server integration job runs.
for (const store of PG_URL ? (["postgres"] as const) : (["duckdb"] as const)) {
   describe(`crash matrix: a kill after one store write (${store})`, () => {
      const connection = store === "duckdb" ? "filedb" : "pgwh";
      let root = "";
      let srcRoot = "";
      let server: Server;
      /** What each scenario's first table held after the setup build. */
      const before: Partial<Record<Scenario, unknown>> = {};
      /** The setup build of each scenario. */
      const setup: Partial<Record<Scenario, Run>> = {};
      const databases: string[] = [];

      const pkgApi = (scenario: Scenario) =>
         `${server.baseUrl}/api/v0/environments/${ENV_NAME}/packages/sw-${scenario}`;

      async function admin(sql: string): Promise<void> {
         const { Client } = await import("pg");
         const c = new Client({ connectionString: PG_URL });
         await c.connect();
         try {
            await c.query(sql);
         } finally {
            await c.end();
         }
      }

      async function database(prefix: string): Promise<string> {
         const name = `${prefix}_${Date.now()}_${Math.floor(Math.random() * 1e6)}`;
         await admin(`CREATE DATABASE ${name}`);
         databases.push(name);
         return name;
      }

      function model(scenario: Scenario): string {
         return [
            "##! experimental.persistence",
            `source: base is ${connection}.sql("SELECT random() AS r")`,
            `#(materialize) name="${tableOf(scenario, "a")}"${
               scenario === "refusing"
                  ? ' freshness.window="1d" freshness.fallback="refuse"'
                  : ""
            }`,
            "source: a is base -> { select: r }",
            ...(twoTables(scenario)
               ? [
                    `#(materialize) name="${tableOf(scenario, "b")}"`,
                    "source: b is a -> { select: r }",
                 ]
               : []),
            "",
         ].join("\n");
      }

      async function publish(scenario: Scenario): Promise<number> {
         const dir = fs.mkdtempSync(path.join(srcRoot, `${scenario}-`));
         fs.writeFileSync(
            path.join(dir, "publisher.json"),
            JSON.stringify({ name: `sw-${scenario}`, version: "1.0.0" }),
         );
         fs.writeFileSync(path.join(dir, "model.malloy"), model(scenario));
         const res = await fetch(
            `${server.baseUrl}/api/v0/environments/${ENV_NAME}/packages`,
            {
               method: "POST",
               headers: json,
               body: JSON.stringify({ name: `sw-${scenario}`, location: dir }),
            },
         );
         await res.text();
         return res.status;
      }

      async function sql(text: string): Promise<Record<string, unknown>[]> {
         const res = await fetch(
            `${server.baseUrl}/api/v0/environments/${ENV_NAME}/connections/${connection}/sqlQuery`,
            {
               method: "POST",
               headers: json,
               body: JSON.stringify({ sqlStatement: text }),
            },
         );
         const body = (await res.json()) as { data?: string };
         return body.data ? JSON.parse(body.data).rows : [];
      }

      /** What the table holds, read from the warehouse; undefined with no table. */
      const valueOf = async (table: string) =>
         (await sql(`SELECT r FROM ${table}`))[0]?.r;

      /** The tables whose name starts with `prefix`. */
      const tablesLike = async (prefix: string) =>
         (
            await sql(
               store === "duckdb"
                  ? `SELECT table_name AS t FROM information_schema.tables WHERE table_name LIKE '${prefix}%' ORDER BY 1`
                  : `SELECT tablename AS t FROM pg_tables WHERE schemaname = 'public' AND tablename LIKE '${prefix}%' ORDER BY 1`,
            )
         ).map((r) => String(r.t));

      /**
       * What a query of the scenario's source `a` is answered: its row's
       * value and where it came from (`database`: the stored table; null:
       * live), or the status that refused it.
       */
      async function answer(scenario: Scenario): Promise<{
         r?: unknown;
         servedFrom?: string | null;
         status: number;
         reason?: string;
      }> {
         const res = await fetch(
            `${pkgApi(scenario)}/models/model.malloy/query`,
            {
               method: "POST",
               headers: json,
               body: JSON.stringify({
                  query: "run: a -> { select: r }",
                  compactJson: true,
               }),
            },
         );
         if (res.status !== 200) {
            const refused = (await res.json().catch(() => ({}))) as {
               reason?: string;
            };
            return { status: res.status, reason: refused.reason };
         }
         const body = (await res.json()) as {
            result: string;
            servedFrom?: string | null;
         };
         return {
            status: 200,
            r: JSON.parse(body.result)[0]?.r,
            servedFrom: body.servedFrom ?? null,
         };
      }

      async function runs(scenario: Scenario): Promise<Run[]> {
         const res = await fetch(`${pkgApi(scenario)}/materializations`);
         if (res.status !== 200) {
            await res.text();
            return [];
         }
         return (await res.json()) as Run[];
      }

      async function runOf(scenario: Scenario, id: string): Promise<Run> {
         return (await (
            await fetch(`${pkgApi(scenario)}/materializations/${id}`)
         ).json()) as Run;
      }

      const terminal = (s: string) =>
         ["MANIFEST_FILE_READY", "FAILED", "CANCELLED"].includes(s);

      async function settle(scenario: Scenario, id: string): Promise<Run> {
         let run: Run = { id, status: "" };
         await pollUntil(
            async () => terminal((run = await runOf(scenario, id)).status),
            120_000,
            250,
         );
         return run;
      }

      async function build(scenario: Scenario): Promise<Run> {
         const res = await fetch(`${pkgApi(scenario)}/materializations`, {
            method: "POST",
            headers: json,
            body: JSON.stringify({ forceRefresh: true }),
         });
         const created = (await res.json()) as { id?: string };
         if (!created.id) {
            throw new Error(
               `build refused: ${res.status} ${JSON.stringify(created)}`,
            );
         }
         return settle(scenario, created.id);
      }

      /** Send a request that the hold stops; it never answers. */
      function send(url: string, method: string, body?: unknown): void {
         fetch(url, {
            method,
            headers: json,
            ...(body !== undefined ? { body: JSON.stringify(body) } : {}),
         }).catch(() => undefined);
      }

      /** Start held at `point`, send the request that reaches it, and kill the server there. */
      async function crashAt(
         point: string,
         request: () => void | Promise<void>,
      ): Promise<void> {
         await server.start(point);
         server.arm();
         await request();
         if (!(await server.held(point))) {
            throw new Error(
               `never held at ${point}:\n${server.log.slice(-4000)}`,
            );
         }
         await server.kill();
      }

      /** The runs of `scenario`, once none is active and every interrupted one is decided. */
      async function settledRuns(scenario: Scenario): Promise<Run[]> {
         let listed: Run[] = [];
         const ok = await pollUntil(
            async () => {
               listed = await runs(scenario);
               if (!listed.every((r) => terminal(r.status))) return false;
               for (const r of listed) {
                  const m = r.metadata ?? {};
                  if (m.errorCode !== "RUN_INTERRUPTED") continue;
                  if (m.resumeSkipped !== undefined) continue;
                  if (typeof m.resumedBy !== "string") return false;
               }
               return true;
            },
            120_000,
            250,
         );
         if (!ok) {
            throw new Error(
               `not settled: ${JSON.stringify(listed.map((r) => [r.id, r.status, r.metadata]))}\n${server.log.slice(-4000)}`,
            );
         }
         return listed;
      }

      /** A run's outline: what the rows below compare. */
      const outline = (r: Run) => ({
         status: r.status,
         errorCode: r.metadata?.errorCode ?? null,
         resumed:
            typeof r.metadata?.resumedBy === "string"
               ? "resumed"
               : (r.metadata?.resumeSkipped ?? null),
         resume: typeof r.metadata?.resumeOf === "string",
         tables: Object.values(r.manifest?.entries ?? {})
            .map(
               (e) => `${e.physicalTableName}${e.reused ? `:${e.reused}` : ""}`,
            )
            .sort(),
      });

      /** The interrupted run of `scenario`, and the others, oldest first. */
      async function outlines(scenario: Scenario) {
         return (await settledRuns(scenario)).reverse().map(outline);
      }

      /** The stored table answers `scenario`'s queries, and holds one value. */
      async function expectServedFromItsTable(
         scenario: Scenario,
      ): Promise<unknown> {
         const table = await valueOf(tableOf(scenario, "a"));
         expect(typeof table).toBe("number");
         expect(await answer(scenario)).toEqual({
            status: 200,
            r: table,
            servedFrom: "database",
         });
         return table;
      }

      /** A forced build is accepted, commits, and its table then answers. */
      async function expectNextBuildCommits(scenario: Scenario): Promise<void> {
         const previous = await valueOf(tableOf(scenario, "a"));
         const next = await build(scenario);
         expect([next.status, next.error ?? null]).toEqual([
            "MANIFEST_FILE_READY",
            null,
         ]);
         const now = await expectServedFromItsTable(scenario);
         expect(now).not.toBe(previous);
         expect(await tablesLike(tableOf(scenario, ""))).toEqual(
            tablesOf(scenario),
         );
      }

      /** The manifest file of a host: `scenario`'s setup build's entries. */
      function hostManifest(scenario: Scenario): string {
         const file = path.join(srcRoot, `${scenario}-manifest.json`);
         fs.writeFileSync(
            file,
            JSON.stringify({
               builtAt: new Date().toISOString(),
               strict: false,
               entries: setup[scenario]!.manifest!.entries,
            }),
         );
         return pathToFileURL(file).href;
      }

      async function manifestLocationOf(scenario: Scenario): Promise<unknown> {
         const res = await fetch(`${pkgApi(scenario)}/versions/1.0.0`);
         return ((await res.json()) as { manifestLocation?: unknown })
            .manifestLocation;
      }

      /** What `/status` says the scenario's version is bound to. */
      async function bindingOf(scenario: Scenario): Promise<{
         manifestBindingStatus?: string;
         boundManifestUri?: string | null;
         boundManifestDigest?: string | null;
      }> {
         const res = await fetch(`${server.baseUrl}/api/v0/status`);
         const body = (await res.json()) as {
            environments?: {
               name?: string;
               packages?: Record<string, unknown>[];
            }[];
         };
         const entry = body.environments
            ?.find((e) => e.name === ENV_NAME)
            ?.packages?.find(
               (p) => p.name === `sw-${scenario}` && p.versionId === "1.0.0",
            );
         if (!entry) throw new Error(`/status has no sw-${scenario} 1.0.0`);
         return {
            manifestBindingStatus: entry.manifestBindingStatus as string,
            boundManifestUri: entry.boundManifestUri as string | null,
            boundManifestDigest: entry.boundManifestDigest as string | null,
         };
      }

      /** Not bound: what a host reads before it binds the version itself. */
      const UNBOUND = {
         manifestBindingStatus: "unbound",
         boundManifestUri: null,
         boundManifestDigest: null,
      };

      /** What a query of a source declared `refuse` is answered with no table bound. */
      const REFUSED = [409, null, "SOURCE_REFUSED"];

      async function deleteRun(scenario: Scenario, id: string): Promise<void> {
         const res = await fetch(`${pkgApi(scenario)}/materializations/${id}`, {
            method: "DELETE",
         });
         await res.text();
         expect(res.status).toBeLessThan(300);
      }

      const dropUrl = (scenario: Scenario) =>
         `${pkgApi(scenario)}/connections/${connection}/materializedTables/${tableOf(scenario, "a")}`;

      beforeAll(async () => {
         root = fs.realpathSync(
            fs.mkdtempSync(
               path.join(os.tmpdir(), `crash-store-writes-${store}-`),
            ),
         );
         srcRoot = fs.mkdtempSync(
            path.join(os.tmpdir(), `crash-store-writes-src-${store}-`),
         );
         const anchor = fs.mkdtempSync(path.join(srcRoot, "anchor-"));
         fs.writeFileSync(
            path.join(anchor, "publisher.json"),
            JSON.stringify({ name: "anchor", version: "1.0.0" }),
         );
         fs.writeFileSync(
            path.join(anchor, "anchor.malloy"),
            'source: anchor is duckdb.sql("SELECT 1 as n")\n',
         );
         const env: Record<string, string> = {};
         const connections: unknown[] = [
            {
               name: "filedb",
               type: "duckdb",
               duckdbConnection: { setupSQL: "SELECT 1;" },
            },
         ];
         if (store === "postgres") {
            const url = new URL(PG_URL!);
            const warehouseDb = await database("writes_wh");
            const catalogDb = await database("writes_catalog");
            connections.push({
               name: "pgwh",
               type: "postgres",
               postgresConnection: {
                  host: url.hostname,
                  port: Number(url.port || 5432),
                  userName: decodeURIComponent(url.username),
                  password: decodeURIComponent(url.password),
                  databaseName: warehouseDb,
               },
            });
            const catalog = new URL(PG_URL!);
            catalog.pathname = `/${catalogDb}`;
            env.PUBLISHER_STORE_BACKEND = "postgres";
            env.PUBLISHER_STORE_POSTGRES_URL = catalog.toString();
         }
         fs.writeFileSync(
            path.join(root, "publisher.config.json"),
            JSON.stringify({
               frozenConfig: false,
               environments: [
                  {
                     name: ENV_NAME,
                     packages: [{ name: "anchor", location: anchor }],
                     connections,
                  },
               ],
            }),
         );
         server = new Server(root, path.join(root, ".crash-arm"), env);
         await server.start();
         for (const scenario of SCENARIOS) {
            expect(await publish(scenario)).toBe(200);
            const first = await build(scenario);
            expect([first.status, first.error ?? null]).toEqual([
               "MANIFEST_FILE_READY",
               null,
            ]);
            setup[scenario] = first;
            before[scenario] = await valueOf(tableOf(scenario, "a"));
            expect(typeof before[scenario]).toBe("number");
         }
         // A host's bind and a caller's drop act on a table that no run's
         // record names: the record is deleted (which drops nothing), and
         // the package then answers live, or refuses when it declares so.
         for (const scenario of [
            "bind",
            "kept",
            "drop",
            "hostbound",
            "refusing",
         ] as const) {
            await deleteRun(scenario, setup[scenario]!.id);
            const now = await answer(scenario);
            expect([now.status, now.servedFrom ?? null, now.reason]).toEqual(
               scenario === "refusing" ? REFUSED : [200, null, undefined],
            );
            expect(await valueOf(tableOf(scenario, "a"))).toBe(
               before[scenario],
            );
            // What /status says of them is left to the rows named for it: a
            // change of it then fails those, and not every row from here.
         }
         await server.stop();
      }, 900_000);

      // A test that fails part way leaves no server holding the root.
      afterEach(() => server?.kill());

      afterAll(async () => {
         await server?.kill();
         for (const dir of [root, srcRoot]) {
            if (dir) fs.rmSync(dir, { recursive: true, force: true });
         }
         for (const name of databases) {
            await admin(`DROP DATABASE IF EXISTS ${name} WITH (FORCE)`).catch(
               () => undefined,
            );
         }
      });

      const forced = (scenario: Scenario) => () =>
         send(`${pkgApi(scenario)}/materializations`, "POST", {
            forceRefresh: true,
         });

      /** The tables that the interrupted run of `scenario` recorded it writes, if any. */
      async function recordedWrites(scenario: Scenario): Promise<unknown> {
         const interrupted = (await settledRuns(scenario)).filter(
            (r) => r.metadata?.errorCode === "RUN_INTERRUPTED",
         );
         expect(interrupted).toHaveLength(1);
         return interrupted[0]!.metadata?.writesTables;
      }

      /** What a run killed before it built anything left, and that the next build commits. */
      async function expectNothingOfTheRun(scenario: Scenario): Promise<void> {
         expect(await outlines(scenario)).toEqual([
            {
               status: "MANIFEST_FILE_READY",
               errorCode: null,
               resumed: null,
               resume: false,
               tables: tablesOf(scenario),
            },
            // Settled when the store opened, and never resumed: it had
            // recorded no table as built.
            {
               status: "FAILED",
               errorCode: "RUN_INTERRUPTED",
               resumed: "nothing_recorded",
               resume: false,
               tables: [],
            },
         ]);
         // The setup build's table, which still answers.
         expect(await expectServedFromItsTable(scenario)).toBe(
            before[scenario],
         );
         expect(await tablesLike(tableOf(scenario, ""))).toEqual(
            tablesOf(scenario),
         );
         await expectNextBuildCommits(scenario);
      }

      describe("a run's claim", () => {
         it("killed once its row holds the package's slot: the run is FAILED as interrupted and not resumed, the previous build's table answers, and the next build commits", async () => {
            await crashAt("run-created", forced("created"));
            await server.start();
            try {
               // Killed before the write that records them.
               expect(await recordedWrites("created")).toBeUndefined();
               await expectNothingOfTheRun("created");
            } finally {
               await server.stop();
            }
         });

         it("killed once it recorded the tables it writes: the run is FAILED as interrupted and not resumed, the previous build's table answers, and the next build commits", async () => {
            await crashAt("run-claimed", forced("claimed"));
            await server.start();
            try {
               // Killed after that write: a restart leaves the same either
               // side of it, so the record itself says where the kill struck.
               expect(await recordedWrites("claimed")).toEqual(
                  tablesOf("claimed"),
               );
               await expectNothingOfTheRun("claimed");
            } finally {
               await server.stop();
            }
         });
      });

      describe("a run's commit", () => {
         it("killed once its manifest is recorded, before the commit: the run is FAILED as interrupted, one resume keeps the table it swapped in and commits, and that table answers", async () => {
            await crashAt("run-rows-ready", forced("rows"));
            await server.start();
            try {
               expect(await outlines("rows")).toEqual([
                  {
                     status: "MANIFEST_FILE_READY",
                     errorCode: null,
                     resumed: null,
                     resume: false,
                     tables: tablesOf("rows"),
                  },
                  // Its manifest stays on the record; nothing reads it.
                  {
                     status: "FAILED",
                     errorCode: "RUN_INTERRUPTED",
                     resumed: "resumed",
                     resume: false,
                     tables: tablesOf("rows"),
                  },
                  {
                     status: "MANIFEST_FILE_READY",
                     errorCode: null,
                     resumed: null,
                     resume: true,
                     tables: [`${tableOf("rows", "a")}:resumed`],
                  },
               ]);
               // The interrupted run's build: the resume built nothing.
               expect(await expectServedFromItsTable("rows")).not.toBe(
                  before.rows,
               );
               expect(await tablesLike(tableOf("rows", ""))).toEqual(
                  tablesOf("rows"),
               );
               await expectNextBuildCommits("rows");
            } finally {
               await server.stop();
            }
         });

         it("killed once it is committed, before anything is bound again: the run stays MANIFEST_FILE_READY, nothing is resumed, and its table answers", async () => {
            await crashAt("run-file-ready", forced("file"));
            await server.start();
            try {
               const committed = {
                  status: "MANIFEST_FILE_READY",
                  errorCode: null,
                  resumed: null,
                  resume: false,
                  tables: tablesOf("file"),
               };
               expect(await outlines("file")).toEqual([committed, committed]);
               expect(await expectServedFromItsTable("file")).not.toBe(
                  before.file,
               );
               await expectNextBuildCommits("file");
            } finally {
               await server.stop();
            }
         });
      });

      describe("a host's bind", () => {
         /** Bound to the host's manifest, and answered from the table it names. */
         async function expectBound(
            scenario: Scenario,
            location: string,
         ): Promise<void> {
            expect(await manifestLocationOf(scenario)).toBe(location);
            expect(await bindingOf(scenario)).toEqual({
               manifestBindingStatus: "bound",
               boundManifestUri: location,
               boundManifestDigest: expect.stringMatching(/^[0-9a-f]{64}$/),
            });
            expect(await expectServedFromItsTable(scenario)).toBe(
               before[scenario],
            );
            // No run built it here: the bind alone says what answers.
            expect(await runs(scenario)).toEqual([]);
         }

         /** The same bind again answers 200 and changes nothing. */
         async function expectBindAgain(
            scenario: Scenario,
            location: string,
         ): Promise<void> {
            const again = await fetch(
               `${pkgApi(scenario)}/versions/1.0.0/manifest`,
               {
                  method: "PUT",
                  headers: json,
                  body: JSON.stringify({ manifestLocation: location }),
               },
            );
            expect([again.status, await again.text()]).toEqual([
               200,
               expect.anything(),
            ]);
            await expectBound(scenario, location);
         }

         it("killed once the version's row names the manifest: the restart binds it from the row, the table it names answers, and the same bind again changes nothing", async () => {
            const location = hostManifest("bind");
            await crashAt("version-bound", () =>
               send(`${pkgApi("bind")}/versions/1.0.0/manifest`, "PUT", {
                  manifestLocation: location,
               }),
            );
            await server.start();
            try {
               await expectBound("bind", location);
               await expectBindAgain("bind", location);
            } finally {
               await server.stop();
            }
         });

         it("killed once the version's binding row is written: the restart binds the manifest, the table it names answers, and the same bind again changes nothing", async () => {
            const location = hostManifest("kept");
            await crashAt("binding-kept", () =>
               send(`${pkgApi("kept")}/versions/1.0.0/manifest`, "PUT", {
                  manifestLocation: location,
               }),
            );
            await server.start();
            try {
               await expectBound("kept", location);
               await expectBindAgain("kept", location);
            } finally {
               await server.stop();
            }
         });
      });

      describe("a caller's drop", () => {
         it("killed once the table is dropped: the table is gone, the package answers live, the same drop again is 404 TABLE_NOT_FOUND, and the next build commits", async () => {
            const table = tableOf("drop", "a");
            await crashAt(`table-dropped:${table}`, () =>
               send(dropUrl("drop"), "DELETE"),
            );
            await server.start();
            try {
               expect(await tablesLike(tableOf("drop", ""))).toEqual([]);
               expect(await runs("drop")).toEqual([]);
               const live = await answer("drop");
               expect([live.status, live.servedFrom]).toEqual([200, null]);
               // No record of the package names the table any more, so
               // nothing proves that the drop is a repeat.
               const again = await fetch(dropUrl("drop"), { method: "DELETE" });
               expect([
                  again.status,
                  ((await again.json()) as { reason?: string }).reason,
               ]).toEqual([404, "TABLE_NOT_FOUND"]);
               await expectNextBuildCommits("drop");
            } finally {
               await server.stop();
            }
         });
      });

      describe("a clean-up", () => {
         it("a package's delete killed after the first of its two drops: the package and its run's record stay, the dropped table's source answers live, and the same delete again drops the rest and removes the package", async () => {
            const [a, b] = tablesOf("cleanup");
            await crashAt(`table-dropped:${a}`, () =>
               send(pkgApi("cleanup"), "DELETE"),
            );
            await server.start();
            try {
               // Nothing of the delete reached the store: the run still
               // names both tables, one of which is gone.
               expect(await outlines("cleanup")).toEqual([
                  {
                     status: "MANIFEST_FILE_READY",
                     errorCode: null,
                     resumed: null,
                     resume: false,
                     tables: [a, b],
                  },
               ]);
               expect(await tablesLike(tableOf("cleanup", ""))).toEqual([b]);
               const live = await answer("cleanup");
               expect([live.status, live.servedFrom]).toEqual([200, null]);
               const again = await fetch(pkgApi("cleanup"), {
                  method: "DELETE",
               });
               expect([again.status, await again.text()]).toEqual([200, ""]);
               expect(await tablesLike(tableOf("cleanup", ""))).toEqual([]);
               const gone = await fetch(pkgApi("cleanup"));
               await gone.text();
               expect(gone.status).toBe(404);
            } finally {
               await server.stop();
            }
         });
      });

      describe("what /status says a version is bound to", () => {
         // Its run's record is deleted, which drops no table: the table is in
         // the warehouse and nothing in the store names it.
         it("a version that no manifest and no run's record names is unbound after a restart, with no URI and no digest, before and after its first query, and is answered live", async () => {
            await server.start();
            try {
               expect(await valueOf(tableOf("hostbound", "a"))).toBe(
                  before.hostbound,
               );
               expect(await bindingOf("hostbound")).toEqual(UNBOUND);
               const live = await answer("hostbound");
               expect([live.status, live.servedFrom]).toEqual([200, null]);
               expect(await bindingOf("hostbound")).toEqual(UNBOUND);
            } finally {
               await server.stop();
            }
         });

         it("the same version, when its source declares refuse, is unbound after a restart and refuses the query: 409 SOURCE_REFUSED, never a live answer", async () => {
            await server.start();
            try {
               expect(await valueOf(tableOf("refusing", "a"))).toBe(
                  before.refusing,
               );
               expect(await bindingOf("refusing")).toEqual(UNBOUND);
               const refused = await answer("refusing");
               expect([
                  refused.status,
                  refused.servedFrom ?? null,
                  refused.reason,
               ]).toEqual(REFUSED);
               expect(await bindingOf("refusing")).toEqual(UNBOUND);
            } finally {
               await server.stop();
            }
         });

         // Today's behavior, pinned: `bound` does not always come with a URI
         // or a digest. A standalone server's own committed run binds its
         // tables with neither (bind_version.ts, `statusOf`, `from: "runs"`).
         it("a version served from this server's own committed run is reported bound with no URI and no digest", async () => {
            await server.start();
            try {
               await expectServedFromItsTable("ownruns");
               expect(await bindingOf("ownruns")).toEqual({
                  manifestBindingStatus: "bound",
                  boundManifestUri: null,
                  boundManifestDigest: null,
               });
            } finally {
               await server.stop();
            }
         });
      });
   });
}
