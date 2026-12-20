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
import { fileURLToPath } from "url";
import { getFreePort, pollUntil } from "../harness/spawn_server";

/**
 * The crash matrix's rows for a run resumed on boot (run_resume.ts,
 * docs/local-state.md "A run resumed on boot"). A real server process is
 * held at a point of a standalone run of two targets (`a`, then `b`, built
 * from `a`'s table), SIGKILLed and started again on the same root, and what
 * the boot resumed is checked:
 *
 * - killed while `b` builds, while `b`'s swap is cut between its two
 *   renames, or once `b` is swapped (before the manifest): one resume, linked
 *   both ways, keeps `a` (`reused: "resumed"`), settles what the run left,
 *   builds the rest and commits, and both tables are one build's;
 * - killed while the resume itself is being created, or while it builds (a
 *   second crash): nothing is resumed again; the resume is recorded
 *   `RUN_INTERRUPTED_REPEATEDLY`, not retryable, and a build by hand works;
 * - a host-instructed run killed while it builds is never resumed.
 *
 * Each row runs on DuckDB (a file-backed connection, the catalog in
 * `publisher.db`) and, with PUBLISHER_TEST_POSTGRES_URL, on Postgres (a
 * Postgres warehouse and the catalog on Postgres). The holds are in
 * crash_matrix/resume_hold_preload.ts.
 */

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const SERVER_DIR = path.resolve(__dirname, "../..");
const PRELOAD = path.join(__dirname, "crash_matrix", "resume_hold_preload.ts");
const ENV_NAME = "resume-env";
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
         key.startsWith("CRASH_")
      ) {
         delete env[key];
      }
   }
   return env;
}

/** A server process on one root, preloaded with the resume holds. */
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

   /** Start; with `hold`, armed now when `armNow`, else by {@link arm}. */
   async start(
      hold?: string,
      opts: { armNow?: boolean; renameAside?: boolean } = {},
   ): Promise<void> {
      fs.rmSync(this.armFile, { force: true });
      if (hold && opts.armNow) fs.writeFileSync(this.armFile, "");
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
            ...(hold
               ? { CRASH_HOLD_AT: hold, CRASH_ARM_FILE: this.armFile }
               : {}),
            ...(opts.renameAside ? { CRASH_RENAME_ASIDE: "1" } : {}),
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

interface Run {
   id: string;
   status: string;
   error?: string | null;
   createdAt?: string;
   metadata?: Record<string, unknown> | null;
   manifest?: {
      entries?: Record<
         string,
         { sourceName?: string; generation?: number; reused?: string }
      >;
   } | null;
}

interface Target {
   physicalTableName: string;
   phase: string;
   generation?: number;
}

const SCENARIOS = [
   "mid-target",
   "mid-swap",
   "after-last",
   "during-resume",
   "double",
   "host",
] as const;
type Scenario = (typeof SCENARIOS)[number];

/** A table name of a scenario's: `rz_<scenario>_<suffix>`. */
const tableOf = (scenario: Scenario, suffix: string) =>
   `rz_${scenario.replace(/-/g, "_")}_${suffix}`;

for (const warehouse of ["duckdb", ...(PG_URL ? ["postgres"] : [])] as const) {
   describe(`crash matrix: a run resumed on boot (${warehouse})`, () => {
      const connection = warehouse === "duckdb" ? "filedb" : "pgwh";
      let root = "";
      let srcRoot = "";
      let server: Server;
      /** What each scenario's `a` held after the setup build. */
      const before: Partial<Record<Scenario, unknown>> = {};
      const databases: string[] = [];

      const pkgApi = (scenario: Scenario) =>
         `${server.baseUrl}/api/v0/environments/${ENV_NAME}/packages/rz-${scenario}`;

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
            `#(materialize) name="${tableOf(scenario, "a")}"`,
            "source: a is base -> { select: r }",
            `#(materialize) name="${tableOf(scenario, "b")}"`,
            "source: b is a -> { select: r }",
            "",
         ].join("\n");
      }

      async function publish(scenario: Scenario): Promise<void> {
         const dir = fs.mkdtempSync(path.join(srcRoot, `${scenario}-`));
         fs.writeFileSync(
            path.join(dir, "publisher.json"),
            JSON.stringify({ name: `rz-${scenario}`, version: "1.0.0" }),
         );
         fs.writeFileSync(path.join(dir, "model.malloy"), model(scenario));
         const res = await fetch(
            `${server.baseUrl}/api/v0/environments/${ENV_NAME}/packages`,
            {
               method: "POST",
               headers: json,
               body: JSON.stringify({ name: `rz-${scenario}`, location: dir }),
            },
         );
         expect([res.status, await res.text()]).toEqual([
            200,
            expect.anything(),
         ]);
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

      const valueOf = async (table: string) =>
         (await sql(`SELECT r FROM ${table}`))[0]?.r;

      /** The tables whose name starts with `prefix`. */
      const tablesLike = async (prefix: string) =>
         (
            await sql(
               warehouse === "duckdb"
                  ? `SELECT table_name AS t FROM information_schema.tables WHERE table_name LIKE '${prefix}%' ORDER BY 1`
                  : `SELECT tablename AS t FROM pg_tables WHERE schemaname = 'public' AND tablename LIKE '${prefix}%' ORDER BY 1`,
            )
         ).map((r) => String(r.t));

      async function runs(scenario: Scenario): Promise<Run[]> {
         return (await (
            await fetch(`${pkgApi(scenario)}/materializations`)
         ).json()) as Run[];
      }

      async function runOf(scenario: Scenario, id: string): Promise<Run> {
         return (await (
            await fetch(`${pkgApi(scenario)}/materializations/${id}`)
         ).json()) as Run;
      }

      async function targetsOf(
         scenario: Scenario,
         id: string,
      ): Promise<Target[]> {
         return (
            ((await runOf(scenario, id)) as { targets?: Target[] }).targets ??
            []
         );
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

      async function build(
         scenario: Scenario,
         body: unknown = { forceRefresh: true },
      ): Promise<Run> {
         const res = await fetch(`${pkgApi(scenario)}/materializations`, {
            method: "POST",
            headers: json,
            body: JSON.stringify(body),
         });
         const created = (await res.json()) as { id?: string };
         if (!created.id) throw new Error(`build refused: ${res.status}`);
         return settle(scenario, created.id);
      }

      /** Send a build that the hold stops; it never answers. */
      function trigger(scenario: Scenario, body: unknown): void {
         fetch(`${pkgApi(scenario)}/materializations`, {
            method: "POST",
            headers: json,
            body: JSON.stringify(body),
         }).catch(() => undefined);
      }

      /** Hold the server at `point` while `scenario`'s run reaches it, then kill it. */
      async function crashAt(
         scenario: Scenario,
         point: string,
         body: unknown = { forceRefresh: true },
         opts: { renameAside?: boolean } = {},
      ): Promise<void> {
         await server.start(point, opts);
         server.arm();
         trigger(scenario, body);
         const reached = await server.held(point);
         if (!reached) {
            throw new Error(
               `never held at ${point}:\n${server.log.slice(-4000)}`,
            );
         }
         await server.kill();
      }

      /**
       * Each run of `scenario` interrupted, once the boot has decided what
       * becomes of it (resumed, or recorded why not), and each resume, once
       * settled.
       */
      async function decided(
         scenario: Scenario,
         interrupted: number,
      ): Promise<Run[]> {
         let listed: Run[] = [];
         const ok = await pollUntil(
            async () => {
               listed = await runs(scenario);
               const swept = listed.filter(
                  (r) =>
                     r.status === "FAILED" &&
                     String(r.error ?? "").startsWith("Interrupted"),
               );
               if (swept.length < interrupted) return false;
               for (const r of swept) {
                  const m = r.metadata ?? {};
                  if (m.resumeSkipped !== undefined) continue;
                  if (typeof m.resumedBy !== "string") return false;
                  const resumed = listed.find((x) => x.id === m.resumedBy);
                  if (!resumed || !terminal(resumed.status)) return false;
               }
               return true;
            },
            120_000,
            250,
         );
         if (!ok) {
            throw new Error(
               `not decided: ${JSON.stringify(listed.map((r) => [r.id, r.status, r.metadata]))}\n${server.log.slice(-4000)}`,
            );
         }
         return listed;
      }

      const entryOf = (run: Run, name: string) =>
         Object.values(run.manifest?.entries ?? {}).find(
            (e) => e.sourceName === name,
         );

      beforeAll(async () => {
         root = fs.realpathSync(
            fs.mkdtempSync(
               path.join(os.tmpdir(), `crash-resume-${warehouse}-`),
            ),
         );
         srcRoot = fs.mkdtempSync(
            path.join(os.tmpdir(), `crash-resume-src-${warehouse}-`),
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
         if (warehouse === "postgres") {
            const url = new URL(PG_URL!);
            const warehouseDb = await database("resume_wh");
            const catalogDb = await database("resume_catalog");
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
            await publish(scenario);
            if (scenario === "host") continue;
            const first = await build(scenario);
            expect(first.status).toBe("MANIFEST_FILE_READY");
            before[scenario] = await valueOf(tableOf(scenario, "a"));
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

      /**
       * What one resume of `scenario` left: the interrupted run resumed once,
       * the resume committed with `a` kept and both tables one build's.
       */
      async function expectOneResume(
         scenario: Scenario,
         keptB: boolean,
      ): Promise<void> {
         const listed = await decided(scenario, 1);
         const interrupted = listed.find(
            (r) => typeof r.metadata?.resumedBy === "string",
         )!;
         expect(interrupted).toBeDefined();
         expect(interrupted.metadata).toMatchObject({
            errorCode: "RUN_INTERRUPTED",
            errorRetryable: true,
         });
         const resume = await settle(
            scenario,
            interrupted.metadata!.resumedBy as string,
         );
         expect([resume.status, resume.error ?? null]).toEqual([
            "MANIFEST_FILE_READY",
            null,
         ]);
         expect(resume.metadata?.resumeOf).toBe(interrupted.id);
         // One resume: the setup's build, the interrupted run and its resume.
         expect(listed).toHaveLength(3);
         // `a` kept: the interrupted run's build, at its generation.
         const a = entryOf(resume, "a")!;
         expect(a.reused).toBe("resumed");
         const recorded = (await targetsOf(scenario, interrupted.id)).find(
            (t) => t.physicalTableName === tableOf(scenario, "a"),
         );
         expect(a.generation).toBe(recorded?.generation);
         const aValue = await valueOf(tableOf(scenario, "a"));
         expect(typeof aValue).toBe("number");
         expect(aValue).not.toBe(before[scenario]);
         // `b` kept or built, and from `a`'s table either way.
         expect(entryOf(resume, "b")?.reused).toBe(
            keptB ? "resumed" : undefined,
         );
         expect(await valueOf(tableOf(scenario, "b"))).toBe(aValue);
         // Nothing of the interrupted run is left beside the served names.
         expect(await tablesLike(tableOf(scenario, ""))).toEqual([
            tableOf(scenario, "a"),
            tableOf(scenario, "b"),
         ]);
      }

      it("killed while its second target builds: one resume keeps the first, builds the second and commits", async () => {
         await crashAt("mid-target", `building:${tableOf("mid-target", "b")}`);
         await server.start();
         try {
            await expectOneResume("mid-target", false);
         } finally {
            await server.stop();
         }
      });

      it("killed between the two renames of its second target's swap: the previous table is put back, then one resume builds it and commits; the name is never left empty", async () => {
         await crashAt(
            "mid-swap",
            `swap-aside:${tableOf("mid-swap", "b")}`,
            { forceRefresh: true },
            { renameAside: true },
         );
         await server.start(undefined, { renameAside: true });
         try {
            await expectOneResume("mid-swap", false);
         } finally {
            await server.stop();
         }
      });

      it("killed after its last target swapped, before its manifest: one resume keeps both, builds nothing and commits", async () => {
         await crashAt("after-last", `swapped:${tableOf("after-last", "b")}`);
         await server.start();
         try {
            await expectOneResume("after-last", true);
         } finally {
            await server.stop();
         }
      });

      /** A double interruption's oracle: nothing resumed twice, and a build by hand works. */
      async function expectNoSecondResume(
         scenario: Scenario,
         marked: boolean,
      ): Promise<void> {
         const listed = await decided(scenario, 2);
         // The setup's build, the interrupted run and its one resume.
         expect(listed).toHaveLength(3);
         const resume = listed.find(
            (r) => typeof r.metadata?.resumeOf === "string",
         )!;
         expect(resume.metadata).toMatchObject({
            errorCode: "RUN_INTERRUPTED_REPEATEDLY",
            errorRetryable: false,
            resumeSkipped: "repeated",
         });
         const first = listed.find((r) => r.id === resume.metadata!.resumeOf)!;
         expect(first.metadata?.errorCode).toBe("RUN_INTERRUPTED");
         if (marked) {
            expect(first.metadata?.resumedBy).toBe(resume.id);
         } else {
            // Killed before it was marked: the resume supersedes it.
            expect(first.metadata?.resumeSkipped).toBe("superseded");
         }
         const retry = await build(scenario);
         expect(retry.status).toBe("MANIFEST_FILE_READY");
         expect(await valueOf(tableOf(scenario, "b"))).toBe(
            await valueOf(tableOf(scenario, "a")),
         );
      }

      it("killed while its resume is being created: nothing is resumed again, the resume is RUN_INTERRUPTED_REPEATEDLY, and a build by hand works", async () => {
         const b = tableOf("during-resume", "b");
         await crashAt("during-resume", `building:${b}`);
         await server.start("resume-created", { armNow: true });
         if (!(await server.held("resume-created"))) {
            throw new Error(`never held:\n${server.log.slice(-6000)}`);
         }
         await server.kill();
         await server.start();
         try {
            await expectNoSecondResume("during-resume", false);
         } finally {
            await server.stop();
         }
      });

      it("a double crash, the resume killed while it builds: nothing is resumed again, the resume is RUN_INTERRUPTED_REPEATEDLY, and a build by hand works", async () => {
         const b = tableOf("double", "b");
         await crashAt("double", `building:${b}`);
         await server.start(`building:${b}`, { armNow: true });
         if (!(await server.held(`building:${b}`))) {
            throw new Error(`never held:\n${server.log.slice(-6000)}`);
         }
         await server.kill();
         await server.start();
         try {
            await expectNoSecondResume("double", true);
         } finally {
            await server.stop();
         }
      });

      it("never resumes a host-instructed run: its host re-sends it", async () => {
         await server.start();
         const plan = (await (
            await fetch(`${pkgApi("host")}/build-plan`)
         ).json()) as {
            sources: Record<
               string,
               { name: string; sourceID: string; sourceEntityId: string }
            >;
         };
         await server.stop();
         const instruction = (name: string, generation: number) => {
            const p = Object.values(plan.sources).find((s) => s.name === name)!;
            return {
               sourceID: p.sourceID,
               sourceEntityId: p.sourceEntityId,
               materializedTableId: `mt-${name}`,
               generation,
               physicalTableName: tableOf("host", `host_${name}`),
               realization: "COPY",
            };
         };
         await crashAt("host", `building:${tableOf("host", "host_b")}`, {
            buildInstructions: {
               sources: [instruction("a", 1), instruction("b", 1)],
            },
         });
         await server.start();
         try {
            const listed = await decided("host", 1);
            expect(listed).toHaveLength(1);
            expect(listed[0].metadata).toMatchObject({
               mode: "orchestrated",
               errorCode: "RUN_INTERRUPTED",
               resumeSkipped: "host_instructed",
            });
            expect(listed[0].metadata?.resumedBy).toBeUndefined();
         } finally {
            await server.stop();
         }
      });
   });
}
