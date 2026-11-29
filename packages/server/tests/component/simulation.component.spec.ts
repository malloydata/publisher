// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Simulated materialization over a direct connection, end to end through a
 * real Environment, on DuckDB (the package's own sandbox) and, when
 * `PUBLISHER_TEST_POSTGRES_URL` names a server, on Postgres (a database of
 * its own, dropped after). A watched package (mounted in place, as watch
 * mode mounts it) is planned, its build simulated and bound; a query routed
 * to a simulated table is answered from live, with the routed answer's path
 * report, `mode: simulated` and `measuredOn: live`, and the same rows as
 * with simulation off, for a gated entry point too. A save re-simulates; a
 * save that does not compile keeps the previous simulation, stale. Nothing
 * is written: no table in the warehouse, no run record or ledger row in the
 * store.
 */

import { DuckDBConnection as MalloyDuckDBConnection } from "@malloydata/db-duckdb";
import { PostgresConnection } from "@malloydata/db-postgres";
import { afterAll, beforeAll, describe, expect, it, spyOn } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import {
   IndexSourceUnbuiltError,
   SimulationActiveError,
} from "../../src/errors";
import { unrecordedAudit } from "../../src/service/access_record";
import { Environment } from "../../src/service/environment";
import { parsePackageName } from "../../src/service/identity";
import { QueryPrivileges } from "../../src/service/model_query_request";
import type { SimulationCache } from "../../src/service/materialization";
import { readOneTable } from "../../src/service/materialization/run/database_column_read";
import { ReadBudget } from "../../src/service/materialization/simulation_facts";
import type { Package } from "../../src/service/package";
import { DuckDBConnection } from "../../src/storage/duckdb/DuckDBConnection";
import { createDuckDBRepository } from "../../src/storage/duckdb/DuckDBRepository";
import { initializeSchema } from "../../src/storage/duckdb/schema";
import { serviceOverEnvironment } from "../../src/test_helpers/materialization_service_harness";
import { installSettings } from "../../src/test_helpers/settings_env";
import { writePackageFiles } from "../../src/test_helpers/temp_package";

const POSTGRES_URL = process.env.PUBLISHER_TEST_POSTGRES_URL;

/** Each table the model reads: its columns and rows, as SQL both engines read. */
const TABLES: Record<string, { columns: string; rows: string }> = {
   orders: {
      columns: "id, region, amount",
      rows: "(1, 'east', 10.5), (2, 'west', 3.5), (3, 'east', 7.0)",
   },
   crew_src: {
      columns: "flight_id, size",
      rows: "(1, 3), (3, 2), (5, 4)",
   },
   flights_src: {
      columns: "id, carrier",
      rows: "(1, 'AA'), (2, 'AA'), (3, 'BB')",
   },
   // The types Malloy's own spelling loses: a decimal, a float4, a text.
   typed_src: {
      columns: "d, r, t",
      rows: "(1.25::numeric(10,2), 1.5::real, 'x'::text), (2.50::numeric(10,2), 2.5::real, 'y'::text)",
   },
};

/** A read-only connection to a warehouse table's engine, for a look. */
type Look = {
   dialectName: string;
   runSQL: (sql: string) => Promise<{ rows: Record<string, unknown>[] }>;
   close?: () => Promise<void>;
};

interface Warehouse {
   label: string;
   /** The Malloy source that reads `table`. */
   source: (table: string) => string;
   /** The environment's connections, and what to tear down. */
   setup: () => Promise<{ connections: unknown[]; drop: () => Promise<void> }>;
   /** A connection to where the package's tables live, for a look. */
   look: (pkg: Package) => Promise<Look>;
}

const valuesOf = (table: string) =>
   `SELECT * FROM (VALUES ${TABLES[table].rows}) AS t(${TABLES[table].columns})`;

const DUCKDB: Warehouse = {
   label: "DuckDB",
   source: (table) => `duckdb.sql("""${valuesOf(table)}""")`,
   setup: async () => ({ connections: [], drop: async () => {} }),
   // The package's own sandbox, never closed here: the package serves on it.
   look: async (pkg) => {
      const c = await pkg.getMalloyConnection("duckdb");
      return {
         dialectName: c.dialectName,
         runSQL: (sql: string) =>
            c.runSQL(sql) as Promise<{ rows: Record<string, unknown>[] }>,
      };
   },
};

let postgresDb: string | undefined;

const postgresAt = (name: string) => {
   const parsed = new URL(POSTGRES_URL!);
   return new PostgresConnection({
      name,
      connectionString: `postgres://${parsed.username}:${parsed.password}@${parsed.host}/${postgresDb}`,
   });
};

const POSTGRES: Warehouse = {
   label: "Postgres",
   source: (table) => `warehouse.table('public.${table}')`,
   setup: async () => {
      const db = `simulation_${process.pid}_${Date.now()}`;
      postgresDb = db;
      const admin = new PostgresConnection({
         name: "admin",
         connectionString: POSTGRES_URL,
      });
      await admin.runSQL(`CREATE DATABASE ${db}`);
      const parsed = new URL(POSTGRES_URL!);
      const config = {
         host: parsed.hostname,
         port: Number(parsed.port || 5432),
         userName: decodeURIComponent(parsed.username),
         password: decodeURIComponent(parsed.password),
         databaseName: db,
      };
      const seed = postgresAt("seed");
      for (const table of Object.keys(TABLES)) {
         await seed.runSQL(`CREATE TABLE ${table} AS ${valuesOf(table)}`);
      }
      await seed.close();
      return {
         connections: [
            { name: "warehouse", type: "postgres", postgresConnection: config },
         ],
         drop: async () => {
            await admin
               .runSQL(`DROP DATABASE IF EXISTS ${db} WITH (FORCE)`)
               .catch(() => undefined);
            await admin.close();
         },
      };
   },
   look: async () => postgresAt("look") as unknown as Look,
};

/** The tables `look`'s engine holds now. */
async function tablesIn(look: Look): Promise<string[]> {
   const sql =
      look.dialectName === "postgres"
         ? "SELECT row_to_json(t) AS row FROM (SELECT table_name FROM information_schema.tables WHERE table_schema = 'public') t"
         : "SELECT table_name FROM information_schema.tables";
   const result = await look.runSQL(sql);
   return result.rows.map((r) => String(r.table_name));
}

/**
 * The package: a `#(materialize)` source, a `#@ persist` rollup, a gated
 * entry point, chained builds over each (a `#(materialize)` extension and a
 * `#@ persist` over a persist), a `#(rollup)` whose grain a join_one keys on
 * (so its build checks the key), and a persist over the types Malloy's own
 * spelling loses.
 */
const model = (
   w: Warehouse,
   extra = "",
) => `##! experimental { persistence givens }
source: orders is ${w.source("orders")} extend { primary_key: id }

#(materialize)
source: orders_m is orders extend {
  measure: total is amount.sum()
  measure: n is count()
}

#@ persist name="by_region"
source: by_region is orders -> {
  group_by: region
  aggregate: total is amount.sum()
}

#(materialize)
source: orders_m_east is orders_m extend {
  where: region = 'east'
  dimension: loud is upper(region)
}

#@ persist name="region_top"
source: region_top is by_region -> {
  select: region, total
  where: total > 5
}

source: crew is ${w.source("crew_src")} extend {
  primary_key: flight_id
  #(rollup) grain=["flight_id"]
  measure: crew_size is size.sum()
}

source: flights is ${w.source("flights_src")} extend {
  primary_key: id
  join_one: crew with id
  measure: flight_count is count()
}

#@ persist name="typed"
source: typed is ${w.source("typed_src")} -> {
  group_by: d, r, t
  aggregate: n is count(), s is d.sum()
}

#(secure)
given: REGIONS :: string[]

#(access_filter) region in $REGIONS
source: scoped is orders_m extend { where: region in $REGIONS }
${extra}`;

const QUERY =
   "run: orders_m -> { group_by: region; aggregate: total; order_by: region }";

for (const warehouse of POSTGRES_URL ? [DUCKDB, POSTGRES] : [DUCKDB]) {
   describe(`simulated materialization over ${warehouse.label}`, () => {
      let rootDir: string;
      let sourceDir: string;
      let env: Environment;
      let drop: () => Promise<void>;
      let restore: () => void;
      let store: DuckDBConnection;

      const writeModel = (text: string) =>
         fs.writeFileSync(path.join(sourceDir, "model.malloy"), text);

      const pkg = () => env.getPackage(parsePackageName("pkg"), false);

      const run = async (
         p: Package,
         query: string,
         givens?: Record<string, unknown>,
      ) => {
         const audit = unrecordedAudit();
         const result = await p
            .getModel("model.malloy")!
            .runQuery(
               audit,
               { query, ...(givens ? { givens } : {}) } as never,
               QueryPrivileges.of({}),
            );
         return { result, audit };
      };

      beforeAll(async () => {
         rootDir = fs.mkdtempSync(path.join(os.tmpdir(), "simulation-"));
         const envPath = path.join(rootDir, "env");
         fs.mkdirSync(envPath);
         sourceDir = path.join(rootDir, "src", "pkg");
         writePackageFiles(sourceDir, {
            "model.malloy": model(warehouse),
         });
         // Mounted in place, as watch mode mounts a package.
         fs.symlinkSync(sourceDir, path.join(envPath, "pkg"), "dir");
         ({ restore } = installSettings({
            env: { PUBLISHER_MATERIALIZE_SIMULATE: "true" },
         }));
         const set = await warehouse.setup();
         drop = set.drop;
         env = await Environment.create(
            "e",
            envPath,
            set.connections as never,
            [],
         );
         store = new DuckDBConnection(":memory:");
         await store.initialize();
         await initializeSchema(store);
      });

      afterAll(async () => {
         await env.closeAllConnections().catch(() => undefined);
         await store.close();
         await drop();
         restore();
         fs.rmSync(rootDir, { recursive: true, force: true });
      });

      it("simulates the build and binds it, mode simulated", async () => {
         const p = await pkg();
         const mz = p.materialization();
         expect(mz.materializationSummary()?.mode).toBe("simulated");
         expect(mz.materializationDigest()?.mode).toBe("simulated");
         const build = mz.simulatedBuild()!;
         const tables = [...build.tables.values()];
         expect(tables.map((t) => nameOf(t.sourceName)).sort()).toEqual(
            [
               "by_region",
               "crew rollup",
               "orders_m",
               "orders_m_east",
               "region_top",
               "typed",
            ].sort(),
         );
         // Every read made, the chained builds' included: their reads are
         // over the SQL with the upstream inlined, never its table.
         expect(build.notes).toEqual([]);
         for (const t of tables) {
            expect(t.readSQL).not.toContain(
               tables.find(
                  (u) => u !== t && t.buildSQL.includes(u.physicalTableName),
               )?.physicalTableName ?? "\u0000",
            );
            expect(t.entry.mode).toBe("simulated");
            expect(t.entry.builtAt).toBe(build.builtAt);
            expect(t.entry.physicalTableName).not.toContain("preview_");
            expect(t.method).toBe("described");
            expect(t.buildSQL.length).toBeGreaterThan(0);
            expect(t.contract.columns.length).toBe(t.columns.length);
         }
         const byRegion = tables.find((t) => t.sourceName === "by_region")!;
         expect(byRegion.columns.map((c) => c.name)).toEqual([
            "region",
            "total",
         ]);
         // Every item is predicted and says so.
         const summary = mz.materializationSummary()!;
         for (const item of summary.items) {
            expect(item.mode).toBe("simulated");
            const facts = new Map(item.facts?.map((f) => [f.fact, f]));
            expect(facts.get("storedTypes")?.basis).toBe("predicted");
            expect(facts.get("table")?.basis).toBe("predicted");
            expect(facts.get("freshness")?.basis).toBe("not_knowable_locally");
            expect(
               item.facts
                  ?.filter((f) => f.fact === "collation")
                  .map((f) => f.basis),
            ).toEqual(["exact"]);
         }
         // A chained build reads its upstream's table at the name the build
         // would write.
         const east = tables.find((t) => t.sourceName === "orders_m_east")!;
         const parent = tables.find((t) => t.sourceName === "orders_m")!;
         expect(east.buildSQL).toContain(parent.physicalTableName);
      });

      it("answers a query routed to a simulated table from live", async () => {
         const p = await pkg();
         const { result, audit } = await run(p, QUERY);
         expect(result.compactResult).toEqual([
            { region: "east", total: 17.5 },
            { region: "west", total: 3.5 },
         ]);
         expect(result.servedFrom).toBe("database");
         const servedBy = result.path!.servedBy;
         expect(servedBy.kind).not.toBe("live");
         expect(servedBy.mode).toBe("simulated");
         expect(servedBy.measuredOn).toBe("live");
         expect(servedBy.tableSql).toContain(
            mz(p).find((t) => t.sourceName === "orders_m")!.physicalTableName,
         );
         // The access record says simulated, never a stored hit, and keeps
         // no SQL.
         expect(audit.mode).toBe("simulated");
         expect(audit.path?.servedBy.mode).toBe("simulated");
         expect(audit.path?.servedBy.measuredOn).toBe("live");
         expect(JSON.stringify(audit.path)).not.toContain("SELECT");
      });

      it("answers a gated entry point as live does, for a restricted caller", async () => {
         const p = await pkg();
         const east = await run(
            p,
            "run: scoped -> { group_by: region; aggregate: total }",
            { REGIONS: ["east"] },
         );
         expect(east.result.compactResult).toEqual([
            { region: "east", total: 17.5 },
         ]);
         const none = await run(
            p,
            "run: scoped -> { group_by: region; aggregate: total }",
            { REGIONS: ["north"] },
         );
         expect(none.result.compactResult).toEqual([]);
         await expect(
            run(p, "run: scoped -> { group_by: region; aggregate: total }"),
         ).rejects.toThrow();
      });

      it("predicts the native types a real build's table holds", async () => {
         const p = await pkg();
         const look = await warehouse.look(p);
         try {
            for (const t of mz(p).filter((x) => x.tier === "database")) {
               const name = `cmp_${t.sourceName.replace(/\W/g, "_")}`;
               await look.runSQL(`CREATE TABLE ${name} AS ${t.readSQL}`);
               const read = await readOneTable(look as never, name);
               if ("unread" in read.columns) throw new Error("unread");
               const built = new Map(
                  read.columns.columns.map((c) => [c.name, c.nativeType ?? ""]),
               );
               for (const c of t.columns) {
                  // Postgres's `pg_typeof` names no modifier.
                  const want = (built.get(c.name) ?? "").toLowerCase();
                  const got = c.nativeType.toLowerCase();
                  expect({
                     table: t.sourceName,
                     column: c.name,
                     type: got,
                  }).toEqual({
                     table: t.sourceName,
                     column: c.name,
                     type: got.includes("(")
                        ? want
                        : want.replace(/\(.*\)$/, ""),
                  });
               }
               await look.runSQL(`DROP TABLE ${name}`);
            }
            const typed = mz(p).find((x) => x.sourceName === "typed")!;
            const types = new Map(
               typed.columns.map((c) => [c.name, c.nativeType.toLowerCase()]),
            );
            expect(
               [...types.values()].some(
                  (v) => v.startsWith("decimal") || v.startsWith("numeric"),
               ),
            ).toBe(true);
            expect(types.get("r")).toMatch(/^(float|real)$/);
         } finally {
            await look.close?.();
         }
      });

      it("predicts a rollup's key check, with only counts", async () => {
         const p = await pkg();
         const rollup = mz(p).find((t) =>
            t.sourceName.startsWith("crew__rollup"),
         )!;
         expect(rollup.keys).toEqual([
            {
               contractKey: "rollup:flight_id",
               check: { unique: true, level: "rollup" },
               counts: { found: 0 },
            },
         ]);
         const item = p
            .materialization()
            .materializationSummary()!
            .items.find((i) => i.kind === "rollup")!;
         expect(item.facts?.find((f) => f.fact === "keyUniqueness")).toEqual({
            fact: "keyUniqueness",
            value: "rollup:flight_id: unique",
            basis: "predicted",
            method: "aggregate",
         });
      });

      it("answers a chained source's query from live", async () => {
         const p = await pkg();
         const { result } = await run(
            p,
            "run: orders_m_east -> { group_by: loud; aggregate: total }",
         );
         expect(result.compactResult).toEqual([{ loud: "EAST", total: 17.5 }]);
         expect(result.path?.servedBy.mode).toBe("simulated");
         const top = await run(
            p,
            "run: region_top -> { select: region, total; order_by: region }",
         );
         expect(top.result.compactResult).toEqual([
            { region: "east", total: 17.5 },
         ]);
         expect(top.result.path?.servedBy.measuredOn).toBe("live");
      });

      it("refuses an index query on a source whose table is simulated, as with none built", async () => {
         const p = await pkg();
         await expect(
            p.getModel("model.malloy")!.runQuery(
               unrecordedAudit(),
               {
                  query: "run: orders_m -> { group_by: region }",
                  queryMetadataInput: { queryClass: "index" },
               } as never,
               QueryPrivileges.of({}),
            ),
         ).rejects.toBeInstanceOf(IndexSourceUnbuiltError);
      });

      it("forgets what it read on reload_package, and not on a save", async () => {
         const caches = (
            env as unknown as {
               simulationCaches: Map<string, SimulationCache>;
            }
         ).simulationCaches;
         const cache = caches.get("pkg")!;
         const clear = spyOn(cache, "clear");
         try {
            await env.getPackage(parsePackageName("pkg"), true);
            expect(clear).not.toHaveBeenCalled();
            await env.getPackage(parsePackageName("pkg"), true, {
               refreshSchemas: true,
            });
            expect(clear).toHaveBeenCalledTimes(1);
         } finally {
            clear.mockRestore();
         }
      });

      it("reads again on the next save what failed, and says a failed native read's types are declared", async () => {
         const p = await pkg();
         const caches = (
            env as unknown as {
               simulationCaches: Map<string, SimulationCache>;
            }
         ).simulationCaches;
         caches.get("pkg")!.clear();
         // The connection a save's plan reads with: the environment's shared
         // Postgres one, or (DuckDB) the sandbox the reloaded package opens,
         // reached through its class.
         const target = (warehouse === DUCKDB
            ? MalloyDuckDBConnection.prototype
            : await p
                 .getMalloyConfig()
                 .connections.lookupConnection("warehouse")) as unknown as {
            runSQL: (sql: string, options?: unknown) => Promise<unknown>;
         };
         const runSQL = target.runSQL;
         // The native-type read fails; every other read answers.
         const failing = spyOn(target, "runSQL").mockImplementation(
            async function (this: unknown, sql: string, options?: unknown) {
               if (/^DESCRIBE SELECT|pg_typeof\(/.test(sql)) {
                  throw new Error("the native read failed");
               }
               return runSQL.call(this, sql, options);
            },
         );
         let guessed: Package;
         try {
            guessed = await env.getPackage(parsePackageName("pkg"), true);
         } finally {
            failing.mockRestore();
         }
         const typed = mz(guessed).find((t) => t.sourceName === "typed")!;
         expect(typed.method).toBe("declared");
         expect(
            guessed
               .materialization()
               .simulatedBuild()!
               .notes.some((n) => n.step === "describe"),
         ).toBe(true);
         // A guessed type is never judged gate-exact: the computed columns
         // (a plain copy keeps its catalog type, never guessed).
         for (const name of ["n", "s"]) {
            expect(
               typed.contract.columns.find((c) => c.name === name)?.gateExact,
            ).toBe(false);
         }
         // Not kept: the next save reads it again.
         const again = await env.getPackage(parsePackageName("pkg"), true);
         const read = mz(again).find((t) => t.sourceName === "typed")!;
         expect(read.method).toBe("described");
         expect(again.materialization().simulatedBuild()!.notes).toEqual([]);
      });

      it("keeps a read that started and ran out of time unread until reload_package; asks again one that never started", async () => {
         const p = await pkg();
         const caches = (
            env as unknown as {
               simulationCaches: Map<string, SimulationCache>;
            }
         ).simulationCaches;
         caches.get("pkg")!.clear();
         const target = (warehouse === DUCKDB
            ? MalloyDuckDBConnection.prototype
            : await p
                 .getMalloyConfig()
                 .connections.lookupConnection("warehouse")) as unknown as {
            runSQL: (sql: string, options?: unknown) => Promise<unknown>;
         };
         const runSQL = target.runSQL;
         const NATIVE = /^DESCRIBE SELECT|pg_typeof\(/;
         // The native-type read runs out of time, as `started` says; every
         // other read answers. Each native read made is counted.
         let started = true;
         let natives = 0;
         const slow = new Error("slow");
         const reads = spyOn(target, "runSQL").mockImplementation(
            async function (this: unknown, sql: string, options?: unknown) {
               if (NATIVE.test(sql)) {
                  natives++;
                  throw slow;
               }
               return runSQL.call(this, sql, options);
            },
         );
         const run = ReadBudget.prototype.run;
         const budget = spyOn(ReadBudget.prototype, "run").mockImplementation(
            async function (
               this: ReadBudget,
               read: (signal: AbortSignal) => Promise<unknown>,
            ) {
               try {
                  return await run.call(this, read);
               } catch (err) {
                  if (err !== slow) throw err;
                  return { timedOut: true as const, started };
               }
            } as typeof run,
         );
         const typedOf = (q: Package) =>
            mz(q).find((t) => t.sourceName === "typed")!;
         try {
            const timedOut = await env.getPackage(
               parsePackageName("pkg"),
               true,
            );
            expect(typedOf(timedOut).method).toBe("declared");
            expect(natives).toBeGreaterThan(0);
            // Kept: the next save asks no native read again, still declared.
            natives = 0;
            const kept = await env.getPackage(parsePackageName("pkg"), true);
            expect(natives).toBe(0);
            expect(typedOf(kept).method).toBe("declared");
            reads.mockRestore();
            // reload_package clears it: read again, and now described.
            const reloaded = await env.getPackage(
               parsePackageName("pkg"),
               true,
               {
                  refreshSchemas: true,
               },
            );
            expect(typedOf(reloaded).method).toBe("described");
            // A read that never started (the budget spent) is asked again on
            // the next save.
            caches.get("pkg")!.clear();
            started = false;
            spyOn(target, "runSQL").mockImplementation(async function (
               this: unknown,
               sql: string,
               options?: unknown,
            ) {
               if (NATIVE.test(sql)) throw slow;
               return runSQL.call(this, sql, options);
            });
            const spent = await env.getPackage(parsePackageName("pkg"), true);
            expect(typedOf(spent).method).toBe("declared");
            (
               target.runSQL as unknown as { mockRestore: () => void }
            ).mockRestore();
            const retried = await env.getPackage(parsePackageName("pkg"), true);
            expect(typedOf(retried).method).toBe("described");
         } finally {
            budget.mockRestore();
            const left = target.runSQL as unknown as {
               mockRestore?: () => void;
            };
            left.mockRestore?.();
         }
      });

      // DuckDB's strings are judged by the live read (Postgres's by the
      // identity read): one that fails answers no column, never throwing.
      if (warehouse === DUCKDB) {
         it("records a database string whose collation read failed as unread, and reads it again next save", async () => {
            (
               env as unknown as {
                  simulationCaches: Map<string, SimulationCache>;
               }
            ).simulationCaches
               .get("pkg")!
               .clear();
            const target = MalloyDuckDBConnection.prototype as unknown as {
               runSQL: (sql: string, options?: unknown) => Promise<unknown>;
            };
            const runSQL = target.runSQL;
            const failing = spyOn(target, "runSQL").mockImplementation(
               async function (this: unknown, sql: string, options?: unknown) {
                  if (/current_setting\('default_collation'\)/.test(sql)) {
                     throw new Error("the collation read failed");
                  }
                  return runSQL.call(this, sql, options);
               },
            );
            let failed: Package;
            try {
               failed = await env.getPackage(parsePackageName("pkg"), true);
            } finally {
               failing.mockRestore();
            }
            const regionOf = (q: Package) =>
               mz(q)
                  .find((t) => t.sourceName === "by_region")!
                  .contract.columns.find((c) => c.name === "region");
            expect(regionOf(failed)).toMatchObject({
               compare: "none",
               compareFrom: "unread",
            });
            expect(
               failed
                  .materialization()
                  .simulatedBuild()!
                  .notes.some(
                     (n) =>
                        n.step === "collations" && n.sourceName === "by_region",
                  ),
            ).toBe(true);
            // Not kept: the next save reads it again.
            const again = await env.getPackage(parsePackageName("pkg"), true);
            expect(regionOf(again)?.compareFrom).not.toBe("unread");
            expect(again.materialization().simulatedBuild()!.notes).toEqual([]);
         });
      }

      it("writes nothing: no table, no run record, no ledger row", async () => {
         const p = await pkg();
         const look = await warehouse.look(p);
         const names = await tablesIn(look).finally(() => look.close?.());
         for (const t of mz(p)) {
            expect(names).not.toContain(t.physicalTableName);
         }
         const service = serviceOverEnvironment(
            () => createDuckDBRepository(store),
            () => env,
         );
         await expect(
            service.createMaterialization("e", "pkg", {}),
         ).rejects.toBeInstanceOf(SimulationActiveError);
         for (const table of ["materializations", "incremental_ledger"]) {
            const rows = await store.all(`SELECT count(*) AS n FROM ${table}`);
            expect(Number((rows[0] as { n: unknown }).n)).toBe(0);
         }
      });

      it("re-simulates on a save that compiles", async () => {
         const before = (await pkg()).materialization().simulatedBuild()!;
         writeModel(
            model(
               warehouse,
               `
#@ persist name="by_id"
source: by_id is orders -> { group_by: id; aggregate: total is amount.sum() }
`,
            ),
         );
         // Watch mode's recompile of a saved file.
         const reloaded = await env.getPackage(parsePackageName("pkg"), true);
         const after = reloaded.materialization().simulatedBuild()!;
         expect(after).not.toBe(before);
         expect(
            [...after.tables.values()].map((t) => nameOf(t.sourceName)).sort(),
         ).toEqual(
            [
               "by_id",
               "by_region",
               "crew rollup",
               "orders_m",
               "orders_m_east",
               "region_top",
               "typed",
            ].sort(),
         );
         const { result } = await run(
            reloaded,
            "run: by_id -> { select: id, total; order_by: id }",
         );
         expect(result.compactResult).toEqual([
            { id: 1, total: 10.5 },
            { id: 2, total: 3.5 },
            { id: 3, total: 7 },
         ]);
         expect(result.path?.servedBy.mode).toBe("simulated");
      });

      it("keeps the previous simulation, stale, on a save that does not compile", async () => {
         const before = await pkg();
         const build = before.materialization().simulatedBuild();
         writeModel(`${model(warehouse)}\nsource: broken is nope\n`);
         await expect(
            env.getPackage(parsePackageName("pkg"), true),
         ).rejects.toThrow();
         const kept = await pkg();
         expect(kept).toBe(before);
         expect(kept.materialization().simulatedBuild()).toBe(build);
         expect(env.getRefusedReloads().has("pkg")).toBe(true);
         const { result } = await run(kept, QUERY);
         expect(result.path?.servedBy.mode).toBe("simulated");
         writeModel(model(warehouse));
         await env.getPackage(parsePackageName("pkg"), true);
      });
   });
}

/** A table's name, a generated rollup's by its base. */
function nameOf(sourceName: string): string {
   return sourceName.startsWith("crew__rollup") ? "crew rollup" : sourceName;
}

/** The simulated tables of `pkg`. */
function mz(pkg: Package) {
   return [...(pkg.materialization().simulatedBuild()?.tables.values() ?? [])];
}

describe("with simulation off", () => {
   it("binds nothing and answers live, as before", async () => {
      const rootDir = fs.mkdtempSync(path.join(os.tmpdir(), "simulation-off-"));
      const { restore } = installSettings({});
      try {
         const envPath = path.join(rootDir, "env");
         fs.mkdirSync(envPath);
         const sourceDir = path.join(rootDir, "src", "pkg");
         writePackageFiles(sourceDir, { "model.malloy": model(DUCKDB) });
         fs.symlinkSync(sourceDir, path.join(envPath, "pkg"), "dir");
         const env = await Environment.create("e", envPath, [], []);
         const p = await env.getPackage(parsePackageName("pkg"), false);
         expect(p.materialization().materializationSummary()?.mode).toBe(
            "local",
         );
         expect(p.materialization().simulatedBuild()).toBeUndefined();
         const result = await p
            .getModel("model.malloy")!
            .runQuery(
               unrecordedAudit(),
               { query: QUERY },
               QueryPrivileges.of({}),
            );
         expect(result.compactResult).toEqual([
            { region: "east", total: 17.5 },
            { region: "west", total: 3.5 },
         ]);
         expect(result.servedFrom).toBeNull();
         expect(result.path?.servedBy).toEqual({ kind: "live" });
         await env.closeAllConnections().catch(() => undefined);
      } finally {
         restore();
         fs.rmSync(rootDir, { recursive: true, force: true });
      }
   });
});

describe("a watched package with a manifestLocation", () => {
   it("is not simulated: it serves live, as its warning says", async () => {
      const rootDir = fs.mkdtempSync(path.join(os.tmpdir(), "simulation-ml-"));
      const { restore } = installSettings({
         env: { PUBLISHER_MATERIALIZE_SIMULATE: "true" },
      });
      try {
         const envPath = path.join(rootDir, "env");
         fs.mkdirSync(envPath);
         const sourceDir = path.join(rootDir, "src", "pkg");
         writePackageFiles(
            sourceDir,
            { "model.malloy": model(DUCKDB) },
            {
               manifest: {
                  name: "pkg",
                  manifestLocation: "https://example.invalid/manifest.json",
               } as never,
            },
         );
         fs.symlinkSync(sourceDir, path.join(envPath, "pkg"), "dir");
         const env = await Environment.create("e", envPath, [], []);
         const p = await env.getPackage(parsePackageName("pkg"), false);
         expect(p.materialization().simulatedBuild()).toBeUndefined();
         expect(
            p
               .materialization()
               .simulationManifestWarnings()
               .map((w) => w.code),
         ).toContain("simulation-manifest-bound");
         const result = await p
            .getModel("model.malloy")!
            .runQuery(
               unrecordedAudit(),
               { query: QUERY },
               QueryPrivileges.of({}),
            );
         expect(result.path?.servedBy).toEqual({ kind: "live" });
         await env.closeAllConnections().catch(() => undefined);
      } finally {
         restore();
         fs.rmSync(rootDir, { recursive: true, force: true });
      }
   });
});

for (const made of [true, false])
   describe.skipIf(!POSTGRES_URL)(
      `simulated materialization of storage= tables, a DuckLake destination with a Postgres catalog ${made ? "that exists" : "no build has created"}`,
      () => {
         let rootDir: string;
         let env: Environment;
         let drop: () => Promise<void>;
         let restore: () => void;
         let catalogDb: string;
         let dataDir: string;
         const admin = () =>
            new PostgresConnection({
               name: "admin",
               connectionString: POSTGRES_URL,
            });
         const configOf = (db: string) => {
            const parsed = new URL(POSTGRES_URL!);
            return {
               host: parsed.hostname,
               port: Number(parsed.port || 5432),
               userName: decodeURIComponent(parsed.username),
               password: decodeURIComponent(parsed.password),
               databaseName: db,
            };
         };

         beforeAll(async () => {
            rootDir = fs.mkdtempSync(
               path.join(os.tmpdir(), "simulation-lake-"),
            );
            const envPath = path.join(rootDir, "env");
            fs.mkdirSync(envPath);
            dataDir = path.join(rootDir, "lake-data");
            fs.mkdirSync(dataDir);
            const sourceDir = path.join(rootDir, "src", "pkg");
            writePackageFiles(sourceDir, {
               "model.malloy": `##! experimental.persistence
source: orders is warehouse.table('public.orders') extend { primary_key: id }

#@ persist storage="lake" name="daily"
source: daily is orders -> {
  group_by: region
  aggregate: total is amount.sum(), n is count()
}

#(materialize) storage="lake"
source: orders_lake is orders extend {
  measure: total is amount.sum()
}
`,
            });
            fs.symlinkSync(sourceDir, path.join(envPath, "pkg"), "dir");
            ({ restore } = installSettings({
               env: { PUBLISHER_MATERIALIZE_SIMULATE: "true" },
            }));
            const set = await POSTGRES.setup();
            drop = set.drop;
            catalogDb = `${postgresDb}_lake`;
            const a = admin();
            await a.runSQL(`CREATE DATABASE ${catalogDb}`);
            await a.close();
            // The lake exists, as a host's does; it holds no table. A served
            // copy compiles over a catalog it can attach read-only.
            const c = configOf(catalogDb);
            if (made) {
               const lake = new MalloyDuckDBConnection(
                  "make_lake",
                  ":memory:",
                  rootDir,
               );
               await lake.runSQL(
                  "INSTALL ducklake; LOAD ducklake; INSTALL postgres; LOAD postgres;",
               );
               await lake.runSQL(
                  `ATTACH 'ducklake:postgres:host=${c.host} port=${c.port} dbname=${c.databaseName} user=${c.userName} password=${c.password}' AS made (DATA_PATH '${dataDir}/')`,
               );
               await lake.runSQL("DETACH made");
               await lake.close();
            }
            env = await Environment.create(
               "e",
               envPath,
               set.connections as never,
               [
                  {
                     name: "lake",
                     type: "ducklake",
                     ducklakeConnection: {
                        catalog: { postgresConnection: configOf(catalogDb) },
                        storage: { bucketUrl: dataDir },
                     },
                  } as never,
               ],
            );
         });

         afterAll(async () => {
            await env.closeAllConnections().catch(() => undefined);
            const a = admin();
            await a
               .runSQL(`DROP DATABASE IF EXISTS ${catalogDb} WITH (FORCE)`)
               .catch(() => undefined);
            await a.close();
            await drop();
            restore();
            fs.rmSync(rootDir, { recursive: true, force: true });
         });

         it("predicts and binds the storage= tables, answers live, and writes nothing to the destination", async () => {
            const p = await env.getPackage(parsePackageName("pkg"), false);
            const tables = mz(p);
            // With no catalog locally, each storage= item says why it is
            // predicted answered live.
            for (const item of p.materialization().materializationSummary()!
               .items) {
               const destination = item.facts?.find(
                  (f) => f.fact === "destination",
               );
               if (made) expect(destination).toBeUndefined();
               else expect(destination?.basis).toBe("not_knowable_locally");
            }
            expect(tables.map((t) => [t.sourceName, t.tier]).sort()).toEqual([
               ["daily", "storage"],
               ["orders_lake", "storage"],
            ]);
            const daily = tables.find((t) => t.sourceName === "daily")!;
            expect(daily.entry.storageDestinationName).toBe("lake");
            expect(daily.columns.map((c) => [c.name, c.type])).toEqual([
               ["region", "VARCHAR"],
               ["total", "DECIMAL(38,0)"],
               ["n", "BIGINT"],
            ]);
            const ask = (query: string) =>
               p
                  .getModel("model.malloy")!
                  .runQuery(
                     unrecordedAudit(),
                     { query },
                     QueryPrivileges.of({}),
                  );
            const result = await ask(
               "run: daily -> { aggregate: grand is total.sum() }",
            );
            expect(result.compactResult).toEqual([{ grand: 21 }]);
            if (!made) {
               // The served copy could not re-root onto a lake that does not
               // exist: answered live, as the fact says.
               expect(result.path?.servedBy.kind).toBe("live");
               const look = new PostgresConnection({
                  name: "look",
                  connectionString: `${POSTGRES_URL!.replace(/\/[^/]*$/, "")}/${catalogDb}`,
               });
               try {
                  // Nothing created the catalog.
                  expect(await tablesIn(look as unknown as Look)).toEqual([]);
               } finally {
                  await look.close();
               }
               expect(fs.readdirSync(dataDir)).toEqual([]);
               return;
            }
            expect(result.servedFrom).toBe("storage");
            expect(result.path?.servedBy.mode).toBe("simulated");
            expect(result.path?.servedBy.measuredOn).toBe("live");
            // Ordering a string the destination compares bytewise, where the
            // source compares it under a deterministic collation, is declined,
            // as it would be over a built table: a faithful prediction.
            const ordered = await ask(
               "run: daily -> { select: region, total; order_by: region }",
            );
            expect(ordered.compactResult).toEqual([
               { region: "east", total: 17.5 },
               { region: "west", total: 3.5 },
            ]);
            expect(ordered.path?.servedBy.kind).toBe("live");
            expect(ordered.path?.considered[0]?.reason).toBe("NOT_SERVED");
            // The destination is untouched: no table in the lake's catalog, no
            // data file.
            const look = new PostgresConnection({
               name: "look",
               connectionString: `${POSTGRES_URL!.replace(/\/[^/]*$/, "")}/${catalogDb}`,
            });
            try {
               const rows = await look.runSQL(
                  "SELECT row_to_json(t) AS row FROM (SELECT count(*) AS n FROM ducklake_table) t",
               );
               expect(Number((rows.rows[0] as { n: unknown }).n)).toBe(0);
            } finally {
               await look.close();
            }
            expect(fs.readdirSync(dataDir)).toEqual([]);
         });
      },
   );
