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

import { PostgresConnection } from "@malloydata/db-postgres";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { SimulationActiveError } from "../../src/errors";
import { unrecordedAudit } from "../../src/service/access_record";
import { Environment } from "../../src/service/environment";
import { parsePackageName } from "../../src/service/identity";
import { QueryPrivileges } from "../../src/service/model_query_request";
import type { Package } from "../../src/service/package";
import { DuckDBConnection } from "../../src/storage/duckdb/DuckDBConnection";
import { createDuckDBRepository } from "../../src/storage/duckdb/DuckDBRepository";
import { initializeSchema } from "../../src/storage/duckdb/schema";
import { serviceOverEnvironment } from "../../src/test_helpers/materialization_service_harness";
import { installSettings } from "../../src/test_helpers/settings_env";
import { writePackageFiles } from "../../src/test_helpers/temp_package";

const POSTGRES_URL = process.env.PUBLISHER_TEST_POSTGRES_URL;

const ROWS = "(1, 'east', 10.5), (2, 'west', 3.5), (3, 'east', 7.0)";

interface Warehouse {
   label: string;
   /** The source the model reads, in Malloy. */
   source: string;
   /** The environment's connections, and what to tear down. */
   setup: () => Promise<{ connections: unknown[]; drop: () => Promise<void> }>;
   /** The tables the warehouse holds now. */
   tables: (pkg: Package) => Promise<string[]>;
}

const DUCKDB: Warehouse = {
   label: "DuckDB",
   source: `duckdb.sql("""
  SELECT * FROM (VALUES ${ROWS}) AS t(id, region, amount)
""")`,
   setup: async () => ({ connections: [], drop: async () => {} }),
   tables: async (pkg) => {
      const connection = await pkg.getMalloyConnection("duckdb");
      const result = await connection.runSQL(
         "SELECT table_name FROM information_schema.tables",
      );
      return result.rows.map((r) => String(r.table_name));
   },
};

let postgresDb: string | undefined;

const POSTGRES: Warehouse = {
   label: "Postgres",
   source: "warehouse.table('public.orders')",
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
      const seed = new PostgresConnection({
         name: "seed",
         connectionString: `postgres://${parsed.username}:${parsed.password}@${parsed.host}/${db}`,
      });
      await seed.runSQL(
         `CREATE TABLE orders AS SELECT * FROM (VALUES ${ROWS}) AS t(id, region, amount)`,
      );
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
   tables: async () => {
      const parsed = new URL(POSTGRES_URL!);
      const c = new PostgresConnection({
         name: "look",
         connectionString: `postgres://${parsed.username}:${parsed.password}@${parsed.host}/${postgresDb}`,
      });
      try {
         const result = await c.runSQL(
            "SELECT row_to_json(t) AS row FROM (SELECT table_name FROM information_schema.tables WHERE table_schema = 'public') t",
         );
         return result.rows.map((r) =>
            String((r as { row?: { table_name?: string } }).row?.table_name),
         );
      } finally {
         await c.close();
      }
   },
};

/** The package: a `#(materialize)` source, a `#@ persist` rollup and a gated entry point. */
const model = (
   source: string,
   extra = "",
) => `##! experimental { persistence givens }
source: orders is ${source} extend { primary_key: id }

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
            "model.malloy": model(warehouse.source),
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
         expect(tables.map((t) => t.sourceName).sort()).toEqual([
            "by_region",
            "orders_m",
         ]);
         for (const t of tables) {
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
            expect(facts.get("collation")?.basis).toBe("exact");
         }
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

      it("writes nothing: no table, no run record, no ledger row", async () => {
         const p = await pkg();
         const names = await warehouse.tables(p);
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
               warehouse.source,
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
            [...after.tables.values()].map((t) => t.sourceName).sort(),
         ).toEqual(["by_id", "by_region", "orders_m"]);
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
         writeModel(`${model(warehouse.source)}\nsource: broken is nope\n`);
         await expect(
            env.getPackage(parsePackageName("pkg"), true),
         ).rejects.toThrow();
         const kept = await pkg();
         expect(kept).toBe(before);
         expect(kept.materialization().simulatedBuild()).toBe(build);
         expect(env.getRefusedReloads().has("pkg")).toBe(true);
         const { result } = await run(kept, QUERY);
         expect(result.path?.servedBy.mode).toBe("simulated");
         writeModel(model(warehouse.source));
         await env.getPackage(parsePackageName("pkg"), true);
      });
   });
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
         writePackageFiles(sourceDir, { "model.malloy": model(DUCKDB.source) });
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
