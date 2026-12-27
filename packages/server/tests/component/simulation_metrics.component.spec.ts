// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Simulated materialization records no production metric but its CPU: the
 * models it compiles (`publisher_model_compiles_total`). Its build, the
 * plan it derives, its reads, and the bind and recompile over its predicted
 * tables run under `withoutMetrics`, and a query routed to a simulated table
 * counts no route metric (`publisher_query_route_total`,
 * `publisher_query_route_duration_ms`), since that table does not exist.
 * The query's own duration is still recorded, labelled
 * `malloy.materialization.mode: simulated`, as before.
 *
 * A simulated load and query of a package records every series a load and
 * query of the same package with simulation off records, with the same
 * counts, and nothing more, once the labelled query durations are folded
 * into their unlabelled series: on DuckDB, and on a Postgres warehouse when
 * `PUBLISHER_TEST_POSTGRES_URL` names a server.
 * There are two exceptions. The simulation's own read count is recorded by
 * the environment after the unmetered scope has ended. The model compiles
 * count higher: a simulation compiles its models over the predicted tables,
 * and that CPU is spent though the tables do not exist.
 * A real run's served query still counts its route.
 */

import {
   afterAll,
   afterEach,
   beforeEach,
   describe,
   expect,
   it,
} from "bun:test";
import { PostgresConnection } from "@malloydata/db-postgres";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { resetMaterializationTelemetryForTesting } from "../../src/materialization_metrics";
import { unrecordedAudit } from "../../src/service/governance/access_record";
import { Environment } from "../../src/service/environment/environment";
import { parsePackageName } from "../../src/service/core/identity";
import type { MaterializationService } from "../../src/service/materialization/run/materialization_service";
import { QueryPrivileges } from "../../src/service/query/model_query_request";
import type { Package } from "../../src/service/package/package";
import type { ResourceRepository } from "../../src/storage/DatabaseInterface";
import { DuckDBConnection } from "../../src/storage/duckdb/DuckDBConnection";
import { createDuckDBRepository } from "../../src/storage/duckdb/DuckDBRepository";
import { initializeSchema } from "../../src/storage/duckdb/schema";
import { freshLoadPool } from "../../src/test_helpers/conformance/package_runner";
import { serviceOverEnvironment } from "../../src/test_helpers/materialization_service_harness";
import {
   startMetricsHarness,
   type MetricsHarness,
} from "../../src/test_helpers/metrics_harness";
import { installSettings } from "../../src/test_helpers/settings_env";
import { writePackageFiles } from "../../src/test_helpers/temp_package";
import { heldModel } from "../../src/test_helpers/spec_environment";

/** A pair table, an extension over it, and a `#(materialize)` source. */
const MODEL = `##! experimental.persistence
source: items is duckdb.sql("""SELECT * FROM (VALUES (100, 1, 3.0), (101, 1, 4.5), (102, 2, 6.0), (103, 3, 1.5)) AS t(item_id, order_id, price)""") extend {
  primary_key: item_id
}

#(materialize) inline=["items"]
source: orders is duckdb.sql("""SELECT * FROM (VALUES (1, 'x'), (2, 'x'), (3, 'y'), (4, 'z')) AS t(id, cust)""") extend {
  primary_key: id
  join_many: items is items on items.order_id = id
}

#(materialize)
source: pe is orders extend {
  dimension: cust_up is upper(cust)
}

#(materialize)
source: p is duckdb.sql("""SELECT * FROM (VALUES ('a', 1), ('a', 2), ('b', 5)) AS t(cat, amt)""") -> {
  group_by: cat
  aggregate: total is amt.sum()
}
`;

const QUERIES = [
   "run: p -> { select: cat, total; order_by: cat }",
   "run: orders -> { group_by: cust; aggregate: price_sum is items.price.sum(); order_by: cust }",
   "run: pe -> { group_by: cust_up; aggregate: n is count(); order_by: cust_up }",
];

const ask = async (p: Package, query: string) =>
   (await heldModel(p, "model.malloy"))!.runQuery(
      unrecordedAudit(),
      { query },
      QueryPrivileges.of({}),
   );

let harness: MetricsHarness;
beforeEach(async () => {
   harness = await startMetricsHarness();
   resetMaterializationTelemetryForTesting();
});
afterEach(async () => {
   await harness.shutdown();
});

/** A package to load and query, on the connections it needs. */
interface Fixture {
   model: string;
   queries: readonly string[];
   connections: unknown[];
}

const DUCKDB: Fixture = {
   model: MODEL,
   queries: QUERIES,
   connections: [],
};

/**
 * Load the package from a watched mount, simulation on or off, run every
 * query, and return what the whole registry recorded.
 */
async function loadAndQuery(
   simulate: boolean,
   fixture: Fixture,
): Promise<Record<string, number>> {
   const rootDir = fs.mkdtempSync(
      path.join(os.tmpdir(), "simulation-metrics-"),
   );
   const envPath = path.join(rootDir, "env");
   fs.mkdirSync(envPath);
   const sourceDir = path.join(rootDir, "src", "pkg");
   writePackageFiles(sourceDir, { "model.malloy": fixture.model });
   fs.symlinkSync(sourceDir, path.join(envPath, "pkg"), "dir");
   const { restore } = installSettings({
      env: { PUBLISHER_MATERIALIZE_SIMULATE: simulate ? "true" : "false" },
   });
   const env = await Environment.create(
      "e",
      envPath,
      fixture.connections as never,
   );
   try {
      const p = await env.getPackage(parsePackageName("pkg"), false);
      expect(p.materialization().materializationSummary()?.mode).toBe(
         simulate ? "simulated" : "local",
      );
      for (const query of fixture.queries) await ask(p, query);
      return await harness.collectAll();
   } finally {
      await env.closeAllConnections().catch(() => undefined);
      restore();
      fs.rmSync(rootDir, { recursive: true, force: true });
   }
}

const SIMULATED_MODE = "malloy.materialization.mode";

/**
 * The one metric that measures the simulation itself (the warehouse reads
 * its predictions made), recorded once `bindSimulation`'s `withoutMetrics`
 * scope has returned, never inside it.
 */
const SIMULATION_ONLY = "publisher_materialization_simulation_reads_total";

/**
 * The models compiled, by reason. A simulation compiles them again over its
 * predicted tables, and the count is of the CPU spent, so it is recorded
 * there too (`recordModelCompile`) and is higher than with simulation off.
 */
const MODEL_COMPILES = "publisher_model_compiles_total";

/** How many models `recorded` counts as compiled, whatever the reason. */
const modelCompiles = (recorded: Record<string, number>): number =>
   Object.entries(recorded)
      .filter(([key]) => key.startsWith(MODEL_COMPILES))
      .reduce((sum, [, count]) => sum + count, 0);

/**
 * The session broker's series: its pools are the process's, shared by the two
 * runs, so when a session closes (idle, or as an environment's connections
 * close) depends on the order the runs ran in, not on simulation.
 */
const SESSION_BROKER = "publisher_db_session";

/** A query looks at its own reads only where a table, or a simulated one, is bound. */
const QUERY_WALKS = "publisher_query_walks_total";

/** A package's own DuckDB is opened by the first that needs it: a simulation may be. */
const SANDBOX_OPENS = "publisher_duckdb_sandbox_opens_total";

/**
 * `recorded` without the series the comparison leaves out: the session
 * broker's ({@link SESSION_BROKER}), {@link QUERY_WALKS}, {@link SANDBOX_OPENS} and
 * {@link MODEL_COMPILES}, which is compared apart.
 */
function comparable(recorded: Record<string, number>): Record<string, number> {
   return Object.fromEntries(
      Object.entries(recorded).filter(
         ([key]) =>
            !key.startsWith(SESSION_BROKER) &&
            !key.startsWith(MODEL_COMPILES) &&
            !key.startsWith(QUERY_WALKS) &&
            !key.startsWith(SANDBOX_OPENS),
      ),
   );
}

/**
 * `recorded` with each query duration labelled simulated folded into the
 * same series without that label, as a server with simulation off records
 * it: the one series simulation is meant to add. The simulation's own read
 * count, recorded outside the scope, is left out, and so is what
 * {@link comparable} leaves out.
 */
function withSimulatedLabelFolded(
   recorded: Record<string, number>,
): Record<string, number> {
   const out: Record<string, number> = {};
   for (const [key, value] of Object.entries(comparable(recorded))) {
      const at = key.indexOf("{");
      const name = key.slice(0, at);
      if (name === SIMULATION_ONLY) continue;
      const attributes = JSON.parse(key.slice(at)) as Record<string, unknown>;
      if (attributes[SIMULATED_MODE] === "simulated") {
         delete attributes[SIMULATED_MODE];
         delete attributes["malloy.model.query.measured_on"];
      }
      const folded = `${name}${JSON.stringify(attributes)}`;
      out[folded] = (out[folded] ?? 0) + value;
   }
   return out;
}

/** What a simulated and a simulation-off load and query of `fixture` record. */
async function bothRecorded(fixture: () => Fixture): Promise<{
   simulated: Record<string, number>;
   live: Record<string, number>;
}> {
   const simulated = await loadAndQuery(true, fixture());
   await harness.shutdown();
   harness = await startMetricsHarness();
   resetMaterializationTelemetryForTesting();
   const live = await loadAndQuery(false, fixture());
   return { simulated, live };
}

/** The assertions every fixture shares. */
function expectNothingSimulationAdds(recorded: {
   simulated: Record<string, number>;
   live: Record<string, number>;
}): void {
   const { simulated, live } = recorded;
   // Simulation predicted tables and routed queries to them.
   expect(
      Object.keys(simulated).some((k) =>
         k.includes(`"${SIMULATED_MODE}":"simulated"`),
      ),
   ).toBe(true);
   expect(
      Object.keys(simulated).filter((k) =>
         k.startsWith("publisher_query_route_"),
      ),
   ).toEqual([]);
   // It counted the reads its predictions made, and only it does.
   expect(
      Object.keys(simulated).some((k) => k.startsWith(SIMULATION_ONLY)),
   ).toBe(true);
   expect(Object.keys(live).some((k) => k.startsWith(SIMULATION_ONLY))).toBe(
      false,
   );
   // Its compiles over the predicted tables count on top of the load's own.
   expect(modelCompiles(live)).toBeGreaterThan(0);
   expect(modelCompiles(simulated)).toBeGreaterThan(modelCompiles(live));
   // Every other series, and every other count, as with simulation off.
   expect(withSimulatedLabelFolded(simulated)).toEqual(comparable(live));
}

describe("simulated materialization and the metric registry", () => {
   it("records every series and count a load and query with simulation off records, and nothing more, beyond the query durations labelled simulated (DuckDB)", async () => {
      expectNothingSimulationAdds(await bothRecorded(() => DUCKDB));
   });
});

const POSTGRES_URL = process.env.PUBLISHER_TEST_POSTGRES_URL;

describe.skipIf(!POSTGRES_URL)(
   "simulated materialization and the metric registry (Postgres)",
   () => {
      const token = `${process.pid}_${Date.now()}`;
      const parsed = new URL(POSTGRES_URL ?? "postgres://x@localhost/x");
      const pg = {
         host: parsed.hostname,
         port: Number(parsed.port || 5432),
         userName: decodeURIComponent(parsed.username),
         password: decodeURIComponent(parsed.password),
      };
      const admin = () =>
         new PostgresConnection({
            name: "admin",
            connectionString: POSTGRES_URL,
         });
      const databases: string[] = [];

      /** A fresh warehouse, so neither run sees the other's. */
      async function postgresFixture(n: number): Promise<Fixture> {
         const warehouseDb = `simmetrics_wh_${token}_${n}`;
         databases.push(warehouseDb);
         const a = admin();
         await a.runSQL(`CREATE DATABASE ${warehouseDb}`);
         await a.close();
         const seed = new PostgresConnection({
            name: "seed",
            connectionString: `${parsed.protocol}//${parsed.username}:${parsed.password}@${parsed.host}/${warehouseDb}`,
         });
         await seed.runSQL(
            "CREATE TABLE public.sm_items AS SELECT * FROM (VALUES (100, 1, 3.0), (101, 1, 4.5), (102, 2, 6.0), (103, 3, 1.5)) AS t(item_id, order_id, price)",
         );
         await seed.runSQL(
            "CREATE TABLE public.sm_orders AS SELECT * FROM (VALUES (1, 'x'), (2, 'x'), (3, 'y'), (4, 'z')) AS t(id, cust)",
         );
         await seed.close();
         return {
            model: POSTGRES_MODEL,
            queries: POSTGRES_QUERIES,
            connections: [
               {
                  name: "warehouse",
                  type: "postgres",
                  postgresConnection: { ...pg, databaseName: warehouseDb },
               },
            ],
         };
      }

      afterAll(async () => {
         const a = admin();
         for (const db of databases) {
            await a
               .runSQL(`DROP DATABASE IF EXISTS ${db} WITH (FORCE)`)
               .catch(() => undefined);
         }
         await a.close();
      });

      it("records every series and count a load and query with simulation off records, and nothing more, beyond the query durations labelled simulated", async () => {
         const simulated = await loadAndQuery(true, await postgresFixture(1));
         await harness.shutdown();
         harness = await startMetricsHarness();
         resetMaterializationTelemetryForTesting();
         const live = await loadAndQuery(false, await postgresFixture(2));
         expectNothingSimulationAdds({ simulated, live });
      }, 120_000);
   },
);

/** A pair table, and `#(materialize)` sources over it, over that, and over the warehouse. */
const POSTGRES_MODEL = `##! experimental.persistence
source: items is warehouse.table('public.sm_items') extend {
  primary_key: item_id
}

#(materialize) inline=["items"]
source: orders is warehouse.table('public.sm_orders') extend {
  primary_key: id
  join_many: items is items on items.order_id = id
}

#(materialize)
source: p is orders -> {
  group_by: id
  aggregate: n is count(), price_avg is items.price.avg()
}

#(materialize)
source: p2 is p -> {
  group_by: many is n > 1
  aggregate: c is count()
}

#(materialize)
source: d is warehouse.table('public.sm_orders') -> {
  group_by: cust
  aggregate: k is count()
}
`;

const POSTGRES_QUERIES = [
   "run: p -> { select: id, n; order_by: id }",
   "run: p2 -> { select: many, c; order_by: many }",
   "run: d -> { select: cust, k; order_by: cust }",
   "run: orders -> { group_by: cust; aggregate: price_sum is items.price.sum(); order_by: cust }",
];

describe("a real run's served query still counts its route", () => {
   let restore: () => void;
   let root: string;
   let env: Environment;
   let db: DuckDBConnection;
   let repo: ResourceRepository;
   let service: MaterializationService;
   let pkg: Package;

   const build = async (): Promise<string> => {
      const created = await service.createMaterialization("e1", "pkg", {});
      const running = (
         service as unknown as { runningAbortControllers: Map<string, unknown> }
      ).runningAbortControllers;
      const deadline = Date.now() + 120_000;
      for (;;) {
         const m = await repo.getMaterializationById(created.id);
         if (m && ["MANIFEST_FILE_READY", "FAILED"].includes(m.status)) {
            while (running.has(created.id)) {
               await new Promise((resolve) => setTimeout(resolve, 10));
            }
            return m.status;
         }
         if (Date.now() > deadline) throw new Error("run never settled");
         await new Promise((resolve) => setTimeout(resolve, 20));
      }
   };

   afterAll(async () => {
      await env?.closeAllConnections().catch(() => undefined);
      await db?.close();
      if (root) fs.rmSync(root, { recursive: true, force: true });
      restore?.();
      await freshLoadPool();
   });

   it("counts publisher_query_route_total and its duration for a query a built table answers", async () => {
      restore = installSettings({ env: {} }).restore;
      await freshLoadPool();
      root = fs.realpathSync(
         fs.mkdtempSync(path.join(os.tmpdir(), "simulation-metrics-real-")),
      );
      const envPath = path.join(root, "env");
      fs.mkdirSync(envPath);
      writePackageFiles(
         path.join(envPath, "pkg"),
         { "model.malloy": MODEL },
         { manifest: { name: "pkg", description: "fixture" } },
      );
      db = new DuckDBConnection(":memory:");
      await db.initialize();
      await initializeSchema(db);
      await db.run(
         "INSERT INTO environments (id, name, path, created_at, updated_at) VALUES (?, ?, ?, now(), now())",
         ["env-1", "e1", envPath],
      );
      repo = createDuckDBRepository(db);
      env = await Environment.create("e1", envPath, [] as never, [] as never);
      await env.addPackage("pkg");
      pkg = await env.getPackage(parsePackageName("pkg"), false);
      service = serviceOverEnvironment(
         () => repo,
         () => env,
      );
      expect(await build()).toBe("MANIFEST_FILE_READY");
      const result = await ask(pkg, QUERIES[0]);
      expect(result.path?.servedBy.kind).toBe("materialized");
      expect(
         await harness.collectCounter("publisher_query_route_total", {
            outcome: "used",
         }),
      ).toBeGreaterThan(0);
      expect(
         (await harness.collectHistogram("publisher_query_route_duration_ms"))
            .count,
      ).toBeGreaterThan(0);
   }, 300_000);
});
