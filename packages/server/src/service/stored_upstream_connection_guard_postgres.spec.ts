// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A build reads a stored upstream only when it was built on the connection of
 * the source being compiled. Two connections a host gives one fingerprint
 * (their digest) address identical SQL alike: `s_alpha` and `s_zeta` below
 * share one content address. A downstream on zeta, `d_zeta`, must never be
 * built from alpha's table of `s`, whether a host hands that table over by
 * reference or the run built it itself; else its own table, stamped with
 * zeta's connection, would pass every serve-time check and hand zeta's readers
 * alpha's rows. What it stores, and what it answers, are zeta's rows.
 *
 * Needs a real Postgres: set PUBLISHER_TEST_POSTGRES_URL.
 */
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import fs from "fs";
import os from "os";
import path from "path";
import { Client } from "pg";
import type {
   Materialization,
   ResourceRepository,
} from "../storage/DatabaseInterface";
import { DuckDBConnection } from "../storage/duckdb/DuckDBConnection";
import { createDuckDBRepository } from "../storage/duckdb/DuckDBRepository";
import { initializeSchema } from "../storage/duckdb/schema";
import { freshLoadPool } from "../test_helpers/conformance/package_runner";
import { serviceOverEnvironment } from "../test_helpers/materialization_service_harness";
import { writePackageFiles } from "../test_helpers/temp_package";
import { unrecordedAudit } from "./access_record";
import { Environment } from "./environment";
import { parsePackageName } from "./identity";
import type { MaterializationService } from "./materialization/run/materialization_service";
import { QueryPrivileges } from "./model_query_request";
import type { Package } from "./package";

const POSTGRES_URL = process.env.PUBLISHER_TEST_POSTGRES_URL;
const ENV = "e1";
const PKG = "pkg";
const ALPHA = "conn_up_alpha";
const ZETA = "conn_up_zeta";

/** A connection string reaching the server with `schema` on its search_path. */
function urlWithSearchPath(schema: string): string {
   const url = new URL(POSTGRES_URL!);
   url.searchParams.set("options", `-c search_path=${schema}`);
   return url.toString();
}

const MODEL = `##! experimental.persistence
#@ persist
source: s_alpha is ${ALPHA}.sql("SELECT tenant FROM orders") -> { select: tenant }

#@ persist
source: s_zeta is ${ZETA}.sql("SELECT tenant FROM orders") -> { select: tenant }

#@ persist name="${ALPHA}.o_built"
source: o_alpha is ${ALPHA}.sql("SELECT tenant, 1 AS one FROM orders") -> {
  select: tenant, one
}

#@ persist name="${ZETA}.d_zeta_built"
source: d_zeta is s_zeta -> {
  group_by: tenant
  aggregate: n is count()
}
`;

/** Zeta's own rows: three of them. Alpha has two. */
const ZETA_ROWS = [{ tenant: ZETA, n: 3 }];

describe.skipIf(!POSTGRES_URL)(
   "a build reads a stored upstream only from its own connection (Postgres)",
   () => {
      let root: string;
      let env: Environment;
      let db: DuckDBConnection;
      let repo: ResourceRepository;
      let service: MaterializationService;
      let pkg: Package;
      let admin: Client;

      const build = async (opts: object): Promise<Materialization> => {
         const created = await service.createMaterialization(ENV, PKG, opts);
         const running = (
            service as unknown as {
               runningAbortControllers: Map<string, unknown>;
            }
         ).runningAbortControllers;
         const deadline = Date.now() + 120_000;
         for (;;) {
            const m = await repo.getMaterializationById(created.id);
            if (m && ["MANIFEST_FILE_READY", "FAILED"].includes(m.status)) {
               while (running.has(created.id)) {
                  await new Promise((r) => setTimeout(r, 10));
               }
               return (await repo.getMaterializationById(created.id)) ?? m;
            }
            if (Date.now() > deadline) throw new Error("run never settled");
            await new Promise((r) => setTimeout(r, 20));
         }
      };

      /** The key `s_alpha` and `s_zeta` share. */
      const sharedKey = (): string => {
         const facade = pkg.materialization() as unknown as {
            plan: { withheldKeys: ReadonlySet<string> };
         };
         const withheld = [...(facade.plan.withheldKeys ?? [])];
         if (withheld.length > 0) return withheld[0];
         // Before the guard, the plan addressed both at it.
         return Object.values(pkg.getBuildPlan()!.sources).find(
            (s) => s.name === "s_alpha",
         )!.sourceEntityId;
      };

      const dZeta = () =>
         Object.values(pkg.getBuildPlan()?.sources ?? {}).find(
            (s) => s.name === "d_zeta",
         );

      /** What `d_zeta`'s built table holds, if a build wrote it. */
      const builtRows = async () => {
         const exists = await admin.query(
            `SELECT to_regclass('${ZETA}.d_zeta_built') AS t`,
         );
         if (!exists.rows[0].t) return undefined;
         const res = await admin.query(
            `SELECT tenant, n::int AS n FROM ${ZETA}.d_zeta_built ORDER BY 1`,
         );
         return res.rows;
      };

      /** What `d_zeta` answers. */
      const answered = async () => {
         const res = await pkg
            .getModel("m.malloy")!
            .runQuery(
               unrecordedAudit(),
               { query: "run: d_zeta -> { group_by: tenant, n }" },
               QueryPrivileges.of({ bypassFilters: true }),
            );
         return res.compactResult as unknown as { tenant: string; n: number }[];
      };

      beforeAll(async () => {
         admin = new Client({ connectionString: POSTGRES_URL });
         await admin.connect();
         for (const [schema, count] of [
            [ALPHA, 2],
            [ZETA, 3],
         ] as const) {
            await admin.query(`DROP SCHEMA IF EXISTS ${schema} CASCADE`);
            await admin.query(`CREATE SCHEMA ${schema}`);
            await admin.query(
               `CREATE TABLE ${schema}.orders AS SELECT '${schema}'::text AS tenant FROM generate_series(1, ${count})`,
            );
         }
         // Alpha's stored table of `s`, as a build on alpha wrote it.
         await admin.query(
            `CREATE TABLE ${ALPHA}.s_built AS SELECT tenant FROM ${ALPHA}.orders`,
         );
         await freshLoadPool();
         root = fs.realpathSync(
            fs.mkdtempSync(path.join(os.tmpdir(), "conn-up-")),
         );
         const envPath = path.join(root, "env");
         fs.mkdirSync(envPath);
         writePackageFiles(
            path.join(envPath, PKG),
            { "m.malloy": MODEL },
            { manifest: { name: PKG, description: "fixture" } },
         );
         db = new DuckDBConnection(":memory:");
         await db.initialize();
         await initializeSchema(db);
         await db.run(
            "INSERT INTO environments (id, name, path, created_at, updated_at) VALUES (?, ?, ?, now(), now())",
            ["env-1", ENV, envPath],
         );
         repo = createDuckDBRepository(db);
         env = await Environment.create(
            ENV,
            envPath,
            [ALPHA, ZETA].map((name) => ({
               name,
               type: "postgres",
               fingerprint: "one-project-wide-fingerprint",
               postgresConnection: {
                  connectionString: urlWithSearchPath(name),
               },
            })) as never,
            [],
         );
         await env.addPackage(PKG);
         pkg = await env.getPackage(parsePackageName(PKG), false);
         service = serviceOverEnvironment(
            () => repo,
            () => env,
         );
      }, 120_000);

      afterAll(async () => {
         await env?.closeAllConnections().catch(() => undefined);
         await db?.close();
         for (const schema of [ALPHA, ZETA]) {
            await admin
               ?.query(`DROP SCHEMA IF EXISTS ${schema} CASCADE`)
               .catch(() => undefined);
         }
         await admin?.end().catch(() => undefined);
         fs.rmSync(root, { recursive: true, force: true });
         await freshLoadPool();
      });

      for (const named of [true, false]) {
         it(`never builds the zeta downstream from alpha's table handed over by reference${named ? "" : " that names no connection"}`, async () => {
            await admin.query(`DROP TABLE IF EXISTS ${ZETA}.d_zeta_built`);
            const d = dZeta();
            if (d) {
               const run = await build({
                  buildInstructions: [
                     {
                        sourceEntityId: d.sourceEntityId,
                        sourceID: d.sourceID,
                        materializedTableId: "mt-d",
                        physicalTableName: `${ZETA}.d_zeta_built`,
                        realization: "COPY",
                     },
                  ],
                  referenceManifest: [
                     {
                        sourceEntityId: sharedKey(),
                        physicalTableName: `${ALPHA}.s_built`,
                        ...(named ? { connectionName: ALPHA } : {}),
                     },
                  ],
               });
               // Built from zeta's own rows, or not built at all.
               const rows = await builtRows();
               if (run.status === "MANIFEST_FILE_READY" && rows) {
                  expect(rows).toEqual(ZETA_ROWS);
               }
            }
            expect(await answered()).toEqual(ZETA_ROWS);
         });
      }

      it("never builds the zeta downstream from alpha's table a run built itself, and builds the package's other sources", async () => {
         await admin.query(`DROP TABLE IF EXISTS ${ZETA}.d_zeta_built`);
         const run = await build({});
         const rows = await builtRows();
         if (rows) expect(rows).toEqual(ZETA_ROWS);
         expect(await answered()).toEqual(ZETA_ROWS);
         // A source no other connection shares an address with is built.
         const other = await admin.query(
            `SELECT count(*)::int AS c FROM ${ALPHA}.o_built`,
         );
         expect(other.rows[0].c).toBe(2);
         expect(run.status).not.toBe("CANCELLED");
      });

      it("plans no source at the shared address, and plans the downstream only over its own connection's rows", () => {
         const names = Object.values(pkg.getBuildPlan()?.sources ?? {}).map(
            (s) => s.name,
         );
         expect(names).not.toContain("s_alpha");
         expect(names).not.toContain("s_zeta");
      });
   },
);
