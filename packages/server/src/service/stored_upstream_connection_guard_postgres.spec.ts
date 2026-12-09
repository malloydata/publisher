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
import { withNativeSchema } from "../test_helpers/host_manifest";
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

// `#@ persist` on a source is `#(materialize)`'s synonym: each downstream is
// an extension with its own line, so it builds over its parent's table.
const MODEL = `##! experimental.persistence
#@ persist
source: s_alpha is ${ALPHA}.sql("SELECT tenant FROM orders") -> { select: tenant }

#@ persist
source: s_zeta is ${ZETA}.sql("SELECT tenant FROM orders") -> { select: tenant }

#@ persist name="${ALPHA}.o_built"
source: o_alpha is ${ALPHA}.sql("SELECT tenant, 1 AS one FROM orders") -> {
  select: tenant, one
}

#@ persist name="${ALPHA}.q_built"
source: q_alpha is o_alpha extend { dimension: two is one + 1 }

#@ persist name="${ZETA}.d_zeta_built"
source: d_zeta is s_zeta extend { dimension: tenant2 is tenant }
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

      /**
       * The keys the plan withholds: the one `s_alpha` and `s_zeta` share,
       * and the zeta downstream's own.
       */
      const withheldKeys = (): string[] => {
         const facade = pkg.materialization() as unknown as {
            plan: { withheldKeys?: ReadonlySet<string> };
         };
         return [...(facade.plan.withheldKeys ?? [])].sort();
      };

      /** What `d_zeta`'s built table holds, if a build wrote it. */
      const builtRows = async () => {
         const exists = await admin.query(
            `SELECT to_regclass('${ZETA}.d_zeta_built') AS t`,
         );
         if (!exists.rows[0].t) return undefined;
         const res = await admin.query(
            `SELECT tenant, count(*)::int AS n FROM ${ZETA}.d_zeta_built GROUP BY 1 ORDER BY 1`,
         );
         return res.rows;
      };

      /** What `d_zeta` answers, and from where. */
      const answered = async () => {
         const res = await pkg.getModel("m.malloy")!.runQuery(
            unrecordedAudit(),
            {
               query: "run: d_zeta -> { group_by: tenant; aggregate: n is count() }",
            },
            QueryPrivileges.of({ bypassFilters: true }),
         );
         return {
            rows: res.compactResult as unknown as {
               tenant: string;
               n: number;
            }[],
            servedBy: res.path?.servedBy.kind ?? "live",
         };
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
         // A table of `o_alpha` a host holds, built on alpha.
         await admin.query(
            `CREATE TABLE ${ALPHA}.o_ref AS SELECT tenant, 1 AS one FROM ${ALPHA}.orders`,
         );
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

      // First, before any run of this package records a table of
      // `o_alpha` that a later run would carry instead of the reference.
      for (const named of [false, true])
         it(`builds alpha's downstream over a host's reference only when it names its connection${named ? " (named)" : " (unnamed: refused, typed)"}`, async () => {
            await admin.query(`DROP TABLE IF EXISTS ${ALPHA}.q_built`);
            const sources = Object.values(pkg.getBuildPlan()!.sources);
            const q = sources.find((s) => s.name === "q_alpha")!;
            const o = sources.find((s) => s.name === "o_alpha")!;
            const run = await build({
               buildInstructions: [
                  {
                     sourceEntityId: q.sourceEntityId,
                     sourceID: q.sourceID,
                     materializedTableId: "mt-q",
                     physicalTableName: `${ALPHA}.q_built`,
                     realization: "COPY",
                  },
               ],
               referenceManifest: [
                  {
                     sourceEntityId: o.sourceEntityId,
                     physicalTableName: `${ALPHA}.o_ref`,
                     ...(named ? { connectionName: ALPHA } : {}),
                  },
               ],
            });
            const failures = Object.values(
               (
                  run.manifest as {
                     failures?: Record<
                        string,
                        { code?: string; retryable?: boolean; reason: string }
                     >;
                  }
               )?.failures ?? {},
            );
            if (named) {
               expect(run.status).toBe("MANIFEST_FILE_READY");
               expect(failures).toEqual([]);
            } else {
               // Alpha and zeta share a digest, so an unnamed reference
               // does not prove which connection built its table.
               expect(run.status).toBe("FAILED");
               // An extension's build over its parent's table refuses it
               // with the reason alone: no failure code names this case yet.
               expect(failures.map((f) => f.retryable)).toEqual([false]);
               expect(failures[0].reason).toContain(
                  "'o_alpha''s manifest entry names no connection",
               );
               const exists = await admin.query(
                  `SELECT to_regclass('${ALPHA}.q_built') AS t`,
               );
               expect(exists.rows[0].t).toBeNull();
            }
         });

      it("leaves the shared sources and the zeta downstream out of the plan, each with its reason", () => {
         const plan = pkg.getBuildPlan()!;
         expect(
            Object.values(plan.sources)
               .map((s) => s.name)
               .sort(),
         ).toEqual(["o_alpha", "q_alpha"]);
         expect(
            (plan.omittedSources ?? []).map((o) => [
               o.sourceID.split("@")[0],
               o.reason,
            ]),
         ).toEqual([
            ["d_zeta", "upstream_address_shared_across_connections"],
            ["s_alpha", "address_shared_across_connections"],
            ["s_zeta", "address_shared_across_connections"],
         ]);
         // The shared key, and the downstream's own.
         expect(withheldKeys().length).toBeGreaterThanOrEqual(2);
      });

      for (const named of [true, false]) {
         it(`builds nothing for a host that instructs the zeta downstream over alpha's table${named ? "" : " that names no connection"}`, async () => {
            await admin.query(`DROP TABLE IF EXISTS ${ZETA}.d_zeta_built`);
            const keys = withheldKeys();
            // At whichever key a host still holds for it: the plan has none.
            for (const key of keys) {
               let run: Materialization | undefined;
               try {
                  run = await build({
                     buildInstructions: [
                        {
                           sourceEntityId: key,
                           materializedTableId: `mt-${key.slice(0, 8)}`,
                           physicalTableName: `${ZETA}.d_zeta_built`,
                           realization: "COPY",
                        },
                     ],
                     referenceManifest: keys
                        .filter((k) => k !== key)
                        .map((k) => ({
                           sourceEntityId: k,
                           physicalTableName: `${ALPHA}.s_built`,
                           ...(named ? { connectionName: ALPHA } : {}),
                        })),
                  });
               } catch {
                  // Refused outright: an address the plan does not hold.
               }
               expect(run?.status).not.toBe("MANIFEST_FILE_READY");
               expect(await builtRows()).toBeUndefined();
            }
            expect(await answered()).toEqual({
               rows: ZETA_ROWS,
               servedBy: "live",
            });
         });
      }

      it("never builds the zeta downstream from alpha's table a run built itself, and builds the package's other sources", async () => {
         await admin.query(`DROP TABLE IF EXISTS ${ZETA}.d_zeta_built`);
         await build({});
         expect(await builtRows()).toBeUndefined();
         expect(await answered()).toEqual({
            rows: ZETA_ROWS,
            servedBy: "live",
         });
         // A source no other connection shares an address with is built.
         const other = await admin.query(
            `SELECT count(*)::int AS c FROM ${ALPHA}.o_built`,
         );
         expect(other.rows[0].c).toBe(2);
      });

      for (const named of [true, false]) {
         it(`serves no table of the zeta downstream a host still holds${named ? ", whatever connection it names" : " that names no connection"}`, async () => {
            // A table built before this rule, from alpha's rows, stamped zeta.
            await admin.query(`DROP TABLE IF EXISTS ${ZETA}.d_tainted`);
            await admin.query(
               `CREATE TABLE ${ZETA}.d_tainted AS SELECT '${ALPHA}'::text AS tenant, 2::bigint AS n`,
            );
            const manifest = path.join(root, `tainted-${named}.json`);
            fs.writeFileSync(
               manifest,
               JSON.stringify({
                  builtAt: new Date().toISOString(),
                  strict: false,
                  entries: Object.fromEntries(
                     withheldKeys().map((key) => [
                        key,
                        withNativeSchema(
                           {
                              sourceEntityId: key,
                              sourceName: "d_zeta",
                              physicalTableName: `${ZETA}.d_tainted`,
                              ...(named ? { connectionName: ZETA } : {}),
                           },
                           [
                              { name: "tenant", type: "text" },
                              { name: "n", type: "bigint" },
                           ],
                        ),
                     ]),
                  ),
               }),
            );
            await (
               env as unknown as {
                  bindManifest(pkg: Package, uri: string): Promise<void>;
               }
            ).bindManifest(pkg, manifest);
            expect(
               Object.keys(
                  pkg.materialization().getBuildManifestEntries() ?? {},
               ),
            ).toEqual([]);
            expect(await answered()).toEqual({
               rows: ZETA_ROWS,
               servedBy: "live",
            });
         });
      }
   },
);
