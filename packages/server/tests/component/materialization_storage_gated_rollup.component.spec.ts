// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A gated base's `storage=` rollup through a real build: Environment,
 * MaterializationService, `createMaterialization`, a file-backed DuckLake
 * destination (wired as materialization_storage_stacking.component.spec.ts
 * wires it), then the served query path.
 *
 * Until this fix the build's inherited-row-filter check read the rollup's
 * own gate outcome, which sees its base's gate as inherited, and refused
 * every such rollup the plan listed, so each was answered live. A rollup is
 * now admitted on its base's proven gates (`rollupGateEnforcedAtRead`), and
 * `govern()` grafts and re-proves them on the variant at read.
 *
 * Every query, for every caller, must answer exactly as live (the same rows,
 * or the same denial), and the admitted callers' answers must come from the
 * rollup. With the gated-sources switch off, an inherited gate's rollup is
 * refused at plan; with it on, it is built and served. A gate column off the
 * grain is refused at plan on both.
 */

import { DuckDBConnection as MalloyDuckDBConnection } from "@malloydata/db-duckdb";
import { MalloyConfig } from "@malloydata/malloy";
import {
   afterEach,
   beforeEach,
   describe,
   expect,
   it,
   setDefaultTimeout,
   spyOn,
} from "bun:test";
import * as fs from "fs";
import * as path from "path";
import { unrecordedAudit } from "../../src/service/access_record";
import * as connection from "../../src/service/connection";
import * as dialects from "../../src/service/dialects";
import { recordConnectionsAsForTests } from "../../src/service/connection_type";
import { Environment } from "../../src/service/environment";
import { parsePackageName } from "../../src/service/identity";
import { MaterializationService } from "../../src/service/materialization/run/materialization_service";
import * as numericPrecision from "../../src/service/materialization/run/passthrough/postgres";
import { QueryPrivileges } from "../../src/service/model_query_request";
import type {
   Materialization,
   ResourceRepository,
} from "../../src/storage/DatabaseInterface";
import { DuckDBConnection } from "../../src/storage/duckdb/DuckDBConnection";
import { __setPackageLoadPoolForTests } from "../../src/package_load/package_load_pool";
import { installSettings } from "../../src/test_helpers/settings_env";
import { writePackageFiles } from "../../src/test_helpers/temp_package";
import { openTempStorage } from "../../src/test_helpers/temp_storage";
import { serviceOverEnvironment } from "../../src/test_helpers/materialization_service_harness";

const ENV = "e1";
const ENV_ID = "env-1";
const PKG = "pkg";
const LAKE = "lake";

setDefaultTimeout(120_000);
type Entry = {
   sourceName: string;
   schema?: { name: string; type: string }[];
   sourceEntityId: string;
   physicalTableName: string;
   storageDestinationName?: string;
   upstreamReuse?: string;
};

const plain = (rows: Record<string, unknown>[]) =>
   rows
      .map((r) =>
         Object.fromEntries(
            Object.entries(r).map(([k, v]) => [
               k,
               typeof v === "bigint" ? Number(v) : v,
            ]),
         ),
      )
      .sort((a, b) => JSON.stringify(a).localeCompare(JSON.stringify(b)));

describe.skipIf(process.platform === "win32")(
   // Skipped on Windows: the catalog file is opened by several in-process
   // sessions, as in materialization_storage_stacking.component.spec.ts.
   "a gated base's storage= rollup, built and served",
   () => {
      let root: string;
      let envPath: string;
      let lakeDir: string;
      let db: DuckDBConnection;
      let repo: ResourceRepository;
      let env: Environment;
      let service: MaterializationService;
      let restore: () => void;
      let serve: MalloyDuckDBConnection | undefined;
      const retired: MalloyDuckDBConnection[] = [];
      let opened = 0;
      let statements: string[];
      const spies: { mockRestore(): void }[] = [];
      const catalogFile = () => path.join(lakeDir, "catalog.ducklake");

      async function attachFileLake(
         session: MalloyDuckDBConnection,
         dbName: string,
         readOnly: boolean,
      ): Promise<void> {
         await session.runSQL("INSTALL ducklake");
         await session.runSQL("LOAD ducklake");
         await session.runSQL(
            `ATTACH 'ducklake:${catalogFile()}' AS ${dbName} ` +
               `(DATA_PATH '${path.join(lakeDir, "data")}/'` +
               `${readOnly ? ", READ_ONLY" : ""})`,
         );
      }

      /**
       * A fresh serve connection, so the catalog is read as it now is. The
       * previous one is retired, not closed: a bind's read of the stored
       * tables, or a served copy compiling in the background, may still be
       * on it. Every one is closed after the test.
       */
      async function reopenServe(): Promise<void> {
         if (serve) retired.push(serve);
         serve = undefined;
         const config = new MalloyConfig({ connections: {} });
         config.wrapConnections(() => ({
            lookupConnection: async (name?: string) => {
               if (name !== undefined && name !== LAKE) {
                  throw new Error(`no destination ${name}`);
               }
               if (!serve) {
                  const c = new MalloyDuckDBConnection(
                     LAKE,
                     path.join(root, `serve_${++opened}.duckdb`),
                  );
                  await attachFileLake(c, LAKE, true);
                  serve = c;
               }
               return serve;
            },
         }));
         const pkg = await env.getPackage(parsePackageName(PKG), false);
         pkg.materialization().setServeDestinationConfig(() => config);
      }

      async function setUp(files: Record<string, string>): Promise<void> {
         writePackageFiles(path.join(envPath, PKG), files, {
            manifest: { name: PKG, description: "fixture" },
         });
         env = await Environment.create(
            ENV,
            envPath,
            [
               {
                  name: "warehouse",
                  type: "duckdb",
                  duckdbConnection: { setupSQL: "SELECT 1" },
               } as never,
            ],
            [
               {
                  name: LAKE,
                  type: "ducklake",
                  ducklakeConnection: {
                     catalog: {
                        postgresConnection: {
                           host: "h",
                           databaseName: "d",
                           userName: "u",
                        },
                     },
                     storage: { bucketUrl: lakeDir },
                  },
               } as never,
            ],
         );
         const apiConnection = env.getApiConnection.bind(env);
         spies.push(
            spyOn(env, "getApiConnection").mockImplementation((name) =>
               name === "warehouse"
                  ? ({
                       name: "warehouse",
                       type: "postgres",
                       postgresConnection: {
                          host: "h",
                          databaseName: "d",
                          userName: "u",
                       },
                    } as never)
                  : apiConnection(name),
            ),
         );
         await env.addPackage(PKG);
         await reopenServe();
         service = serviceOverEnvironment(
            () => repo,
            () => env,
         );
      }

      beforeEach(async () => {
         restore = installSettings({
            env: {
               PERSIST_STORAGE_MODE: "on",
               PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "true",
            },
         }).restore;
         await __setPackageLoadPoolForTests(null);
         const storage = await openTempStorage("storage-gated-rollup-", {
            id: ENV_ID,
            name: ENV,
         });
         ({ root, db, repo, envPath } = storage);
         lakeDir = path.join(root, "lake");
         fs.mkdirSync(path.join(lakeDir, "data"), { recursive: true });
         statements = [];
         const runSQL = MalloyDuckDBConnection.prototype.runSQL;
         spies.push(
            spyOn(
               MalloyDuckDBConnection.prototype,
               "runSQL",
            ).mockImplementation(function (
               this: MalloyDuckDBConnection,
               sql: string,
               ...rest: unknown[]
            ) {
               statements.push(sql);
               return (runSQL as (...a: unknown[]) => unknown).call(
                  this,
                  sql,
                  ...rest,
               );
            } as never),
            spyOn(connection, "attachDuckLakeReadWrite").mockImplementation(
               async (session, dbName) => {
                  await attachFileLake(session as never, dbName, false);
               },
            ),
            spyOn(connection, "attachDuckLakeReadOnly").mockImplementation(
               async (session, dbName) => {
                  await attachFileLake(session as never, dbName, true);
               },
            ),
            spyOn(
               connection,
               "attachDuckLakeReadOnlyIfPresent",
            ).mockImplementation(async (session, dbName) => {
               if (!fs.existsSync(catalogFile())) return false;
               await attachFileLake(session as never, dbName, true);
               return true;
            }),
            spyOn(dialects, "federateSourceForPassthrough").mockImplementation(
               async (session, sourceType) => {
                  await session.runSQL(
                     "CREATE OR REPLACE TEMP MACRO postgres_query(alias, q) AS TABLE SELECT * FROM query(q)",
                  );
                  return { handle: "warehouse", sourceType };
               },
            ),
            // The stand-in warehouse is DuckDB, which has no Postgres type
            // catalog to probe; it holds no numeric to read as text.
            spyOn(
               numericPrecision,
               "postgresNumericColumns",
            ).mockImplementation(async () => ({ columns: [], numeric: [] })),
            {
               mockRestore: recordConnectionsAsForTests({
                  warehouse: "postgres",
               }),
            },
         );
      });

      afterEach(async () => {
         for (const spy of spies.splice(0)) spy.mockRestore();
         await serve?.close().catch(() => undefined);
         serve = undefined;
         for (const c of retired.splice(0)) {
            await c.close().catch(() => undefined);
         }
         await env?.closeAllConnections().catch(() => undefined);
         await db?.close();
         fs.rmSync(root, { recursive: true, force: true });
         restore?.();
         await __setPackageLoadPoolForTests(null);
      });

      async function build(
         options: Record<string, unknown> = {},
      ): Promise<Materialization> {
         statements.length = 0;
         const created = await service.createMaterialization(ENV, PKG, options);
         const deadline = Date.now() + 120_000;
         for (;;) {
            const m = await repo.getMaterializationById(created.id);
            if (
               m &&
               ["MANIFEST_FILE_READY", "FAILED", "CANCELLED"].includes(m.status)
            ) {
               const running = (
                  service as unknown as {
                     runningAbortControllers: Map<string, unknown>;
                  }
               ).runningAbortControllers;
               while (running.has(created.id)) {
                  await new Promise((resolve) => setTimeout(resolve, 10));
               }
               const settled = (await repo.getMaterializationById(created.id))!;
               await reopenServe();
               return settled;
            }
            if (Date.now() > deadline) throw new Error("run never settled");
            await new Promise((resolve) => setTimeout(resolve, 20));
         }
      }

      const entriesOf = (m: Materialization) =>
         Object.values(
            (m.manifest as { entries: Record<string, Entry> }).entries,
         ).map((e) => e.sourceName);

      type Answer = { rows?: unknown[]; servedBy?: string; error?: string };

      /** A query names its model with an `x.malloy:` prefix; else m.malloy. */
      const modelOf = (q: string) =>
         q.startsWith("x.malloy:") ? "x.malloy" : "m.malloy";
      const textOf = (q: string) => q.replace(/^x\.malloy:/, "");

      async function answer(
         query: string,
         givens?: Record<string, unknown>,
      ): Promise<Answer> {
         const pkg = await env.getPackage(parsePackageName(PKG), false);
         try {
            const result = await pkg.getModel(modelOf(query))!.runQuery(
               unrecordedAudit(),
               {
                  query: textOf(query),
                  ...(givens ? { givens } : {}),
               } as never,
               QueryPrivileges.of({ includeHiddenFilesAndSources: true }),
            );
            return {
               rows: plain(result.compactResult as Record<string, unknown>[]),
               servedBy: result.path?.servedBy?.kind ?? "live",
            };
         } catch (e) {
            return { error: (e as Error).message };
         }
      }

      const MODEL = `##! experimental { persistence givens }
given: REGION :: string
given: CAT :: string
given: ROLES :: string[]
source: orders_raw is warehouse.sql("""
  SELECT id, amt::DOUBLE AS amount, cat AS category, sub AS region, mark FROM (VALUES
    (1, 'A', 'east', 10.0, 'raw_rows_mark'), (2, 'A', 'west', 20.0, 'raw_rows_mark'),
    (3, 'B', 'east', 30.0, 'raw_rows_mark'), (4, 'B', 'west', 5.0, 'raw_rows_mark'),
    (5, 'C', 'west', 12.5, 'raw_rows_mark')
  ) AS t(id, cat, sub, amt, mark)
""") extend { primary_key: id }

#(access_filter) region = $REGION
source: by_region is orders_raw extend {
  #(rollup) grain=["category", "region"] storage="${LAKE}"
  measure: total is amount.sum()
}

#(access_filter) region = $REGION
source: gated_base is orders_raw
source: by_inherited is gated_base extend {
  #(rollup) grain=["category", "region"] storage="${LAKE}"
  measure: total is amount.sum()
}

#(access_filter) category = $CAT
source: ext_on_grain is by_region extend {}
source: ext_renamed is by_region extend { rename: area is region }

#(access_filter) region = $REGION
source: by_cat_only is orders_raw extend {
  #(rollup) grain=["category"] storage="${LAKE}"
  measure: total is amount.sum()
}

// A gate of the other kind stacked on an extension: a lock over a base's
// own row filter, read from the base's rollup, and (switch on) a rollup of
// an extension that adds a lock over an inherited row filter.
#(authorize) 'admin' in $ROLES
source: lock_ext is by_region extend {}
#(authorize) 'admin' in $ROLES
source: lock_inherited is gated_base extend {
  #(rollup) grain=["category", "region"] storage="${LAKE}"
  measure: total is amount.sum()
}

// An extension that redefines the field its inherited row filter reads:
// live refuses every caller (the filter would read another column), so a
// rollup must too, on either tier.
source: redef is by_region extend {
  except: region
  dimension: region is category
}
source: redef_r is by_region extend {
  except: region
  dimension: region is category
  #(rollup) grain=["category", "region"] storage="${LAKE}"
  measure: t2 is amount.sum()
}
#(authorize) 'admin' in $ROLES
source: redef_r_lock is redef_r extend {}
source: renamed_r is by_region extend {
  rename: region_orig is region
  dimension: region is category
  #(rollup) grain=["category", "region"] storage="${LAKE}"
  measure: t4 is amount.sum()
}
source: redef_db is by_region extend {
  except: region
  dimension: region is category
  #(rollup) grain=["category", "region"]
  measure: t3 is amount.sum()
}
// A persisted view of such an extension, in the database.
source: redef_view is by_region extend {
  except: region
  dimension: region is category
  #@ persist
  view: by_redefined is { group_by: region; aggregate: total }
}
`;

      /** Selective imports, an alias, and a rollup declared in another file. */
      const CROSS_FILE = `##! experimental { persistence givens }
import { redef, redef_r, REGION, ROLES } from "m.malloy"
import { by_region is redef } from "m.malloy"
#(authorize) 'admin' in $ROLES
source: x_redef_lock is redef extend {}
#(authorize) 'admin' in $ROLES
source: x_alias_lock is by_region extend {}
#(authorize) 'admin' in $ROLES
source: x_r_lock is redef_r extend {}
source: x_r2 is redef extend {
  #(rollup) grain=["category", "region"] storage="${LAKE}"
  measure: t5 is amount.sum()
}
`;

      // Every one denied live, for every caller.
      const REDEFINED = [
         ["m.malloy:", "redef", "total"],
         ["m.malloy:", "redef_r", "t2"],
         ["m.malloy:", "redef_r_lock", "t2"],
         ["m.malloy:", "renamed_r", "t4"],
         ["m.malloy:", "redef_db", "t3"],
         ["x.malloy:", "x_redef_lock", "total"],
         ["x.malloy:", "x_alias_lock", "total"],
         ["x.malloy:", "x_r_lock", "t2"],
         ["x.malloy:", "x_r2", "t5"],
      ]
         .flatMap(([file, s, m]) => {
            const at = file === "x.malloy:" ? file : "";
            return [
               `${at}run: ${s} -> { aggregate: ${m} }`,
               `${at}run: ${s} -> { group_by: region; aggregate: ${m} }`,
            ];
         })
         .concat(["run: redef_view -> by_redefined"]);
      const byCategory = (s: string) =>
         `run: ${s} -> { group_by: category; aggregate: total; order_by: category }`;
      const QUERIES = [
         byCategory("by_region"),
         "run: by_region -> { group_by: region; aggregate: total }",
         "run: by_region -> { aggregate: total }",
         "run: by_region extend { except: region } -> { group_by: category; aggregate: total }",
         byCategory("by_inherited"),
         "run: by_inherited -> { group_by: region; aggregate: total }",
         "run: by_inherited -> { aggregate: total }",
         byCategory("ext_on_grain"),
         byCategory("ext_renamed"),
         "run: ext_renamed -> { group_by: area; aggregate: total }",
         byCategory("by_cat_only"),
         "run: by_cat_only -> { aggregate: total }",
         byCategory("lock_ext"),
         "run: lock_ext -> { group_by: region; aggregate: total }",
         byCategory("lock_inherited"),
         "run: lock_inherited -> { aggregate: total }",
         ...REDEFINED,
      ];
      const CALLERS: Record<string, Record<string, unknown> | undefined> = {
         east: { REGION: "east", CAT: "A", ROLES: ["admin"] },
         west: { REGION: "west", CAT: "B", ROLES: ["admin", "x"] },
         north: { REGION: "north", CAT: "A", ROLES: ["admin"] },
         "the lock refuses": { REGION: "east", CAT: "A", ROLES: ["viewer"] },
         "missing given": undefined,
      };

      for (const gatedSources of [false, true]) {
         it(`every caller answers as live, gated sources ${gatedSources ? "on" : "off"}`, async () => {
            const r = installSettings({
               env: {
                  PERSIST_STORAGE_MODE: "on",
                  PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "true",
                  PUBLISHER_MATERIALIZE_GATED_SOURCES: String(gatedSources),
               },
            }).restore;
            try {
               await setUp({ "m.malloy": MODEL, "x.malloy": CROSS_FILE });
               const pkg = await env.getPackage(parsePackageName(PKG), false);
               const plan = pkg.getBuildPlan()!;
               const planned = Object.values(plan.sources).map((s) => s.name);
               const refused = Object.values(plan.refusedSources ?? {}).map(
                  (s) => s.name,
               );
               // The gate column off the grain is refused at plan on both.
               expect(refused).toContain("by_cat_only.total");
               expect(planned.some((n) => n.startsWith("by_cat_only__"))).toBe(
                  false,
               );
               // An inherited gate's rollup: refused at plan with the switch
               // off, planned with it on.
               expect(refused.includes("by_inherited.total")).toBe(
                  !gatedSources,
               );
               expect(
                  planned.some((n) => n.startsWith("by_inherited__rollup__")),
               ).toBe(gatedSources);
               expect(
                  planned.some((n) => n.startsWith("by_region__rollup__")),
               ).toBe(true);

               const live = new Map<string, Answer>();
               for (const q of QUERIES) {
                  for (const [caller, givens] of Object.entries(CALLERS)) {
                     live.set(`${caller}|${q}`, await answer(q, givens));
                  }
               }

               const m = await build();
               expect(m.status).toBe("MANIFEST_FILE_READY");
               // One table per address: by_region's and by_inherited's
               // rollups have the same SQL, so one entry holds both when both
               // are planned.
               expect(
                  entriesOf(m).some((n) =>
                     /^(by_region|by_inherited)__rollup__/.test(n),
                  ),
               ).toBe(true);

               const fromRollup = new Set<string>();
               for (const q of QUERIES) {
                  for (const [caller, givens] of Object.entries(CALLERS)) {
                     const key = `${caller}|${q}`;
                     const before = live.get(key)!;
                     const served = await answer(q, givens);
                     expect(
                        served.error === undefined
                           ? { rows: served.rows }
                           : { error: served.error },
                        key,
                     ).toEqual(
                        before.error === undefined
                           ? { rows: before.rows }
                           : { error: before.error },
                     );
                     if (served.servedBy === "rollup") fromRollup.add(key);
                  }
               }
               // The denial live gives a caller missing the given is the
               // served one too (asserted above); and the admitted callers'
               // own-gate answers come from the rollup.
               for (const caller of ["east", "west", "north"]) {
                  expect(fromRollup, caller).toContain(
                     `${caller}|${byCategory("by_region")}`,
                  );
                  expect(fromRollup, caller).toContain(
                     `${caller}|run: by_region -> { aggregate: total }`,
                  );
                  // A lock stacked on an extension of the rollup's base is
                  // decided on the live entry point; the rows come from the
                  // rollup, never a denial where live answers.
                  expect(fromRollup, caller).toContain(
                     `${caller}|${byCategory("lock_ext")}`,
                  );
                  if (gatedSources) {
                     expect(fromRollup, caller).toContain(
                        `${caller}|${byCategory("lock_inherited")}`,
                     );
                  }
               }
               for (const denied of ["missing given|", "the lock refuses|"]) {
                  expect(
                     [...fromRollup].some(
                        (k) => k.startsWith(denied) && k.includes("lock_"),
                     ),
                     denied,
                  ).toBe(false);
               }
               expect(
                  [...fromRollup].some((k) => k.startsWith("missing given|")),
               ).toBe(false);
               // A row filter over a field its source redefines: denied live,
               // so denied served, and never answered from a stored table.
               for (const q of REDEFINED) {
                  for (const caller of Object.keys(CALLERS)) {
                     expect(live.get(`${caller}|${q}`)?.error, q).toBeDefined();
                     expect(fromRollup.has(`${caller}|${q}`), q).toBe(false);
                  }
               }
               // by_inherited is read from the rollup only with the switch on.
               expect(
                  [...fromRollup].some((k) => k.includes("by_inherited")),
               ).toBe(gatedSources);
               expect(
                  [...fromRollup].some((k) => k.includes("by_cat_only")),
               ).toBe(false);
            } finally {
               r();
            }
         });
      }
   },
);
