// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Gate comparisons on a `storage=` table against a real Postgres warehouse,
 * through a real build (Environment, MaterializationService,
 * `createMaterialization`) into a file-backed DuckLake, for the column types
 * whose comparison the destination does not make as Postgres makes it:
 *
 * - an exact decimal (`numeric(38,0)`, a small-magnitude `numeric`) gate
 *   column, against number givens written as integers, with a fraction or
 *   an exponent, or past a signed 64-bit range, sent as JSON numbers or as
 *   strings: such a given answers live, and a 64-bit integer one is served;
 * - a `char(n)` gate column, which Postgres pads and compares ignoring
 *   trailing blanks: it answers live;
 * - an author's fractional literal over an exact column in a `where:`
 *   (`rsmall = 0.1`), or inside a dimension a gate or a `where:` reads
 *   (`r01 is rsmall - 0.1`): it answers live.
 *
 * Each is a `#(rollup) storage=` rollup and a `#(materialize) storage=`
 * source. Every caller of every query must answer exactly as live. Run with
 * `PUBLISHER_TEST_POSTGRES_URL`.
 */

import { DuckDBConnection as MalloyDuckDBConnection } from "@malloydata/db-duckdb";
import { MalloyConfig } from "@malloydata/malloy";
import { PostgresConnection } from "@malloydata/db-postgres";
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
import { unrecordedAudit } from "../../../src/service/access_record";
import * as connection from "../../../src/service/connection";
import { Environment } from "../../../src/service/environment";
import { parsePackageName } from "../../../src/service/identity";
import { MaterializationService } from "../../../src/service/materialization/run/materialization_service";
import { QueryPrivileges } from "../../../src/service/model_query_request";
import type {
   Materialization,
   ResourceRepository,
} from "../../../src/storage/DatabaseInterface";
import { DuckDBConnection } from "../../../src/storage/duckdb/DuckDBConnection";
import { __setPackageLoadPoolForTests } from "../../../src/package_load/package_load_pool";
import { installSettings } from "../../../src/test_helpers/settings_env";
import { writePackageFiles } from "../../../src/test_helpers/temp_package";
import { openTempStorage } from "../../../src/test_helpers/temp_storage";
import { serviceOverEnvironment } from "../../../src/test_helpers/materialization_service_harness";

const ENV = "e1";
const ENV_ID = "env-1";
const PKG = "pkg";
const LAKE = "lake";

setDefaultTimeout(240_000);

const POSTGRES_URL = process.env.PUBLISHER_TEST_POSTGRES_URL;
/** The schema this spec seeds and drops in the warehouse. */
const SCHEMA = "gate_exactness";

/** A Publisher `postgresConnection` for a postgres:// URL. */
function postgresConnectionOf(url: string) {
   const u = new URL(url);
   return {
      host: u.hostname,
      port: Number(u.port || "5432"),
      userName: decodeURIComponent(u.username),
      password: decodeURIComponent(u.password),
      databaseName: u.pathname.replace(/^\//, ""),
   };
}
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

describe.skipIf(!POSTGRES_URL || process.platform === "win32")(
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
                  type: "postgres",
                  postgresConnection: postgresConnectionOf(POSTGRES_URL!),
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

      async function answer(
         query: string,
         givens?: Record<string, unknown>,
      ): Promise<Answer> {
         const pkg = await env.getPackage(parsePackageName(PKG), false);
         try {
            const result = await pkg
               .getModel("m.malloy")!
               .runQuery(
                  unrecordedAudit(),
                  { query, ...(givens ? { givens } : {}) } as never,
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
given: BIG :: number
given: SMALL :: number
given: REGION :: string

source: o is warehouse.table('${SCHEMA}.o') extend { primary_key: id }

#(access_filter) rbig = $BIG
source: big_rollup is o extend {
  #(rollup) grain=["rbig", "cat"] storage="${LAKE}"
  measure: total is amount.sum()
}

#(access_filter) rsmall = $SMALL
source: small_rollup is o extend {
  #(rollup) grain=["rsmall", "cat"] storage="${LAKE}"
  measure: total is amount.sum()
}

#(access_filter) region = $REGION
source: char_rollup is o extend {
  #(rollup) grain=["region", "cat"] storage="${LAKE}"
  measure: total is amount.sum()
}

#(access_filter) rbig = $BIG
#(materialize) storage="${LAKE}"
source: big_stored is warehouse.table('${SCHEMA}.o') extend { primary_key: id }

#(access_filter) rsmall = $SMALL
#(materialize) storage="${LAKE}"
source: small_stored is warehouse.table('${SCHEMA}.o2') extend { primary_key: id }

#(access_filter) region = $REGION
#(materialize) storage="${LAKE}"
source: char_stored is warehouse.table('${SCHEMA}.o3') extend { primary_key: id }

// An author's fractional literal over an exact column, in a where:.
#(materialize) storage="${LAKE}"
source: lit_stored is warehouse.table('${SCHEMA}.o4') extend { primary_key: id }
source: lit_where is lit_stored extend { where: rsmall = 0.1 }
#(access_filter) region = $REGION
source: lit_where_g is lit_stored extend { where: rsmall = 0.1 }
// The literal inside a dimension the gate, or the where:, reads.
#(access_filter) r01 = $SMALL
source: lit_dim_gate is lit_stored extend { dimension: r01 is rsmall - 0.1 }
source: lit_dim_where is lit_stored extend {
  dimension: r4 is rsmall * 4.0
  where: r4 = 1
}
`;

      /**
       * Two tenants' exact values a double cannot tell apart, side by side:
       * 38-digit integers one apart, and fractions past a double's 17
       * digits. `region` is `char(6)`, padded.
       */
      const SEED = (table: string) => `
         CREATE TABLE ${SCHEMA}.${table} (
            id int PRIMARY KEY, cat text, amount double precision,
            rbig numeric(38,0), rsmall numeric(30,25), region char(6));
         INSERT INTO ${SCHEMA}.${table} VALUES
          (1, 'A', 10, 12345678901234567890123456789012345670, 0.1, 'east'),
          (2, 'A', 20, 12345678901234567890123456789012345671, 0.1000000000000000000000001, 'east '),
          (3, 'B', 30, 7, 0.25, 'west'),
          (4, 'B', 40, 99999999999999999999999999999999999999, 0.0000001, 'north'),
          (5, 'B', 50, 6, 0.2500000000000000000000001, 'west');`;

      const QUERIES = [
         "run: big_rollup -> { group_by: cat; aggregate: total }",
         "run: big_rollup -> { aggregate: total }",
         "run: small_rollup -> { group_by: cat; aggregate: total }",
         "run: small_rollup -> { aggregate: total }",
         "run: char_rollup -> { group_by: region, cat; aggregate: total }",
         "run: char_rollup -> { aggregate: total }",
         "run: big_stored -> { group_by: cat; aggregate: total is amount.sum() }",
         "run: small_stored -> { group_by: cat; aggregate: total is amount.sum() }",
         "run: char_stored -> { group_by: region; aggregate: total is amount.sum() }",
         "run: char_stored -> { aggregate: total is amount.sum() }",
         "run: lit_where -> { aggregate: n is count() }",
         "run: lit_where_g -> { aggregate: n is count() }",
         "run: lit_dim_gate -> { aggregate: n is count() }",
         "run: lit_dim_where -> { aggregate: n is count() }",
      ];
      const CALLERS: Record<string, Record<string, unknown>> = {
         "integers, as numbers": { BIG: 7, SMALL: 0.25, REGION: "west" },
         "integers only": { BIG: 7, SMALL: 1, REGION: "east" },
         "integers, a zero": { BIG: 7, SMALL: 0, REGION: "west" },
         "a 64-bit integer, as a string": {
            BIG: "7",
            SMALL: "0.25",
            REGION: "west",
         },
         "an exact 38-digit integer, as a string": {
            BIG: "12345678901234567890123456789012345670",
            SMALL: "0.1",
            REGION: "east",
         },
         "a 38-digit integer, as a JSON number": {
            // As a JSON body carries it: a double, written with an exponent.
            BIG: Number("12345678901234567890123456789012345670"),
            SMALL: 0.1,
            REGION: "east  ",
         },
         "an exponent, as a string": {
            BIG: "1.2345678901234568e37",
            SMALL: "1e-7",
            REGION: "east ",
         },
         "a value past 38 digits, as a string": {
            BIG: "100000000000000000000000000000000000000",
            SMALL: "0.10000000000000000000000000000001",
            REGION: "north",
         },
         "a fraction on an integer column": {
            BIG: "7.0",
            SMALL: 0.0000001,
            REGION: "nobody",
         },
      };

      it("every caller answers as live, for an exact decimal and a char(n) gate column", async () => {
         const pg = new PostgresConnection({
            name: "seed",
            connectionString: POSTGRES_URL,
         });
         try {
            await pg.runSQL(`DROP SCHEMA IF EXISTS ${SCHEMA} CASCADE`);
            await pg.runSQL(`CREATE SCHEMA ${SCHEMA}`);
            for (const table of ["o", "o2", "o3", "o4"]) {
               for (const statement of SEED(table).split(";")) {
                  if (statement.trim()) await pg.runSQL(statement);
               }
            }
            await setUp({ "m.malloy": MODEL });
            const live = new Map<string, Answer>();
            for (const q of QUERIES) {
               for (const [caller, givens] of Object.entries(CALLERS)) {
                  live.set(`${caller}|${q}`, await answer(q, givens));
               }
            }
            const m = await build();
            expect(m.status).toBe("MANIFEST_FILE_READY");
            expect(
               entriesOf(m).some((n) => n.startsWith("big_rollup__rollup__")),
            ).toBe(true);
            expect(entriesOf(m)).toContain("big_stored");

            const fromStored = new Set<string>();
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
                  if (served.servedBy !== "live") fromStored.add(key);
               }
            }
            // A 64-bit integer given is served from the stored table; every
            // other number form (a wider integer too, which some warehouses
            // read otherwise), and a char(n) gate column, answers live.
            for (const q of [QUERIES[0], QUERIES[1], QUERIES[6]]) {
               expect(fromStored, q).toContain(`integers, as numbers|${q}`);
               expect(fromStored, q).toContain(`integers only|${q}`);
               expect(fromStored, q).toContain(
                  `a 64-bit integer, as a string|${q}`,
               );
            }
            for (const key of fromStored) {
               expect(key).not.toMatch(
                  /char_|lit_|38-digit|exponent|past 38|fraction/,
               );
            }
         } finally {
            await pg.runSQL(`DROP SCHEMA IF EXISTS ${SCHEMA} CASCADE`);
            await pg.close();
         }
      });
   },
);
