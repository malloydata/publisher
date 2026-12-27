// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Every materialization mechanism over a warehouse column retyped after the
 * build: the table is as built, and its content address does not move (the
 * build's SQL is the same), so the bind finds it, but the source now declares
 * another type than the one the table holds. The bind's declared-versus-
 * stored check finds it (`declared_moved`): the table no longer matches its
 * contract and is left out, never cast. Every query on it, whatever column it
 * reads, is answered live, equal to live, with `incompatible` on its path
 * report and serve verdict. Never served from the table, whose values Malloy
 * would read as the type it no longer holds (before contracts, the query
 * failed: `Invalid string 1`).
 *
 * Mechanisms: a persisted view and a persisted named query (read by Malloy's
 * manifest substitution), a `#(materialize)` source and a `#(materialize)` source
 * (each through the served copy), and a `#(rollup)` rollup.
 *
 * The retype is read as a server that has not seen the table before reads it:
 * the package-load schema cache is off and the connection's own schema cache
 * is emptied, standing in for a fresh process (those caches never go stale on
 * their own).
 */

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { unrecordedAudit } from "../../src/service/governance/access_record";
import { Environment } from "../../src/service/environment/environment";
import { parsePackageName } from "../../src/service/core/identity";
import { MaterializationService } from "../../src/service/materialization/run/materialization_service";
import { QueryPrivileges } from "../../src/service/query/model_query_request";
import type { Package } from "../../src/service/package/package";
import type {
   Materialization,
   ResourceRepository,
} from "../../src/storage/DatabaseInterface";
import { DuckDBConnection } from "../../src/storage/duckdb/DuckDBConnection";
import { createDuckDBRepository } from "../../src/storage/duckdb/DuckDBRepository";
import { initializeSchema } from "../../src/storage/duckdb/schema";
import { freshLoadPool } from "../../src/test_helpers/conformance/package_runner";
import { serviceOverEnvironment } from "../../src/test_helpers/materialization_service_harness";
import { installSettings } from "../../src/test_helpers/settings_env";
import { writePackageFiles } from "../../src/test_helpers/temp_package";

const ENV = "e1";
const PKG = "pkg";

const MODEL = `##! experimental { persistence }
source: raw is warehouse.table('t') extend {
  measure: total is n.max()
}
source: viewed is raw extend {
  #(materialize)
  view: v is { group_by: cat; aggregate: total; order_by: cat }
}
#(materialize)
query: q is raw -> { group_by: cat; aggregate: top is n.max(); order_by: cat }
#(materialize)
source: mat is warehouse.table('t')
#(materialize)
source: per is warehouse.table('t') -> { select: cat, n, k is 1 }
source: rolled is raw extend {
  #(rollup) grain=["cat"]
  measure: rtop is n.max()
  #(rollup) grain=["cat"]
  measure: rc is count()
}

source: raw2 is warehouse.table('t2') extend {
  measure: total2 is n.sum()
  #(materialize)
  view: v2 is { group_by: cat, fl, d; aggregate: total2; order_by: cat }
  #(rollup) grain=["fl", "d"]
  measure: rc2 is count()
}
#(materialize)
query: q2 is raw2 -> { group_by: cat, fl, d; aggregate: total2; order_by: cat }
#(materialize)
source: mat2 is warehouse.table('t2')
#(materialize)
source: per2 is warehouse.table('t2') -> { select: cat, n, fl, d, k is 1 }
`;

/**
 * Over `t2`, retyped into the two types a build also writes by design (a
 * naive timestamp now declared `date`, an integer now declared `boolean`):
 * read through the faithful cast, equal to live, in a query's own time zone
 * too, and not warned (the truncation case is the same pair).
 */
const CAST_QUERIES = {
   view2: "run: raw2 -> v2",
   query2: "run: q2",
   roll2: "run: raw2 -> { group_by: fl, d; aggregate: rc2; order_by: d, fl }",
   roll2_tz:
      "run: raw2 -> { timezone: 'America/Los_Angeles'; group_by: fl, d; aggregate: rc2; order_by: d, fl }",
   mat2: "run: mat2 -> { group_by: cat, fl, d; order_by: cat }",
   mat2_d: "run: mat2 -> { group_by: d; aggregate: c is count(); order_by: d }",
   mat2_tz:
      "run: mat2 -> { timezone: 'Asia/Tokyo'; group_by: cat, fl, d, dm is d.month; order_by: cat }",
   mat2_where:
      "run: mat2 -> { where: fl and d = @2024-01-15; group_by: cat; order_by: cat }",
   per2: "run: per2 -> { group_by: cat, fl, d; order_by: cat }",
   per2_fl:
      "run: per2 -> { group_by: fl; aggregate: c is count(); order_by: fl }",
   per2_tz:
      "run: per2 -> { timezone: 'Asia/Tokyo'; group_by: cat, fl, d; order_by: cat }",
} as const;

const QUERIES = {
   view: "run: viewed -> v",
   query: "run: q",
   mat_n: "run: mat -> { group_by: n; order_by: n }",
   mat_cat: "run: mat -> { group_by: cat; order_by: cat }",
   per_n: "run: per -> { group_by: n; order_by: n }",
   per_cat: "run: per -> { group_by: cat; order_by: cat }",
   roll_n: "run: rolled -> { group_by: cat; aggregate: rtop; order_by: cat }",
   roll_c: "run: rolled -> { group_by: cat; aggregate: rc; order_by: cat }",
} as const;

const ALL = { ...QUERIES, ...CAST_QUERIES };

interface Answer {
   rows: unknown;
   kind?: string;
   considered?: { outcome?: string; reason?: string; detail?: string }[];
}

describe("every materialization over a column retyped upstream after its build", () => {
   let restore: () => void;
   let root: string;
   let env: Environment;
   let db: DuckDBConnection;
   let repo: ResourceRepository;
   let service: MaterializationService;
   let pkg: Package;
   const before: Record<string, Answer> = {};
   const after: Record<string, Answer> = {};
   const live: Record<string, unknown> = {};

   const ask = async (query: string): Promise<Answer> => {
      const result = await pkg
         .getModel("m.malloy")!
         .runQuery(
            unrecordedAudit(),
            { query } as never,
            QueryPrivileges.of({ includeHiddenFilesAndSources: true }),
         );
      const report = result.path as
         | {
              servedBy?: { kind?: string };
              considered?: Answer["considered"];
           }
         | undefined;
      return {
         rows: JSON.parse(JSON.stringify(result.compactResult)),
         kind: report?.servedBy?.kind,
         considered: report?.considered,
      };
   };

   const build = async (): Promise<Materialization> => {
      const created = await service.createMaterialization(ENV, PKG, {});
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
            return m;
         }
         if (Date.now() > deadline) throw new Error("run never settled");
         await new Promise((resolve) => setTimeout(resolve, 20));
      }
   };

   beforeAll(async () => {
      restore = installSettings({
         env: {
            PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "true",
            PACKAGE_LOAD_SCHEMA_CACHE_BYTES: "0",
         },
      }).restore;
      await freshLoadPool();
      root = fs.realpathSync(
         fs.mkdtempSync(path.join(os.tmpdir(), "upstream-retype-")),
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
         [
            {
               name: "warehouse",
               type: "duckdb",
               duckdbConnection: { setupSQL: "SELECT 1" },
            } as never,
         ],
         [],
      );
      const warehouse = await env.getMalloyConnection("warehouse");
      await warehouse.runSQL(
         "CREATE TABLE t AS SELECT * FROM (VALUES ('a', 1), ('b', 2)) AS x(cat, n)",
      );
      await warehouse.runSQL(
         "CREATE TABLE t2 AS SELECT cat, n, fl::INTEGER AS fl, d::TIMESTAMP AS d FROM (VALUES ('a', 1, 0, '2024-01-15 03:30:00'), ('b', 2, 1, '2024-01-15 22:45:00'), ('c', 3, 2, '2024-03-20 11:00:00')) AS x(cat, n, fl, d)",
      );
      await env.addPackage(PKG);
      pkg = await env.getPackage(parsePackageName(PKG), false);
      service = serviceOverEnvironment(
         () => repo,
         () => env,
      );
      expect((await build()).status).toBe("MANIFEST_FILE_READY");
      for (const [name, query] of Object.entries(ALL)) {
         // `mat2_where` reads `fl` as a boolean, which it is only after.
         before[name] = await ask(query).catch((e: Error) => ({
            rows: `ERR ${e.message}`,
         }));
      }
      const bound =
         pkg.materialization().boundTables().boundDatabaseEntries() ?? {};

      // Upstream, out of band: the source's column changes type.
      await warehouse.runSQL("ALTER TABLE t ALTER n TYPE VARCHAR");
      // One statement per call: the connection is locked down.
      await warehouse.runSQL("ALTER TABLE t2 ALTER fl TYPE BOOLEAN");
      await warehouse.runSQL("ALTER TABLE t2 ALTER d TYPE DATE");
      (warehouse as unknown as { schemaCache: object }).schemaCache = {};
      pkg = await env.getPackage(parsePackageName(PKG), true);
      // Live's answers, before the tables are bound again.
      for (const [name, query] of Object.entries(ALL)) {
         live[name] = (await ask(query)).rows;
      }
      // The bind a run's commit, a manifest bind and a restart take.
      await pkg.reloadAllModels(bound);
      for (const [name, query] of Object.entries(ALL)) {
         try {
            after[name] = await ask(query);
         } catch (e) {
            after[name] = { rows: `ERR ${(e as Error).message}` };
         }
      }
   }, 300_000);

   afterAll(async () => {
      await env?.closeAllConnections().catch(() => undefined);
      await db?.close();
      fs.rmSync(root, { recursive: true, force: true });
      restore();
      await freshLoadPool();
   });

   /** What reads the retyped column, by query, and the kind each served before. */
   const READS: Record<keyof typeof QUERIES, { kind: string; reads?: string }> =
      {
         view: { kind: "view", reads: "total" },
         query: { kind: "query", reads: "top" },
         mat_n: { kind: "materialized", reads: "n" },
         mat_cat: { kind: "materialized" },
         per_n: { kind: "materialized", reads: "n" },
         per_cat: { kind: "materialized" },
         roll_n: { kind: "rollup", reads: "rtop" },
         roll_c: { kind: "rollup" },
      };

   it("served each from its table before the retype", () => {
      for (const [name, { kind }] of Object.entries(READS)) {
         expect({ name, kind: before[name].kind }).toEqual({ name, kind });
      }
   });

   for (const name of Object.keys(READS)) {
      it(`${name}: its table incompatible with its contract, so answered live, equal to live, with the reason on its path report`, () => {
         expect(after[name].kind).toBe("live");
         expect(after[name].rows).toEqual(live[name]);
         expect(
            (after[name].considered ?? []).map(
               (c) => (c as { code?: string }).code,
            ),
         ).toContain("incompatible");
      });
   }

   it("served the retyped table's queries from their tables before the retype", () => {
      // A query in its own zone may answer live for its zone alone.
      for (const name of Object.keys(CAST_QUERIES).filter(
         (n) => !n.endsWith("_tz") && n !== "mat2_where",
      )) {
         expect({ name, kind: before[name].kind }).not.toEqual({
            name,
            kind: "live",
         });
      }
   });

   for (const name of Object.keys(CAST_QUERIES)) {
      it(`${name}: a timestamp now a date and an integer now a boolean: answered live, equal to live`, () => {
         expect(after[name].rows).toEqual(live[name]);
         expect(after[name].kind).toBe("live");
      });
   }

   it("says why on each table's verdict: incompatible, its source's declaration moved", () => {
      const incompatible = pkg
         .materialization()
         .serveVerdicts()
         .filter((v) => v.reason === "incompatible");
      expect(incompatible.length).toBeGreaterThan(0);
      for (const v of incompatible) {
         expect(v.incompatibility?.code).toBe("declared_moved");
      }
      const warnings = (pkg.getPackageMetadata().warnings ?? []).filter(
         (w) => w.code === "materialization-table-incompatible",
      );
      expect(warnings.length).toBeGreaterThan(0);
   });
});
