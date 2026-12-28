// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * An `inline=` join_one whose joined source holds a column live types as
 * warehouse-native (a DuckDB UUID): the served copy leaves that column out
 * of the join's record, as it leaves out the source's own native columns,
 * so only a query reading it answers live, naming it. Every other query
 * serves from the table, equal to the same source over a joined source
 * without the column. The load warns, naming the column, before any build.
 * A source whose own field reads that column cannot compile its served copy
 * without it, so that source alone answers live as a whole, named.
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
import { heldModel } from "../../src/test_helpers/spec_environment";

const ENV = "e1";
const PKG = "pkg";
const SEED = [
   `CREATE TABLE main.tr AS SELECT * FROM (VALUES (1, 'A', 10), (2, 'B', 20), (3, 'A', 30)) AS t(trip_id, start_name, d)`,
   `CREATE TABLE main.st AS SELECT * FROM (VALUES ('A', 1, gen_random_uuid()), ('B', 2, gen_random_uuid())) AS t(name, region_id, geo)`,
   `CREATE TABLE main.st_plain AS SELECT name, region_id FROM main.st`,
];
const MODEL = `##! experimental { persistence }
source: st is warehouse.table('main.st') extend { primary_key: name }
source: st_plain is warehouse.table('main.st_plain') extend { primary_key: name }
source: tr is warehouse.table('main.tr')

#(materialize) inline=["s"]
source: strcol is tr extend {
  primary_key: trip_id
  join_one: s is st on start_name = s.name
  measure: n is count()
}
#(materialize) inline=["s"]
source: strcol_plain is tr extend {
  primary_key: trip_id
  join_one: s is st_plain on start_name = s.name
  measure: n is count()
}
#(materialize) inline=["s"]
source: strcol_reads is tr extend {
  primary_key: trip_id
  join_one: s is st on start_name = s.name
  measure: n is count()
  measure: geo_n is count(s.geo::string)
}
`;

interface Considered {
   outcome?: string;
   reason?: string;
   code?: string;
   declineCode?: string;
   detail?: string;
}

describe("an inlined join_one's warehouse-native column", () => {
   let restore: () => void;
   let root: string;
   let env: Environment;
   let db: DuckDBConnection;
   let repo: ResourceRepository;
   let service: MaterializationService;
   let pkg: Package;

   const ask = async (query: string) => {
      const result = await (await heldModel(pkg, "m.malloy"))!.runQuery(
         unrecordedAudit(),
         { query } as never,
         QueryPrivileges.of({ includeHiddenFilesAndSources: true }),
      );
      const p = result.path as
         | { servedBy?: { kind?: string }; considered?: Considered[] }
         | undefined;
      return {
         kind: p?.servedBy?.kind,
         considered: p?.considered ?? [],
         rows: JSON.parse(JSON.stringify(result.compactResult)) as unknown,
      };
   };
   const build = async (opts: object): Promise<Materialization> => {
      const created = await service.createMaterialization(ENV, PKG, opts);
      const running = (
         service as unknown as {
            runningAbortControllers: Map<string, unknown>;
         }
      ).runningAbortControllers;
      for (;;) {
         const m = await repo.getMaterializationById(created.id);
         if (m && ["MANIFEST_FILE_READY", "FAILED"].includes(m.status)) {
            while (running.has(created.id)) {
               await new Promise((r) => setTimeout(r, 10));
            }
            return (await repo.getMaterializationById(created.id)) ?? m;
         }
         await new Promise((r) => setTimeout(r, 20));
      }
   };
   const verdicts = async () => {
      const s = (await env.describeServingState(PKG)) as {
         serveVerdicts?: {
            sourceName: string;
            verdict: string;
            reason?: string;
         }[];
      };
      return Object.fromEntries(
         (s.serveVerdicts ?? []).map((v) => [
            v.sourceName,
            [v.verdict, v.reason ?? null],
         ]),
      );
   };
   const warnings = () =>
      (pkg.getPackageMetadata().warnings ?? []) as {
         code: string;
         subject?: string;
         message: string;
      }[];

   beforeAll(async () => {
      restore = installSettings({
         env: { PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "true" },
      }).restore;
      await freshLoadPool();
      root = fs.realpathSync(
         fs.mkdtempSync(path.join(os.tmpdir(), "inline-native-")),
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
      for (const sql of SEED) await warehouse.runSQL(sql);
      await env.addPackage(PKG);
      pkg = await env.getPackage(parsePackageName(PKG), false);
      service = serviceOverEnvironment(
         () => repo,
         () => env,
      );
   }, 300_000);

   afterAll(async () => {
      await env?.closeAllConnections().catch(() => undefined);
      await db?.close();
      fs.rmSync(root, { recursive: true, force: true });
      restore();
      await freshLoadPool();
   });

   it("warns at load, naming the joined column the served copy leaves out", () => {
      const named = warnings().filter(
         (w) => w.code === "materialize-inline-column-live",
      );
      expect(named.map((w) => w.subject).sort()).toEqual([
         "strcol",
         "strcol_reads",
      ]);
      expect(named[0].message).toContain("`s.geo`");
      // It does not promise more than holds: a source whose own fields read
      // the column answers live as a whole.
      expect(named[0].message).toContain(
         "or every query on the source when one of its own fields reads it",
      );
   });

   it("serves the source from its table, leaving only the native column live", async () => {
      const b = await build({
         sourceNames: ["strcol", "strcol_plain", "strcol_reads"],
      });
      expect(b.status).toBe("MANIFEST_FILE_READY");
      expect(await verdicts()).toEqual({
         strcol: ["serves", null],
         strcol_plain: ["serves", null],
         // Its own measure reads `s.geo`: the whole source answers live.
         strcol_reads: ["live", "served_copy"],
      });
      const notServed = warnings().filter(
         (w) => w.code === "served-copy-not-served",
      ) as { subject?: string; reason?: string; message: string }[];
      expect(notServed.map((w) => [w.subject, w.reason])).toEqual([
         ["strcol_reads", "column_types"],
      ]);
      expect(notServed[0].message).toContain("`s.geo`");

      // A query that reads no native column: served, and equal to the
      // same source over a joined source without it.
      const q = (src: string) =>
         `run: ${src} -> { group_by: start_name, s.region_id; aggregate: n; order_by: start_name }`;
      const served = await ask(q("strcol"));
      const plain = await ask(q("strcol_plain"));
      expect(served.kind).toBe("materialized");
      expect(plain.kind).toBe("materialized");
      expect(served.rows).toEqual(plain.rows);
      expect(served.rows).toEqual([
         { start_name: "A", region_id: 1, n: 2 },
         { start_name: "B", region_id: 2, n: 1 },
      ]);

      // A query that reads it: answered live, its decline naming it.
      const native = await ask(
         "run: strcol -> { group_by: g is s.geo::string; aggregate: n }",
      );
      expect(native.kind).toBe("live");
      expect(native.rows).toHaveLength(2);
      const declined = native.considered.find((c) => c.outcome === "skipped");
      expect(declined?.declineCode).toBe("served_copy_column_left_out");
      expect(declined?.detail).toContain("`s.geo`");
   }, 300_000);
});
