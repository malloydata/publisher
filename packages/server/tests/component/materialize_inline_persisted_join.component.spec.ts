// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A `#(materialize)` source over a `#(materialize)` source that inlines a join to
 * a second `#(materialize)` source. `#(materialize)` on a source is `#(materialize)`'s
 * synonym, so the inlined source is read as any inlined `#(materialize)`
 * source is: from its table, which the plan names as an upstream
 * (docs/inputs.md, Appendix D, I10). End to end on DuckDB, through a real
 * Environment and MaterializationService:
 *
 *  - a run of the `#(materialize)` source alone builds it over its parent's
 *    table and the joined source's, building both first;
 *  - after the joined source's raw rows change, a run that rebuilds the
 *    `#(materialize)` source past its window stores live's rows;
 *  - a joined source that is not stored itself, an extension of stored
 *    ones, is read from the warehouse, and names none of them.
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
/** Long enough for a run to finish inside it. */
const WINDOW_SECONDS = 3;

const MODEL = `##! experimental { persistence }
source: raw is warehouse.table('main.ij_raw') extend { primary_key: id }
source: raw2 is warehouse.table('main.ij_raw2') extend { primary_key: id }

#(materialize) name="ij_pa" freshness.window="${WINDOW_SECONDS}s"
source: pa is raw -> { group_by: id, c }

#(materialize) name="ij_pb"
source: pb is raw2 -> { group_by: id, e } extend { primary_key: id }

#(materialize) name="ij_ma" inline=["pb"] freshness.window="${WINDOW_SECONDS}s"
source: ma is pa extend {
  join_one: pb on pb.id = id
  dimension: e2 is pb.e
}
`;

interface Entry {
   sourceName?: string;
   physicalTableName: string;
   builtAt?: string;
   generation?: number;
   dataAsOf?: string;
   builtFrom?: {
      sourceEntityId: string;
      physicalTableName: string;
      builtAt?: string;
      generation?: number;
   }[];
}

const entriesOf = (m: Materialization): Record<string, Entry> =>
   (m.manifest as { entries?: Record<string, Entry> }).entries ?? {};

/** The entry and its address of the table `name` builds. */
function entryNamed(m: Materialization, name: string): [string, Entry] {
   const found = Object.entries(entriesOf(m)).filter(
      ([, e]) => e.sourceName === name,
   );
   expect(found).toHaveLength(1);
   return found[0];
}

async function until(isoInstant: string, ms: number): Promise<void> {
   const wait = Date.parse(isoInstant) + ms - Date.now();
   if (wait > 0) await new Promise((resolve) => setTimeout(resolve, wait));
}

/** The tables both models read, created before the package loads. */
const RAW_TABLES = [
   "CREATE TABLE main.ij_raw AS SELECT * FROM (VALUES (1, 'a'), (2, 'b')) AS t(id, c)",
   "CREATE TABLE main.ij_raw2 AS SELECT * FROM (VALUES (1, 'B1'), (2, 'B2')) AS t(id, e)",
];

/**
 * A package of `model` on a fresh DuckDB environment, set up before the
 * enclosing describe's tests and torn down after them.
 */
function packageOf(model: string) {
   let restore: () => void;
   let root: string;
   let env: Environment;
   let db: DuckDBConnection;
   let repo: ResourceRepository;
   let service: MaterializationService;
   let pkg: Package;

   beforeAll(async () => {
      restore = installSettings({
         env: { PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "true" },
      }).restore;
      await freshLoadPool();
      root = fs.realpathSync(fs.mkdtempSync(path.join(os.tmpdir(), "ij-")));
      const envPath = path.join(root, "env");
      fs.mkdirSync(envPath);
      writePackageFiles(
         path.join(envPath, PKG),
         { "m.malloy": model },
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
      for (const statement of RAW_TABLES) await warehouse.runSQL(statement);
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
   const sql = async (text: string): Promise<Record<string, unknown>[]> => {
      const warehouse = await env.getMalloyConnection("warehouse");
      return (await warehouse.runSQL(text)).rows as Record<string, unknown>[];
   };
   const live = async (): Promise<unknown> => {
      const result = await (await heldModel(pkg, "m.malloy"))!.runQuery(
         unrecordedAudit(),
         {
            query: "run: raw -> { join_one: raw2 on raw2.id = id; group_by: id, c, e2 is raw2.e; order_by: id }",
         } as never,
         QueryPrivileges.of({ includeHiddenFilesAndSources: true }),
      );
      return JSON.parse(JSON.stringify(result.compactResult));
   };
   const stored = async (m: Materialization): Promise<unknown> => {
      const [, ma] = entryNamed(m, "ma");
      return (
         await sql(`SELECT id, c, e2 FROM ${ma.physicalTableName} ORDER BY id`)
      ).map((r) => ({ id: Number(r["id"]), c: r["c"], e2: r["e2"] }));
   };
   /** `name`'s upstreams in the wire plan, by name. */
   const upstreamsOf = (name: string): string[] => {
      const plan = pkg.getBuildPlan()!;
      const byName = Object.fromEntries(
         Object.values(plan.sources).map((s) => [s.sourceID, s.name]),
      );
      const node = plan.graphs
         .flatMap((g) => g.nodes.flat())
         .find((n) => byName[n.sourceID] === name)!;
      return (node.dependsOn ?? []).map((id) => byName[id]).sort();
   };
   return { build, sql, live, stored, upstreamsOf };
}

describe("a #(materialize) source inlining a join to a #(materialize) source", () => {
   const { build, sql, live, stored, upstreamsOf } = packageOf(MODEL);

   it("names the parent it extends and the source it inlines as upstreams in the plan", () => {
      expect(upstreamsOf("ma")).toEqual(["pa", "pb"]);
   });

   it("builds it alone over its parent's table and the joined source's", async () => {
      const scoped = await build({ sourceNames: ["ma"] });
      expect([scoped.status, scoped.error]).toEqual([
         "MANIFEST_FILE_READY",
         null,
      ]);
      expect(scoped.metadata).toMatchObject({ sourcesBuilt: 3 });
      const [, ma] = entryNamed(scoped, "ma");
      const upstream = (name: string) => {
         const [sourceEntityId, e] = entryNamed(scoped, name);
         // A build writes its generation: never absent on either side.
         expect(e.generation).toBeGreaterThanOrEqual(1);
         return {
            sourceEntityId,
            physicalTableName: e.physicalTableName,
            builtAt: e.builtAt,
            generation: e.generation,
         };
      };
      const byAddress = (a: { sourceEntityId: string }, b: typeof a) =>
         a.sourceEntityId.localeCompare(b.sourceEntityId);
      expect([...(ma.builtFrom ?? [])].sort(byAddress)).toEqual(
         [upstream("pa"), upstream("pb")].sort(byAddress),
      );
      expect(await stored(scoped)).toEqual(await live());
   });

   it("stores live's rows once the joined source's rows change and it is rebuilt", async () => {
      const first = await build({});
      expect([first.status, first.error]).toEqual([
         "MANIFEST_FILE_READY",
         null,
      ]);
      expect(await stored(first)).toEqual(await live());
      await sql("UPDATE main.ij_raw2 SET e = 'Z' || CAST(id AS VARCHAR)");
      const [, maBefore] = entryNamed(first, "ma");
      await until(maBefore.dataAsOf!, WINDOW_SECONDS * 1000 + 500);

      const second = await build({});
      expect([second.status, second.error]).toEqual([
         "MANIFEST_FILE_READY",
         null,
      ]);
      const expected = await live();
      expect(expected).toEqual([
         { id: 1, c: "a", e2: "Z1" },
         { id: 2, c: "b", e2: "Z2" },
      ]);
      expect(await stored(second)).toEqual(expected);
   });
});

describe("a #(materialize) source inlining an extension of a #(materialize) source built over another", () => {
   const { build, upstreamsOf } = packageOf(`##! experimental { persistence }
source: raw is warehouse.table('main.ij_raw') extend { primary_key: id }
source: raw2 is warehouse.table('main.ij_raw2') extend { primary_key: id }

#(materialize) name="ij_pa"
source: pa is raw -> { group_by: id, c }

#(materialize) name="ij_pc"
source: pc is raw2 -> { group_by: id, e } extend { primary_key: id }

#(materialize) name="ij_pb"
source: pb is pc -> { group_by: id, e } extend { primary_key: id }

source: pb3 is pb extend { where: id > 0 }

#(materialize) name="ij_ma" inline=["pb3"]
source: ma is pa extend {
  join_one: pb3 on pb3.id = id
  dimension: e2 is pb3.e
}
`);

   it("names neither pb nor pc, whose warehouse SQL it inlines", () => {
      expect(upstreamsOf("ma")).toEqual(["pa"]);
   });

   it("builds alone over its parent's table", async () => {
      const scoped = await build({ sourceNames: ["ma"] });
      expect([scoped.status, scoped.error]).toEqual([
         "MANIFEST_FILE_READY",
         null,
      ]);
      expect(scoped.metadata).toMatchObject({ sourcesBuilt: 2 });
      const [paAddress] = entryNamed(scoped, "pa");
      expect(
         (entryNamed(scoped, "ma")[1].builtFrom ?? []).map(
            (b) => b.sourceEntityId,
         ),
      ).toEqual([paAddress]);
   });
});
