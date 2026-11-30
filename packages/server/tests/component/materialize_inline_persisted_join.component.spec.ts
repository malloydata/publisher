// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A `#(materialize)` source over a `#@ persist` source that inlines a join to
 * a second persisted source reads that source's table in its build, so the
 * plan names it as an upstream (`withMaterializeReadEdges`): Malloy files the
 * `#(materialize)` source with the persisted source it extends, whose persist
 * it inherits, and keeps only the dependencies they share, so its own targets
 * drop the joined one. End to end on DuckDB, through a real Environment and
 * MaterializationService:
 *
 *  - a run of the `#(materialize)` source alone builds the joined source's
 *    table first, rather than missing it strictly;
 *  - after the joined source's raw rows change, a run that rebuilds the
 *    `#(materialize)` source past its window rebuilds the joined source
 *    before it, so its stored rows are live's, not the old table's;
 *  - a joined source built over another persisted source is the upstream,
 *    not the one beneath it.
 */

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { unrecordedAudit } from "../../src/service/access_record";
import { Environment } from "../../src/service/environment";
import { parsePackageName } from "../../src/service/identity";
import { MaterializationService } from "../../src/service/materialization/run/materialization_service";
import { QueryPrivileges } from "../../src/service/model_query_request";
import type { Package } from "../../src/service/package";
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
/** Long enough for a run to finish inside it. */
const WINDOW_SECONDS = 3;

const MODEL = `##! experimental { persistence }
source: raw is warehouse.table('main.ij_raw') extend { primary_key: id }
source: raw2 is warehouse.table('main.ij_raw2') extend { primary_key: id }

#@ persist name="ij_pa"
source: pa is raw -> { group_by: id, c }

#@ persist name="ij_pb"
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
   dataAsOf?: string;
   builtFrom?: {
      sourceEntityId: string;
      physicalTableName: string;
      builtAt?: string;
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
function packageOf(model: string, storageDestinations: object[] = []) {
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
         storageDestinations as never[],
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
      const result = await pkg.getModel("m.malloy")!.runQuery(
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

describe("a #(materialize) source inlining a join to a persisted source", () => {
   const { build, sql, live, stored, upstreamsOf } = packageOf(MODEL);

   it("names the joined persisted source as an upstream in the plan", () => {
      expect(upstreamsOf("ma")).toEqual(["pa", "pb"]);
   });

   let scoped: Materialization;

   it("builds it alone, building the joined source's table first", async () => {
      scoped = await build({ sourceNames: ["ma"] });
      expect([scoped.status, scoped.error]).toEqual([
         "MANIFEST_FILE_READY",
         null,
      ]);
      // Before, `ma` failed `runtime-manifest-strict-miss`: `pb` was not built.
      expect(scoped.metadata).toMatchObject({ sourcesBuilt: 3 });
      const [pbAddress, pb] = entryNamed(scoped, "pb");
      const [, ma] = entryNamed(scoped, "ma");
      expect(ma.builtFrom).toContainEqual({
         sourceEntityId: pbAddress,
         physicalTableName: pb.physicalTableName,
         builtAt: pb.builtAt,
      });
      expect(await stored(scoped)).toEqual(await live());
   });

   it("rebuilds the joined source before it once its rows change, so its rows are live's", async () => {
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
      const [pbAddress, pb] = entryNamed(second, "pb");
      const [, pbBefore] = entryNamed(first, "pb");
      const [, ma] = entryNamed(second, "ma");
      // `pb` was rebuilt, and `ma` was built over that build.
      expect(pb.builtAt).not.toEqual(pbBefore.builtAt);
      expect(ma.builtFrom).toContainEqual({
         sourceEntityId: pbAddress,
         physicalTableName: pb.physicalTableName,
         builtAt: pb.builtAt,
      });
      const expected = await live();
      expect(expected).toEqual([
         { id: 1, c: "a", e2: "Z1" },
         { id: 2, c: "b", e2: "Z2" },
      ]);
      expect(await stored(second)).toEqual(expected);
   });
});

describe("a #(materialize) source inlining an extension of a persisted source built over another", () => {
   const { build, upstreamsOf } = packageOf(`##! experimental { persistence }
source: raw is warehouse.table('main.ij_raw') extend { primary_key: id }
source: raw2 is warehouse.table('main.ij_raw2') extend { primary_key: id }

#@ persist name="ij_pa"
source: pa is raw -> { group_by: id, c }

#@ persist name="ij_pc"
source: pc is raw2 -> { group_by: id, e } extend { primary_key: id }

#@ persist name="ij_pb"
source: pb is pc -> { group_by: id, e } extend { primary_key: id }

source: pb3 is pb extend { where: id > 0 }

#(materialize) name="ij_ma" inline=["pb3"]
source: ma is pa extend {
  join_one: pb3 on pb3.id = id
  dimension: e2 is pb3.e
}
`);

   it("names pb, whose table it reads, and not pc beneath it", () => {
      expect(upstreamsOf("ma")).toEqual(["pa", "pb"]);
   });

   it("builds alone over pb's table", async () => {
      const scoped = await build({ sourceNames: ["ma"] });
      expect([scoped.status, scoped.error]).toEqual([
         "MANIFEST_FILE_READY",
         null,
      ]);
      expect(scoped.metadata).toMatchObject({ sourcesBuilt: 4 });
      const [pbAddress, pb] = entryNamed(scoped, "pb");
      expect(entryNamed(scoped, "ma")[1].builtFrom).toContainEqual({
         sourceEntityId: pbAddress,
         physicalTableName: pb.physicalTableName,
         builtAt: pb.builtAt,
      });
   });
});

describe("a #(materialize) source inlining a persisted source whose storage= twin it references", () => {
   const { build, live, stored, upstreamsOf } = packageOf(
      `##! experimental { persistence }
source: raw is warehouse.table('main.ij_raw') extend { primary_key: id }
source: raw2 is warehouse.table('main.ij_raw2') extend { primary_key: id }

#@ persist name="ij_pa"
source: pa is raw -> { group_by: id, c }

#@ persist name="ij_pb"
source: pb is raw2 -> { group_by: id, e } extend { primary_key: id }

#@ persist name="ij_pb2" storage="lake"
source: pb2 is raw2 -> { group_by: id, e } extend { primary_key: id }

#(materialize) name="ij_ma" inline=["pb"]
source: ma is pa extend {
  join_one: pb on pb.id = id
  join_one: pb2 on pb2.id = id
  dimension: e2 is pb.e
}
`,
      [
         {
            name: "lake",
            type: "ducklake",
            ducklakeConnection: {
               catalog: {
                  postgresConnection: {
                     host: "h",
                     databaseName: "d",
                     userName: "u",
                  },
               },
               storage: { bucketUrl: "/tmp/unused-lake" },
            },
         },
      ],
   );

   it("plans it over the warehouse twin, not the storage= one", () => {
      expect(upstreamsOf("ma")).toEqual(["pa", "pb"]);
   });

   it("builds it alone over the warehouse twin's table", async () => {
      const scoped = await build({ sourceNames: ["ma"] });
      expect([scoped.status, scoped.error]).toEqual([
         "MANIFEST_FILE_READY",
         null,
      ]);
      expect(scoped.metadata).toMatchObject({ sourcesBuilt: 3 });
      const [pbAddress, pb] = entryNamed(scoped, "pb");
      expect(entryNamed(scoped, "ma")[1].builtFrom).toContainEqual({
         sourceEntityId: pbAddress,
         physicalTableName: pb.physicalTableName,
         builtAt: pb.builtAt,
      });
      expect(await stored(scoped)).toEqual(await live());
   });
});
