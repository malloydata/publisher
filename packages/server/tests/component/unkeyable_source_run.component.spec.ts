// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * One source that cannot be keyed never stops a self-instructed run of its
 * package. Through a real run (`MaterializationService.createMaterialization`
 * with no host instructions): a package of normal `#(materialize)`,
 * `#(materialize)` and `#(rollup)` sources beside sources whose build cannot
 * be keyed. On 0.18.6 and since, one such source failed every
 * self-instructed run ("cannot be keyed: Parameter 'x' has no value
 * supplied") with an empty manifest, so every source answered live. Now:
 *
 * - a persisted view, and a persisted named query, over an extension of a
 *   bound invocation of a source that reads the parameter it binds are
 *   refused at plan, by name (`bound_invocation_unkeyable`), with the leg's
 *   warning and a verdict;
 * - and should any other source reach the run unkeyable (forced here
 *   through the addressing seam), the run refuses it alone
 *   (`bound_invocation_unkeyable`, else `address_unresolved`) and builds
 *   the rest.
 *
 * Every normal source is built and served from its table, equal to live;
 * the refused ones answer live.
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
import * as addressing from "../../src/service/materialization/plan/addressing";
import { heldModel } from "../../src/test_helpers/spec_environment";

const ENV = "e1";
const PKG = "pkg";

const MODEL = `##! experimental { persistence parameters }
source: raw is warehouse.sql("""
  SELECT * FROM (VALUES ('a', 9), ('a', 10), ('b', 2)) AS t(cat, amt)
""")
source: reads_x(x::number) is raw extend { where: amt > x }

#(materialize) name="ok_a"
source: a is raw -> { select: cat, amt }

#(materialize) name="ok_m"
source: m is raw extend { dimension: k is 1 }

source: r is raw extend {
  #(rollup) grain=["cat"]
  measure: total is amt.sum()
}

// A persisted view on an extension of a bound invocation.
source: bad is reads_x(x is 5) extend {
  dimension: kk is 1
  #(materialize) name="bad_v"
  view: v is { group_by: cat; aggregate: c is count() }
}

// A persisted named query over it.
#(materialize) name="bad_q"
query: bad_query is bad -> { group_by: cat; aggregate: c is count() }

// Normal, but forced unkeyable at run through the addressing seam.
#(materialize) name="forced"
source: forced is raw -> { group_by: cat; aggregate: n is count() }
`;

const NORMAL = [
   {
      leg: "materialized",
      malloy:
         "run: a -> { group_by: cat; aggregate: s is amt.sum(); order_by: cat }",
   },
   {
      leg: "materialized",
      malloy:
         "run: m -> { group_by: cat; aggregate: c is count(); order_by: cat }",
   },
   {
      leg: "rollup",
      malloy: "run: r -> { group_by: cat; aggregate: total; order_by: cat }",
   },
];
const REFUSED = [
   "run: bad -> v",
   "run: bad_query",
   "run: forced -> { group_by: cat; aggregate: t is n.sum(); order_by: cat }",
];

describe("a self-instructed run with sources that cannot be keyed", () => {
   let restore: () => void;
   let root: string;
   let env: Environment;
   let db: DuckDBConnection;
   let repo: ResourceRepository;
   let service: MaterializationService;
   let pkg: Package;
   let run: Materialization;
   let hosted: Materialization;
   const live = new Map<string, string>();

   const ask = async (query: string) => {
      const result = await (await heldModel(pkg, "m.malloy"))!.runQuery(
         unrecordedAudit(),
         { query } as never,
         QueryPrivileges.of({ includeHiddenFilesAndSources: true }),
      );
      return {
         rows: JSON.stringify(result.compactResult),
         kind:
            (result.path as { servedBy?: { kind?: string } } | undefined)
               ?.servedBy?.kind ?? "live",
      };
   };
   const build = async (opts: object = {}): Promise<Materialization> => {
      const created = await service.createMaterialization(ENV, PKG, opts);
      const running = (
         service as unknown as { runningAbortControllers: Map<string, unknown> }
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

   beforeAll(async () => {
      restore = installSettings({
         env: { PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "true" },
      }).restore;
      await freshLoadPool();
      root = fs.realpathSync(fs.mkdtempSync(path.join(os.tmpdir(), "uk-")));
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
      await env.addPackage(PKG);
      pkg = await env.getPackage(parsePackageName(PKG), false);
      service = serviceOverEnvironment(
         () => repo,
         () => env,
      );
      for (const q of [...NORMAL.map((n) => n.malloy), ...REFUSED]) {
         live.set(q, (await ask(q)).rows);
      }
      // The seam: the run's compile keys `forced` as Malloy could not.
      // The seam sees the generated build source the run compiles for it.
      addressing.forceUnkeyableForTests((source) =>
         source.name === "forced__mat"
            ? "Parameter 'x' has no value supplied."
            : undefined,
      );
      try {
         run = await build();
         // A host instructs the normal persist source and the forced one.
         const planned = Object.values(pkg.getBuildPlan()?.sources ?? {});
         hosted = await build({
            buildInstructions: ["a", "forced"].map((name, i) => {
               const s = planned.find((p) => p.name === name)!;
               return {
                  sourceEntityId: s.sourceEntityId,
                  sourceID: s.sourceID,
                  materializedTableId: `mt-host-${i}`,
                  physicalTableName: `host_${name}`,
                  generation: 1,
                  realization: "COPY",
               };
            }),
         });
      } finally {
         addressing.forceUnkeyableForTests(undefined);
      }
   }, 300_000);

   afterAll(async () => {
      await env?.closeAllConnections().catch(() => undefined);
      await db?.close();
      fs.rmSync(root, { recursive: true, force: true });
      restore();
      await freshLoadPool();
   });

   it("refuses the persisted view and query over the extension by name at plan, with their warnings", () => {
      const refused = Object.values(pkg.getBuildPlan()?.refusedSources ?? {})
         .map((r) => `${r.name}:${r.reason}`)
         .sort();
      expect(refused).toEqual([
         "bad__v__view:bound_invocation_unkeyable",
         "bad_query__query:bound_invocation_unkeyable",
      ]);
      const warned = (pkg.getPackageMetadata().warnings ?? [])
         .filter((w) => (w.message ?? "").includes("bound invocation"))
         .map((w) => w.code)
         .sort();
      expect(warned).toEqual([
         "materialize-query-not-built",
         "materialize-view-not-built",
      ]);
   });

   it("completes the run, refusing the unkeyable source alone and building every other", () => {
      expect([run.status, (run as { error?: unknown }).error ?? null]).toEqual([
         "MANIFEST_FILE_READY",
         null,
      ]);
      const meta = (run as { metadata?: { refusedSources?: unknown } })
         .metadata;
      const forced = Object.values(
         (meta?.refusedSources ?? {}) as Record<
            string,
            { name?: string; reason?: string }
         >,
      ).find((r) => r.name === "forced");
      expect(forced?.reason).toBe("address_unresolved");
      const built = Object.values(
         ((
            run.manifest as {
               entries?: Record<string, { sourceName?: string }>;
            }
         )?.entries ?? {}) as Record<string, { sourceName?: string }>,
      )
         .map((e) => e.sourceName ?? "")
         .map((n) => n.replace(/__rollup__.*$/, " rollup"))
         .sort();
      expect(built).toEqual(["a", "m", "r rollup"]);
   });

   it("a host-instructed run refuses the unkeyable source alone too, and builds the other", () => {
      expect([
         hosted.status,
         (hosted as { error?: unknown }).error ?? null,
      ]).toEqual(["MANIFEST_FILE_READY", null]);
      // The host protocol records a refused instruction as a failure, with
      // no entry.
      const meta = (hosted as { metadata?: { sourcesRefused?: number } })
         .metadata;
      expect(meta?.sourcesRefused).toBe(1);
      type Entry = { sourceName?: string; schema?: unknown };
      const manifest = hosted.manifest as
         | {
              entries?: Record<string, Entry>;
              failures?: Record<
                 string,
                 { sourceName?: string; reason: string }
              >;
           }
         | undefined;
      const entries: Entry[] = Object.values(manifest?.entries ?? {});
      expect(entries.map((e) => e.sourceName)).toEqual(["a"]);
      expect(entries[0].schema).toBeDefined();
      const forced = Object.values(manifest?.failures ?? {}).find(
         (f) => f.sourceName === "forced",
      );
      expect(forced?.reason).toContain("cannot be keyed");
   });

   for (const n of NORMAL) {
      it(`serves ${n.malloy.slice(5, 6)} from its table, equal to live`, async () => {
         const after = await ask(n.malloy);
         expect(after.rows).toBe(live.get(n.malloy)!);
         expect(after.kind).toBe(n.leg);
      });
   }

   for (const q of REFUSED) {
      it(`answers ${q} live`, async () => {
         const after = await ask(q);
         expect(after.rows).toBe(live.get(q)!);
         expect(after.kind).toBe("live");
      });
   }
});
