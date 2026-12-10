// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A named query declared in a file that imports a source carrying a
 * `#(rollup)` reads the rollup, as an ad-hoc query over the source does. The
 * rollup variant redeclares the source in an overlay of its declaring file
 * and points every other importer at a copy of it; the file declaring the
 * called query, and each file it reads the source through, keep reading the
 * overlay, or the query runs over the copy's live source.
 *
 * The rollup's table is tampered after the build, so an answer read from it
 * is told apart from live.
 */

import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import * as path from "path";
import { unrecordedAudit } from "../../access_record";
import { __setPackageLoadPoolForTests } from "../../../package_load/package_load_pool";
import type {
   Materialization,
   ResourceRepository,
} from "../../../storage/DatabaseInterface";
import { DuckDBConnection } from "../../../storage/duckdb/DuckDBConnection";
import { installSettings } from "../../../test_helpers/settings_env";
import { writePackageFiles } from "../../../test_helpers/temp_package";
import { Environment } from "../../environment";
import { parsePackageName } from "../../identity";
import { MaterializationService } from "./materialization_service";
import {
   openTempStorage,
   disposeTempStorage,
} from "../../../test_helpers/temp_storage";
import { serviceOverEnvironment } from "../../../test_helpers/materialization_service_harness";

const ENV = "e1";
const WAREHOUSE = {
   name: "warehouse",
   type: "duckdb",
   duckdbConnection: { setupSQL: "SELECT 1" },
} as const;

const FLAGS = "##! experimental { persistence composite_sources }";
const SRC = `warehouse.sql("""
  SELECT * FROM (VALUES (1, DATE '2024-01-01', 5), (2, DATE '2024-01-01', 20), (3, DATE '2024-01-02', 30)) AS t(trip_id, start_date, fare)
""")`;
const trips = (table: string) => `${FLAGS}
source: trips is ${SRC} extend {
  dimension: start_day is start_date.day
  #(rollup) grain=["start_day"] name="main.${table}"
  measure: trip_count is count()
}`;
const PIPELINE =
   "trips -> { group_by: start_day; aggregate: trip_count; order_by: start_day desc; limit: 30 }";
const DASH = `${FLAGS}
import "trips.malloy"
query: by_day is ${PIPELINE}`;
// A re-export chain, top -> mid -> trips: an intermediate file that passes
// `trips` on with a query of its own, and a top file importing only it, with
// another. A guard, not a regression test: the variant retargets only the
// model file's own imports, so no file here is retargeted. Should it ever
// retarget an intermediate file, a query at the top must still read the
// rollup through it.
const SHELF = `${FLAGS}
import "trips.malloy"
query: by_day_shelf is ${PIPELINE}
export { trips, by_day_shelf }`;
const TOP = `${FLAGS}
import "shelf.malloy"
query: by_day_reports is ${PIPELINE}`;
// Beside the named query, a source over `trips` reading a column the rollup
// does not keep.
const DASH_SIBLING = `${FLAGS}
import "trips.malloy"
source: priced is trips extend { dimension: dear is fare > 10 }
query: by_day is ${PIPELINE}`;
// A curated index importing the declaring file and, bare, a helper file that
// declares a named query over `trips`, publishing both.
const HELPERS = `${FLAGS}
import "trips.malloy"
query: deep_q is ${PIPELINE}`;
const INDEX = `${FLAGS}
import "trips.malloy"
import "helpers.malloy"
export { trips, deep_q }`;
const ADHOC = `run: ${PIPELINE}`;

const OFFSET = 1000;

describe("a rollup read by a named query declared in an importing file", () => {
   let root: string;
   let envPath: string;
   let db: DuckDBConnection;
   let repo: ResourceRepository;
   let env: Environment;
   let service: MaterializationService;
   let restoreSettings: () => void;

   beforeEach(async () => {
      restoreSettings = installSettings({
         env: { PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "true" },
      }).restore;
      await __setPackageLoadPoolForTests(null);
      ({ root, envPath, db, repo } = await openTempStorage("named-q-rollup-", {
         id: "env-1",
         name: ENV,
      }));
      writePackageFiles(
         path.join(envPath, "pa"),
         {
            "trips.malloy": trips("rollup_a"),
            "dashboard.malloy": DASH,
            "shelf.malloy": SHELF,
            "reports.malloy": TOP,
         },
         { manifest: { name: "pa", description: "fixture" } },
      );
      writePackageFiles(
         path.join(envPath, "pb"),
         {
            "trips.malloy": trips("rollup_b"),
            "dashboard.malloy": DASH_SIBLING,
         },
         { manifest: { name: "pb", description: "fixture" } },
      );
      writePackageFiles(
         path.join(envPath, "pc"),
         {
            "trips.malloy": trips("rollup_c"),
            "helpers.malloy": HELPERS,
            "index.malloy": INDEX,
         },
         { manifest: { name: "pc", description: "fixture" } },
      );
      env = await Environment.create(ENV, envPath, [WAREHOUSE as never]);
      await env.addPackage("pa");
      await env.addPackage("pb");
      await env.addPackage("pc");
      service = serviceOverEnvironment(
         () => repo,
         () => env,
      );
   });

   afterEach(async () => {
      await env.closeAllConnections().catch(() => undefined);
      await disposeTempStorage({ db, root });
      restoreSettings();
      await __setPackageLoadPoolForTests(null);
   });

   async function build(pkg: string): Promise<Materialization> {
      const created = await service.createMaterialization(ENV, pkg, {});
      const deadline = Date.now() + 60_000;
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
               await new Promise((r) => setTimeout(r, 10));
            }
            return (await repo.getMaterializationById(created.id)) ?? m;
         }
         if (Date.now() > deadline) throw new Error("never settled");
         await new Promise((r) => setTimeout(r, 20));
      }
   }

   /** Build `pkg`, then shift its rollup's stored counts by {@link OFFSET}. */
   async function builtAndTampered(pkg: string, table: string): Promise<void> {
      const built = await build(pkg);
      expect(built.status).toBe("MANIFEST_FILE_READY");
      const hits = Object.values(built.manifest?.entries ?? {})
         .map((e) => e.physicalTableName)
         .filter((t) => t.includes(table));
      expect(hits).toHaveLength(1);
      const connection = await env.getMalloyConnection("warehouse");
      await connection.runSQL(
         `UPDATE ${hits[0]} SET "trip_count__partial" = "trip_count__partial" + ${OFFSET}`,
      );
   }

   async function ask(
      pkgName: string,
      model: string,
      body: Record<string, unknown>,
   ): Promise<{ rows: Record<string, unknown>[]; servedBy?: string }> {
      const pkg = await env.getPackage(parsePackageName(pkgName), false);
      const r = await pkg
         .getModel(model)!
         .runQuery(unrecordedAudit(), body as never);
      return {
         rows: (r as unknown as { compactResult: Record<string, unknown>[] })
            .compactResult,
         servedBy: r.path?.servedBy?.kind,
      };
   }

   const shifted = (rows: Record<string, unknown>[]) =>
      rows.map((row) => ({
         ...row,
         trip_count: (row.trip_count as number) + OFFSET,
      }));

   it("answers a named query in the importing file from the rollup, by run: and by queryName, and the ad-hoc text in either file", async () => {
      const live = (await ask("pa", "dashboard.malloy", { query: ADHOC })).rows;
      expect(live).toHaveLength(2);
      await builtAndTampered("pa", "rollup_a");
      const answers = [
         await ask("pa", "dashboard.malloy", { query: "run: by_day" }),
         await ask("pa", "dashboard.malloy", { queryName: "by_day" }),
         await ask("pa", "dashboard.malloy", { query: ADHOC }),
         await ask("pa", "trips.malloy", { query: ADHOC }),
      ];
      for (const answer of answers) {
         expect(answer.servedBy).toBe("rollup");
         expect(answer.rows).toEqual(shifted(live));
      }
   }, 120_000);

   it("guard: answers through a re-export chain, reading the rollup through the intermediate file", async () => {
      const live = (await ask("pa", "reports.malloy", { query: ADHOC })).rows;
      await builtAndTampered("pa", "rollup_a");
      const answers = [
         await ask("pa", "reports.malloy", { query: "run: by_day_shelf" }),
         await ask("pa", "reports.malloy", { queryName: "by_day_shelf" }),
         await ask("pa", "reports.malloy", { query: "run: by_day_reports" }),
         await ask("pa", "reports.malloy", { queryName: "by_day_reports" }),
         await ask("pa", "reports.malloy", { query: ADHOC }),
      ];
      for (const answer of answers) {
         expect(answer.servedBy).toBe("rollup");
         expect(answer.rows).toEqual(shifted(live));
      }
   }, 120_000);

   it("answers a named query in a bare-imported helper file, published by a curated index, from the rollup", async () => {
      const live = (await ask("pc", "index.malloy", { query: ADHOC })).rows;
      expect(live).toHaveLength(2);
      await builtAndTampered("pc", "rollup_c");
      for (const body of [{ query: "run: deep_q" }, { queryName: "deep_q" }]) {
         const answer = await ask("pc", "index.malloy", body);
         expect(answer.servedBy).toBe("rollup");
         expect(answer.rows).toEqual(shifted(live));
      }
   }, 120_000);

   it("answers live, with live's rows, when a sibling declaration in the query's file reads a column the rollup lacks", async () => {
      const live = (await ask("pb", "dashboard.malloy", { query: ADHOC })).rows;
      await builtAndTampered("pb", "rollup_b");
      for (const body of [{ query: "run: by_day" }, { queryName: "by_day" }]) {
         const answer = await ask("pb", "dashboard.malloy", body);
         expect(answer.servedBy).not.toBe("rollup");
         expect(answer.rows).toEqual(live);
      }
      // The ad-hoc text still reads the rollup: only the called query's file
      // keeps the sibling over the rollup.
      const adhoc = await ask("pb", "dashboard.malloy", { query: ADHOC });
      expect(adhoc.servedBy).toBe("rollup");
      expect(adhoc.rows).toEqual(shifted(live));
   }, 120_000);
});
