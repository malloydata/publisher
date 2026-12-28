// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A `#(materialize)` build that reads a `#(materialize)` source through an
 * inlined join reads that source's table, not its origin (docs/inputs.md
 * Appendix D, I10). End to end through a real Environment and
 * MaterializationService on DuckDB: one run builds the joined side first,
 * the reader's CREATE selects from the joined side's table and never from
 * its raw rows, and the reader's table answers as live does.
 */

import { spyOnDuckDB } from "../../src/test_helpers/duckdb_prototype_spy";
import { DuckDBConnection as MalloyDuckDBConnection } from "@malloydata/db-duckdb";
import {
   afterEach,
   beforeEach,
   describe,
   expect,
   it,
   setDefaultTimeout,
} from "bun:test";
import * as path from "path";
import { unrecordedAudit } from "../../src/service/governance/access_record";
import { Environment } from "../../src/service/environment/environment";
import { parsePackageName } from "../../src/service/core/identity";
import { MaterializationService } from "../../src/service/materialization/run/materialization_service";
import { QueryPrivileges } from "../../src/service/query/model_query_request";
import type {
   Materialization,
   ResourceRepository,
} from "../../src/storage/DatabaseInterface";
import { DuckDBConnection } from "../../src/storage/duckdb/DuckDBConnection";
import { __setPackageLoadPoolForTests } from "../../src/service/package/load/package_load_pool";
import { installSettings } from "../../src/test_helpers/settings_env";
import { writePackageFiles } from "../../src/test_helpers/temp_package";
import {
   openTempStorage,
   disposeTempStorage,
} from "../../src/test_helpers/temp_storage";
import { serviceOverEnvironment } from "../../src/test_helpers/materialization_service_harness";
import { heldModel } from "../../src/test_helpers/spec_environment";

setDefaultTimeout(120_000);

const ENV = "e1";
const PKG = "pkg";

/** Read only through `regions_raw`, so a build that recomputes it names this. */
const REGIONS_MARK = "regions_raw_mark";

const MODEL = `##! experimental.persistence
source: orders_raw is duckdb.sql("""
  SELECT * FROM (VALUES (1, 'east', 10.5), (2, 'west', 20.0), (3, 'east', 1.0))
    AS t(id, region, amount)
""")
source: regions_raw is duckdb.sql("""
  SELECT * FROM (VALUES ('east', 'East coast', '${REGIONS_MARK}'),
    ('west', 'West coast', '${REGIONS_MARK}')) AS t(code, label, mark)
""")

#(materialize) name="js_regions"
source: regions is regions_raw extend {
  primary_key: code
  dimension: loud_label is upper(label)
}

#(materialize) name="js_orders" inline=["regions"]
source: orders is orders_raw extend {
  join_one: regions with region
  dimension: region_label is regions.loud_label
}
`;

const QUERY =
   "run: orders -> { group_by: region_label; aggregate: n is count(); order_by: region_label }";

describe("a build over a joined #(materialize) source", () => {
   let root: string;
   let envPath: string;
   let db: DuckDBConnection;
   let repo: ResourceRepository;
   let env: Environment;
   let service: MaterializationService;
   let statements: string[];
   let spy: { mockRestore(): void } | undefined;
   let restore: (() => void) | undefined;

   beforeEach(async () => {
      ({ root, envPath, db, repo } = await openTempStorage("joined-stored-", {
         id: "env-1",
         name: ENV,
      }));
      statements = [];
      const runSQL = MalloyDuckDBConnection.prototype.runSQL;
      spy = spyOnDuckDB("runSQL").mockImplementation(function (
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
      } as never);
      restore = installSettings({ env: {} }).restore;
      await __setPackageLoadPoolForTests(null);
      writePackageFiles(
         path.join(envPath, PKG),
         { "m.malloy": MODEL },
         { manifest: { name: PKG, description: "fixture" } },
      );
      env = await Environment.create(ENV, envPath, []);
      await env.addPackage(PKG);
      service = serviceOverEnvironment(
         () => repo,
         () => env,
      );
   });

   afterEach(async () => {
      spy?.mockRestore();
      await env?.closeAllConnections().catch(() => undefined);
      await disposeTempStorage({ db, root });
      restore?.();
      restore = undefined;
      await __setPackageLoadPoolForTests(null);
   });

   async function build(): Promise<Materialization> {
      const created = await service.createMaterialization(ENV, PKG, {});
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
               await new Promise((resolve) => setTimeout(resolve, 10));
            }
            return (await repo.getMaterializationById(created.id)) ?? m;
         }
         if (Date.now() > deadline) throw new Error("run never settled");
         await new Promise((resolve) => setTimeout(resolve, 20));
      }
   }

   const tableOf = (m: Materialization, name: string): string => {
      const hit = Object.values(
         (
            m.manifest as {
               entries: Record<
                  string,
                  { sourceName: string; physicalTableName: string }
               >;
            }
         ).entries,
      ).find((e) => e.sourceName === name);
      if (!hit) throw new Error(`no entry for ${name}`);
      return hit.physicalTableName;
   };

   const createdBy = (table: string): string => {
      const hit = statements.find(
         (s) => /\bCREATE\b/i.test(s) && s.includes(table),
      );
      if (!hit) throw new Error(`no CREATE of ${table}`);
      return hit;
   };

   async function answer(query: string) {
      const pkg = await env.getPackage(parsePackageName(PKG), false);
      const result = await (await heldModel(pkg, "m.malloy"))!.runQuery(
         unrecordedAudit(),
         { query } as never,
         QueryPrivileges.of({ includeHiddenFilesAndSources: true }),
      );
      return {
         rows: JSON.parse(
            JSON.stringify(result.compactResult, (_k, v) =>
               typeof v === "bigint" ? Number(v) : v,
            ),
         ),
         servedBy: result.path?.servedBy?.kind ?? "live",
      };
   }

   it("reads the joined source's table, built first, and answers as live", async () => {
      const live = await answer(QUERY);
      expect(live.servedBy).toBe("live");
      const run = await build();
      expect(run.status).toBe("MANIFEST_FILE_READY");
      const regions = tableOf(run, "regions");
      const orders = tableOf(run, "orders");
      const createOrders = createdBy(orders);
      expect(createOrders).toContain(regions);
      expect(createOrders).not.toContain(REGIONS_MARK);
      expect(statements.indexOf(createdBy(regions))).toBeLessThan(
         statements.indexOf(createOrders),
      );
      const served = await answer(QUERY);
      expect(served.servedBy).toBe("materialized");
      expect(served.rows).toEqual(live.rows);
      expect(served.rows).toEqual([
         { region_label: "EAST COAST", n: 2 },
         { region_label: "WEST COAST", n: 1 },
      ]);
   });
});
