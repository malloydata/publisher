// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import * as path from "path";
import { __setPackageLoadPoolForTests } from "../../package/load/package_load_pool";
import type {
   Materialization,
   ResourceRepository,
} from "../../../storage/DatabaseInterface";
import { DuckDBConnection } from "../../../storage/duckdb/DuckDBConnection";
import { installSettings } from "../../../test_helpers/settings_env";
import { writePackageFiles } from "../../../test_helpers/temp_package";
import {
   disposeTempStorage,
   openTempStorage,
} from "../../../test_helpers/temp_storage";
import { serviceOverEnvironment } from "../../../test_helpers/materialization_service_harness";
import { unrecordedAudit } from "../../governance/access_record";
import { Environment } from "../../environment/environment";
import { parsePackageName } from "../../core/identity";
import { QueryPrivileges } from "../../query/model_query_request";
import type { Package } from "../../package/package";
import { MaterializationService } from "./materialization_service";

/**
 * A `name=` schema created after the package loaded. The load refuses the
 * source as `container_not_found`; the operator creates the schema; a run's
 * own plan finds it and builds the table. The run derives the package's plan
 * again before it binds, so the table is served with no reload, and its
 * stale `persist-not-built` warning goes. Proven by staleness: after the
 * build, a row added to the source table does not move the answer. A run
 * whose plan agrees with the package's derives nothing. Gated on
 * PUBLISHER_TEST_POSTGRES_URL.
 */

const URL = process.env.PUBLISHER_TEST_POSTGRES_URL;
const ENV = "e1";
const ENV_ID = "env-1";
const PKG = "pc";
const SUFFIX = Math.random().toString(36).slice(2, 8);
const DATA = `ccal_data_${SUFFIX}`;
const TARGET = `ccal_target_${SUFFIX}`;

const MODEL = `##! experimental.persistence
source: orders is warehouse.table('${DATA}.orders')

#(materialize) name="${TARGET}.by_region"
source: by_region is orders -> { group_by: region; aggregate: total is amount.sum() }
`;

const QUERY = "run: by_region -> { select: region, total; order_by: region }";

describe.skipIf(!URL)("a name= schema created after the load", () => {
   let root: string;
   let envPath: string;
   let db: DuckDBConnection;
   let repo: ResourceRepository;
   let env: Environment;
   let service: MaterializationService;
   let restore: () => void;

   async function sql(text: string): Promise<Record<string, unknown>[]> {
      const { Client } = await import("pg");
      const c = new Client({ connectionString: URL });
      await c.connect();
      try {
         return (await c.query(text)).rows;
      } finally {
         await c.end();
      }
   }

   function pkg(): Promise<Package> {
      return env.getPackage(parsePackageName(PKG), false);
   }

   async function query() {
      const model = (await pkg()).getModel("model.malloy");
      if (!model) throw new Error("model.malloy did not load");
      const result = await model.runQuery(
         unrecordedAudit(),
         { query: QUERY } as never,
         QueryPrivileges.of({ includeHiddenFilesAndSources: true }),
      );
      return {
         rows: (
            result.compactResult as unknown as Record<string, unknown>[]
         ).map((r) => [String(r["region"]), Number(r["total"])]),
         servedBy: result.path?.servedBy,
      };
   }

   async function build(): Promise<Materialization> {
      const created = await service.createMaterialization(ENV, PKG, {});
      const deadline = Date.now() + 60_000;
      const running = (
         service as unknown as { runningAbortControllers: Map<string, unknown> }
      ).runningAbortControllers;
      for (;;) {
         const m = await repo.getMaterializationById(created.id);
         if (
            m &&
            ["MANIFEST_FILE_READY", "FAILED", "CANCELLED"].includes(m.status)
         ) {
            while (running.has(created.id)) {
               await new Promise((r) => setTimeout(r, 10));
            }
            return (await repo.getMaterializationById(created.id)) ?? m;
         }
         if (Date.now() > deadline) throw new Error("run never settled");
         await new Promise((r) => setTimeout(r, 20));
      }
   }

   /** Count the package's plan re-derivations from here on. */
   function countDerivations(p: Package): { count: number } {
      const counter = { count: 0 };
      const refresh = p.refreshBuildPlan.bind(p);
      p.refreshBuildPlan = (options) => {
         counter.count++;
         return refresh(options);
      };
      return counter;
   }

   function notBuiltWarning(p: Package) {
      return (p.getPackageMetadata().warnings ?? []).find(
         (w) => w.code === "materialize-not-built" && w.subject === "by_region",
      );
   }

   beforeEach(async () => {
      restore = installSettings({ env: {} }).restore;
      await __setPackageLoadPoolForTests(null);
      ({ root, envPath, db, repo } = await openTempStorage("ccal-", {
         id: ENV_ID,
         name: ENV,
      }));
      await sql(`DROP SCHEMA IF EXISTS ${TARGET} CASCADE`);
      await sql(
         `CREATE SCHEMA IF NOT EXISTS ${DATA}; ` +
            `CREATE TABLE ${DATA}.orders (order_id int, region text, amount numeric); ` +
            `INSERT INTO ${DATA}.orders VALUES (1, 'US', 100), (2, 'EU', 50), (3, 'US', 200)`,
      );
      writePackageFiles(
         path.join(envPath, PKG),
         { "model.malloy": MODEL },
         { manifest: { name: PKG, description: "fixture" } },
      );
      env = await Environment.create(ENV, envPath, [
         {
            name: "warehouse",
            type: "postgres",
            postgresConnection: { connectionString: URL },
         } as never,
      ]);
      await env.addPackage(PKG);
      service = serviceOverEnvironment(
         () => repo,
         () => env,
      );
   });

   afterEach(async () => {
      await sql(`DROP SCHEMA IF EXISTS ${TARGET} CASCADE`).catch(() => {});
      await sql(`DROP SCHEMA IF EXISTS ${DATA} CASCADE`).catch(() => {});
      await env.closeAllConnections().catch(() => undefined);
      await disposeTempStorage({ db, root });
      restore();
      await __setPackageLoadPoolForTests(null);
   });

   it("serves the table a run built once the schema exists, with no reload", async () => {
      const loaded = await pkg();
      expect(
         Object.values(loaded.getBuildPlan()?.refusedSources ?? {}).map((r) => [
            r.name,
            r.reason,
         ]),
      ).toEqual([["by_region", "container_not_found"]]);
      expect(notBuiltWarning(loaded)).toBeDefined();
      const live = await query();
      expect(live.rows).toEqual([
         ["EU", 50],
         ["US", 300],
      ]);

      // The operator creates the schema; nothing reloads the package.
      await sql(`CREATE SCHEMA ${TARGET}`);
      const derivations = countDerivations(loaded);
      const first = await build();
      expect(first.status).toBe("MANIFEST_FILE_READY");
      expect(first.metadata?.autoLoad).toBe("loaded");
      expect(derivations.count).toBe(1);

      const served = await pkg();
      expect(served).toBe(loaded);
      expect(served.getBuildPlan()?.refusedSources ?? {}).toEqual({});
      expect(notBuiltWarning(served)).toBeUndefined();

      // A row the stored table does not hold: only a read of it still
      // answers as before.
      await sql(`INSERT INTO ${DATA}.orders VALUES (99, 'US', 1000)`);
      const after = await query();
      expect(after.rows).toEqual(live.rows);
      expect(after.servedBy).toMatchObject({
         kind: "materialized",
         tier: "database",
      });

      // A run whose plan agrees with the package's derives nothing new.
      const second = await build();
      expect(second.status).toBe("MANIFEST_FILE_READY");
      expect(derivations.count).toBe(1);
   });
});
