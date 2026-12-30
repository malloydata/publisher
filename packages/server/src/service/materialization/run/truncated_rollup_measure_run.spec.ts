// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import * as path from "path";
import type {
   Materialization,
   ResourceRepository,
} from "../../../storage/DatabaseInterface";
import { DuckDBConnection } from "../../../storage/duckdb/DuckDBConnection";
import { serviceOverEnvironment } from "../../../test_helpers/materialization_service_harness";
import { installSettings } from "../../../test_helpers/settings_env";
import { writePackageFiles } from "../../../test_helpers/temp_package";
import {
   disposeTempStorage,
   openTempStorage,
} from "../../../test_helpers/temp_storage";
import { parsePackageName } from "../../core/identity";
import { Environment } from "../../environment/environment";
import { MaterializationService } from "./materialization_service";

/**
 * A `#(rollup)` measure of a truncated time (`max(ts.day)`) is left out alone
 * (#3104): the model's other rollups are built, at its own grain and of
 * another source, and the package and the run both say which was not built.
 */

const ENV = "e1";
const ENV_ID = "env-1";
const rows = `warehouse.sql("SELECT 10 AS amount, 'east' AS region, TIMESTAMP '2025-12-31 23:30:00' AS ts")`;
const MODEL = `##! experimental { persistence composite_sources }
source: orders is ${rows} extend {
  measure:
    #(rollup) grain=["region"]
    total is amount.sum()
    #(rollup) grain=["region"]
    last_day is max(ts.day)
}
source: returns is ${rows} extend {
  measure:
    #(rollup) grain=["region"]
    returned is amount.sum()
}
`;

describe("a run of a model with a rollup measure of a truncated time", () => {
   let root: string;
   let db: DuckDBConnection;
   let repo: ResourceRepository;
   let env: Environment;
   let service: MaterializationService;
   let restoreSettings: () => void;

   beforeEach(async () => {
      restoreSettings = installSettings({
         env: { PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "true" },
      }).restore;
      let envPath: string;
      ({ root, envPath, db, repo } = await openTempStorage(
         "truncated-rollup-",
         { id: ENV_ID, name: ENV },
      ));
      writePackageFiles(
         path.join(envPath, "pa"),
         { "model.malloy": MODEL },
         { manifest: { name: "pa", description: "fixture" } },
      );
      env = await Environment.create(ENV, envPath, [
         {
            name: "warehouse",
            type: "duckdb",
            duckdbConnection: { setupSQL: "SELECT 1" },
         } as never,
      ]);
      await env.addPackage("pa");
      service = serviceOverEnvironment(
         () => repo,
         () => env,
      );
   });

   afterEach(async () => {
      await env.closeAllConnections().catch(() => undefined);
      await disposeTempStorage({ db, root });
      restoreSettings();
   });

   async function build(): Promise<Materialization> {
      const created = await service.createMaterialization(ENV, "pa", {});
      const deadline = Date.now() + 60_000;
      for (;;) {
         const m = await repo.getMaterializationById(created.id);
         const running = (
            service as unknown as {
               runningAbortControllers: Map<string, unknown>;
            }
         ).runningAbortControllers;
         if (
            m &&
            ["MANIFEST_FILE_READY", "FAILED", "CANCELLED"].includes(m.status) &&
            !running.has(created.id)
         ) {
            return m;
         }
         if (Date.now() > deadline) throw new Error("run never settled");
         await new Promise((resolve) => setTimeout(resolve, 20));
      }
   }

   it("builds the other rollups, and names the one it left out", async () => {
      const refusal = {
         message: expect.stringContaining(
            '#(rollup) on measure "last_day" of source "orders" is not built, so the measure is served live: its definition is outside what #(rollup) reads (`ts.day`, a truncated time',
         ),
         reason: "unreadable_measure",
      };
      const pkg = await env.getPackage(parsePackageName("pa"), false);
      expect(pkg.getPackageMetadata().warnings).toMatchObject([
         { code: "rollup-not-built", subject: "orders.last_day", ...refusal },
      ]);

      const run = await build();
      expect(run.status).toBe("MANIFEST_FILE_READY");
      expect(run.metadata).toMatchObject({
         sourcesBuilt: 2,
         sourcesRefused: 1,
      });
      const { refusedSources } = run.metadata as {
         refusedSources: Record<string, unknown>;
      };
      expect(Object.values(refusedSources)).toMatchObject([refusal]);
      const built = Object.values(run.manifest?.entries ?? {}).map(
         (e) => e.sourceName?.split("__")[0],
      );
      expect(built.sort()).toEqual(["orders", "returns"]);
   });
});
