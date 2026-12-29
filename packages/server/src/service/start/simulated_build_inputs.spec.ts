// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A simulated build is planned as a run is: from the version's file, the settings and
 * the build models that a load worker makes. This thread compiles nothing for it, and
 * where the worker cannot make them the package answers live.
 */

import { Malloy } from "@malloydata/malloy";
import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { logger } from "../../logger";
import { freshLoadPool } from "../../test_helpers/conformance/package_runner";
import { heldServer } from "../../test_helpers/held_server";
import { installSettings } from "../../test_helpers/settings_env";
import { writePackageFiles } from "../../test_helpers/temp_package";
import type { SavesJob } from "../compile/saves/whole_saves";
import { parsePackageName } from "../core/identity";
import { Environment } from "../environment/environment";
import {
   SimulationCache,
   simulateBuild,
} from "../materialization/simulated_build";
import {
   __setPackageLoadPoolForTests,
   PackageLoadPool,
} from "../package/load/package_load_pool";

const MODEL = `##! experimental.persistence
source: items is duckdb.sql("""SELECT * FROM (VALUES (100, 1, 3.0), (101, 1, 4.5)) AS t(item_id, order_id, price)""") extend {
  primary_key: item_id
}
#(materialize) inline=["items"]
source: orders is duckdb.sql("""SELECT * FROM (VALUES (1, 'x'), (2, 'y')) AS t(id, cust)""") extend {
  primary_key: id
  join_many: items is items on items.order_id = id
}
#(materialize)
source: by_cust is duckdb.sql("""SELECT 'x' AS cust, 1 AS amt""") -> {
  group_by: cust
  aggregate: total is amt.sum()
}
#(materialize)
source: over is by_cust -> { aggregate: grand is total.sum() }
source: sales is duckdb.sql("""SELECT 'x' AS cust, 1 AS amt""") extend {
  #(rollup) grain=["cust"]
  measure: amount is amt.sum()
}
`;

let root: string;
let environment: Environment;
let restore: () => void;

async function load() {
   const folder = path.join(root, "src", "pkg");
   writePackageFiles(folder, { "m.malloy": MODEL });
   fs.mkdirSync(path.join(root, "env"));
   fs.symlinkSync(folder, path.join(root, "env", "pkg"), "dir");
   environment = await Environment.create("e", path.join(root, "env"), []);
   return environment.getPackage(parsePackageName("pkg"), false);
}

beforeEach(async () => {
   root = fs.mkdtempSync(path.join(os.tmpdir(), "simulated-inputs-"));
   ({ restore } = installSettings({
      env: { PUBLISHER_MATERIALIZE_SIMULATE: "true" },
   }));
   await freshLoadPool();
});
afterEach(async () => {
   await environment?.closeAllConnections().catch(() => undefined);
   restore();
   await __setPackageLoadPoolForTests(null);
   fs.rmSync(root, { recursive: true, force: true });
});

describe("a simulated build", () => {
   it("predicts the tables of one that compiles its plan, and compiles none", async () => {
      const pkg = await load();
      expect(pkg.materialization().materializationSummary()?.mode).toBe(
         "simulated",
      );
      const { runInputs } = pkg;
      if (!runInputs) throw new Error("A held version gives its inputs.");
      const simulate = () =>
         simulateBuild({
            pkg,
            environmentName: "e",
            packageName: "pkg",
            packagePath: pkg.getPackagePath(),
            cache: new SimulationCache(),
            now: new Date(0),
         });
      const compiles = spyOn(Malloy, "compile");
      try {
         const planned = await simulate();
         expect(compiles).not.toHaveBeenCalled();
         pkg.runInputs = undefined;
         const compiled = await simulate();
         expect(compiles).toHaveBeenCalled();
         expect(Object.keys(planned.entries)).toHaveLength(4);
         expect(planned.entries).toEqual(compiled.entries);
         expect(planned.notes).toEqual(compiled.notes);
         expect([...planned.tables]).toEqual([...compiled.tables]);
      } finally {
         pkg.runInputs = runInputs;
         compiles.mockRestore();
      }
   }, 60_000);

   it("leaves the package live, and says why, where the worker makes no build models", async () => {
      const pool = new PackageLoadPool(1);
      await __setPackageLoadPoolForTests(pool);
      const makeSaves = pool.makeSaves.bind(pool);
      pool.makeSaves = async (given) => {
         if ((given.job as Partial<SavesJob>).buildModels)
            throw new Error("no models");
         return makeSaves(given);
      };
      const warn = spyOn(logger, "warn");
      const compiles = spyOn(Malloy, "compile");
      try {
         const pkg = await load();
         expect(compiles).not.toHaveBeenCalled();
         const said = warn.mock.calls as unknown[][];
         expect(said).toContainEqual([
            "What a run builds could not be planned",
            expect.objectContaining({
               packageName: "pkg",
               error: expect.objectContaining({ message: "no models" }),
            }),
         ]);
         const summary = pkg.materialization().materializationSummary();
         expect(summary?.mode).toBe("simulated");
         expect(summary?.items.map(({ state }) => state)).not.toContain(
            "bound",
         );
      } finally {
         compiles.mockRestore();
         warn.mockRestore();
      }
   }, 60_000);

   it("is not made of a published version, which starts with the plan and answers it has without simulation", async () => {
      const { server, restart, close } = await heldServer();
      const answered = (pkg: Awaited<ReturnType<typeof server.loaded>>) => {
         const mz = pkg.materialization();
         return {
            plan: mz.getBuildPlan(),
            items: mz.materializationSummary()?.items,
         };
      };
      try {
         const without = answered(await server.publish({ "m.malloy": MODEL }));
         expect(without.items?.length).toBeGreaterThan(3);
         const simulating = installSettings({
            env: {
               PUBLISHER_MATERIALIZE_SIMULATE: "true",
               PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "true",
            },
         });
         const compiles = spyOn(Malloy, "compile");
         const isLive = spyOn(server.environment, "isLive");
         try {
            // It is bound again, so its tables are planned with simulation on.
            await restart();
            const pkg = await server.loaded();
            expect(answered(pkg)).toEqual(without);
            // Of the translator's warm-up, which each start makes.
            expect(compiles).toHaveBeenCalledTimes(1);
            // Also where a folder that is watched has its name.
            isLive.mockReturnValue(true);
            const { simulates } = server.environment as unknown as {
               simulates(of: typeof pkg): Promise<boolean>;
            };
            expect(await simulates.call(server.environment, pkg)).toBe(false);
         } finally {
            isLive.mockRestore();
            compiles.mockRestore();
            simulating.restore();
         }
      } finally {
         await close();
      }
   }, 60_000);
});
