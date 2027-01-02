// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A version that a server starts while its extract's destination cannot be
 * opened has no plan of its extracts. `…/build-plan` then answers the stored
 * tables' part, marked `extractsUnplanned`, and starts no planning: a query
 * on an extract, or a run, plans them again, and the route then answers the
 * whole plan with no mark. A standalone run reads the plan as before, plans
 * its own extracts, and builds once the destination opens.
 */

import { afterEach, beforeEach, expect, it, spyOn } from "bun:test";
import { PackageController } from "../../controller/package.controller";
import { logger } from "../../logger";
import type { ResourceRepository } from "../../storage/DatabaseInterface";
import { type FileLake, fileLake } from "../../test_helpers/extract_lake";
import { type HeldServer, heldServer } from "../../test_helpers/held_server";
import { unloadVersion } from "../../test_helpers/unload_version";
import { DUCKLAKE } from "../connections/types/ducklake";
import type { Package } from "../package/package";

const EXTRACT = `#(extract) into="lake.orders_x"
source: orders_x is warehouse.table('main.raw') -> { select: id, amount }
`;
const STORED = `source: raw is warehouse.table('main.raw')
#(materialize)
source: kept is raw extend { dimension: twice is amount * 2 }
`;
const KEY = ["pkg", "1.0.0"] as const;
const NAME = { environmentName: "e1", packageName: "pkg", versionId: "1.0.0" };

let lake: FileLake;
let stand: HeldServer;
let restores: (() => void)[];
/** Whether the destination's connection refuses to open. */
let isDown: boolean;

beforeEach(async () => {
   isDown = false;
   lake = await fileLake();
   // The managed connection, of which these specs read no copy.
   const attach = spyOn(DUCKLAKE.destination!, "attach").mockImplementation(
      async (session, alias) => {
         await session.runSQL(`ATTACH IF NOT EXISTS ':memory:' AS "${alias}"`);
         await session.runSQL(
            `CREATE SCHEMA IF NOT EXISTS "${alias}".extracts`,
         );
         return true;
      },
   );
   stand = await heldServer(undefined, undefined, [
      { ...lake.destination, managed: true } as never,
   ]);
   await environment().update({
      storageDestinations: [
         {
            ...lake.destination,
            ducklakeConnection: {
               ...lake.destination.ducklakeConnection!,
               destinationSchema: "extracts",
            },
         },
      ],
   });
   // An extract reads no DuckDB connection that has `setupSQL`, which this one has.
   const own = environment().extractEnvironment();
   const extracts = spyOn(environment(), "extractEnvironment").mockReturnValue({
      ...own,
      connections: () =>
         own.connections!().map((each) =>
            each.name === "warehouse"
               ? { ...each, duckdbConnection: {} }
               : each,
         ),
   });
   const { connections } = environment()["malloyConfig"].malloyConfig;
   const lookup = connections.lookupConnection.bind(connections);
   const away = spyOn(connections, "lookupConnection").mockImplementation(
      async (name) => {
         if (isDown && name === "lake") throw new Error("connect ECONNREFUSED");
         return lookup(name);
      },
   );
   await lake.query('CREATE SCHEMA IF NOT EXISTS "lake".extracts');
   restores = [attach, extracts, away].map((spy) => () => spy.mockRestore());
   await stand.server.warehouse.runSQL(
      "CREATE OR REPLACE TABLE raw AS SELECT 1 AS id, 2.5 AS amount",
   );
   stand.server.forgetSchemas();
});
afterEach(async () => {
   await stand.close();
   for (const restore of restores) restore();
   lake.restore();
});

const environment = () => stand.server.environment;

/** Loads the version as a start does. */
async function startAgain(): Promise<Package> {
   stand.held.release(NAME);
   unloadVersion(environment(), ...KEY);
   return (await environment()
      .getVersionService()!
      .getLoaded(...KEY))!.loaded;
}

const SOURCE_ID = "orders_x@m.malloy";

/** The names of the sources `plan` holds, each without its file. */
const namesIn = (plan: { sources: object }) =>
   Object.keys(plan.sources)
      .map((sourceID) => sourceID.split("@")[0])
      .sort();
const NOT_PLANNED = "Could not plan the package's extracts";

/** The version, published while the destination opened, as a start loads it while it does not. */
async function startedWhileDown(model = EXTRACT): Promise<Package> {
   const published = await stand.server.publish({ "m.malloy": model });
   const plan = published.getBuildPlan();
   expect(Object.keys(plan.sources)).toContain(SOURCE_ID);
   expect(plan).not.toHaveProperty("extractsUnplanned");
   isDown = true;
   return startAgain();
}

/** What `GET …/build-plan` answers for `pkg`. */
function routeOver(pkg: Package) {
   const controller = new PackageController(
      {
         getEnvironment: async () => ({ getPackage: async () => pkg }),
      } as never,
      undefined as never,
   );
   return () => controller.getPackageBuildPlan("e1", "pkg");
}

async function until(
   condition: () => boolean | Promise<boolean>,
   ms = 10_000,
): Promise<void> {
   const deadline = Date.now() + ms;
   while (!(await condition())) {
      if (Date.now() > deadline) throw new Error("condition not reached");
      await new Promise((resolve) => setTimeout(resolve, 20));
   }
}

/** How many times the package's extracts were planned and could not be. */
function failedPlannings(): () => number {
   const warn = spyOn(logger, "warn");
   restores.push(() => warn.mockRestore());
   return () =>
      warn.mock.calls.filter((call) => String(call[0]) === NOT_PLANNED).length;
}

it("answer the stored tables' part, marked, start no planning, and answer the whole plan with no mark once a query has the extracts planned", async () => {
   const failed = failedPlannings();
   const pkg = await startedWhileDown(STORED + EXTRACT);
   const planned = spyOn(pkg["mz"].plan, "replanExtracts");
   restores.push(() => planned.mockRestore());
   const read = routeOver(pkg);
   expect(failed()).toBe(1);

   // Each read answers the stored table alone and says what it leaves out.
   for (let i = 0; i < 3; i++) {
      const plan = await read();
      expect(namesIn(plan)).toEqual(["kept"]);
      expect(plan.extractsUnplanned).toBe(true);
   }
   // The destination opens. No read plans the extracts, so the answer is
   // the same whoever read the route before.
   isDown = false;
   expect((await read()).extractsUnplanned).toBe(true);
   expect(planned).not.toHaveBeenCalled();
   expect(failed()).toBe(1);

   // What a query on the extract asks of the package, which plans again.
   pkg.storedUpstreamRefusals()("lake.orders_x");
   expect(planned).toHaveBeenCalledTimes(1);
   await until(async () => !(await read()).extractsUnplanned);
   const whole = await read();
   expect(namesIn(whole)).toEqual(["kept", "orders_x"]);
   expect(whole).not.toHaveProperty("extractsUnplanned");
   expect(failed()).toBe(1);
}, 120_000);

it("answer an empty plan, marked, for a package whose only tables are extracts", async () => {
   const plan = await routeOver(await startedWhileDown())();
   expect(plan.sources).toEqual({});
   expect(plan.graphs).toEqual([]);
   expect(plan.extractsUnplanned).toBe(true);
}, 120_000);

it("leave a standalone run as it was while the destination is down: accepted, and failed for the connection", async () => {
   const failed = failedPlannings();
   const pkg = await startedWhileDown();
   // The read a run's create makes: the plan as the load left it, which
   // starts no planning.
   expect(pkg.getBuildPlan().sources).toEqual({});
   await new Promise((resolve) => setTimeout(resolve, 100));
   expect(failed()).toBe(1);
   const { status, built } = await stand.server.build();
   expect({ status, built }).toEqual({ status: "FAILED", built: [] });
   const store = stand.server.store as unknown as ResourceRepository;
   const [run] = await store.listMaterializations("env-1", "pkg");
   expect(run!.error).toContain(
      'Connection "lake", into which it extracts, cannot be opened now.',
   );
}, 120_000);

it("leave a standalone run as it was once the destination is back: its first try plans the extracts and builds", async () => {
   const pkg = await startedWhileDown();
   isDown = false;
   const { status, built } = await stand.server.build();
   expect(status).toBe("MANIFEST_FILE_READY");
   expect(built).toHaveLength(1);
   expect(built[0]).toStartWith("orders_x ");
   // The run's planning landed, so the plan has the extract.
   expect(Object.keys(pkg.getBuildPlan().sources)).toEqual([SOURCE_ID]);
}, 120_000);
