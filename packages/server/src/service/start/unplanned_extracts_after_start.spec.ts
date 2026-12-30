// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A version that a server starts while its extract's destination cannot be
 * opened has no plan of its extracts. The read `…/build-plan` makes is
 * refused, to retry, and never answers a plan without them; a standalone
 * run reads the plan as before, plans its own extracts, and builds once the
 * destination opens.
 */

import { afterEach, beforeEach, expect, it, spyOn } from "bun:test";
import { BuildPlanRefreshingError } from "../../errors";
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
const NOT_PLANNED = "Could not plan the package's extracts";

/** The version, published while the destination opened, as a start loads it while it does not. */
async function startedWhileDown(): Promise<Package> {
   const published = await stand.server.publish({ "m.malloy": EXTRACT });
   expect(Object.keys(published.getBuildPlan().sources)).toEqual([SOURCE_ID]);
   isDown = true;
   return startAgain();
}

async function until(condition: () => boolean, ms = 10_000): Promise<void> {
   const deadline = Date.now() + ms;
   while (!condition()) {
      if (Date.now() > deadline) throw new Error("condition not reached");
      await new Promise((resolve) => setTimeout(resolve, 20));
   }
}

it("refuse the plan's read, to retry, one planning at a time, until the destination opens and a planning lands", async () => {
   const warn = spyOn(logger, "warn");
   restores.push(() => warn.mockRestore());
   const plannings = () =>
      warn.mock.calls.filter((call) => String(call[0]) === NOT_PLANNED).length;
   const pkg = await startedWhileDown();
   expect(plannings()).toBe(1);

   // Each read is refused, and all of them start one planning, which fails.
   for (let i = 0; i < 20; i++) {
      expect(() => pkg.getBuildPlanWithExtracts()).toThrow(
         BuildPlanRefreshingError,
      );
   }
   await until(() => plannings() === 2);
   for (let i = 0; i < 20; i++) {
      expect(() => pkg.getBuildPlanWithExtracts()).toThrow(
         "could not be planned",
      );
   }
   await new Promise((resolve) => setTimeout(resolve, 200));
   expect(plannings()).toBe(2);

   // The destination opens. Nothing plans until a reader asks, after the
   // wait of the planning that failed; that read is still refused.
   isDown = false;
   await new Promise((resolve) => setTimeout(resolve, 5_200));
   expect(() => pkg.getBuildPlanWithExtracts()).toThrow(
      BuildPlanRefreshingError,
   );
   let plan: ReturnType<Package["getBuildPlan"]> | undefined;
   await until(() => {
      try {
         plan = pkg.getBuildPlanWithExtracts();
         return true;
      } catch {
         return false;
      }
   });
   expect(Object.keys(plan!.sources)).toEqual([SOURCE_ID]);
   expect(plannings()).toBe(2);
}, 120_000);

it("leave a standalone run as it was while the destination is down: accepted, and failed for the connection", async () => {
   const pkg = await startedWhileDown();
   // The read a run's create makes: the plan as the load left it.
   expect(pkg.getBuildPlan().sources).toEqual({});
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
