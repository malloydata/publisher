// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The goal: once a server is ready it compiles a model only for a reason it
 * can name, and never one it compiled before (`tests/harness/compile_goal.ts`).
 *
 * Today's server does not meet it. {@link TODAY} lists, by step, the reasons
 * it compiles for and should not, and the spec holds the server to exactly that
 * list: a new one fails, and so does one that is gone, whose entry goes in the
 * same change. When the list is empty the goal is met, and the list goes too.
 */

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import {
   COMPILES_METRIC,
   compilesBetween,
   compilesIn,
   faultsOf,
   GOAL_SERVER_ENV,
   goalConfig,
   runCompileGoal,
   type GoalStep,
} from "../../harness/compile_goal";
import {
   spawnServer,
   tempDir,
   type SpawnedServer,
} from "../../harness/spawn_server";

const TODAY: Readonly<Record<string, readonly string[]>> = {
   // The rollup's model over its declaring file, compiled by the query that needs it.
   "first queries": ["unnamed"],
   "first queries of the stored tables": ["unnamed"],
   "queries after the second bind": ["unnamed"],
   // Every loaded version's files, to refresh its build plan.
   "a connection edit": ["unnamed"],
   // Nothing compiled is kept across a restart: latest's files before ready,
   // another version's when it is first asked.
   "second start": ["startup"],
   "first queries after the second start": ["unnamed"],
};

describe("the count of a server that compiled nothing", () => {
   it("is zero, not a missing metric", () => {
      const none = compilesIn(`${COMPILES_METRIC}{reason="startup"} 0\n`);
      expect(none).toEqual({ startup: 0 });
      expect(compilesBetween({}, none!)).toEqual({});
      expect(compilesIn("other_total 1\n")).toBeUndefined();
   });
});

describe("models compiled while serving", () => {
   const packages = tempDir("compile-goal-src-");
   const root = tempDir("compile-goal-root-");
   let server: SpawnedServer | undefined;
   let steps: GoalStep[] = [];

   const start = async (config?: unknown): Promise<void> => {
      server = await spawnServer({
         serverRoot: root.dir,
         env: GOAL_SERVER_ENV,
         ...(config ? { config } : {}),
      });
      await server.waitUntilServing();
   };

   beforeAll(async () => {
      await start(goalConfig(packages.dir));
      steps = await runCompileGoal(
         {
            baseUrl: () => server!.baseUrl,
            restart: async () => {
               await server!.stop();
               await start();
            },
         },
         packages.dir,
      );
   }, 180_000);

   afterAll(async () => {
      await server?.stop();
      packages.cleanup();
      root.cleanup();
   });

   it("compiles for no reason a step may not have, but those listed", () => {
      const found = Object.fromEntries(
         steps
            .map((step) => [step.name, faultsOf(step)] as const)
            .filter(([, faults]) => faults.length > 0),
      );
      console.log(
         steps
            .map((s) => `${s.name}: ${JSON.stringify(s.compiled)}`)
            .join("\n"),
      );
      expect(found).toEqual(
         Object.fromEntries(
            Object.entries(TODAY).map(([name, reasons]) => [
               name,
               [...reasons],
            ]),
         ),
      );
   });
});
