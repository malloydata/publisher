// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The goal: once a server is ready it compiles a model only for a reason it
 * can name, and never one it compiled before (`tests/harness/compile_goal.ts`).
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

   it("compiles for no reason a step may not have", () => {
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
      expect(found).toEqual({});
   });
});
