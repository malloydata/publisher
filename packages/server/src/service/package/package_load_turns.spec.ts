// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What a load does on the main thread once its models are compiled gives the event loop a turn between its steps: other requests wait
 * for the longest step, not for all of them. The load gates stay one step.
 */

import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import fs from "fs/promises";
import os from "os";
import path from "path";
import { writePackageFiles } from "../../test_helpers/temp_package";
import { setEventLoopYieldBudgetMsForTesting } from "../core/event_loop_yield";
import { Environment } from "../environment/environment";
import { Package } from "./package";

type Method = (...args: unknown[]) => unknown;

/** The steps, each from the first method it calls to the end of its last. */
const STEPS: [step: string, first: string, last: string][] = [
   ["reports", "discoverReports", "discoverReports"],
   ["entities", "computeEntities", "computeEntities"],
   ["gates", "loadRefusals", "loadRefusals"],
];

describe("a load's steps after its compile", () => {
   let root: string;
   let env: Environment;
   let budget: number | undefined;

   beforeEach(async () => {
      root = await fs.mkdtemp(path.join(os.tmpdir(), "publisher-turns-"));
      await fs.mkdir(path.join(root, "env"));
      env = await Environment.create("testEnv", path.join(root, "env"), []);
      writePackageFiles(path.join(root, "env", "pkg"), {
         "m.malloy": `source: orders is duckdb.sql("SELECT 1 AS id") extend {
   measure: n is count()
   view: counted is { aggregate: n }
}
`,
      });
   });
   afterEach(async () => {
      if (budget !== undefined) setEventLoopYieldBudgetMsForTesting(budget);
      await env.closeAllConnections().catch(() => {});
      await fs.rm(root, { recursive: true, force: true }).catch(() => {});
   });

   /** The steps of one load in order, with "turn" wherever the event loop had one. */
   async function stepsOfALoad(): Promise<string[]> {
      const events: string[] = [];
      const add = (event: string) => {
         if (events.at(-1) !== event) events.push(event);
      };
      const methods = Package.prototype as unknown as Record<string, Method>;
      const spies = [...new Set(STEPS.flatMap(([, a, b]) => [a, b]))].map(
         (name) => {
            const original = methods[name]!;
            const starts = STEPS.find(([, first]) => first === name)?.[0];
            const ends = STEPS.find(([, , last]) => last === name)?.[0];
            return spyOn(methods, name).mockImplementation(function (
               this: unknown,
               ...args: unknown[]
            ) {
               if (starts) add(`${starts} start`);
               const result = original.apply(this, args);
               const end = () => ends && add(`${ends} end`);
               if (result instanceof Promise) return result.finally(end);
               end();
               return result;
            });
         },
      );
      let loading = true;
      const turns = (async () => {
         while (loading) {
            await new Promise((resolve) => setImmediate(resolve));
            add("turn");
         }
      })();
      try {
         await env.addPackage("pkg");
      } finally {
         loading = false;
         await turns;
         for (const spy of spies) spy.mockRestore();
      }
      return events;
   }

   /** Each step after the first, and whether a turn came just before it. */
   function turnBefore(events: string[]): Record<string, boolean> {
      const names = STEPS.map(([step]) => step);
      return Object.fromEntries(
         names.slice(1).map((step, i) => {
            const from = events.lastIndexOf(`${names[i]} end`);
            const to = events.indexOf(`${step} start`);
            expect({ step, inOrder: from >= 0 && to > from }).toEqual({
               step,
               inOrder: true,
            });
            return [step, events.slice(from, to).includes("turn")];
         }),
      );
   }

   it("each start with a turn once one is due", async () => {
      budget = setEventLoopYieldBudgetMsForTesting(0);
      expect(turnBefore(await stepsOfALoad())).toEqual({
         entities: true,
         gates: true,
      });
   });

   it("run on without one while none is due", async () => {
      budget = setEventLoopYieldBudgetMsForTesting(Infinity);
      const before = turnBefore(await stepsOfALoad());
      expect(before).toEqual({ entities: false, gates: false });
   });
});
