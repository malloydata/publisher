// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Once a load's models are compiled, a package-load worker lists the package:
 * its reports, its entities and its load gates. None of these steps runs on the
 * main thread, which has the turns of its event loop while the worker lists.
 * Wherever the listing runs, it gives its thread a turn between its steps: what
 * else that thread has to do waits for the longest step, not for all of them.
 * The load gates stay one step.
 */

import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import fs from "fs/promises";
import os from "os";
import path from "path";
import { writePackageFiles } from "../../test_helpers/temp_package";
import { setEventLoopYieldBudgetMsForTesting } from "../core/event_loop_yield";
import { toList } from "../compile/saves/version_to_list";
import { Environment } from "../environment/environment";
import { Package } from "./package";
import type { ListingJob } from "./version_listing";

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

   /** The job a load gives a worker to list the package with. */
   async function listingJobOfALoad(): Promise<ListingJob> {
      const asked = spyOn(Package, "listOnWorker");
      try {
         await env.addPackage("pkg");
         expect(asked).toHaveBeenCalledTimes(1);
         return asked.mock.calls[0]![0];
      } finally {
         asked.mockRestore();
      }
   }

   /** The steps of one listing, run on this thread, in order, with "turn" wherever the event loop had one. */
   async function stepsOfAListing(): Promise<string[]> {
      const job = await listingJobOfALoad();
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
         await Package.listVersion(toList(job));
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

   it("run on a load worker, never on this thread, which has its turns meanwhile", async () => {
      const methods = Package.prototype as unknown as Record<string, Method>;
      const here = STEPS.map(([, first]) => spyOn(methods, first));
      const listOnWorker = Package.listOnWorker;
      let listing = false;
      let turnsWhileListing = 0;
      const asked = spyOn(Package, "listOnWorker").mockImplementation(
         async (...args) => {
            listing = true;
            try {
               return await listOnWorker.apply(Package, args);
            } finally {
               listing = false;
            }
         },
      );
      let loading = true;
      const turns = (async () => {
         while (loading) {
            await new Promise((resolve) => setImmediate(resolve));
            if (listing) turnsWhileListing += 1;
         }
      })();
      try {
         const pkg = await env.addPackage("pkg");
         // The worker's listing is the package's: its source is listed.
         expect(JSON.stringify(pkg?.getEntities())).toContain("orders");
         expect(asked).toHaveBeenCalledTimes(1);
         expect(here.map((step) => step.mock.calls.length)).toEqual([0, 0, 0]);
         expect(turnsWhileListing).toBeGreaterThan(0);
      } finally {
         loading = false;
         await turns;
         asked.mockRestore();
         for (const step of here) step.mockRestore();
      }
   });

   it("each start with a turn once one is due", async () => {
      budget = setEventLoopYieldBudgetMsForTesting(0);
      expect(turnBefore(await stepsOfAListing())).toEqual({
         entities: true,
         gates: true,
      });
   });

   it("run on without one while none is due", async () => {
      budget = setEventLoopYieldBudgetMsForTesting(Infinity);
      const before = turnBefore(await stepsOfAListing());
      expect(before).toEqual({ entities: false, gates: false });
   });
});
