// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A tripwire on the corpus's plan shape, not an estimate of what an upgrade
 * costs: the distinct stored tables the hammer corpus plans, by scenario and
 * sourceID (a source several of a scenario's model files plan counts once),
 * and how many are incremental, read from the corpus goldens' wire plans.
 * Every one moves its address at the flip and rebuilds once there, an
 * incremental reseeding in full; a change that adds or drops a planned table,
 * or makes one incremental, moves a count here, so whoever makes it says so.
 * The corpus is synthetic: real fleets differ.
 */

import { describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as path from "path";

const CORPUS = path.resolve(
   import.meta.dir,
   "../../../tests/goldens/materialization/corpus/hammer",
);

function counts(): { stored: number; incremental: number } {
   const stored = new Set<string>();
   const incremental = new Set<string>();
   for (const scenario of fs.readdirSync(CORPUS)) {
      const dir = path.join(CORPUS, scenario);
      for (const file of fs.readdirSync(dir)) {
         if (!file.endsWith(".plan.json")) continue;
         const plan = JSON.parse(fs.readFileSync(path.join(dir, file), "utf8"))
            .wirePlan as
            | { sources?: Record<string, { refresh?: string }> }
            | null
            | undefined;
         for (const [id, source] of Object.entries(plan?.sources ?? {})) {
            const key = JSON.stringify([scenario, id]);
            stored.add(key);
            if (source.refresh === "incremental") incremental.add(key);
         }
      }
   }
   return { stored: stored.size, incremental: incremental.size };
}

describe("the corpus's planned tables, a tripwire on plan shape", () => {
   it("counts the distinct stored tables, and the incremental ones", () => {
      // A change here changes the corpus's plan shape: say why, then move
      // the count. 160 since 0.28.0: scenarios 49 and 76 write #(materialize),
      // which needs no experimental flag, so their three sources plan; 04's
      // model, a refused partition=, now fails its load and plans nothing.
      // 161: scenario 138 adds one stored view.
      expect(counts()).toEqual({ stored: 161, incremental: 7 });
   });
});
