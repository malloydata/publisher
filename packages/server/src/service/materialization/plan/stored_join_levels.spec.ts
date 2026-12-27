// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The level order over the stored sources a build reads (docs/inputs.md
 * Appendix D, I11): a plan is levelled above its parent and every joined
 * stored side (`joinedStored`), and plans whose builds read each other's
 * tables in a cycle are refused at plan as `stored_join_cycle`.
 */

import { describe, expect, it } from "bun:test";
import type { MaterializePlan } from "../domain/table_plans";
import { examplePlan } from "../../../test_helpers/materialize_spec_models";
import { buildSourceName, chainLevels } from "./build_file_generator";
import { storedJoinCycleRefusals } from "./materialize_plan";
import { testFileURL } from "../../../test_helpers/test_file_url";

const URL = testFileURL("pkg", "m.malloy");
const at = (line: number) => ({
   url: URL,
   range: {
      start: { line, character: 8 },
      end: { line: line + 1, character: 1 },
   },
});

/** A plan named `name`, reading `parent`'s table and each of `joins`'. */
function plan(
   name: string,
   reads: { parent?: string; joins?: string[] } = {},
): MaterializePlan {
   return examplePlan({
      sourceName: name,
      sourceID: `${name}@${URL}`,
      buildSourceName: buildSourceName(name),
      ...(reads.parent
         ? {
              buildsOver: {
                 sourceID: `${reads.parent}@${URL}`,
                 sourceName: reads.parent,
                 declaration: at(1),
                 mode: {},
                 path: [],
              },
           }
         : {}),
      ...(reads.joins
         ? {
              joinedStored: reads.joins.map((j, i) => ({
                 sourceID: `${j}@${URL}`,
                 sourceName: j,
                 declaration: at(10 + i),
              })),
           }
         : {}),
   });
}

const byName = (levels: Map<string, number>) =>
   Object.fromEntries(
      [...levels].map(([id, level]) => [id.split("@")[0], level]),
   );

describe("the level order over joined stored sides", () => {
   it("levels a plan above its parent and every joined stored side", () => {
      const plans = [
         plan("reader", { parent: "base", joins: ["regions"] }),
         plan("regions", { parent: "region_base" }),
         plan("region_base"),
         plan("base"),
      ];
      expect(byName(chainLevels(plans))).toEqual({
         reader: 2,
         regions: 1,
         region_base: 0,
         base: 0,
      });
   });

   it("refuses both sides of a two-source join cycle as stored_join_cycle, naming the cycle", () => {
      const plans = [
         plan("a", { joins: ["b"] }),
         plan("b", { joins: ["a"] }),
         plan("c", { joins: ["a"] }),
      ];
      const refused = storedJoinCycleRefusals(plans);
      expect(refused.map((r) => r.sourceName).sort()).toEqual(["a", "b"]);
      for (const r of refused) {
         expect(r.outcome).toEqual({
            refused: {
               sourceID: r.sourceID,
               name: r.sourceName,
               reason: "stored_join_cycle",
               tier: "database",
            },
         });
      }
      expect(refused.find((r) => r.sourceName === "a")?.reason).toContain(
         "(`a` reads `b` reads `a`)",
      );
      // The level order still ends, with the closing edge left uncounted.
      const levels = byName(chainLevels(plans));
      expect([levels.a, levels.b].sort()).toEqual([0, 1]);
      expect(levels.c).toBe(levels.a + 1);
   });

   it("refuses every plan on a cycle, one reached across a finished branch too", () => {
      // r reads a and b; a reads r; b reads a: b is on r -> b -> a -> r.
      const plans = [
         plan("r", { joins: ["a", "b"] }),
         plan("a", { parent: "r" }),
         plan("b", { joins: ["a"] }),
      ];
      expect(
         storedJoinCycleRefusals(plans)
            .map((r) => r.sourceName)
            .sort(),
      ).toEqual(["a", "b", "r"]);
   });

   it("refuses nothing without a cycle", () => {
      expect(
         storedJoinCycleRefusals([
            plan("reader", { parent: "base", joins: ["regions"] }),
            plan("regions"),
            plan("base"),
         ]),
      ).toEqual([]);
   });
});
