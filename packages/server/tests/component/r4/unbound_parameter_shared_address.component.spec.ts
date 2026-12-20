// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * An unbound parameter is one source's own: four unnamed database
 * `#(materialize)` sources with the same SQL, one with an unbound parameter
 * (`pc`), two whose parameters are bound by their defaults (`pd`, `pe`), and
 * one with none (`pb`). Their texts differ, so each has its own text
 * address. Through the real package path (load, plan, build, bind, query):
 * `pc` is refused `free_parameter`, and the others plan, each build its own
 * table and are served from it, equal to live, with no warning that they
 * share a table with a refused source.
 */

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { installSettings } from "../../../src/test_helpers/settings_env";
import { DATA_FILES, RAW_MODEL } from "./conformance/data";
import {
   freshLoadPool,
   type LoadedFixture,
   loadFixture,
   type Outcome,
} from "../../../src/test_helpers/conformance/package_runner";
import { rowDifference } from "./harness";

const MODEL = `##! experimental { persistence parameters }
import "raw.malloy"

source: by_status is orders_raw -> { group_by: status, region; aggregate: n is count() }

#(materialize)
source: pc(x::number) is by_status -> { select: status, region, n }

#(materialize)
source: pd(x::number is 5) is by_status -> { select: status, region, n }

#(materialize)
source: pe(y::string is "a") is by_status -> { select: status, region, n }

#(materialize)
source: pb is by_status -> { select: status, region, n }
`;

const QUERY = (from: string) =>
   `run: ${from} -> { group_by: status; aggregate: t is n.sum(); order_by: status }`;

const BOUND = ["pd", "pe", "pb"].map((s) => ({ source: s, malloy: QUERY(s) }));
const UNBOUND = { source: "pc", malloy: QUERY("pc(x is 1)") };

describe("an unbound parameter on one of four sources of one SQL", () => {
   let restore: () => void;
   let loader: Awaited<ReturnType<typeof loadFixture>>;
   let fixture: LoadedFixture;
   const live = new Map<string, Outcome>();

   beforeAll(async () => {
      restore = installSettings({ env: {} }).restore;
      await freshLoadPool();
      loader = await loadFixture({
         ...DATA_FILES,
         "raw.malloy": RAW_MODEL,
         "m.malloy": MODEL,
      });
      for (const c of [...BOUND, UNBOUND]) {
         live.set(c.malloy, await loader.run("m.malloy", c.malloy));
      }
      fixture = await loader.bind();
   }, 180_000);

   afterAll(async () => {
      await loader?.dispose();
      restore?.();
      await freshLoadPool();
   });

   it("refuses only the source with the unbound parameter, and plans the bound ones a table each", () => {
      expect(fixture.buildErrors).toEqual({});
      const plan = fixture.pkg.getBuildPlan();
      expect(
         Object.values(plan?.sources ?? {})
            .map((s) => s.name)
            .sort(),
      ).toEqual(["pb", "pd", "pe"]);
      expect(
         new Set(
            Object.values(plan?.sources ?? {}).map((s) => s.sourceEntityId),
         ).size,
      ).toBe(3);
      expect(
         Object.values(plan?.refusedSources ?? {}).map(
            (r) => `${r.name}:${r.tier}:${r.reason}`,
         ),
      ).toEqual(["pc:database:free_parameter"]);
      expect(fixture.built).toHaveLength(3);
      expect(
         fixture.warnings.filter((w) =>
            (w.message ?? "").includes("shares its table"),
         ),
      ).toEqual([]);
   });

   for (const c of BOUND) {
      it(`${c.source}: served from the shared table, equal to live`, async () => {
         const before = live.get(c.malloy)!;
         const after = await fixture.run("m.malloy", c.malloy);
         if ("error" in before) throw new Error(before.error);
         if ("error" in after) throw new Error(after.error);
         expect(
            rowDifference(before.answer.rows, after.answer.rows),
         ).toBeUndefined();
         expect(after.answer.servedBy).toBe("materialized");
      });
   }

   it("pc: answered with live's rows", async () => {
      const before = live.get(UNBOUND.malloy)!;
      const after = await fixture.run("m.malloy", UNBOUND.malloy);
      if ("error" in before) throw new Error(before.error);
      if ("error" in after) throw new Error(after.error);
      expect(
         rowDifference(before.answer.rows, after.answer.rows),
      ).toBeUndefined();
      expect(after.answer.servedBy).toBe("live");
   });
});
