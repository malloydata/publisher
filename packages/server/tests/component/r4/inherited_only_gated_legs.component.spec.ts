// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A gated extension that only inherits `#@ persist` has no table of its own:
 * it is served through its ungated base's stored table, with its own gate
 * grafted and proven at read. The persisted-view leg and the storage-tier
 * rollup leg are handed the pinned manifest too, so each is tried here on
 * such an extension, through the real package path, for an allowed caller, a
 * caller its lock refuses, empty givens and no givens. Every answer must be
 * live's answer, or live's denial.
 *
 * Neither leg can be made to answer such an extension, and the spec pins why,
 * against a control on the base that the same leg does answer:
 *
 * - The view leg applies only to an exact call of the persisted view on the
 *   source that declares it: `PersistedViewServe.calledView`
 *   (serve/view_variants.ts) matches a plan by `p.sourceID === sourceID`, the
 *   called source's own. `run: gated -> by_region` names `gated`, whose
 *   sourceID is not `base`'s, so the leg is `not_applicable` and never
 *   compiles, with or without a manifest.
 * - The rollup leg reaches the base's rollup through the extension's
 *   `extend` hop (`rollupTarget`), and declines it `rollup_row_level_gate`:
 *   the rollup was planned on the ungated base, so no gate of the
 *   extension's was proven on it at plan (`baseGateProven`, the gate
 *   policy's `rollup` row), whether the gate is a row filter or a lock.
 *
 * So the served copy answers each one, and the base's own calls are answered
 * by the view and rollup legs.
 */

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import type { GivenValue } from "@malloydata/malloy";
import { installSettings } from "../../../src/test_helpers/settings_env";
import { DATA_FILES, RAW_MODEL } from "./conformance/data";
import {
   freshLoadPool,
   type LoadedFixture,
   loadFixture,
   type Outcome,
} from "../../../src/test_helpers/conformance/package_runner";
import { rowDifference } from "./harness";

type Givens = Record<string, GivenValue>;

const MODEL = `##! experimental { givens persistence }
import "raw.malloy"

given: REGIONS :: string[]
given: ROLE :: string

#@ persist name="base_tbl" storage="lake"
source: base is orders_raw -> {
  select: id, region, status, amount
} extend {
  primary_key: id
  measure: n is count()
  #(rollup) grain=["region"] storage="lake"
  measure: rn is amount.sum()
  #@ persist name="by_region_tbl" storage="lake"
  view: by_region is { group_by: region; aggregate: n }
}

#(access_filter) region in $REGIONS
source: gated is base extend {}

source: gated_child is gated extend {}

#(authorize) $ROLE = 'admin'
source: locked is base extend {}
`;

const CALLERS: [string, Givens][] = [
   ["an allowed caller", { REGIONS: ["north"], ROLE: "admin" }],
   ["a caller the lock refuses", { REGIONS: ["east", "west"], ROLE: "viewer" }],
   ["empty givens", { REGIONS: [], ROLE: "admin" }],
   ["no givens", {}],
];

const EXTENSIONS = ["gated", "gated_child", "locked"];

const LEGS = [
   {
      leg: "persisted view",
      servedBy: "view",
      query: (s: string) => `run: ${s} -> by_region`,
   },
   {
      leg: "storage rollup",
      servedBy: "rollup",
      query: (s: string) =>
         `run: ${s} -> { group_by: region; aggregate: rn; order_by: region }`,
   },
];

describe("a gated inherited-only extension over an ungated stored base", () => {
   let restore: () => void = () => {};
   let fixture: LoadedFixture;
   const live = new Map<string, Outcome>();
   const key = (query: string, caller: string) => `${query}|${caller}`;

   beforeAll(async () => {
      restore = installSettings({
         env: {
            PERSIST_STORAGE_MODE: "on",
            PUBLISHER_MATERIALIZE_GATED_SOURCES: "true",
         },
      }).restore;
      await freshLoadPool();
      const loader = await loadFixture({
         ...DATA_FILES,
         "raw.malloy": RAW_MODEL,
         "m.malloy": MODEL,
      });
      for (const { query } of LEGS) {
         for (const entry of ["base", ...EXTENSIONS]) {
            for (const [caller, givens] of CALLERS) {
               live.set(
                  key(query(entry), caller),
                  await loader.run("m.malloy", query(entry), givens),
               );
            }
         }
      }
      fixture = await loader.bind({ includeRollups: true });
   }, 400_000);

   afterAll(async () => {
      await fixture?.dispose();
      restore();
      await freshLoadPool();
   });

   it("builds the base, its view and its rollup, and no table for an extension", () => {
      expect(fixture.buildErrors).toEqual({});
      const names = fixture.built.map((t) => t.name).sort();
      expect(names).toEqual([
         "base",
         "base__by_region__view",
         expect.stringMatching(/^base__rollup__region__/),
      ]);
   });

   for (const { leg, servedBy, query } of LEGS) {
      it(`${leg}: the leg answers the base itself (the control)`, async () => {
         const before = live.get(key(query("base"), CALLERS[0][0]))!;
         const after = await fixture.run(
            "m.malloy",
            query("base"),
            CALLERS[0][1],
         );
         if ("error" in before || "error" in after) {
            throw new Error("the base's call did not answer");
         }
         expect(after.answer.servedBy).toBe(servedBy);
         expect(
            rowDifference(before.answer.rows, after.answer.rows),
         ).toBeUndefined();
      });

      for (const entry of EXTENSIONS) {
         for (const [caller, givens] of CALLERS) {
            it(`${leg}: ${entry}, ${caller}, answers as live through the served copy`, async () => {
               const before = live.get(key(query(entry), caller))!;
               const after = await fixture.run(
                  "m.malloy",
                  query(entry),
                  givens,
               );
               if ("error" in before) {
                  expect("error" in after && after.error).toBe(before.error);
                  return;
               }
               if ("error" in after) throw new Error(after.error);
               expect(
                  rowDifference(before.answer.rows, after.answer.rows),
               ).toBeUndefined();
               expect(after.answer.servedBy).toBe("materialized");
               expect(after.answer.via).toBe("served_copy");
            });
         }
      }
   }
});
