// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A served copy compiled on the load worker is the served copy compiled on
 * the main thread (served_copy_parity.ts has the comparison). The
 * conformance corpus is compared in r4/conformance, on the fixtures it has
 * already loaded; here the G3 models are run end to end, per caller, so each
 * gate's graft on the worker's copy is compared.
 */

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { DATA_FILES, RAW_MODEL } from "./conformance/data";
import {
   freshLoadPool,
   loadFixture,
} from "../../../src/test_helpers/conformance/package_runner";
import { installSettings } from "../../../src/test_helpers/settings_env";
import { G3_DATABASE_MODEL, G3_PERSIST_MODEL } from "./g3_models";
import { compareModels, emptyTally } from "./served_copy_parity";

const tally = emptyTally();

beforeAll(freshLoadPool);
afterAll(async () => {
   await freshLoadPool();
});

/**
 * The G3 models (a source's own row filter, its own lock, both, and the
 * inherited and joined gates G3 refuses), every table built in the origin
 * warehouse, each query asked by callers whose givens differ, run end to
 * end: the gate is grafted on the copy the worker compiled exactly as on the
 * inline one.
 */
const G3_CALLERS: Record<string, unknown>[] = [
   { REGIONS: ["north"], ROLE: "admin", STATUS: "placed" },
   { REGIONS: ["east", "west"], ROLE: "viewer" },
   { REGIONS: [], ROLE: "admin" },
   {},
];
const G3_CASES: {
   name: string;
   model: string;
   sources: string[];
}[] = [
   {
      name: "#(materialize)",
      model: G3_DATABASE_MODEL,
      sources: [
         "gated",
         "gated_ext",
         "gated_ext_tbl",
         "locked",
         "locked_rows",
         "gated_pairs",
         "gated_inline",
         "gated_sto",
         "baked",
      ],
   },
   {
      name: "#(materialize) and #@ persist, inherited gates",
      model: G3_PERSIST_MODEL,
      sources: [
         "mz_gated",
         "v1_gated",
         "mz_ext",
         "v1_ext",
         "mz_lock",
         "v1_lock",
         "mz_lock_rows",
         "v1_lock_rows",
         "mz_inh_lock",
         "v1_inh_lock",
         "mz_inh_rows",
         "v1_inh_rows",
      ],
   },
];

for (const g3 of G3_CASES) {
   describe(`served copy on the load worker: G3 gates [${g3.name}]`, () => {
      it("grafts each caller's gate as the main thread's copy does", async () => {
         const restore = installSettings({
            env: {},
         }).restore;
         await freshLoadPool();
         const loader = await loadFixture({
            ...DATA_FILES,
            "raw.malloy": RAW_MODEL,
            "m.malloy": g3.model,
         });
         try {
            const fixture = await loader.bind();
            const queries = g3.sources.flatMap((source) =>
               G3_CALLERS.map((givens) => ({
                  malloy: `run: ${source} -> { group_by: region; aggregate: n is count(); order_by: region }`,
                  givens,
               })),
            );
            let servedByCopy = 0;
            await compareModels(
               fixture,
               tally,
               (modelPath) => (modelPath === "m.malloy" ? queries : []),
               async (modelPath, q) => {
                  const outcome = await fixture.run(
                     modelPath,
                     q.malloy,
                     q.givens as never,
                  );
                  if (
                     "answer" in outcome &&
                     outcome.answer.via === "served_copy"
                  ) {
                     servedByCopy++;
                  }
                  return outcome;
               },
            );
            // Callers were answered from the copy, gate grafted, not only live.
            expect(servedByCopy).toBeGreaterThan(0);
         } finally {
            await loader.dispose();
            restore();
         }
      }, 180_000);
   });
}

describe("served copy on the load worker: the G3 models", () => {
   it("compiled copies on the worker and compared them", () => {
      expect(tally.comparedOnWorker).toBeGreaterThan(0);
      expect(tally.workerPasses).toBeGreaterThan(0);
   });
});
