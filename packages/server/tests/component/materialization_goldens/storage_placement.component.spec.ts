// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A `storage=` that names nothing (empty, or not a name) is an invalid
 * annotation on every route that stores a source or a view, through the
 * real load path
 * (`package_case.ts`): the package fails to load, with the route's
 * `*-invalid` code, beside a sound source that builds in its own connection.
 */

import { describe, expect, it } from "bun:test";
import { DATA_FILES, RAW_MODEL } from "../r4/conformance/data";
import { runCase, type GoldenCase } from "./package_case";

const FLAGS = "##! experimental { persistence composite_sources }";

function packageOf(model: string): Record<string, string> {
   return {
      "m.malloy": `${FLAGS}\nimport "raw.malloy"\n\n${model}\n`,
      "raw.malloy": RAW_MODEL,
      ...DATA_FILES,
   };
}

/** The package's load error, which the case reports in place of its plan. */
async function loadError(
   name: string,
   model: string,
   queries: { name: string; malloy: string }[],
): Promise<string | undefined> {
   const c: GoldenCase = {
      stem: `placement/${name}`,
      title: name,
      files: packageOf(model),
      entry: "m.malloy",
      queries,
   };
   const out = await runCase(c);
   return (JSON.parse(out["plan.json"] ?? "{}") as { loadError?: string })
      .loadError;
}

describe("an invalid storage=", () => {
   /** An empty and a non-name destination, per route, beside a sound source. */
   const EMPTY: {
      route: string;
      code: string;
      declaration: (storage: string) => string;
   }[] = [
      {
         route: "#(materialize)",
         code: "materialize-bad-value",
         declaration: (st) => `#(materialize) storage=${st}
source: bad is orders_raw extend { measure: n is count() }`,
      },
      {
         route: "a persisted view",
         code: "persist-retired-key",
         declaration: (st) => `source: bad is orders_raw extend {
  measure: n is count()
  #@ persist storage=${st}
  view: v is { group_by: region; aggregate: n }
}`,
      },
   ];
   const SOUND = `#(materialize)
source: good is orders_raw extend { measure: n is count() }`;
   const GOOD_QUERY = [
      {
         name: "good",
         malloy: "run: good -> { group_by: region; aggregate: n }",
      },
   ];

   // A nested `storage=` wins whenever it is written: one that names nothing
   // is invalid, never falling through to a flat destination beside it.
   for (const [label, persist] of [
      ["empty", '#@ persist storage=""'],
      ["whitespace", '#@ persist storage="  "'],
      ["a list", '#@ persist storage=["lake"]'],
      ["a block", '#@ persist storage { at="lake" }'],
      [
         "a nested list over a flat name",
         '#@ persist { storage=["x"] } storage="lake"',
      ],
      [
         "a nested block over a flat name",
         '#@ persist { storage { at="lake" } } storage="lake"',
      ],
   ] as const) {
      // `#@ persist` on a source is `#(materialize)`'s synonym, and fails as
      // that line does.
      it(`#@ persist, storage ${label}: the load fails, materialize-bad-value`, async () => {
         const error = await loadError(
            `persist-${label}`,
            `${persist}
source: bad is orders_raw -> { group_by: region; aggregate: n is count() }

${SOUND}`,
            GOOD_QUERY,
         );
         expect(error).toContain('#(materialize) on source "bad"');
         expect(error).toContain("[materialize-bad-value]");
      }, 120_000);
   }

   for (const e of EMPTY) {
      for (const [label, storage] of [
         ["empty", '""'],
         ["not a name", '["lake"]'],
      ] as const) {
         it(`${e.route}, storage ${label}: the load fails, ${e.code}`, async () => {
            const error = await loadError(
               `${e.route}-${label}`,
               `${e.declaration(storage)}\n\n${SOUND}`,
               GOOD_QUERY,
            );
            expect(error).toContain(`[${e.code}]`);
         }, 120_000);
      }
   }
});
