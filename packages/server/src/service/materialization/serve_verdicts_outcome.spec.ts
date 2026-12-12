// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * How the compiled served copies leave one source, as its serve verdict
 * reads them (`servedCopyOutcomeOf`): a source the copy re-roots, or reads
 * through a re-rooted base, but whose row-level gate it cannot graft
 * (`gateCannotGraft`) is answered live under that gate, so it is not
 * `serves` and not `through_base`, but `inherited_gate`; a refinement read
 * through a re-rooted base with no gate in the way is `through_base`.
 */
import { describe, expect, it } from "bun:test";
import { materializationFixture } from "../../test_helpers/materialization_fixture";
import { testFileURL } from "../../test_helpers/test_file_url";
import { readThroughBaseIn, servedCopyOutcomeOf } from "./serve_verdicts";

const mz = materializationFixture();
const URL_OF = testFileURL("outcome", "m.malloy");
const ROOT = testFileURL("outcome") + "/";
const id = (name: string) => `${name}@${URL_OF}`;

const MODEL = `##! experimental.persistence
source: raw is duckdb.sql("SELECT 1 AS org_id, 10 AS amount")
#(materialize) name="base"
source: base is raw -> { select: * }
#(materialize) name="refined"
source: refined is base extend { measure: total is amount.sum() }
`;

async function outcome(
   sourceID: string,
   gateDeclined: ReadonlySet<string>,
   problems: { reason: "inline_join_kept"; sourceName: string }[] = [],
) {
   const modelDef = await mz.compile(MODEL, { root: ROOT });
   const entities: Record<string, string> = {
      [id("base")]: "entity-base",
      [id("refined")]: "entity-refined",
   };
   return servedCopyOutcomeOf(
      sourceID,
      "m.malloy",
      [
         {
            modelPath: "m.malloy",
            modelDef,
            rerooted: new Set([id("base")]),
            throughBase: new Set([id("refined")]),
            gateDeclined,
            problems,
         },
      ],
      (s) => entities[s],
   );
}

describe("servedCopyOutcomeOf", () => {
   it("lists a refinement read through a re-rooted base `through_base`", async () => {
      expect(await outcome(id("refined"), new Set())).toEqual({
         serves: false,
         notServedIn: [{ model: "m.malloy", reasons: ["through_base"] }],
      });
      expect((await outcome(id("base"), new Set())).serves).toBe(true);
   });

   it("lists a re-rooted base `inherited_gate` when its gate cannot be grafted, and judges a refinement by its own entry", async () => {
      const declined = new Set([id("base")]);
      // The base is answered live: not `serves`.
      expect(await outcome(id("base"), declined)).toEqual({
         serves: false,
         notServedIn: [{ model: "m.malloy", reasons: ["inherited_gate"] }],
      });
      // A refinement is declined only when the copy names it, as a query on
      // it is (each through-base entry is checked by its own name).
      expect(await outcome(id("refined"), declined)).toEqual({
         serves: false,
         notServedIn: [{ model: "m.malloy", reasons: ["through_base"] }],
      });
   });

   it("lists it `inherited_gate` when its own gate cannot be grafted", async () => {
      expect(await outcome(id("refined"), new Set([id("refined")]))).toEqual({
         serves: false,
         notServedIn: [{ model: "m.malloy", reasons: ["inherited_gate"] }],
      });
   });

   it("names `inherited_gate` beside a reason the model's whole copy gives", async () => {
      // A join kept as written elsewhere in the model is the whole copy's
      // reason; the gate still declines every query here.
      const whole = [
         { reason: "inline_join_kept" as const, sourceName: "other" },
      ];
      expect(await outcome(id("base"), new Set([id("base")]), whole)).toEqual({
         serves: false,
         notServedIn: [
            {
               model: "m.malloy",
               reasons: ["inline_join_kept", "inherited_gate"],
            },
         ],
      });
   });
});

describe("servedCopyOutcomeOf, a source whose queries the copy declines by its chain", () => {
   // `quiet` opts out of persist; the copy still re-roots it.
   const OPTED = `${MODEL}
#@ -persist
#(materialize) name="quiet"
source: quiet is base -> { select: * }
`;

   async function chained(
      model: string,
      sourceID: string,
      rerooted: ReadonlySet<string>,
      chainDeclined: ReadonlySet<string>,
      problems: {
         reason: "classification_not_kept";
         sourceName: string;
         sourceID?: string;
      }[] = [],
      servedChainOf?: (sourceID: string) => readonly string[] | undefined,
   ) {
      const modelDef = await mz.compile(model, { root: ROOT });
      return servedCopyOutcomeOf(
         sourceID,
         "m.malloy",
         [
            {
               modelPath: "m.malloy",
               modelDef,
               rerooted,
               throughBase: new Set(),
               chainDeclined,
               ...(servedChainOf ? { servedChainOf } : {}),
               problems,
            },
         ],
         () => undefined,
      );
   }

   it("is not `serves` when its served copy loses a class, and names `classification_not_kept`", async () => {
      expect(
         await chained(
            MODEL,
            id("base"),
            new Set([id("base")]),
            new Set([id("base")]),
            [
               {
                  reason: "classification_not_kept",
                  sourceName: "base",
                  sourceID: id("base"),
               },
            ],
         ),
      ).toEqual({
         serves: false,
         notServedIn: [
            { model: "m.malloy", reasons: ["classification_not_kept"] },
         ],
      });
   });

   it("is not `serves` when a source on its chain is declined, and names that source's reason", async () => {
      expect(
         await chained(
            MODEL,
            id("refined"),
            new Set([id("base"), id("refined")]),
            new Set([id("base")]),
            [
               {
                  reason: "classification_not_kept",
                  sourceName: "base",
                  sourceID: id("base"),
               },
            ],
         ),
      ).toEqual({
         serves: false,
         notServedIn: [
            { model: "m.malloy", reasons: ["classification_not_kept"] },
         ],
      });
   });

   it("is not `serves` when it opts out of persist, and names `opted_out`", async () => {
      expect(
         await chained(
            OPTED,
            id("quiet"),
            new Set([id("quiet")]),
            new Set([id("quiet")]),
         ),
      ).toEqual({
         serves: false,
         notServedIn: [{ model: "m.malloy", reasons: ["opted_out"] }],
      });
   });

   // `quiet_in` opts out of persist and feeds the stored `fed`: the copy
   // re-roots `fed` on its table, so a query on it reads the table and no
   // longer reaches `quiet_in`, as `checkOptOut` walks the copy's chain.
   const OPTED_INPUT = `${MODEL}
#@ -persist
source: quiet_in is duckdb.sql("SELECT 1 AS org_id, 10 AS amount")
#(materialize) name="fed"
source: fed is quiet_in -> { select: * }
`;

   it("`serves` when the copy's re-root replaces an opted-out input on the author's chain", async () => {
      expect(
         await chained(
            OPTED_INPUT,
            id("fed"),
            new Set([id("fed")]),
            new Set([id("quiet_in")]),
            [],
            (s) => (s === id("fed") ? [id("fed")] : undefined),
         ),
      ).toEqual({ serves: true, notServedIn: [] });
   });

   it("still names `opted_out` when the opted-out input stays on the copy's chain", async () => {
      expect(
         await chained(
            OPTED_INPUT,
            id("fed"),
            new Set([id("fed")]),
            new Set([id("quiet_in")]),
            [],
            (s) => (s === id("fed") ? [id("fed"), id("quiet_in")] : undefined),
         ),
      ).toEqual({
         serves: false,
         notServedIn: [{ model: "m.malloy", reasons: ["opted_out"] }],
      });
   });

   it("reads the author's chain when the copy records none for the source", async () => {
      expect(
         await chained(
            OPTED_INPUT,
            id("fed"),
            new Set([id("fed")]),
            new Set([id("quiet_in")]),
            [],
            () => undefined,
         ),
      ).toEqual({
         serves: false,
         notServedIn: [{ model: "m.malloy", reasons: ["opted_out"] }],
      });
   });

   it("still `serves` when no source on its chain is declined", async () => {
      expect(
         (
            await chained(
               MODEL,
               id("base"),
               new Set([id("base")]),
               new Set([id("refined")]),
            )
         ).serves,
      ).toBe(true);
   });
});

describe("readThroughBaseIn", () => {
   const QUERY_HOP = `##! experimental.persistence
source: raw is duckdb.sql("SELECT 1 AS org_id, 10 AS amount")
#(materialize) name="base"
source: base is raw -> { select: * }
#(materialize) name="rolled"
source: rolled is base -> { group_by: org_id; aggregate: total is amount.sum() }
`;
   const entities: Record<string, string> = {
      [id("base")]: "entity-base",
   };

   async function readThrough(
      model: string,
      sourceID: string,
      gateDeclined: ReadonlySet<string>,
      gateDeclinesSource?: (name: string) => boolean,
      chainDeclined?: ReadonlySet<string>,
   ) {
      const modelDef = await mz.compile(model, { root: ROOT });
      return readThroughBaseIn(
         sourceID,
         [
            {
               modelPath: "m.malloy",
               modelDef,
               rerooted: new Set([id("base")]),
               throughBase: new Set(),
               gateDeclined,
               ...(gateDeclinesSource ? { gateDeclinesSource } : {}),
               ...(chainDeclined ? { chainDeclined } : {}),
               problems: [],
            },
         ],
         (s) => entities[s],
      );
   }

   it("names the re-rooted base a refinement reads, with the table the plan addresses it by", async () => {
      expect(await readThrough(MODEL, id("refined"), new Set())).toEqual({
         sourceName: "base",
         sourceID: id("base"),
         tableId: "entity-base",
      });
   });

   it("names none when the copy declines the base for a gate", async () => {
      expect(
         await readThrough(MODEL, id("refined"), new Set([id("base")])),
      ).toBeUndefined();
   });

   it("names none when the copy declines the refinement itself for a gate", async () => {
      expect(
         await readThrough(MODEL, id("refined"), new Set([id("refined")])),
      ).toBeUndefined();
   });

   it("names none when the copy would decline a query on the refinement for its gate", async () => {
      expect(
         await readThrough(
            MODEL,
            id("refined"),
            new Set(),
            (name) => name === "refined",
         ),
      ).toBeUndefined();
      expect(
         await readThrough(
            MODEL,
            id("refined"),
            new Set(),
            (name) => name === "other",
         ),
      ).toMatchObject({ sourceName: "base" });
   });

   it("names none when a source on its chain makes the copy decline every query through it", async () => {
      // `checkOptOut`: opted out of persist, or exposing an uncarried field,
      // on the refinement itself or on a source it derives from.
      for (const declined of [id("refined"), id("base"), id("raw")]) {
         expect(
            await readThrough(
               MODEL,
               id("refined"),
               new Set(),
               undefined,
               new Set([declined]),
            ),
         ).toBeUndefined();
      }
      expect(
         await readThrough(
            MODEL,
            id("refined"),
            new Set(),
            undefined,
            new Set([id("elsewhere")]),
         ),
      ).toMatchObject({ sourceName: "base" });
   });

   it("names none across a query hop", async () => {
      expect(
         await readThrough(QUERY_HOP, id("rolled"), new Set()),
      ).toBeUndefined();
   });
});
