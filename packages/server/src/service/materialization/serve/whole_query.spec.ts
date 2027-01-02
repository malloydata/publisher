// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { type Binding, makeSnapshot, pin } from "../domain/binding";
import {
   chooseForQuery,
   type ReachedTable,
   storedTablesReached,
} from "./whole_query";

const STATES = ["good", "absent", "lost", "expired"] as const;
type State = (typeof STATES)[number];
const CODES = {
   good: undefined,
   lost: "load-table-expired",
   absent: "load-table-unbuilt",
   expired: "load-table-expired",
} as const;

/** A `refuse` source and a plain stored source, joined in one query. */
function reach(refuse: State, plain: State): ReachedTable[] {
   const table = (sourceName: string, state: State): ReachedTable => ({
      sourceName,
      state,
      refuses: sourceName !== "plain",
      ...(CODES[state] && { code: CODES[state] }),
      // The maker makes the form from the tables that are bound.
      inForm: state !== "absent",
   });
   return [table("refuse", refuse), table("plain", plain)];
}

/** What each source is read from, or the refusal. */
function answer(states: [State, State], hasForm = true): string {
   const reached = reach(...states).map((t) =>
      hasForm ? t : { ...t, inForm: false },
   );
   const choice = chooseForQuery(reached, hasForm);
   if ("unavailable" in choice) {
      return `503 ${choice.unavailable.sourceName}`;
   }
   if ("refused" in choice) {
      return `409 ${choice.refused.sourceName} ${choice.refused.code}`;
   }
   return reached
      .map(({ inForm }) =>
         choice.model === "form" && inForm ? "table" : "live",
      )
      .join(" ");
}

describe("which model answers a whole query", () => {
   // refuse, plain: what each is read from.
   const ANSWERED: [State, State, string][] = [
      ["good", "good", "table table"],
      // Not in the form, so it alone is live.
      ["good", "absent", "table live"],
      // The base model would have to answer for the other one as well.
      ["good", "lost", "503 plain"],
      ["good", "expired", "503 plain"],
   ];
   for (const [refuse, plain, expected] of ANSWERED) {
      it(`refuse ${refuse}, plain ${plain}: ${expected}`, () => {
         expect(answer([refuse, plain])).toBe(expected);
      });
   }

   // Whatever the plain table is: a source that must not be live has none to read.
   const REFUSED: [State, string][] = [
      ["absent", "409 refuse load-table-unbuilt"],
      ["lost", "503 refuse"],
      ["expired", "409 refuse load-table-expired"],
   ];
   for (const [refuse, expected] of REFUSED) {
      for (const plain of STATES) {
         it(`refuse ${refuse}, plain ${plain}: ${expected}`, () => {
            expect(answer([refuse, plain])).toBe(expected);
         });
      }
   }

   // With no form, each source is asked whether it may answer live.
   for (const [refuse, expected] of [
      ["good", "409 refuse load-table-withdrawn"] as const,
      ...REFUSED,
   ]) {
      for (const plain of STATES) {
         it(`no form, refuse ${refuse}, plain ${plain}: ${expected}`, () => {
            expect(answer([refuse, plain], false)).toBe(expected);
         });
      }
   }

   it("lists every combination of the four states", () => {
      const listed = ANSWERED.length + REFUSED.length * STATES.length;
      expect(listed).toBe(STATES.length ** 2);
   });

   for (const state of ["lost", "expired"] as const) {
      it(`answers live as a whole, and names the ${state} table, where every source may be live`, () => {
         const plain = reach("good", state)[1]!;
         const other = { ...reach("good", "good")[1]!, sourceName: "other" };
         expect(chooseForQuery([other, plain], true)).toEqual({
            model: "base",
            because: [plain],
         });
      });
   }

   describe("where the form was made without a table that does not compile", () => {
      const uncompiled = (table: ReachedTable): ReachedTable => ({
         ...table,
         state: "uncompiled",
         inForm: false,
         code: "load-table-withdrawn",
         reason: "column_types",
      });
      const [refuse, plain] = reach("good", "good");

      it("reads a source live beside the tables of the others, where it may be live", () => {
         expect(chooseForQuery([refuse!, uncompiled(plain!)], true)).toEqual({
            model: "form",
            because: [],
         });
      });

      it("refuses for good one that must not be, whatever a retry would repair beside it", () => {
         for (const other of [
            plain!,
            reach("good", "expired")[1]!,
            { ...reach("lost", "good")[0]!, sourceName: "another" },
         ]) {
            expect(chooseForQuery([other, uncompiled(refuse!)], true)).toEqual({
               refused: {
                  sourceName: "refuse",
                  code: "load-table-withdrawn",
                  reason: "column_types",
               },
            });
         }
      });
   });

   describe("where a source that must not be live can have no table", () => {
      const [, plain] = reach("good", "good");
      const never: ReachedTable = {
         sourceName: "never",
         state: "absent",
         refuses: true,
         code: "load-table-unbuilt",
         unplanned: "reads_given",
         inForm: false,
      };

      it("refuses for good, with its reason, whatever a retry would repair beside it", () => {
         for (const other of [
            plain!,
            reach("lost", "good")[0]!,
            reach("expired", "good")[0]!,
         ]) {
            for (const hasForm of [true, false]) {
               expect(chooseForQuery([other, never], hasForm)).toEqual({
                  refused: {
                     sourceName: "never",
                     code: "load-table-unbuilt",
                     unplanned: "reads_given",
                  },
               });
            }
         }
      });

      it("waits for a lost table before one that a later plan can address", () => {
         const [lost] = reach("lost", "good");
         const later: ReachedTable = { ...never, unplanned: "upstream_unread" };
         expect(chooseForQuery([later, lost!], true)).toEqual({
            unavailable: lost!,
         });
      });

      /** One that refines a stored source, in the state of that source's table. */
      const refined = (state: State): ReachedTable => ({
         ...reach(state, "good")[0]!,
         sourceName: "refined",
         ownRefusal: "reads_given",
      });

      it("is answered by the good table of the stored source that it refines", () => {
         expect(chooseForQuery([refined("good")], true)).toEqual({
            model: "form",
            because: [],
         });
      });

      it("is refused, with its own reason, when the query would run live beside that good table", () => {
         expect(chooseForQuery([refined("good")], true, false, true)).toEqual({
            refused: {
               sourceName: "refined",
               code: "load-table-unbuilt",
               unplanned: "reads_given",
            },
         });
      });

      it("is refused, to be tried again, when a plan left out what the query calls", () => {
         const left: ReachedTable = { ...refined("good"), ownRefusal: null };
         expect(chooseForQuery([left], true, false, true)).toEqual({
            refused: { sourceName: "refined", code: "load-table-unbuilt" },
         });
      });

      it("is in the state of that table where the table cannot answer", () => {
         expect(chooseForQuery([refined("absent")], true, false, true)).toEqual(
            {
               refused: { sourceName: "refined", code: "load-table-unbuilt" },
            },
         );
         expect(
            chooseForQuery([refined("expired")], true, false, true),
         ).toEqual({
            refused: { sourceName: "refined", code: "load-table-expired" },
         });
         expect(chooseForQuery([refined("lost")], true, false, true)).toEqual({
            unavailable: refined("lost"),
         });
      });
   });

   it("is the base model where the query reaches none of the form's tables", () => {
      expect(chooseForQuery([], true)).toEqual({ model: "base", because: [] });
   });

   it("gives the table that must be rebuilt, not the one that is good", () => {
      const [refuse, plain] = reach("good", "expired");
      expect(chooseForQuery([refuse!, plain!], true)).toEqual({
         unavailable: plain!,
      });
   });

   it("waits for an unread manifest only where the manifest could answer", () => {
      const [refuse, plain] = reach("good", "good");
      const unread = (t: ReachedTable): ReachedTable => ({
         ...t,
         state: "unread",
         inForm: false,
         code: "load-table-unbuilt",
      });
      const choose = (...reached: ReachedTable[]) => {
         const choice = chooseForQuery(reached, false);
         return "unavailable" in choice
            ? [choice.unavailable.state, choice.unavailable.sourceName]
            : "refused" in choice
              ? choice.refused.code
              : choice.model;
      };
      expect(choose(unread(plain!))).toBe("base");
      expect(choose(unread(plain!), unread(refuse!))).toEqual([
         "unread",
         "refuse",
      ]);
      // One with no address is in no manifest, so its refusal is final.
      const [unaddressed] = reach("absent", "good");
      expect(choose(unread(refuse!), unaddressed!)).toBe("load-table-unbuilt");
   });

   it("says whether a good table has no form, or one that could not be read", () => {
      const [refuse] = reach("good", "good");
      for (const unread of [true, false]) {
         expect(chooseForQuery([refuse!], false, unread)).toMatchObject({
            refused: { unread: unread ? "form_unread" : "no_form" },
         });
      }
   });

   it("never answers live for a stored source that must not be, in any state, with or without a form", () => {
      const ALL = [...STATES, "uncompiled"] as const;
      const tables = (["refuse", "plain"] as const).map((sourceName) =>
         ALL.flatMap((state) =>
            [true, false].map(
               (inForm): ReachedTable => ({
                  sourceName,
                  state,
                  refuses: sourceName !== "plain",
                  inForm,
               }),
            ),
         ),
      );
      let asked = 0;
      for (const hasForm of [true, false]) {
         for (const refuse of tables[0]!) {
            for (const plain of tables[1]!) {
               const choice = chooseForQuery([refuse, plain], hasForm);
               asked++;
               if (!("model" in choice)) continue;
               expect({ choice, reads: refuse }).toEqual({
                  choice: { model: "form", because: [] },
                  reads: { ...refuse, state: "good", inForm: true },
               });
            }
         }
      }
      expect(asked).toBe(2 * 10 ** 2);
   });
});

describe("the stored tables that a query reaches", () => {
   const NOW = new Date("2026-01-01T12:00:00Z");
   const binding = (
      name: string,
      hours: number,
      freshnessFallback: Binding["freshnessFallback"] = "live",
   ): Binding => ({
      kind: "materialize",
      tier: "database",
      sourceName: name,
      sourceIDs: [`${name}@m`],
      connectionName: "wh",
      virtualHandle: `at_${name}`,
      tablePath: `t_${name}`,
      schema: [],
      freshAsOf: new Date(NOW.getTime() - hours * 3600_000).toISOString(),
      freshnessWindowSeconds: 3600,
      freshnessFallback,
   });
   const pinned = pin(
      {
         ...makeSnapshot(
            [
               binding("good", 0),
               binding("stale", 1.5),
               binding("old", 9),
               binding("old_refuse", 9, "refuse"),
               binding("moved", 0, "refuse"),
               binding("elsewhere", 0),
               binding("broken", 0, "refuse"),
            ],
            {},
            undefined,
            undefined,
            undefined,
            undefined,
            new Map([
               [
                  "at_unbuilt",
                  {
                     sourceName: "unbuilt",
                     sourceIDs: ["unbuilt@m"],
                     built: false,
                  },
               ],
            ]),
         ),
         lost: (address) => address === "at_moved",
      },
      NOW,
   );

   it("have the state the pin gives them, and no source it does not reach", () => {
      const names = [
         "good",
         "stale",
         "old",
         "old_refuse",
         "moved",
         "unbuilt",
         "broken",
      ];
      const found = storedTablesReached(
         pinned,
         new Set(names.map((name) => `${name}@m`)),
         {
            leftOut: new Map([
               ["at_stale", "compile_failed"],
               ["at_broken", "column_types"],
               ["at_unbuilt", "compile_failed"],
            ]),
            notFound: new Set(),
         },
      );
      expect(
         Object.fromEntries(
            found.map((t) => [
               t.sourceName,
               [t.state, t.refuses, t.inForm, t.code, t.reason],
            ]),
         ),
      ).toEqual({
         good: ["good", false, true, undefined, undefined],
         stale: [
            "uncompiled",
            false,
            false,
            "load-table-withdrawn",
            "compile_failed",
         ],
         old: ["expired", false, true, undefined, undefined],
         old_refuse: ["expired", true, true, "load-table-expired", undefined],
         moved: ["lost", true, true, "load-table-expired", undefined],
         unbuilt: ["absent", true, false, "load-table-unbuilt", undefined],
         broken: [
            "uncompiled",
            true,
            false,
            "load-table-withdrawn",
            "column_types",
         ],
      });
   });
});
