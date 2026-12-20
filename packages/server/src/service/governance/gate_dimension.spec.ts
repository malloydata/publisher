// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The two IR readers gate classification rests on, against hand-built IR: the
// transitive given expansion (which must refuse, never shrink, on a path it
// cannot resolve) and the negated-membership detector.
import type { ModelDef, SourceDef } from "@malloydata/malloy";
import { describe, expect, it } from "bun:test";
import { GATE_LOAD_WARNING_CODES } from "../model/model_load_checks";
import {
   containsNegatedMembership,
   expandRefSummaryGivenIds,
   validateSourceLineGateGivenUsage,
} from "./gate_dimension";

/** A struct whose fields carry the given refSummaries. */
function struct(fields: object[]): SourceDef {
   return { type: "table", name: "t", fields } as unknown as SourceDef;
}

describe("expandRefSummaryGivenIds", () => {
   it("follows field usage transitively, which givenUsage alone does not", () => {
      const s = struct([
         { name: "wrapper", refSummary: { fieldUsage: [{ path: ["inner"] }] } },
         { name: "inner", refSummary: { givenUsage: [{ id: "ROLE" }] } },
      ]);
      expect(
         expandRefSummaryGivenIds(s, {
            givenUsage: [{ id: "GROUPS" }],
            fieldUsage: [{ path: ["wrapper"] }],
         }),
      ).toEqual({ ok: true, givenIds: new Set(["GROUPS", "ROLE"]) });
   });

   it("follows a join to the field it reaches", () => {
      const joined = {
         name: "orgs",
         join: "one",
         type: "table",
         fields: [
            { name: "region", refSummary: { givenUsage: [{ id: "R" }] } },
         ],
      };
      expect(
         expandRefSummaryGivenIds(struct([joined]), {
            fieldUsage: [{ path: ["orgs", "region"] }],
         }),
      ).toEqual({ ok: true, givenIds: new Set(["R"]) });
   });

   it("refuses, rather than returning fewer ids, on a path it cannot resolve", () => {
      expect(
         expandRefSummaryGivenIds(struct([]), {
            givenUsage: [{ id: "ROLE" }],
            fieldUsage: [{ path: ["missing", "col"] }],
         }),
      ).toEqual({ ok: false, unresolvedPath: "missing.col" });
   });

   it("skips the empty path Malloy emits for a function call", () => {
      expect(
         expandRefSummaryGivenIds(struct([]), {
            givenUsage: [{ id: "ROLE" }],
            fieldUsage: [{ path: [] }],
         }),
      ).toEqual({ ok: true, givenIds: new Set(["ROLE"]) });
   });

   it("terminates on a field that reads itself", () => {
      const s = struct([
         {
            name: "loop",
            refSummary: {
               givenUsage: [{ id: "G" }],
               fieldUsage: [{ path: ["loop"] }],
            },
         },
      ]);
      expect(
         expandRefSummaryGivenIds(s, { fieldUsage: [{ path: ["loop"] }] }),
      ).toEqual({ ok: true, givenIds: new Set(["G"]) });
   });
});

describe("containsNegatedMembership", () => {
   const member = { node: "inGiven", not: false };
   const paren = (e: object) => ({ node: "()", e });

   it("finds a membership compiled with its own negation", () => {
      expect(containsNegatedMembership({ node: "inGiven", not: true })).toBe(
         true,
      );
   });

   it("finds `not (x in $Y)` through the parentheses", () => {
      expect(
         containsNegatedMembership({ node: "not", e: paren(paren(member)) }),
      ).toBe(true);
   });

   it("finds one under either side of and/or", () => {
      const negated = { node: "not", e: paren(member) };
      for (const op of ["and", "or"]) {
         expect(
            containsNegatedMembership({
               node: op,
               kids: { left: member, right: paren(negated) },
            }),
         ).toBe(true);
      }
   });

   it("is false for a plain membership and for nodes it does not scan", () => {
      expect(containsNegatedMembership(member)).toBe(false);
      expect(
         containsNegatedMembership({ node: "=", kids: { left: member } }),
      ).toBe(false);
      expect(containsNegatedMembership(null)).toBe(false);
   });

   it("fails closed on nesting deeper than it scans", () => {
      let deep: object = member;
      for (let i = 0; i < 100; i++) deep = paren(deep);
      expect(containsNegatedMembership(deep)).toBe(true);
      let shallow: object = member;
      for (let i = 0; i < 10; i++) shallow = paren(shallow);
      expect(containsNegatedMembership(shallow)).toBe(false);
   });
});

describe("validateSourceLineGateGivenUsage", () => {
   it("warns that a gate nested too deeply to scan could not be checked", () => {
      let deep: object = { node: "inGiven", not: false };
      for (let i = 0; i < 100; i++) deep = { node: "()", e: deep };
      const warnings: string[] = [];
      validateSourceLineGateGivenUsage(
         "orders",
         "authorize",
         struct([]),
         { givenUsage: [{ id: "ROLE" }] },
         deep,
         new Map(),
         { givens: {} } as unknown as ModelDef,
         (cause, detail) => warnings.push(`${cause}: ${detail}`),
      );
      expect(warnings).toEqual([
         expect.stringContaining(
            "source_line_gate_unchecked: The #(authorize) gate on " +
               'source "orders" is too deep to check',
         ),
      ]);
      // It found no negation, so it never says it found one.
      expect(warnings[0]).not.toContain("negates a membership test;");
   });

   it("warns that a gate negating a membership test turns an empty given into match-all", () => {
      const warnings: string[] = [];
      validateSourceLineGateGivenUsage(
         "orders",
         "authorize",
         struct([]),
         { givenUsage: [{ id: "ROLE" }] },
         { node: "not", e: { node: "()", e: { node: "inGiven", not: false } } },
         new Map(),
         { givens: {} } as unknown as ModelDef,
         (cause, detail) => warnings.push(`${cause}: ${detail}`),
      );
      expect(warnings).toEqual([
         expect.stringContaining(
            "source_line_gate_negated_membership: The #(authorize) gate on " +
               'source "orders" negates a membership test',
         ),
      ]);
   });

   it("does not call a deny-all `false` lock a gate that forgot its given", () => {
      const warnings: string[] = [];
      for (const e of [
         { node: "false" },
         { node: "()", e: { node: "false" } },
      ]) {
         validateSourceLineGateGivenUsage(
            "orders",
            "authorize",
            struct([]),
            { givenUsage: [] },
            e,
            new Map(),
            { givens: {} } as unknown as ModelDef,
            (cause) => warnings.push(cause),
         );
      }
      expect(warnings).toEqual([]);
   });

   it("still warns that `true` reads no given", () => {
      const warnings: string[] = [];
      validateSourceLineGateGivenUsage(
         "orders",
         "authorize",
         struct([]),
         { givenUsage: [] },
         { node: "true" },
         new Map(),
         { givens: {} } as unknown as ModelDef,
         (cause) => warnings.push(cause),
      );
      expect(warnings).toEqual(["source_line_gate_no_given_reference"]);
   });
});

describe("the gate load warning codes", () => {
   it("give a gate too deep to check its own code, apart from a negated one", () => {
      expect(GATE_LOAD_WARNING_CODES).toEqual({
         entry_point_unexpressible: "row-level-gate-unexpressible",
         source_line_gate_no_given_reference: "row-level-gate-reads-no-given",
         source_line_gate_negated_membership:
            "row-level-gate-negated-membership",
         source_line_gate_unchecked: "row-level-gate-unchecked",
      });
   });
});
