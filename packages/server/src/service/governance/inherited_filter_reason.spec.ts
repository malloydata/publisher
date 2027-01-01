// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import fs from "fs";
import path from "path";
import { AccessDeniedError, errorReason } from "../../errors";
import { testFileURL, testSourceID } from "../../test_helpers/test_file_url";
import {
   assertProvenInOwnCompile,
   INHERITED_FILTER_REASONS,
   InheritedFilterUnverifiedError,
   inheritedFilterReasonOf,
} from "./filter_binding_guard";

describe("the inherited-filter guard's reason classes", () => {
   // Every refusal the guard throws, read from its source, so a new message
   // cannot fall into the catch-all class unnoticed.
   const source = fs.readFileSync(
      path.join(__dirname, "filter_binding_guard.ts"),
      "utf-8",
   );
   const thrown = [
      ...source.matchAll(/throw new Error\(\s*(["`])([\s\S]*?)\1,?\s*\)/g),
   ].map((m) => m[2]);

   it("finds the guard's refusals", () => {
      expect(thrown.length).toBeGreaterThanOrEqual(10);
   });

   // Each refusal's class, pinned: a message added to the guard that is not
   // listed here fails, so its class is decided rather than defaulted.
   const CLASSES: [string, string][] = [
      [
         ", which resolves to a different field on the executed source",
         "redefined_field",
      ],
      [", whose ON or where: inputs are not recorded", "unrecorded_join"],
      [
         "a row-security filter's declaring source could not be resolved",
         "unresolved_declaration",
      ],
      [
         "a row-security gate's declaring source could not be resolved",
         "unresolved_declaration",
      ],
      [
         "a row-security gate's entry point could not be resolved",
         "unresolved_declaration",
      ],
      ["a query source's base could not be resolved", "unresolved_declaration"],
      ["field-usage closure exceeded the resolution bound", "resolution_bound"],
      ["composite nesting exceeded the resolution bound", "resolution_bound"],
      [
         "row-security filter recursion exceeded the join-depth resolution bound",
         "resolution_bound",
      ],
      [
         "own-compile proof reached a cycle or the resolution bound",
         "resolution_bound",
      ],
   ];

   it("classes each one as pinned", () => {
      for (const message of thrown) {
         const listed = CLASSES.filter(([key]) => message.includes(key));
         expect([message, listed.length]).toEqual([message, 1]);
         expect([message, inheritedFilterReasonOf(message)]).toEqual([
            message,
            listed[0][1],
         ]);
         expect(INHERITED_FILTER_REASONS as readonly string[]).toContain(
            listed[0][1],
         );
      }
   });

   it("classes an error that is none of its refusals as the check failing, not a missing declaration", () => {
      const condition = { code: "region = 'x'", e: {} } as never;
      for (const err of [
         new TypeError("Cannot read properties of undefined (reading 'x')"),
         new RangeError("Maximum call stack size exceeded"),
         "a thrown string",
      ]) {
         const refusal = InheritedFilterUnverifiedError.of(
            err,
            condition,
            undefined,
         );
         expect(refusal.reason).toBe("check_failed");
         const denial = AccessDeniedError.inheritedFilterUnverified(
            "s",
            refusal.reason,
         );
         expect(errorReason(denial)).toBe("INHERITED_FILTER_UNVERIFIED");
         expect(denial.message).not.toContain("could not be found");
         expect(denial.message).not.toContain("region");
      }
   });

   it("classes an own-compile proof that loops back or passes the bound as resolution_bound", () => {
      const sourceID = testSourceID("deals", "p", "deals.malloy");
      const declaration = {
         type: "table",
         name: "deals",
         sourceID,
         location: { url: testFileURL("p", "deals.malloy") },
      } as never;
      const anchor = { declaration, hops: [] };
      const condition = { code: "x = 1", e: {} } as never;
      const proof = (proving: Set<string>) =>
         ({
            modelDef: undefined,
            freshness: {},
            resolveSibling: () => {
               throw new Error("no compile is read on a cycle");
            },
            unresolved: undefined,
            trusted: true,
            proving,
            anchor,
            memo: new Map(),
         }) as never;
      const reasonOf = (p: never) => {
         try {
            assertProvenInOwnCompile(declaration, anchor, condition, p);
         } catch (err) {
            return inheritedFilterReasonOf((err as Error).message);
         }
         return "proved";
      };
      // A cycle: the declaration is already being proven.
      expect(reasonOf(proof(new Set([sourceID])))).toBe("resolution_bound");
      // The bound: as many proofs in flight as the walk allows.
      const full = new Set(Array.from({ length: 256 }, (_, i) => `s${i}@u`));
      expect(reasonOf(proof(full))).toBe("resolution_bound");
   });
});

describe("the inherited-filter denial", () => {
   const err = AccessDeniedError.inheritedFilterUnverified(
      "funnel_deals",
      "redefined_field",
   );

   it("answers 403 with its own reason, distinct from a gate's", () => {
      expect(errorReason(err)).toBe("INHERITED_FILTER_UNVERIFIED");
      expect(errorReason(AccessDeniedError.forSource("funnel_deals"))).toBe(
         "ACCESS_DENIED",
      );
   });

   it("names the source and the reason class, says it is no permission rule, and nothing else", () => {
      expect(err.message).toStartWith(
         'Access denied for source "funnel_deals"',
      );
      expect(err.message).toContain("reason: redefined_field");
      expect(err.message).toContain("This is not a permission rule");
      expect(err.source).toBe("funnel_deals");
      expect(err.gate).toBe("row_filter");
   });

   it("says an access filter the model's own text rebinds is one, with the same reason and nothing more", () => {
      const gate = AccessDeniedError.inheritedFilterUnverified(
         "gate_redef",
         "redefined_field",
         "access_filter",
      );
      expect(errorReason(gate)).toBe("INHERITED_FILTER_UNVERIFIED");
      expect(gate.message).toStartWith(
         'Access denied for source "gate_redef": a row-level access filter it inherits',
      );
      expect(gate.message).toContain("reason: redefined_field");
      expect(gate.message).toContain("This is not a permission rule");
      expect(gate.gate).toBe("row_filter");
   });
});
