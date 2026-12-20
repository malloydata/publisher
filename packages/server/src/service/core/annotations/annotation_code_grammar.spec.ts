// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Every annotation finding code is `<route>-<problem>` (0.29.0): the route's
 * code word, an owned tag's name, or `annotation` for a check across routes,
 * and one of the nine problems. A code that is not about an annotation as
 * written is a named exception, listed here with its reason, so a new code
 * either follows the grammar or is added to the list on purpose.
 */
import { describe, expect, it } from "bun:test";
import { ANNOTATION_FINDING_CODES } from "../../../materialization_metrics";
import {
   deprecatedRouteCodes,
   invalidCodes,
   placementCodes,
} from "./annotation_placement";
import {
   ANNOTATION_PROBLEMS,
   PUBLISHER_ROUTES,
   nearMissCode,
   nearMissRoutes,
   routeCodeWord,
} from "./annotation_reader";
import { RENAMED_ANNOTATION_CODES } from "./former_codes";

/** The tags Publisher owns on the `#` route, and the report tags. */
const OWNED_TAG_WORDS = [
   "given-control",
   "drill",
   "dashboard",
   "artifact",
   "givens",
];

/** Codes that are not `<route>-<problem>`, each for the reason given. */
const NAMED_EXCEPTIONS: Readonly<Record<string, string>> = {
   // A valid declaration refused alone; its queries answer live.
   "persist-not-built": "refused alone",
   "persist-view-not-built": "refused alone",
   "persist-query-not-built": "refused alone",
   "materialize-not-built": "refused alone",
   "materialize-view-not-built": "refused alone",
   "materialize-query-not-built": "refused alone",
   "rollup-not-built": "refused alone",
   // Build advisories: a valid declaration that builds, with a cost.
   "materialize-pair-full-refresh": "build advisory",
   "materialize-inline-column-live": "build advisory",
   "materialize-extension-full-refresh": "build advisory",
   "materialize-extension-keeps-moved-rows": "build advisory",
   "incremental-no-merge-key": "build advisory",
   // About the check or two valid declarations, not one note as written.
   "annotation-walk-incomplete": "the check ran out of budget",
   "materialization-table-collision": "two valid sources on one table",
   "rollup-not-mergeable": "a valid rollup over an unmergeable measure",
   // About a key's spelling across forms or lines, not one of the nine.
   "annotation-old-key-form": "an old key form, with its rewrite",
   "annotation-deleted-key-reset": "a key set after its deletion",
};

const GRAMMAR = (() => {
   const words = new Set<string>(["annotation", ...OWNED_TAG_WORDS]);
   for (const route of Object.keys(PUBLISHER_ROUTES)) {
      if (route === "" || route === "!") continue;
      words.add(routeCodeWord(route));
      // A retired alias reports `-retired` under its own word.
      words.add(route.replace(/_/g, "-"));
   }
   const word = [...words].sort((a, b) => b.length - a.length).join("|");
   return new RegExp(`^(${word})-(${ANNOTATION_PROBLEMS.join("|")})$`);
})();

function registeredCodes(): string[] {
   return [
      ...new Set([
         ...ANNOTATION_FINDING_CODES,
         ...placementCodes(),
         ...invalidCodes(),
         ...deprecatedRouteCodes(),
         ...nearMissRoutes().map(nearMissCode),
         ...Object.keys(RENAMED_ANNOTATION_CODES),
      ]),
   ].sort();
}

describe("annotation code grammar", () => {
   it("spells every registered annotation finding code <route>-<problem>, or names it an exception", () => {
      const offenders = registeredCodes().filter(
         (code) => !GRAMMAR.test(code) && !(code in NAMED_EXCEPTIONS),
      );
      expect(offenders).toEqual([]);
   });

   it("lists no exception that already follows the grammar, or that no code is", () => {
      const codes = new Set(registeredCodes());
      for (const code of Object.keys(NAMED_EXCEPTIONS)) {
         expect([code, GRAMMAR.test(code)]).toEqual([code, false]);
         expect([code, codes.has(code)]).toEqual([code, true]);
      }
   });

   it("never names a view or a query in a code", () => {
      const subjects = registeredCodes().filter(
         (code) => /-(view|query)-/.test(code) && !(code in NAMED_EXCEPTIONS),
      );
      expect(subjects).toEqual([]);
   });

   it("has nine problems", () => {
      expect([...ANNOTATION_PROBLEMS].sort()).toEqual([
         "bad-value",
         "deprecated",
         "misplaced",
         "multi-declaration",
         "near-miss",
         "retired",
         "retired-key",
         "unknown-key",
         "unparseable",
      ]);
   });
});
