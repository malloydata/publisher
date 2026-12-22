// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Every export of the server's source has a use outside its own file
 * (docs/design/server-structure.md §4.1, materialization's H4 rule applied to
 * the whole tree):
 *
 *  - Something imports it: production code, a spec, a test helper, a script,
 *    or another package. An export nothing imports is a plain `const` or
 *    `function` with a keyword it does not need.
 *  - Code that is not a test imports it, or its own file uses it (a spec may
 *    then test it through the export), or its name marks it as a test seam
 *    (`…ForTests`, which test_seam_ratchet.spec.ts holds). Otherwise it is
 *    production code that only its specs keep alive.
 *
 * Test helpers and fixtures are exempt from the second rule, which they fail
 * by design, and materialization/ answers to H4 in layer_rules.spec.ts.
 *
 * Both lists in export_allowlists.mjs only shrink. A new violation fails here:
 * fix it, do not extend the list. An entry whose violation is gone fails too:
 * delete it.
 */

import { beforeAll, describe, expect, it } from "bun:test";
import * as lists from "../export_allowlists.mjs";
import { exportUses, type ExportUse } from "./test_helpers/export_usage";

/** A name test_seam_ratchet.spec.ts recognizes as a test seam. */
const SEAM_NAME = /(ForTests?|ForTesting|_forTesting|ForSpec)$/;

function expectExact(
   name: string,
   actual: string[],
   listed: Record<string, string>,
): void {
   const unlisted = actual.filter((k) => !(k in listed));
   const stale = Object.keys(listed).filter((k) => !actual.includes(k));
   // Unlisted: a new violation. Fix it; do not extend the list.
   expect({ list: name, unlisted }).toEqual({ list: name, unlisted: [] });
   // Stale: the violation is gone. Delete the entry.
   expect({ list: name, stale }).toEqual({ list: name, stale: [] });
}

describe("every export has a use outside its own file", () => {
   let uses: ExportUse[] = [];
   beforeAll(() => {
      uses = exportUses();
   }, 120_000);

   it("reads the tree", () => {
      // A broken walk would pass both checks with nothing in hand.
      expect(uses.length).toBeGreaterThan(5_000);
      expect(uses.filter((u) => u.imported).length).toBeGreaterThan(4_000);
   });

   it("imports every export, but the seeded ones", () => {
      expectExact(
         "UNIMPORTED_EXPORTS",
         uses.filter((u) => !u.imported).map((u) => u.key),
         lists.UNIMPORTED_EXPORTS,
      );
   });

   it("keeps no production export alive by its specs alone, but the seeded ones", () => {
      expectExact(
         "SPEC_ONLY_EXPORTS",
         uses
            .filter(
               (u) =>
                  u.imported &&
                  !u.importedByProduction &&
                  !u.usedInOwnFile &&
                  !SEAM_NAME.test(u.name) &&
                  !u.key.startsWith("test_helpers/") &&
                  !u.key.includes("__fixtures__/") &&
                  !u.key.startsWith("service/materialization/"),
            )
            .map((u) => u.key),
         lists.SPEC_ONLY_EXPORTS,
      );
   });
});
