// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import fs from "fs";
import path from "path";
import { DEPRECATIONS } from "./registry";
import {
   COUNTERS_END,
   COUNTERS_START,
   REFERENCE_END,
   REFERENCE_START,
   withCountersList,
   withDeprecationsReference,
} from "./reference";

const REPO = path.resolve(import.meta.dir, "../../../..");
/** A doc as the generator writes it: a Windows checkout has CRLF line endings. */
const read = (name: string) =>
   fs.readFileSync(path.join(REPO, name), "utf8").replaceAll("\r\n", "\n");

describe("the generated deprecations reference", () => {
   it("is what docs/deprecations.md holds (run `bun run generate-deprecations-reference` after a register change)", () => {
      const doc = read("docs/deprecations.md");
      expect(doc).toContain(REFERENCE_START);
      expect(doc).toContain(REFERENCE_END);
      expect(withDeprecationsReference(doc)).toBe(doc);
   });

   it("is the counter list docs/publisher-v1.md holds", () => {
      const doc = read("docs/publisher-v1.md");
      expect(doc).toContain(COUNTERS_START);
      expect(doc).toContain(COUNTERS_END);
      expect(withCountersList(doc)).toBe(doc);
   });

   it("gives every entry an anchor, and lists every counter label", () => {
      const doc = read("docs/deprecations.md");
      for (const entry of DEPRECATIONS) {
         expect(doc, entry.id).toContain(`<a id="${entry.id}"></a>`);
         for (const use of entry.uses) {
            expect(doc, use.feature).toContain(`\`${use.feature}\``);
         }
      }
   });

   it("refuses a doc whose markers are missing or reversed, which would read as up to date", () => {
      const reversed = `${REFERENCE_END}\n\n| old |\n\n${REFERENCE_START}\n`;
      expect(() => withDeprecationsReference(reversed)).toThrow();
      expect(() => withDeprecationsReference("# Deprecations\n")).toThrow();
      expect(() =>
         withCountersList(`${COUNTERS_END}\n- x\n${COUNTERS_START}\n`),
      ).toThrow();
   });

   it("catches a stale table: it is not what the register generates", () => {
      const stale = `# Deprecations\n\n${REFERENCE_START}\n\n| old |\n\n${REFERENCE_END}\n`;
      expect(withDeprecationsReference(stale)).not.toBe(stale);
      expect(withDeprecationsReference(stale)).toContain(
         '<a id="environment-reload"></a>',
      );
   });
});
