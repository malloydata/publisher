// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import {
   ADDRESS_GOLDENS,
   addressGoldenVerdict,
   BUMP_SITES,
   epochLiteralOf,
} from "../../../scripts/address_golden_rule";

const REPO = path.resolve(import.meta.dir, "../../../../..");
const CORPUS_GOLDEN =
   "packages/server/tests/goldens/materialization/corpus/hammer/01-flat-source/x.build.sql";

describe("the golden CI rule", () => {
   it("holds when no golden changes", () => {
      expect(
         addressGoldenVerdict({
            changed: ["packages/server/src/service/package/package.ts"],
            bumpSites: {},
            changesets: [],
         }),
      ).toBeUndefined();
   });

   it("fails a golden change that says nothing, naming the golden", () => {
      const verdict = addressGoldenVerdict({
         changed: [CORPUS_GOLDEN],
         bumpSites: {},
         changesets: ["---\n'@malloy-publisher/server': patch\n---\nA fix."],
      });
      expect(verdict).toContain(CORPUS_GOLDEN);
      expect(verdict).toContain("address: shape-only");
   });

   it("holds with an `address: shape-only` changeset line naming dialects", () => {
      expect(
         addressGoldenVerdict({
            changed: [CORPUS_GOLDEN],
            bumpSites: {},
            changesets: [
               "---\n---\nA fix.\n\naddress: shape-only postgres, duckdb\n",
            ],
         }),
      ).toBeUndefined();
      // Naming no dialect is not a choice, nor is naming them on the next line.
      for (const text of [
         "address: shape-only\n",
         "address: shape-only\nThis fixes SQL.\n",
      ]) {
         expect(
            addressGoldenVerdict({
               changed: [CORPUS_GOLDEN],
               bumpSites: {},
               changesets: [text],
            }),
         ).toBeDefined();
      }
   });

   it("holds with an `address: moved` changeset line giving why", () => {
      const verdict = (text: string) =>
         addressGoldenVerdict({
            changed: [CORPUS_GOLDEN],
            bumpSites: {},
            changesets: [text],
         });
      expect(
         verdict("---\n---\nThe flip.\n\naddress: moved to the text address\n"),
      ).toBeUndefined();
      expect(verdict("address: moved\n")).toBeDefined();
   });

   it("holds with an epoch bumped in the epoch map's literal", () => {
      const file = (entries: string) =>
         `export const DIALECT_EPOCHS: Readonly<Record<string, number>> = Object.freeze(\n   {${entries}},\n);\nconst other = { postgres: 9 };\n`;
      const verdict = (base: string, head: string) =>
         addressGoldenVerdict({
            changed: [CORPUS_GOLDEN],
            bumpSites: {},
            changesets: [],
            storedAddress: { base: file(base), head: file(head) },
         });
      expect(verdict("", "\n   postgres: 2,\n")).toBeUndefined();
      // A line elsewhere that reads like an entry is no bump.
      expect(
         addressGoldenVerdict({
            changed: [CORPUS_GOLDEN],
            bumpSites: {},
            changesets: [],
            storedAddress: {
               base: file(""),
               head: file("").replace("postgres: 9", "postgres: 2"),
            },
         }),
      ).toBeDefined();
      // Nor is a comment added inside the literal.
      expect(
         verdict(
            "\n   postgres: 2,\n",
            "\n   // a note\n   postgres: 2, /* x */\n",
         ),
      ).toBeDefined();
      expect(epochLiteralOf(file("\n   postgres: 2,\n"))).toBe("postgres:2");
   });

   const SCHEME_FILE = "packages/server/src/service/address/stored_address.ts";
   const schemeVerdict = (base: string, head: string) =>
      addressGoldenVerdict({
         changed: [CORPUS_GOLDEN],
         bumpSites: { [SCHEME_FILE]: { base, head } },
         changesets: [],
      });
   const scheme = (value: string, rest = "") =>
      `import x from "y";\nexport const STORED_ADDRESS_SCHEME = "${value}";\n${rest}`;

   it("holds with a scheme bumped", () => {
      expect(
         schemeVerdict(
            scheme("publisher-stored/1"),
            scheme("publisher-stored/2"),
         ),
      ).toBeUndefined();
      // A scheme first declared counts.
      expect(schemeVerdict("", scheme("publisher-stored/1"))).toBeUndefined();
   });

   it("takes no edit that leaves a scheme's value as it was for a bump", () => {
      const base = scheme("publisher-stored/1");
      for (const head of [
         scheme(
            "publisher-stored/1",
            "   const epoch = DIALECT_EPOCHS[input.dialect]; // tidy\n",
         ),
         scheme("publisher-stored/1", "      STORED_ADDRESS_SCHEME,\n"),
         // A trailing comment on the declaration itself.
         base.replace('"publisher-stored/1";', '"publisher-stored/1"; // why'),
      ]) {
         expect(schemeVerdict(base, head)).toBeDefined();
      }
   });

   it("reads the epoch map's literal in stored_address.ts", () => {
      const text = fs.readFileSync(
         path.join(
            REPO,
            "packages/server/src/service/address/stored_address.ts",
         ),
         "utf8",
      );
      expect(epochLiteralOf(text)).toBe("");
   });

   it("names goldens and bump sites that exist", () => {
      for (const file of Object.keys(BUMP_SITES)) {
         expect(fs.existsSync(path.join(REPO, file))).toBe(true);
      }
      const goldens = [
         "packages/server/src/service/materialization/run/dialect_statements.golden.json",
      ];
      for (const file of goldens) {
         expect(fs.existsSync(path.join(REPO, file))).toBe(true);
         expect(ADDRESS_GOLDENS.some((re) => re.test(file))).toBe(true);
      }
   });
});
