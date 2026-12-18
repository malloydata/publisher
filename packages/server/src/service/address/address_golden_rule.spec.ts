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
            changed: ["packages/server/src/service/package.ts"],
            bumpLines: {},
            changesets: [],
         }),
      ).toBeUndefined();
   });

   it("fails a golden change that says nothing, naming the golden", () => {
      const verdict = addressGoldenVerdict({
         changed: [CORPUS_GOLDEN],
         bumpLines: {},
         changesets: ["---\n'@malloy-publisher/server': patch\n---\nA fix."],
      });
      expect(verdict).toContain(CORPUS_GOLDEN);
      expect(verdict).toContain("address: shape-only");
   });

   it("holds with an `address: shape-only` changeset line naming dialects", () => {
      expect(
         addressGoldenVerdict({
            changed: [CORPUS_GOLDEN],
            bumpLines: {},
            changesets: [
               "---\n---\nA fix.\n\naddress: shape-only postgres, duckdb\n",
            ],
         }),
      ).toBeUndefined();
      // Naming no dialect is not a choice.
      expect(
         addressGoldenVerdict({
            changed: [CORPUS_GOLDEN],
            bumpLines: {},
            changesets: ["address: shape-only\n"],
         }),
      ).toBeDefined();
   });

   it("holds with an epoch bumped in the epoch map's literal", () => {
      const file = (entries: string) =>
         `export const DIALECT_EPOCHS: Readonly<Record<string, number>> = Object.freeze(\n   {${entries}},\n);\nconst other = { postgres: 9 };\n`;
      const verdict = (base: string, head: string) =>
         addressGoldenVerdict({
            changed: [CORPUS_GOLDEN],
            bumpLines: {},
            changesets: [],
            storedAddress: { base: file(base), head: file(head) },
         });
      expect(verdict("", "\n   postgres: 2,\n")).toBeUndefined();
      // A line elsewhere that reads like an entry is no bump.
      expect(
         addressGoldenVerdict({
            changed: [CORPUS_GOLDEN],
            bumpLines: {
               "packages/server/src/service/address/stored_address.ts": [
                  "   postgres: 2,",
               ],
            },
            changesets: [],
            storedAddress: {
               base: file(""),
               head: file("").replace("postgres: 9", "postgres: 2"),
            },
         }),
      ).toBeDefined();
      expect(epochLiteralOf(file("\n   postgres: 2,\n"))).toBe("postgres:2");
   });

   it("holds with a scheme bumped", () => {
      for (const line of [
         'export const STORED_ADDRESS_SCHEME = "publisher-stored/2";',
      ]) {
         expect(
            addressGoldenVerdict({
               changed: [CORPUS_GOLDEN],
               bumpLines: {
                  "packages/server/src/service/address/stored_address.ts": [
                     line,
                  ],
               },
               changesets: [],
            }),
         ).toBeUndefined();
      }
   });

   it("takes no line that only mentions a scheme or the epochs for a bump", () => {
      for (const line of [
         "   const epoch = DIALECT_EPOCHS[input.dialect]; // tidy",
         "      STORED_ADDRESS_SCHEME,",
         " * DIALECT_EPOCHS, bumped when …",
      ]) {
         expect(
            addressGoldenVerdict({
               changed: [CORPUS_GOLDEN],
               bumpLines: {
                  "packages/server/src/service/address/stored_address.ts": [
                     line,
                  ],
               },
               changesets: [],
            }),
         ).toBeDefined();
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
