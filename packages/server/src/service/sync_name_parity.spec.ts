// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { readFileSync } from "fs";
import { resolve } from "path";
import { SYNC_NAME, SYNC_SOURCE_BUILTIN, SYNC_SOURCE_FILE } from "./sync_names";
import { RESERVED_SYNC_NAMES } from "./sync_service";

/** The sync-name rule is Publisher's and is pinned by literal: a sync name is its lake schema, so narrowing the rule breaks a host's existing syncs. */
describe("the sync name rules", () => {
   it("has the pattern", () => {
      expect(SYNC_NAME.source).toBe("^[a-z][a-z0-9_]{0,62}$");
   });

   it("reserves the names", () => {
      expect([...RESERVED_SYNC_NAMES].sort()).toEqual(
         [
            "information_schema",
            "main",
            "materialized",
            "memory",
            "pg_catalog",
            "staging",
            "system",
            "temp",
         ].sort(),
      );
   });
});

/** The `source` grammar the specs publish is the one the server applies. */
describe("the sync source grammar and the API specs'", () => {
   const inner = (re: RegExp) =>
      re.source.replace(/^\^/, "").replace(/\$$/, "");
   const expected = `^(${inner(SYNC_SOURCE_BUILTIN)}|${inner(SYNC_SOURCE_FILE)})$`;

   for (const file of ["api-doc.yaml", "api-doc.v1.yaml"]) {
      it(`is the pattern of Sync.source in ${file}`, () => {
         const spec = readFileSync(
            resolve(import.meta.dir, "../../../../", file),
            "utf8",
         ).replace(/\r\n/g, "\n");
         const match = spec.match(
            /^ {4}Sync:\n(?:.*\n)*? {8}source:\n(?:.*\n)*? {10}pattern: "(.*)"$/m,
         );
         expect(match).not.toBeNull();
         // A YAML double-quoted string reads `\\` as one backslash.
         expect(match![1].replace(/\\\\/g, "\\")).toBe(expected);
      });
   }
});

/** A sync's name is its lake schema, so the schemas the specs publish are the rule the server applies. */
describe("the sync name rule and the API specs'", () => {
   const spec = (file: string) =>
      readFileSync(
         resolve(import.meta.dir, "../../../../", file),
         "utf8",
      ).replace(/\r\n/g, "\n");

   it("is the SyncName pattern in api-doc.yaml, which Sync.name refers to", () => {
      const text = spec("api-doc.yaml");
      const named = text.match(
         /^ {4}SyncName:\n(?:.*\n)*? {6}pattern: "(.*)"$/m,
      );
      expect(named).not.toBeNull();
      expect(named![1]).toBe(SYNC_NAME.source);
      const sync = text.match(
         /^ {4}Sync:\n(?:.*\n)*? {8}name:\n {10}allOf:\n {12}- \$ref: "(.*)"$/m,
      );
      expect(sync![1]).toBe("#/components/schemas/SyncName");
   });

   it("is the pattern of Sync.name in api-doc.v1.yaml", () => {
      const match = spec("api-doc.v1.yaml").match(
         /^ {4}Sync:\n(?:.*\n)*? {8}name:\n(?:.*\n)*? {10}pattern: (.*)$/m,
      );
      expect(match).not.toBeNull();
      expect(match![1]).toBe(SYNC_NAME.source);
   });
});
