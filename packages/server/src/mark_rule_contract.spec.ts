// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { readFileSync } from "fs";
import { resolve } from "path";
import { parse } from "yaml";
import { markRule } from "./service/materialization/domain/watermark";

/**
 * `markRule` says which rule placed an incremental table's recorded mark, so
 * an operator can tell why it sits where it does. Both specs declare the same
 * values on the stored table's boundary and on an extract generation, and
 * they are exactly the rules the server records, plus `unknown` for a
 * boundary an earlier release recorded (never on an extract, which leaves
 * the field out instead).
 */
const REPO_ROOT = resolve(import.meta.dir, "../../..");

type Schema = {
   type?: string;
   enum?: string[];
   $ref?: string;
   required?: string[];
   properties?: Record<string, Schema>;
};

const schemasOf = (file: string) =>
   parse(readFileSync(resolve(REPO_ROOT, file), "utf8")).components
      .schemas as Record<string, Schema>;

const RECORDED = [
   ...new Set(
      ["timestamptz", "timestamp", "date", "number", "string"].map(markRule),
   ),
].sort();

describe("the markRule contract", () => {
   const v0 = schemasOf("api-doc.yaml");
   const v1 = schemasOf("api-doc.v1.yaml");

   it("v0: a ledger entry's rule is the recorded rules or unknown, optional on an echoed entry", () => {
      const field = v0.LedgerEntry.properties?.markRule;
      expect([...(field?.enum ?? [])].sort()).toEqual(
         [...RECORDED, "unknown"].sort(),
      );
      expect(v0.LedgerEntry.required).not.toContain("markRule");
   });

   it("v0: an extract generation's rule is only the recorded rules", () => {
      const field = v0.ExtractManifestFields.properties?.markRule;
      expect([...(field?.enum ?? [])].sort()).toEqual(RECORDED);
   });

   it("v1: one MarkRule, on the boundary and on an extract generation", () => {
      expect([...(v1.MarkRule.enum ?? [])].sort()).toEqual(
         [...RECORDED, "unknown"].sort(),
      );
      expect(v1.IncrementalBoundary.properties?.markRule?.$ref).toBe(
         "#/components/schemas/MarkRule",
      );
      expect(v1.IncrementalBoundary.required).not.toContain("markRule");
      expect(v1.ExtractManifestFields.properties?.markRule?.$ref).toBe(
         "#/components/schemas/MarkRule",
      );
   });
});
