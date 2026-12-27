// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * One word per place, on every wire field and metric label: a table in the
 * source's own connection is `database`, and an extract's table, in a managed
 * DuckLake catalog, is `extract`, wherever a tier is produced.
 */

import { describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import { BUILD_TIERS } from "../../materialization_metrics";
import {
   ROLLUP_INVALID_CODE,
   ROLLUP_NOT_BUILT_CODE,
} from "../core/annotations/annotation_reader";
import { GATE_TIERS } from "./domain/gate_policy";
import { isRollupOrigin, originOf, originOfTable } from "./domain/table_plans";
import { STORED_TIERS, TIERS } from "./domain/vocabulary";

// Line endings normalized: a Windows checkout reads the file with CRLF.
const API_DOC = fs
   .readFileSync(path.join(__dirname, "../../../../../api-doc.yaml"), "utf8")
   .replace(/\r\n/g, "\n");

/** The `enum:` line of `property` inside `schema`, read off api-doc.yaml. */
function enumOf(schema: string, property: string): string[] {
   const start = API_DOC.indexOf(`\n    ${schema}:\n`);
   expect(start).toBeGreaterThan(-1);
   const body = API_DOC.slice(start + 1);
   const end = body.search(/\n {4}[A-Za-z]+:\n/);
   const block = end > 0 ? body.slice(0, end) : body;
   const at = block.indexOf(`\n        ${property}:\n`);
   expect(at).toBeGreaterThan(-1);
   const line = /enum: \[([^\]]*)\]/.exec(block.slice(at))?.[1] ?? "";
   return line.split(",").map((v) => v.trim());
}

describe("the tier vocabulary", () => {
   it("produces database and extract, never colocated or storage", () => {
      expect([...BUILD_TIERS]).toEqual(["database", "extract"]);
      expect([...TIERS]).toEqual(["database", "extract"]);
   });

   it("keeps stored tables, their gates and their serve verdicts in database alone", () => {
      expect([...STORED_TIERS]).toEqual(["database"]);
      expect([...GATE_TIERS]).toEqual(["database"]);
   });

   it("lists database and extract on RefusedSource.tier", () => {
      expect(enumOf("RefusedSource", "tier")).toEqual(["database", "extract"]);
   });

   it("documents database alone on ServeVerdict.tier", () => {
      const start = API_DOC.indexOf("\n    ServeVerdict:\n");
      const block = API_DOC.slice(start, start + 4000);
      expect(block).toMatch(/`database`/);
      expect(block).not.toContain("colocated");
   });
});

describe("the rollup vocabulary", () => {
   it("produces rollup as a rollup's origin, and no longer reads preaggregate as one", () => {
      expect(originOfTable("rollup", "r@file:///m.malloy")).toBe("rollup");
      expect(originOf(undefined)).toBe("materialize");
      // An entry a release before 0.28.0 stored with `persist` reads as
      // `materialize`; null, as an absent origin, too.
      expect(originOf("persist")).toBe("materialize");
      expect(originOf(null)).toBe("materialize");
      expect(originOf("rollup")).toBe("rollup");
      expect(isRollupOrigin("preaggregate")).toBe(false);
      expect(isRollupOrigin("rollup")).toBe(true);
      expect(isRollupOrigin("persist")).toBe(false);
   });

   it("names its codes for #(rollup)", () => {
      expect(ROLLUP_NOT_BUILT_CODE).toBe("rollup-not-built");
      expect(ROLLUP_INVALID_CODE).toBe("rollup-invalid");
   });

   it("lists preaggregate on no origin, a manifest entry's included", () => {
      for (const schema of [
         "ManifestEntry",
         "PersistSourcePlan",
         "RefusedSource",
         "QueryPathServer",
         "QueryPathCandidate",
         "QueryPathNearby",
      ]) {
         expect(enumOf(schema, "origin")).toEqual([
            "materialize",
            "view",
            "query",
            "rollup",
         ]);
      }
   });

   it("lists no freshness field on a manifest entry but its dataAsOf", () => {
      const start = API_DOC.indexOf("\n    ManifestEntry:\n");
      const body = API_DOC.slice(start + 1);
      const block = body.slice(0, body.search(/\n {4}[A-Za-z]+:\n/));
      expect(block).toContain("\n        dataAsOf:\n");
      for (const retired of ["freshnessWindowSeconds", "freshnessFallback"]) {
         expect(block).not.toContain(`\n        ${retired}:\n`);
      }
   });

   it("lists the rollup codes and none of their former names", () => {
      for (const code of [
         "preaggregate-invalid",
         "preaggregate-unknown-key",
         "preaggregate-unparseable",
         "preaggregate-not-built",
         "preaggregate-not-a-measure",
         "preaggregate-unknown-grain",
         "preaggregate-not-mergeable",
         "preaggregate-join-one-key-repeated",
      ]) {
         expect(API_DOC).not.toContain(`\`${code}\``);
      }
      for (const code of [
         "rollup-not-a-measure",
         "rollup-unknown-grain",
         "rollup-not-mergeable",
         "rollup-join-one-key-repeated",
      ]) {
         expect(API_DOC).toContain(`\`${code}\``);
      }
   });
});
