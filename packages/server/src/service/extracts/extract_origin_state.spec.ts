// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import fs from "fs";
import path from "path";
import { parse } from "yaml";
import type { components } from "../../api";
import type { ExtractFindingCode } from "./extract_findings";
import {
   LOAD_CODE_SUBJECTS,
   NEVER_AT_LOAD,
   ORIGIN_STATE_CODES,
   loadOutcome,
   originStateVerdict,
   subjectOf,
} from "./extract_origin_state";

const SERVER_SRC = path.resolve(import.meta.dir, "../..");

type ExtractFinding = components["schemas"]["ExtractFinding"];

const finding = (code: ExtractFindingCode): ExtractFinding => ({
   code,
   severity: "error",
   location: { queryName: "q", column: "c" },
   message: `q.c: ${code}`,
   why: "why",
   fix: [],
});

describe("originStateVerdict (settled 29)", () => {
   it("names exactly the contract's seven load-time origin-state codes", () => {
      expect([...ORIGIN_STATE_CODES].sort()).toEqual([
         "extract-collation-unacknowledged",
         "extract-collation-unsupported",
         "extract-numeric-unconstrained",
         "extract-origin-incompatible",
         "extract-origin-unreachable",
         "extract-type-unmapped",
         "extract-watermark-unsupported",
      ]);
   });

   it("keeps an extract with a bound generation serving it, with a warning naming the finding", () => {
      for (const code of ORIGIN_STATE_CODES) {
         expect(originStateVerdict(finding(code), true)).toEqual({
            state: "bound",
            finding: finding(code),
            warning: `[${code}] q.c: ${code}: it keeps serving the generation it has for now; until this is fixed a build may not replace it, and a standalone run of every source may leave it refused (docs/extracts.md, "Findings")`,
         });
         expect(originStateVerdict(finding(code), false).state).toBe("refused");
      }
   });

   it("refuses on any other finding, whatever is bound", () => {
      expect(
         originStateVerdict(finding("extract-origin-unsupported"), true),
      ).toEqual({
         state: "refused",
         finding: finding("extract-origin-unsupported"),
      });
      // A build failure is never a load finding.
      expect(ORIGIN_STATE_CODES.has("extract-precision-lost")).toBe(false);
   });
});

describe("loadOutcome: the extract outcome rule, decided at load", () => {
   const AUTHOR: ExtractFindingCode[] = [
      "extract-caller-dependent",
      "extract-key-not-output",
      "extract-table-unqualified",
      "extract-file-outside-package",
      "extract-connection-identity-incomplete",
      "extract-origin-unsupported",
   ];
   const ORIGIN: ExtractFindingCode[] = [
      "extract-type-unmapped",
      "extract-numeric-unconstrained",
      "extract-collation-unacknowledged",
      "extract-collation-unsupported",
      "extract-watermark-unsupported",
      "extract-origin-incompatible",
   ];

   it("fails the load for an author or configuration finding, whatever is bound", () => {
      for (const code of AUTHOR) {
         expect([code, loadOutcome(finding(code), false)]).toEqual([
            code,
            "fails_load",
         ]);
         expect([code, loadOutcome(finding(code), true)]).toEqual([
            code,
            "fails_load",
         ]);
      }
   });

   it("refuses an origin-state finding's extract alone with no generation bound, and holds with one", () => {
      for (const code of ORIGIN) {
         expect([code, loadOutcome(finding(code), false)]).toEqual([
            code,
            "refused",
         ]);
         expect([code, loadOutcome(finding(code), true)]).toEqual([
            code,
            "holds",
         ]);
      }
   });

   it("fails the load for every code about the author's text or the configuration, whatever is bound", () => {
      for (const code of [
         "extract-not-query",
         "extract-bad-value",
         "extract-misplaced",
         "extract-destination-unconfigured",
         "extract-origin-unconfigured",
      ]) {
         expect([code, subjectOf(code)]).toEqual([code, "text"]);
         for (const bound of [false, true]) {
            expect([code, loadOutcome({ code, message: "m" }, bound)]).toEqual([
               code,
               "fails_load",
            ]);
         }
      }
   });

   it("never fails the load for an origin that cannot be reached: refused alone, or held", () => {
      const f = finding("extract-origin-unreachable");
      expect(loadOutcome(f, false)).toBe("refused");
      expect(loadOutcome(f, true)).toBe("holds");
   });

   it("decides no code it does not classify", () => {
      expect(() =>
         loadOutcome({ code: "extract-new-thing", message: "m" }, true),
      ).toThrow("extract finding code extract-new-thing is not classified");
   });
});

describe("every extract code is classified", () => {
   const classified = new Set<string>([
      ...Object.keys(LOAD_CODE_SUBJECTS),
      ...NEVER_AT_LOAD,
   ]);

   it("classifies each code no more than once", () => {
      expect(
         Object.keys(LOAD_CODE_SUBJECTS).filter((c) =>
            (NEVER_AT_LOAD as readonly string[]).includes(c),
         ),
      ).toEqual([]);
   });

   it("classifies every ExtractFindingCode the API declares", () => {
      const spec = parse(
         fs.readFileSync(
            path.join(SERVER_SRC, "../../../api-doc.yaml"),
            "utf8",
         ),
      ) as {
         components: { schemas: { ExtractFindingCode: { enum: string[] } } };
      };
      const codes = spec.components.schemas.ExtractFindingCode.enum;
      expect(codes.filter((c) => !classified.has(c))).toEqual([]);
   });

   it("classifies every extract code the server's source writes", () => {
      // A code is written as a double-quoted literal; `extract-zip` is a
      // package name, not a code.
      const found = new Set<string>();
      const walk = (dir: string) => {
         for (const entry of fs.readdirSync(dir, { withFileTypes: true })) {
            const full = path.join(dir, entry.name);
            if (entry.isDirectory()) walk(full);
            else if (
               entry.name.endsWith(".ts") &&
               !entry.name.endsWith(".spec.ts") &&
               entry.name !== "api.ts"
            ) {
               let text = fs.readFileSync(full, "utf8");
               // A deprecation register row's id (`id: "extract-generation"`)
               // names the row, not a code.
               if (full.endsWith(path.join("deprecations", "registry.ts"))) {
                  text = text.replace(/^\s*id: ".*$/gm, "");
               }
               for (const m of text.matchAll(
                  /"(extract-[a-z]+(?:-[a-z]+)*)"/g,
               )) {
                  found.add(m[1]);
               }
            }
         }
      };
      walk(SERVER_SRC);
      found.delete("extract-zip");
      expect(found.size).toBeGreaterThan(20);
      expect([...found].filter((c) => !classified.has(c)).sort()).toEqual([]);
   });
});
