// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it, spyOn } from "bun:test";
import { readFileSync } from "fs";
import * as path from "path";

import { logger } from "../../../logger";
import type { PlanDiagnostic } from "../domain/plan_diagnostic";
import { PLAN_FINDING_CODES } from "../domain/plan_diagnostic";
import { reportPlanDiagnostics } from "../run/run_telemetry";
import {
   collectPlanDiagnostics,
   observeUnscopedPlanDiagnostics,
   reportPlanDiagnostic,
} from "./plan_diagnostics";

describe("plan diagnostics", () => {
   it("collects what a derivation reports, across awaits, into the caller's list", async () => {
      const into: PlanDiagnostic[] = [];
      const value = await collectPlanDiagnostics(into, async () => {
         reportPlanDiagnostic("warn", "connection_unresolved", "first", {
            connectionName: "a",
         });
         await new Promise((resolve) => setTimeout(resolve, 1));
         reportPlanDiagnostic(
            "debug",
            "persist_annotation_unparseable",
            "second",
            {},
         );
         return 7;
      });
      expect(value).toBe(7);
      expect(into).toEqual([
         {
            code: "connection_unresolved",
            level: "warn",
            message: "first",
            fields: { connectionName: "a" },
         },
         {
            code: "persist_annotation_unparseable",
            level: "debug",
            message: "second",
            fields: {},
         },
      ]);
   });

   it("keeps a thrown derivation's findings", () => {
      const into: PlanDiagnostic[] = [];
      expect(() =>
         collectPlanDiagnostics(into, () => {
            reportPlanDiagnostic("error", "companion_failed", "boom", {});
            throw new Error("derivation failed");
         }),
      ).toThrow("derivation failed");
      expect(into.map((d) => d.code)).toEqual(["companion_failed"]);
   });

   it("keeps two concurrent derivations' findings apart", async () => {
      const a: PlanDiagnostic[] = [];
      const b: PlanDiagnostic[] = [];
      const derive = (into: PlanDiagnostic[], name: string) =>
         collectPlanDiagnostics(into, async () => {
            await new Promise((resolve) => setTimeout(resolve, 1));
            reportPlanDiagnostic("warn", "connection_unresolved", name, {});
         });
      await Promise.all([derive(a, "a"), derive(b, "b")]);
      expect(a.map((d) => d.message)).toEqual(["a"]);
      expect(b.map((d) => d.message)).toEqual(["b"]);
   });

   it("hands a finding reported outside any derivation to the observer", () => {
      const seen: PlanDiagnostic[] = [];
      // run_plan.ts installs the production observer; it is put back.
      const previous = observeUnscopedPlanDiagnostics((d) => seen.push(d));
      try {
         reportPlanDiagnostic("warn", "persist_columns_underived", "loose", {
            sourceID: "s",
         });
      } finally {
         if (previous) observeUnscopedPlanDiagnostics(previous);
      }
      expect(seen.map((d) => d.code)).toEqual(["persist_columns_underived"]);
   });

   it("logs each finding at its level with its message, fields and the package's name", () => {
      const warn = spyOn(logger, "warn").mockImplementation(() => logger);
      const info = spyOn(logger, "info").mockImplementation(() => logger);
      try {
         reportPlanDiagnostics(
            [
               {
                  code: "connection_digest_skipped",
                  level: "warn",
                  message:
                     "Skipping connection digest; connection did not resolve",
                  fields: { connectionName: "gone" },
               },
               {
                  code: "grain_join_unchecked",
                  level: "info",
                  message: "unchecked",
                  fields: { rollup: "r" },
               },
            ],
            "pkg",
         );
         expect(warn.mock.calls as unknown[][]).toEqual([
            [
               "Skipping connection digest; connection did not resolve",
               { packageName: "pkg", connectionName: "gone" },
            ],
         ]);
         expect(info.mock.calls as unknown[][]).toEqual([
            ["unchecked", { packageName: "pkg", rollup: "r" }],
         ]);
      } finally {
         warn.mockRestore();
         info.mockRestore();
      }
   });

   it("lists each code once, and the configuration reference lists every one", () => {
      expect(new Set(PLAN_FINDING_CODES).size).toBe(PLAN_FINDING_CODES.length);
      const reference = readFileSync(
         path.join(__dirname, "../../../../../../docs/configuration.md"),
         "utf8",
      );
      const row = reference
         .split(/\r?\n/)
         .find((line) =>
            line.includes(
               "`publisher_materialization_plan_findings_total{code}`",
            ),
         );
      expect(row).toBeDefined();
      for (const code of PLAN_FINDING_CODES)
         expect(row).toContain(`\`${code}\``);
   });
});
