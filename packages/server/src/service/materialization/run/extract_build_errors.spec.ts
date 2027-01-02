// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A build of an extract over a stored source whose routed query governance
 * refused (`QueryGovernor.governBuild`, rule K-1): reported under the
 * planner's finding code for the same refusal, `extract-caller-dependent`,
 * and never retried.
 */

import { describe, expect, it } from "bun:test";
import type { ExtractBuildOrder } from "../domain/extract_generation";
import {
   ExtractBuildRefusedError,
   ExtractCallerDependentError,
   extractFailureOf,
} from "./extract_build_errors";

const order = {
   generation: 3,
   table: "credible.e__g3",
   instruction: { materializedTableId: "mt-1" },
   planned: {
      sourceEntityId: "e-address",
      queryName: "e",
      target: "credible.e",
      address: "e-address",
      modelPath: "m.malloy",
      line: 4,
      targetKind: "query",
      connection: "credible",
      table: "e",
      originConnection: "duckdb",
      destination: { name: "lake" },
   },
} as unknown as ExtractBuildOrder;

describe("an extract build governance refused", () => {
   it("is a refusal, reported as extract-caller-dependent, and never retried", () => {
      const error = new ExtractCallerDependentError(
         "gated carries a gate (#(access_filter) or #(authorize)), and a build has no caller to decide it for",
      );
      expect(error).toBeInstanceOf(ExtractBuildRefusedError);
      const failure = extractFailureOf(order, error);
      expect(failure.retryable).toBe(false);
      expect(failure.code).toBe("extract_finding");
      expect(failure.extractFinding?.code).toBe("extract-caller-dependent");
      expect(failure.reason).toContain("carries a gate");
   });
});

describe("an extract build that hits a DuckDB INTERNAL or FATAL error", () => {
   it("records fixed words, not DuckDB's text, which can quote a value or a path", () => {
      const raw =
         "INTERNAL Error: Attempted to access index 9 near 'patient=Jane Roe' in /srv/data/acme/claims.parquet";
      for (const error of [
         new Error(raw),
         new Error("copy failed", { cause: new Error(raw) }),
      ]) {
         const failure = extractFailureOf(order, error);
         expect(failure.reason).toStartWith(
            "extract credible.e generation 3: INTERNAL Error: ",
         );
         expect(failure.reason).toContain("its text is withheld");
         expect(JSON.stringify(failure)).not.toMatch(/Jane Roe|acme|claims/);
      }
   });

   it("keeps any other error's text", () => {
      expect(
         extractFailureOf(order, new Error("Binder Error: column x not found"))
            .reason,
      ).toBe(
         "extract credible.e generation 3: Binder Error: column x not found",
      );
   });

   it("keeps no credential of it", () => {
      expect(
         extractFailureOf(
            order,
            new Error("IO Error: no answer from postgres://u:FAKEPW9@h/db"),
         ).reason,
      ).toBe(
         "extract credible.e generation 3: IO Error: no answer from postgres://u:***@h/db",
      );
   });
});

describe("an extract whose origin lacks the BigQuery dataset in the job's location", () => {
   it("is not retried, since the same read fails the same way; a missing table still is", () => {
      const missingDataset = new Error(
         "Not found: Dataset p:d was not found in location US",
      );
      for (const error of [
         missingDataset,
         new Error("origin read failed", { cause: missingDataset }),
      ]) {
         expect(extractFailureOf(order, error).retryable).toBe(false);
      }
      // An earlier build may make the table.
      expect(
         extractFailureOf(
            order,
            new Error("Not found: Table p:d.t was not found in location US"),
         ).retryable,
      ).toBe(true);
   });
});
