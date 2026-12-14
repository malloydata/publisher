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
