// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A load's diagnostics are mapped string by string, never through their
 * serialized JSON: a mapped name holding a quote, a backslash or a `$`
 * pattern keeps every diagnostic whole.
 */

import { describe, expect, it } from "bun:test";
import {
   withDiagnosticNamesMapped,
   type LoadPackageOutcome,
} from "./package_load_pool";

describe("a load's diagnostic names", () => {
   it("maps every string of each model's problems and compile error, keeping their structure", () => {
      const odd = 'b"$&s\\.v$1"x';
      const outcome = {
         packageMetadata: {},
         models: [
            {
               modelPath: "m.malloy",
               problems: [
                  {
                     message: "undefined 'GEN'",
                     severity: "error",
                     at: { url: "internal://m.malloy", range: { start: 1 } },
                  },
               ],
               compilationError: {
                  message: "Error: GEN",
                  malloyProblems: [{ message: "GEN here" }],
               },
            },
         ],
      } as unknown as LoadPackageOutcome;
      const mapped = withDiagnosticNamesMapped(outcome, (text) =>
         text.replaceAll("GEN", () => odd),
      );
      const [model] = mapped.models as unknown as {
         problems: { message: string; at: unknown }[];
         compilationError: {
            message: string;
            malloyProblems: { message: string }[];
         };
      }[];
      expect(model.problems[0].message).toBe(`undefined '${odd}'`);
      expect(model.problems[0].at).toEqual({
         url: "internal://m.malloy",
         range: { start: 1 },
      });
      expect(model.compilationError.message).toBe(`Error: ${odd}`);
      expect(model.compilationError.malloyProblems[0].message).toBe(
         `${odd} here`,
      );
   });
});
