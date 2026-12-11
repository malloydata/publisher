// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { MAX_STATEMENT_TIMEOUT_MS, statementTimeoutFor } from "./timeouts";

describe("a query's statement timeout", () => {
   it.each([
      [300_000, 270_000],
      [1_200_000, 1_170_000],
      [60_000, 30_000],
      [40_000, 20_000],
      [10_000, 5_000],
      [1_500, 1_000],
      [500, 500],
      [0, 0],
   ])("is %i ms less its margin: %i ms", (query, statement) => {
      expect(statementTimeoutFor(query)).toBe(statement);
   });

   it("is never more than Postgres accepts", () => {
      expect(statementTimeoutFor(10 * MAX_STATEMENT_TIMEOUT_MS)).toBe(
         MAX_STATEMENT_TIMEOUT_MS,
      );
   });
});
