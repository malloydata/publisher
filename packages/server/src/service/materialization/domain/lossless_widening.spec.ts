// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { losslessWidening } from "./lossless_widening";

describe("losslessWidening", () => {
   it.each([
      ["INTEGER", "BIGINT", true],
      ["BIGINT", "INTEGER", false],
      ["UINTEGER", "BIGINT", true],
      ["UBIGINT", "BIGINT", false],
      ["BIGINT", "DECIMAL(19,0)", true],
      ["BIGINT", "DECIMAL(18,0)", false],
      // UBIGINT's maximum, 18446744073709551615, has 20 digits.
      ["UBIGINT", "DECIMAL(20,0)", true],
      ["UBIGINT", "DECIMAL(19,0)", false],
      // An unconstrained numeric holds every integer and every decimal
      // exactly, and no bounded decimal holds every value of it.
      ["INTEGER", "numeric", true],
      ["HUGEINT", "numeric", true],
      ["DECIMAL(10,2)", "numeric", true],
      ["numeric", "numeric", true],
      ["numeric", "DECIMAL(38,10)", false],
      ["DOUBLE", "numeric", false],
   ] as const)("%s into %s: %p", (from, to, lossless) => {
      expect(losslessWidening(from, to)).toBe(lossless);
   });
});
