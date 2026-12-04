// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { DescribeDeadline, DescribeTimeoutError } from "./describe_timeout";

describe("DescribeDeadline", () => {
   it("says what is left, and refuses to issue anything once it has passed", async () => {
      const d = new DescribeDeadline(50);
      expect(d.remaining()).toBeGreaterThan(0);
      expect(d.left("the read")).toBeLessThanOrEqual(50);
      await new Promise((r) => setTimeout(r, 60));
      expect(d.remaining()).toBe(0);
      expect(() => d.left("the read")).toThrow(DescribeTimeoutError);
      expect(() => d.left("the read")).toThrow(
         "the read did not answer within the describe's 50 ms timeout",
      );
   });
});
