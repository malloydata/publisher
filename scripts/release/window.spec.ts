// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { windowStep } from "./window.mjs";

describe("windowStep", () => {
  const dueOn = "2027-01-20T08:00:00Z";

  it("waits until a week out", () => {
    expect(
      windowStep({ dueOn, today: "2027-01-12", branchExists: false }),
    ).toBe("wait");
  });

  it("branches a week out, then keeps the branch in sync", () => {
    expect(
      windowStep({ dueOn, today: "2027-01-13", branchExists: false }),
    ).toBe("branch");
    expect(windowStep({ dueOn, today: "2027-01-15", branchExists: true })).toBe(
      "sync",
    );
  });

  it("lands the window on its due date", () => {
    expect(windowStep({ dueOn, today: "2027-01-20", branchExists: true })).toBe(
      "land",
    );
  });
});
