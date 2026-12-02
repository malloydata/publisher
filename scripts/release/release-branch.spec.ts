// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { releaseBranchFor } from "./release-branch.mjs";

const TAGS = [
  "v0.18.9",
  "v0.18.10",
  "v0.19.0",
  "v0.19.4",
  "v0.20.0",
  "v0.20.1",
];

describe("releaseBranchFor", () => {
  it("branches the previous line from its newest tag", () => {
    expect(releaseBranchFor("0.19", TAGS)).toEqual({
      branch: "release/0.19.x",
      tag: "v0.19.4",
    });
  });

  it("refuses the current line, which releases from main", () => {
    expect(() => releaseBranchFor("0.20", TAGS)).toThrow("current line");
  });

  it("refuses a line older than the previous one, and a line that is not one", () => {
    expect(() => releaseBranchFor("0.18", TAGS)).toThrow(
      "previous line (0.19)",
    );
    expect(() => releaseBranchFor("1.x", TAGS)).toThrow("not a 0.N line");
    expect(() => releaseBranchFor(undefined, TAGS)).toThrow("not a 0.N line");
  });
});
