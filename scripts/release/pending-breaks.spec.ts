// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The pending-breaks registry, held to its two rules on this repository, plus
// the rules themselves on made-up inputs.

import { describe, expect, it } from "bun:test";
import path from "node:path";
import {
  findMarkers,
  reached,
  readRegistry,
  registryProblems,
} from "./pending-breaks.mjs";

const ROOT = path.join(import.meta.dir, "..", "..");

describe("this repository's pending-breaks.json", () => {
  it("holds: every entry has a marker, and every marker an entry", () => {
    const entries = readRegistry(path.join(ROOT, "pending-breaks.json"));
    const markers = findMarkers(ROOT);
    expect(registryProblems(entries, markers)).toEqual([]);
  });
});

describe("registryProblems", () => {
  const entry = {
    id: "include-all-default",
    breaksIn: "0.20",
    summary: "includeAll defaults to true",
    adopt: "Set behaviors.include-all-default",
    tracking: "https://github.com/malloydata/publisher/issues/1",
  };
  const marked = new Map([
    ["include-all-default", ["packages/server/src/a.ts"]],
  ]);

  it("passes an entry with a marker", () => {
    expect(registryProblems([entry], marked)).toEqual([]);
  });

  it("fails an entry with no marker, and a marker with no entry", () => {
    expect(registryProblems([entry], new Map())).toHaveLength(1);
    expect(registryProblems([], marked)).toHaveLength(1);
  });
});

describe("reached", () => {
  it("compares a version with a 0.N line", () => {
    expect(reached("0.19.9", "0.20")).toBe(false);
    expect(reached("0.20.0", "0.20")).toBe(true);
    expect(reached("1.1.0", "0.20")).toBe(true);
  });
});
