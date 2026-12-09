// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT
import { describe, expect, it } from "bun:test";
import { decideReuse, queuePrNumber } from "./test-gate.mjs";

describe("queuePrNumber", () => {
  it("reads the pull request from a merge-queue ref", () => {
    expect(queuePrNumber("gh-readonly-queue/main/pr-2405-82bb0c510e78a9b1ebbef5887b6f66f42d56574c")).toBe(2405);
    expect(queuePrNumber("refs/heads/gh-readonly-queue/main/pr-7-abc123")).toBe(7);
  });

  it("is null for anything else", () => {
    expect(queuePrNumber("main")).toBeNull();
    expect(queuePrNumber("")).toBeNull();
    expect(queuePrNumber(undefined)).toBeNull();
    expect(queuePrNumber("gh-readonly-queue/main/pr-x-abc")).toBeNull();
  });
});

describe("decideReuse", () => {
  const checks = ["Typecheck", "npx test"];
  const green = [
    { name: "Typecheck", status: "completed", conclusion: "success" },
    { name: "npx test", status: "completed", conclusion: "success" },
  ];
  const base = { queueTree: "t1", headTree: "t1", headSha: "a".repeat(40), runs: green, checks };

  it("reuses when the content matches and every check passed on the head", () => {
    expect(decideReuse(base).skip).toBe(true);
  });

  it("runs when the queue's content differs from the head (main moved, or a PR is queued ahead)", () => {
    expect(decideReuse({ ...base, headTree: "t2" }).skip).toBe(false);
  });

  it("runs when a tree could not be read", () => {
    expect(decideReuse({ ...base, queueTree: "" }).skip).toBe(false);
  });

  it("runs when a check failed, is still running, or never ran on the head", () => {
    const failed = [green[0], { name: "npx test", status: "completed", conclusion: "failure" }];
    const running = [green[0], { name: "npx test", status: "in_progress", conclusion: null }];
    expect(decideReuse({ ...base, runs: failed }).skip).toBe(false);
    expect(decideReuse({ ...base, runs: running }).skip).toBe(false);
    expect(decideReuse({ ...base, runs: [green[0]] }).skip).toBe(false);
  });

  it("counts a check by its latest run, the first the API lists", () => {
    const rerunGreen = [
      green[0],
      { name: "npx test", status: "completed", conclusion: "success" },
      { name: "npx test", status: "completed", conclusion: "failure" },
    ];
    expect(decideReuse({ ...base, runs: rerunGreen }).skip).toBe(true);
  });

  it("names what was not green", () => {
    const { reason } = decideReuse({ ...base, runs: [green[0]] });
    expect(reason).toContain("npx test");
  });
});
