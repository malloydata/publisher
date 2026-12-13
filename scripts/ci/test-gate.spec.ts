// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT
import { describe, expect, it } from "bun:test";
import {
  decideReuse,
  EVIDENCE_JOB,
  EVIDENCE_STEP,
  newestRun,
  oneLine,
  queuePrNumber,
  workflowPath,
} from "./test-gate.mjs";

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

describe("workflowPath", () => {
  it("reads the workflow file from github.workflow_ref", () => {
    expect(workflowPath("malloydata/publisher/.github/workflows/build.yml@refs/heads/gh-readonly-queue/main/pr-1-abc")).toBe(
      ".github/workflows/build.yml",
    );
  });
});

describe("newestRun", () => {
  const runs = [
    { id: 3, event: "push", path: ".github/workflows/build.yml" },
    { id: 2, event: "pull_request", path: ".github/workflows/app-playwright.yml" },
    { id: 1, event: "pull_request", path: ".github/workflows/build.yml" },
    { id: 0, event: "pull_request", path: ".github/workflows/build.yml" },
  ];

  it("takes this workflow's newest pull_request run", () => {
    expect(newestRun(runs, ".github/workflows/build.yml")?.id).toBe(1);
    expect(newestRun(runs, ".github/workflows/app-playwright.yml")?.id).toBe(2);
  });

  it("is null when this workflow has no pull_request run at the head", () => {
    expect(newestRun(runs, ".github/workflows/other.yml")).toBeNull();
  });
});

describe("decideReuse", () => {
  const checks = ["Typecheck", "npx test"];
  const gate = (conclusion: string | null) => ({
    name: EVIDENCE_JOB,
    conclusion: "success",
    steps: [{ name: EVIDENCE_STEP, conclusion }],
  });
  const green = [
    { name: "Typecheck", conclusion: "success" },
    { name: "npx test", conclusion: "success" },
  ];
  const base = {
    queueTree: "t1",
    headTree: "t1",
    headSha: "a".repeat(40),
    run: { id: 42 },
    jobs: [gate("success"), ...green],
    checks,
  };

  it("reuses when the content matches and every named job passed in the run", () => {
    expect(decideReuse(base).skip).toBe(true);
  });

  it("runs when the queue's content differs from the head", () => {
    expect(decideReuse({ ...base, headTree: "t2" }).skip).toBe(false);
  });

  it("runs when a tree could not be read", () => {
    expect(decideReuse({ ...base, queueTree: "" }).skip).toBe(false);
  });

  it("runs when this workflow has no pull_request run at the head", () => {
    expect(decideReuse({ ...base, run: null, jobs: [] }).skip).toBe(false);
  });

  it("runs when the run did not test the head's own tree (it merged in a base commit the head lacked)", () => {
    expect(decideReuse({ ...base, jobs: [gate("skipped"), ...green] }).skip).toBe(false);
    expect(decideReuse({ ...base, jobs: [{ name: EVIDENCE_JOB, conclusion: "success", steps: [] }, ...green] }).skip).toBe(false);
    expect(decideReuse({ ...base, jobs: green }).skip).toBe(false);
    expect(decideReuse({ ...base, jobs: [gate("skipped"), ...green] }).reason).toContain("head's own tree");
  });

  it("runs when a named job failed, was skipped, is still running, or is missing", () => {
    const failed = [gate("success"), green[0], { name: "npx test", conclusion: "failure" }];
    const skipped = [gate("success"), { name: "Typecheck", conclusion: "skipped" }, green[1]];
    const running = [gate("success"), green[0], { name: "npx test", conclusion: null }];
    expect(decideReuse({ ...base, jobs: failed }).skip).toBe(false);
    expect(decideReuse({ ...base, jobs: skipped }).skip).toBe(false);
    expect(decideReuse({ ...base, jobs: running }).skip).toBe(false);
    expect(decideReuse({ ...base, jobs: [gate("success"), green[0]] }).skip).toBe(false);
  });

  it("names what was not green", () => {
    const { reason } = decideReuse({ ...base, jobs: [gate("success"), green[0]] });
    expect(reason).toContain("npx test");
  });
});

describe("oneLine", () => {
  it("flattens a multi-line error so it can be written as a step output", () => {
    expect(oneLine("fatal: bad object\n  error: could not fetch\r\n")).toBe(
      "fatal: bad object error: could not fetch",
    );
  });
});
