// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { readdirSync, readFileSync } from "node:fs";
import path from "node:path";

// CI for release branches (docs/release-process.md, "What runs where"): a PR
// into release/<minor> runs no CI (its independent reviewer's clean local run
// stands in, and DCO is a GitHub App), while every push to release/<minor>, one
// per merge, runs what a push to main runs plus the Playwright suite and is
// never cancelled, so the branch watcher can map a red run to its merge. The
// nightly macOS and Windows suites run on each open release branch's tip.

const WORKFLOWS = path.resolve(
  import.meta.dir,
  "..",
  "..",
  ".github",
  "workflows",
);
type Trigger = { branches?: string[]; "branches-ignore"?: string[] } | null;
const on = (file: string): Record<string, Trigger> => {
  const doc = Bun.YAML.parse(
    readFileSync(path.join(WORKFLOWS, file), "utf8"),
  ) as Record<string, unknown>;
  return (doc.on ?? doc["true"]) as Record<string, Trigger>;
};

/** Whether a branch filter lets `branch` through (`release/**` stands for any release branch). */
const reaches = (trigger: Trigger | undefined, branch: string) => {
  if (trigger === undefined) return false;
  if (trigger === null || (!trigger.branches && !trigger["branches-ignore"]))
    return true;
  if (trigger.branches) return trigger.branches.includes(branch);
  return !trigger["branches-ignore"]!.includes(branch);
};

// The workflows whose push run tests each merge into a release branch.
const BRANCH_RUNS = [
  "build.yml",
  "app-playwright.yml",
  "security-scan.yml",
  "image-scan.yml",
];
const doc = (file: string) =>
  Bun.YAML.parse(readFileSync(path.join(WORKFLOWS, file), "utf8")) as {
    concurrency?: { group: string; "cancel-in-progress": string | boolean };
    jobs: Record<string, { if?: string; steps?: { run?: string }[] }>;
  };

describe("release branch CI", () => {
  it.each(BRANCH_RUNS)("%s runs on a push to a release branch", (file) => {
    expect(reaches(on(file).push, "release/**")).toBe(true);
  });

  it.each(BRANCH_RUNS)(
    "%s runs nothing on a PR into a release branch",
    (file) => {
      expect(reaches(on(file).pull_request, "release/**")).toBe(false);
    },
  );

  // What still reaches a PR into a release branch is advisory: no merge waits
  // on it (merge-when-green.mjs reads only DCO there). The Release check is a
  // title lint; the rest are path-filtered suites that run on no push to a
  // release branch, so dropping them from the PR would drop them altogether.
  it("only the advisory workflows reach a PR into a release branch", () => {
    const reached = readdirSync(WORKFLOWS)
      .filter((f) => /\.ya?ml$/.test(f))
      .filter((f) => reaches(on(f)?.pull_request, "release/**"))
      .sort();
    expect(reached).toEqual([
      "connection-integration-tests.yml",
      "cross-platform-nightly.yml",
      "main-thread-regression.yml",
      "release-check.yml",
      "skills-npm.yml",
      "store-migrations.yml",
      "warehouse-conformance.yml",
    ]);
  });

  it.each([...BRANCH_RUNS, "cross-platform-nightly.yml"])(
    "%s coalesces a release branch's push runs into one group per branch",
    (file) => {
      // One running run and the newest waiting push: every merge is covered by a run.
      expect(doc(file).concurrency!.group).toContain(
        "(github.event_name == 'push' && startsWith(github.ref, 'refs/heads/release/') && github.ref)",
      );
    },
  );

  it.each(BRANCH_RUNS)("%s never cancels a run on a release branch", (file) => {
    const c = doc(file).concurrency!;
    // Cancelling is only for a pull request, or a push to main.
    expect(String(c["cancel-in-progress"])).not.toContain("release/");
    expect(String(c["cancel-in-progress"])).toMatch(
      /^\$\{\{ github\.event_name == 'pull_request'( \|\| \(github\.event_name == 'push' && github\.ref == 'refs\/heads\/main'\))? \}\}$/,
    );
  });

  it("runs the platform suites on a release-branch push only when its diff is path- or OS-sensitive", () => {
    expect(reaches(on("cross-platform-nightly.yml").push, "release/**")).toBe(
      true,
    );
    const jobs = doc("cross-platform-nightly.yml").jobs;
    const script = jobs.os_sensitive.steps!.map((s) => s.run ?? "").join("\n");
    expect(script).toContain("scripts/ci/os-sensitive.mjs");
    // Coalesced runs: the diff starts at the last push run that was not dropped.
    expect(script).toContain(
      'select(.databaseId != $RUN_ID and .conclusion != \\"cancelled\\")',
    );
    expect(script).toContain('"${BASE:-$BEFORE}"');
    expect(jobs.cross_platform_test.if).toContain(
      "github.event_name == 'push' && needs.os_sensitive.outputs.sensitive == 'true'",
    );
  });

  it("runs on no schedule: a release branch's tip is gated by release-gates.yml", () => {
    expect(on("cross-platform-nightly.yml").schedule).toBeUndefined();
    const jobs = doc("cross-platform-nightly.yml").jobs;
    expect(jobs.release_branches).toBeUndefined();
    expect(jobs.cross_platform_test.if).not.toContain("schedule");
    expect(jobs.cross_platform_test.if).toContain(
      "github.event_name == 'workflow_dispatch'",
    );
  });
});
