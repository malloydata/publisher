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
      "actionlint.yml",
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

  it("runs the platform suites on a release-branch push only when the shared rule matches its diff", () => {
    expect(reaches(on("cross-platform-nightly.yml").push, "release/**")).toBe(
      true,
    );
    const jobs = doc("cross-platform-nightly.yml").jobs;
    const script = jobs.push_select.steps!.map((s) => s.run ?? "").join("\n");
    // One matcher for both lanes (docs/process-decisions.md, 2026-12-21).
    expect(script).toContain('node scripts/ci/cross-platform-match.mjs --git "${BASE:-$BEFORE}" "$HEAD_SHA"');
    // Coalesced runs: the diff starts at the last push run that was not dropped.
    expect(script).toContain('select(.databaseId != $RUN_ID and .conclusion != \\"cancelled\\")');
    expect(jobs.cross_platform_test.if).toContain(
      "github.event_name == 'push' && needs.push_select.outputs.match == 'true'",
    );
  });

  it("starts the platform suites on a ready PR's push, beside Linux CI, when the rule matches or a person labelled it", () => {
    const wf = doc("cross-platform-nightly.yml");
    expect(on("cross-platform-nightly.yml").pull_request.types).not.toContain("labeled");
    const select = wf.jobs.select;
    expect(String(select.if)).toContain("!github.event.pull_request.draft");
    // Every ready PR is matched, labelled or not: the label does not gate the run.
    expect(String(select.if)).not.toContain("labels");
    const cond = String(wf.jobs.cross_platform_test.if).replace(/\s+/g, " ");
    expect(cond).toContain(
      "github.event_name == 'pull_request' && needs.select.result == 'success' && ( needs.select.outputs.match == 'true' || contains(github.event.pull_request.labels.*.name, 'cross-platform'))",
    );
    // The label is display only: a person's removal opts nothing out.
    expect(JSON.stringify(select.steps)).not.toContain("unlabeled");
  });

  it("dispatches the nightly platform suites on each open release branch", () => {
    expect(on("cross-platform-nightly.yml").schedule).toBeDefined();
    const jobs = doc("cross-platform-nightly.yml").jobs;
    const script = jobs.release_branches
      .steps!.map((s) => s.run ?? "")
      .join("\n");
    // Off until the repository variable turns it on.
    expect(jobs.release_branches.if).toBe(
      "github.event_name == 'schedule' && vars.NIGHTLY_CROSS_PLATFORM == 'true'",
    );
    expect(script).toContain("^release/[0-9]+[.][0-9]+$");
    expect(script).toContain("gh workflow run cross-platform-nightly.yml");
    // Only a tip with no platform run that ran since it changed: a cancelled,
    // timed-out or never-started run is dispatched again.
    expect(script).toContain(
      '[.check_runs[] | select(.status != "completed" or .conclusion == "success" or .conclusion == "failure" or .conclusion == "neutral")] | length',
    );
    // The schedule never runs the suite itself (on main).
    expect(jobs.cross_platform_test.if).not.toContain("schedule");
    expect(jobs.cross_platform_test.if).toContain(
      "github.event_name == 'workflow_dispatch'",
    );
  });
});
