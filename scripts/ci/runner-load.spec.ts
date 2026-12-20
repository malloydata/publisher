// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { readdirSync, readFileSync } from "node:fs";
import path from "node:path";

// The workflow rules that keep runner load down without costing evidence
// (.github/workflows/CONTEXT.md, "Runner load"): a superseded run on main is
// cancelled, but nothing that marks a commit for release or releases one ever
// is; a documentation-only change skips the suites while every required check
// still reports; a draft runs the quick tier only.

const ROOT = path.resolve(import.meta.dir, "..", "..");
const DIR = path.join(ROOT, ".github", "workflows");

type Job = {
  name?: string;
  if?: string;
  uses?: string;
  needs?: string | string[];
  with?: Record<string, unknown>;
  strategy?: { matrix?: Record<string, unknown> };
  concurrency?: { group: string; "cancel-in-progress"?: unknown };
};
type Workflow = {
  name?: string;
  on: Record<string, any>;
  concurrency?: { group: string; "cancel-in-progress"?: unknown };
  jobs: Record<string, Job>;
};

const FILES = readdirSync(DIR).filter((f) => f.endsWith(".yml"));
const load = (file: string) =>
  Bun.YAML.parse(readFileSync(path.join(DIR, file), "utf8")) as Workflow;
const ALL = new Map(FILES.map((f) => [f, load(f)]));
const wf = (file: string) => ALL.get(file)!;

const PR_ONLY = "${{ github.event_name == 'pull_request' }}";
const PR_OR_MAIN =
  "${{ github.event_name == 'pull_request' || (github.event_name == 'push' && github.ref == 'refs/heads/main') }}";
const MAIN_GROUP = "(github.event_name == 'push' && github.ref == 'refs/heads/main' && github.ref)";

/** Run on a push to main, and cancel main's superseded run. None marks a commit. */
const CANCEL_SUPERSEDED_MAIN = [
  "build.yml",
  "connection-integration-tests.yml",
  "image-scan.yml",
  "security-scan.yml",
  "skills-npm.yml",
];
/** Mark a commit for release, or release one: never cancelled by a newer run. */
const NEVER_CANCELLED = ["release-gates.yml", "release-gates-catchup.yml", "release.yml"];

/** Whether a workflow runs on a push to main. */
function pushesMain(w: Workflow): boolean {
  // `on: push` and `on: [push]` run on every branch.
  if (typeof w.on === "string") return w.on === "push";
  if (Array.isArray(w.on)) return w.on.includes("push");
  const push = w.on?.push;
  if (push === undefined) return false;
  const branches: string[] | undefined = push?.branches;
  return branches === undefined || branches.includes("main");
}

/** The local workflows a workflow calls (`uses: ./.github/workflows/x.yml`). */
function called(w: Workflow): string[] {
  return Object.values(w.jobs)
    .map((job) => job.uses ?? "")
    .filter((uses) => uses.startsWith("./.github/workflows/"))
    .map((uses) => path.basename(uses));
}

/** No job of the file cancels (release.yml's `preview`, which only rewrites an issue, aside). */
function expectNoJobCancels(file: string) {
  for (const [id, job] of Object.entries(wf(file).jobs)) {
    const c = job.concurrency;
    if (!c || (file === "release.yml" && c.group === "release-preview"))
      continue;
    expect(`${file} ${id}: ${c["cancel-in-progress"]}`).toBeOneOf([
      `${file} ${id}: undefined`,
      `${file} ${id}: false`,
    ]);
  }
}

describe("superseded runs on main", () => {
  it("classifies every workflow that runs on a push to main", () => {
    const pushing = FILES.filter((f) => pushesMain(wf(f))).sort();
    // release-gates-catchup.yml runs on a schedule, not a push
    const classified = [...CANCEL_SUPERSEDED_MAIN, ...NEVER_CANCELLED].filter(
      (f) => f !== "release-gates-catchup.yml",
    );
    expect(pushing).toEqual(classified.sort());
  });

  it.each(CANCEL_SUPERSEDED_MAIN)(
    "%s cancels a pull request's and main's superseded runs, and keys every other event on its run id",
    (file) => {
      const { concurrency } = wf(file);
      expect(concurrency!["cancel-in-progress"]).toBe(PR_OR_MAIN);
      const group = concurrency!.group.replace(/\s+/g, " ");
      expect(group).toContain(MAIN_GROUP);
      expect(group).toMatch(/\|\| github\.run_id \}\}$/);
    },
  );

  it.each(NEVER_CANCELLED)("%s never cancels a run of its own", (file) => {
    expect(wf(file).concurrency!["cancel-in-progress"]).toBe(false);
    expectNoJobCancels(file);
  });

  it("produces no release mark from a workflow it cancels", () => {
    // The marks are posted by release-gates.yml alone (its `mark` job).
    for (const file of CANCEL_SUPERSEDED_MAIN) {
      expect(readFileSync(path.join(DIR, file), "utf8")).not.toMatch(
        /publisher\/(cross-platform|main-thread|upgrade)/,
      );
    }
  });

  it("never lets a workflow the gates call cancel itself outside a pull request", () => {
    const gates = called(wf("release-gates.yml"));
    expect(gates).toEqual(
      expect.arrayContaining([
        "cross-platform-tests.yml",
        "main-thread-regression.yml",
        "upgrade-test.yml",
      ]),
    );
    for (const file of gates) {
      const cancel = wf(file).concurrency?.["cancel-in-progress"];
      expect([undefined, false, PR_ONLY]).toContain(cancel);
      // A job's group is evaluated in the gates' push-to-main context.
      expectNoJobCancels(file);
    }
  });

  it("cancels nothing but a pull request's or main's superseded run, anywhere", () => {
    for (const [file, w] of ALL) {
      const levels = [w.concurrency, ...Object.values(w.jobs).map((j) => j.concurrency)];
      for (const c of levels) {
        if (!c || c["cancel-in-progress"] === undefined || c["cancel-in-progress"] === false)
          continue;
        // release.yml's `preview` rewrites the Next release issue: only main's newest state matters.
        if (file === "release.yml" && c.group === "release-preview") continue;
        expect(`${file}: ${c["cancel-in-progress"]}`).toBeOneOf([
          `${file}: ${PR_ONLY}`,
          `${file}: ${PR_OR_MAIN}`,
        ]);
      }
    }
  });

  it("reruns a lost-runner push run only while it is the newest on its branch", () => {
    const rerun = readFileSync(path.join(DIR, "rerun-preempted.yml"), "utf8");
    expect(rerun).toContain('if [ "$EVENT" = "push" ] && [ "$IS_GATE" != "true" ]; then');
    expect(rerun).toContain("runs?branch=$HEAD_BRANCH&event=push&per_page=1");
  });
});
