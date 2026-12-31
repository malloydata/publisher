#!/usr/bin/env node
// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Prints the commit a release-branch push compares with to decide whether to
// run the Windows suites (cross-platform-nightly.yml, push_select): that of the
// last push run that passed, by the branch watcher's rule, so whatever its Mac
// jobs did, if it had any, does not count. The base says nothing about macOS. Prints
// an empty line when there is none or GitHub cannot be read, and the suites then run.
//
//   platform-base.mjs <release/x.y> <this run's id>

import process from "node:process";
import { fileURLToPath } from "node:url";
import { branchApi, defaultGh, windowsPassed } from "./branch-watch.mjs";

const WORKFLOW = "cross-platform-nightly.yml";

/**
 * The base commit, or "" for none. `runs` are the workflow's push runs on the
 * branch, newest first; `jobsOf(run)` reads the jobs of all a run's attempts.
 */
export function platformBase(runs, jobsOf) {
  const passed = runs.find(
    (r) =>
      (r.status === "completed" && r.conclusion === "success") ||
      windowsPassed(jobsOf(r.run)),
  );
  return passed?.sha ?? "";
}

/** The base for `branch`, leaving out the run that asks. */
export function readPlatformBase(branch, self, gh = defaultGh) {
  const rows = String(
    gh([
      "api",
      `repos/{owner}/{repo}/actions/workflows/${WORKFLOW}/runs?branch=${encodeURIComponent(branch)}&event=push&per_page=100`,
      "--jq",
      ".workflow_runs[] | {sha: .head_sha, run: .id, status, conclusion} | tojson",
    ]),
  )
    .split("\n")
    .filter(Boolean)
    .map((l) => JSON.parse(l))
    .filter((r) => String(r.run) !== String(self));
  return platformBase(rows, branchApi(gh).jobs);
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const [branch, self] = process.argv.slice(2);
  let base = "";
  try {
    base = readPlatformBase(branch, self);
  } catch (error) {
    console.error(`no base, so the suites run: ${error.message}`);
  }
  console.log(base);
}
