#!/usr/bin/env node
// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Prints the commit a release-branch push compares with to decide whether to
// run the macOS and Windows suites (cross-platform-nightly.yml, push_select):
// that of the last push run that passed, by the branch watcher's rule, so a run
// that missed only Macs that never started counts as passed. Prints an empty
// line when there is none or GitHub cannot be read, and the suites then run.
//
//   platform-base.mjs <release/x.y> <this run's id>

import process from "node:process";
import { fileURLToPath } from "node:url";
import {
  branchApi,
  defaultGh,
  jobResults,
  macsNeverStarted,
  SUITE_JOB,
} from "./branch-watch.mjs";
import { PLATFORM_CHECK } from "./markers.mjs";

const WORKFLOW = "cross-platform-nightly.yml";

/**
 * The base commit, or "" for none. `runs` are the workflow's push runs on the
 * branch, newest first; `jobsOf(run)` reads the jobs of all a run's attempts.
 * A run short only of Macs is the base unless one of the jobs it missed failed
 * the last time it ran: then the base is older than that failure.
 */
export function platformBase(runs, jobsOf) {
  let base = "";
  let missed = new Set();
  for (const r of runs) {
    if (r.status === "completed" && r.conclusion === "success")
      return base || r.sha;
    const jobs = jobsOf(r.run);
    const results = jobResults(
      jobs.filter((j) => j.name.startsWith(`${SUITE_JOB[WORKFLOW]} / `)),
    );
    results.delete(PLATFORM_CHECK);
    if (base) {
      for (const [name, j] of results) {
        if (!j || !missed.has(name)) continue;
        if (["success", "neutral"].includes(j.conclusion)) missed.delete(name);
        else base = "";
      }
      if (base && !missed.size) return base;
    }
    if (!base && r.status === "completed" && macsNeverStarted(jobs)) {
      base = r.sha;
      missed = new Set([...results].filter(([, j]) => !j).map(([n]) => n));
      if (!missed.size) return base;
    }
  }
  return base;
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
