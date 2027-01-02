#!/usr/bin/env node
// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Watches a release branch's CI, finds the merge that turned it red, and
// turns it green again: a fix-forward window, then a revert
// (docs/release-process.md, "The branch watcher").
//
//   branch-watch.mjs <release/x.y> [--act --worktree <dir> [--state <file>]]
//                    [--once] [--until-green] [--interval <s>] [--depth <n>] [--json]
//
// Branch CI is coalesced: a run tests one tip and covers every merge since the
// last run, so a merge need not have a run of its own. The watcher walks the
// branch's first-parent history from the tip (each PR's squash and each
// sync merge is one commit there) and reads each commit's checks; a
// cancelled or skipped check is no verdict. The macOS jobs never decide: a
// platform run is judged by its Windows jobs alone (windowsPassed), while its
// Macs still wait or run too, and a Mac job that failed is only named in the
// report (macFailures). The final code's Mac run is release-macs.yml's. A failed
// check of a workflow whose newest run on the branch failed is held against
// each newer merge that did not run it (a path-filtered suite: connection
// integration, main thread, store migrations, skills), until it reports again.
// The newest commit whose checks finished decides the state:
//
//   green    every check on it passed;
//   red      one failed (a failed check being re-run still counts as failed).
//            For the failed checks' names it looks for the newest older commit
//            where those same checks passed. The merges between that commit
//            and the oldest commit where they failed are the suspects:
//            - none untested: the oldest failing merge is the culprit, named
//              when both results were in (`redAt`); `redSince` is its merge;
//            - some untested: it bisects them, one run at a time, on the
//              workflow that failed (a platform failure on the platform
//              runner), starting with the merge that touched the failing spec
//              files, then the oldest first;
//            - no passing commit within reach (`bounded` false, as when the
//              earlier commits never ran a platform suite): nothing is
//              reverted; it posts for a person and stops.
//   pending  no commit in reach has finished checks yet; or (`held`) a
//            path-filtered suite's verdict or red commit is out of reach,
//            which holds merges like a red, a FIX_LABEL PR included. It
//            looks for a red one up to HELD_REACH (100) merges back, prints
//            the command that clears each, and with --act opens an issue
//            after HELD_POST_MINUTES (60).
//
// While the branch is red, merge-when-green.mjs holds every PR into it except
// a sync merge or one labelled FIX_LABEL (that state is the hold; there is
// no label to set or clear).
//
// With --act it also acts, in a loop:
//
//   0. a failing spec an open FLAKE_LABEL issue names (by its full path) is a
//      known flake: it reruns the failed runs once, records the sighting on
//      the issue, and the fix window counts from the rerun;
//   1. it bisects until the culprit is named;
//   2. for FIX_WINDOW_MINUTES from then a fix agent may land a fix-forward PR
//      (labelled FIX_LABEL, reviewed like any other); a push run still going
//      on a later commit at the end of the window defers the revert until it
//      concludes;
//   3. still red, it opens a revert of the culprit as a PR into the branch,
//      labelled FIX_LABEL (`git revert -m 1` for a merge commit, a plain
//      revert for a squash), made in --worktree, which the agent merges as
//      any PR, after its review and its full runs; a revert that does not
//      apply cleanly is left to a person;
//   4. green again: a revert PR still open is closed (a fix landed); one that
//      merged reopens the original PR (a new PR from its branch, recreated at
//      the original head if it was deleted), with the failing job's link.
//
// What it has done is kept in --state (by default under the clone's git
// directory), so a restart neither forgets nor repeats an action; each action
// also checks GitHub first (an open revert PR, a posted sighting).
//
// The backstop: a branch red for more than RED_PAUSE_HOURS since the earliest
// suspect merged stops the watcher (exit 1) for the maintainer; the hold stays.
//
// Without --act it watches until the branch turns red and exits 1.
// --until-green waits for green instead; --once reports and exits. Exit codes:
//
//   0  green
//   1  red (with --act: the backstop, or a red only a person can resolve)
//   2  pending (--once only)
//   3  GitHub could not be read, or the arguments are wrong

import { spawnSync } from "node:child_process";
import { mkdirSync, readFileSync, writeFileSync } from "node:fs";
import path from "node:path";
import process from "node:process";
import { fileURLToPath } from "node:url";
import { PLATFORM_CHECK, releaseMinor } from "./markers.mjs";
import {
  ghRun,
  isGitTransient,
  isTransient,
  TransientError,
} from "./required-checks.mjs";
import {
  everyWindowsJob,
  GATE_PREFIX,
  MAC_START,
  MAC_TESTS,
  MAC_WORKFLOW,
  ROLLUP,
  runJobs,
} from "./unavailable-macs.mjs";
import { fromCheckRun, fromStatus, newestByName } from "./watch-ci.mjs";

/** Minutes from the culprit being named in which a fix-forward PR may land, before the revert. */
export const FIX_WINDOW_MINUTES = 30;

/** Hours red, from the earliest suspect's merge, before the watcher stops for the maintainer. */
export const RED_PAUSE_HOURS = 3;

/** Minutes a bisect run may take to report before the watcher leaves it to a person. */
export const BISECT_TIMEOUT_MINUTES = 120;

/** The label of an issue that tracks a flaky test (docs/release-process.md, "Flakes"). */
export const FLAKE_LABEL = "ci:flake";

/** The label of a fix-forward or revert PR: the one kind that merges into a red branch. */
export const FIX_LABEL = "branch-fix";

/**
 * The landing dry run's workflow and check name (landing-dry-run.yml). It is
 * advisory: it fails only on a conflict with main, which no revert on the
 * branch fixes, so neither the watcher, merge-when-green.mjs nor the landing
 * report's CI reads it, and the watcher does not count its runs as a pending fix.
 */
export const LANDING_DRY_RUN = "Landing dry run";

/** Checks that never decide the branch's state. */
export const IGNORED = [
  /coderabbit/i,
  /\(not required\)/i,
  new RegExp(`^${LANDING_DRY_RUN}$`),
  new RegExp(`^${MAC_TESTS} / `),
  new RegExp(`^${MAC_START}$`),
];

/** Check conclusions that are no verdict: a coalesced run dropped, a job not run. */
const NO_VERDICT = new Set(["cancelled", "skipped"]);

/** Workflow-run conclusions that are not a failure. */
const PASSED_RUN = new Set(["success", "neutral"]);

/** Whether a finished run's conclusion is red: neither a pass nor no verdict. */
const isRed = (conclusion) =>
  !!conclusion && !PASSED_RUN.has(conclusion) && !NO_VERDICT.has(conclusion);

/**
 * The workflows that run on a release branch's push but not on every merge:
 * each with `paths` or `paths-ignore` on that push, and cross-platform-nightly,
 * whose suite runs only on a merge scripts/ci/cross-platform-rules.json
 * matches. So the watcher reads
 * each one's verdict from its runs as well as from the commits
 * (stickyFailures). scripts/release/release-branch-ci.spec.ts derives the
 * path-filtered ones from the workflow files and fails on one missing here.
 */
export const PATH_FILTERED_WORKFLOWS = [
  "connection-integration-tests.yml",
  "cross-platform-nightly.yml",
  "image-scan.yml",
  "main-thread-regression.yml",
  "skills-npm.yml",
  "store-migrations.yml",
  "upgrade-test.yml",
];

/**
 * The suite job of a watched workflow that runs it only on some pushes. A run
 * that passed with that job skipped (cross-platform-nightly on a merge that is
 * not sensitive) says nothing about the suite: no verdict.
 */
export const SUITE_JOB = {
  "cross-platform-nightly.yml": "Cross Platform Tests",
};

/** The platform roll-up's name in a run without the Macs (cross-platform-tests.yml, `macos: false`). */
export const WINDOWS_ROLLUP = "Platform: (Windows)";

/** The job-name prefixes of the platform suite: the branch's own runs, and the release gates'. */
const PLATFORM_PREFIXES = [
  PLATFORM_CHECK.slice(0, -ROLLUP.length),
  GATE_PREFIX,
];

/** Whether a check is one of the suite's Mac jobs, by its name. */
export const isMac = (name) =>
  [...PLATFORM_PREFIXES, `${MAC_TESTS} / `].some((p) =>
    name.startsWith(`${p}Platform: (macos-`),
  );
/** The prefix of the release gates' platform jobs when that gate runs Windows alone. */
const WINDOWS_GATE = "Gate (Windows) / ";
const isWindows = (name) => /Platform: \(windows-/.test(name);
const isRollup = (name) =>
  name.endsWith(ROLLUP) || name.endsWith(WINDOWS_ROLLUP);

/** How many of the platform and gate runs are read for the Mac jobs' last results. */
export const MAC_RUNS_READ = 20;

/** Minutes merges stay held (`held`) before the watcher opens an issue. */
export const HELD_POST_MINUTES = 60;

/** How far back the walk reaches for a held red before it holds without one. */
export const HELD_REACH = 100;

/** How many of a suite's runs are read for its jobs' last results before merges are held. */
export const SUITE_RUNS_READ = 100;

export const EXIT = { green: 0, red: 1, pending: 2, error: 3 };

/** Workflow-run states that mean a run has not concluded. */
export const ACTIVE_RUN_STATES = [
  "queued",
  "in_progress",
  "waiting",
  "requested",
  "pending",
];

const isReleaseBranch = (b) => releaseMinor(b) !== null;
const short = (sha) => String(sha ?? "").slice(0, 10);
const runOf = (url) => String(url ?? "").match(/\/actions\/runs\/(\d+)/)?.[1];

/** The PR number a squash's title names, `(#123)` at its end. */
export function prOf(title) {
  const m = String(title ?? "").match(/\(#(\d+)\)\s*$/);
  return m ? Number(m[1]) : null;
}

/**
 * A GitHub outage is never a verdict: it propagates to watchBranch, which
 * waits and tries the round again, so nothing is reverted, posted or marked
 * done on an answer GitHub never gave.
 */
function rethrowOutage(error) {
  if (error instanceof TransientError) throw error;
}

/** `gh` returning stdout; throws on a failure, a TransientError on a GitHub outage. */
export function defaultGh(args, run = ghRun) {
  const r = run(args);
  if (isTransient(r))
    throw new TransientError(
      `gh ${args.slice(0, 2).join(" ")}: ${r.stderr.trim().split("\n").pop()}`,
    );
  if (r.status !== 0)
    throw new Error(`gh ${args.join(" ")}: ${(r.stderr ?? "").trim()}`);
  return r.stdout;
}

const lines = (out) =>
  String(out)
    .split("\n")
    .filter(Boolean)
    .map((l) => JSON.parse(l));

/**
 * Each check name's newest run, carrying `firstFailed`: when the earliest
 * failing run of that name finished, so a re-run does not move the red result,
 * and a re-run still going counts as failed until it passes.
 */
export function withFirstFailure(runs) {
  const first = new Map();
  for (const r of runs) {
    if (r.state !== "fail" || !r.done) continue;
    const had = first.get(r.name);
    if (!had || r.done < had) first.set(r.name, r.done);
  }
  return newestByName(runs).map((r) => ({
    ...r,
    firstFailed: first.get(r.name) ?? "",
  }));
}

/**
 * Whether a workflow run belongs to a pull request, not to the branch. The open
 * landing PR's head is the branch's tip, so the PR's runs report on the same
 * commit, and some fail there by design (build.yml, "The upgrade guide
 * entries"). CodeQL's default setup runs on a PR with the event `dynamic`, on
 * the PR's ref.
 */
export const isPullRequestRun = (r) =>
  String(r.event ?? "").startsWith("pull_request") ||
  String(r.branch ?? "").startsWith("refs/pull/");

/** The newest attempt of each job but the Macs and the roll-ups, of those whose name starts with `prefix`. */
function withoutMacs(jobs, prefix) {
  const last = new Map();
  for (const j of jobs) {
    if (!j.name.startsWith(prefix) || isMac(j.name) || isRollup(j.name))
      continue;
    const had = last.get(j.name);
    if (!had || j.run_attempt > had.run_attempt) last.set(j.name, j);
  }
  return [...last.values()];
}

/**
 * Whether a platform run passed but for its Macs, from the jobs of all its
 * attempts: it has all of its Windows jobs (everyWindowsJob), each passed in its
 * newest attempt (one that never got a machine, or was skipped, did not), and so
 * did every other job, the Macs and the roll-up aside.
 */
export function windowsPassed(jobs, prefix = "") {
  const rest = withoutMacs(jobs, prefix);
  return (
    everyWindowsJob(rest.map((j) => j.name)) &&
    rest.every(
      (j) =>
        j.conclusion === "success" ||
        (j.conclusion === "skipped" && !isWindows(j.name)),
    )
  );
}

/** Whether a platform run has nothing left to do but its Macs. */
function onlyMacsLeft(jobs, prefix = "") {
  const rest = withoutMacs(jobs, prefix);
  return (
    everyWindowsJob(rest.map((j) => j.name)) &&
    rest.every((j) => !!j.conclusion)
  );
}

/**
 * A commit's check runs with each platform run's roll-up judged by its Windows
 * jobs: a red one whose Windows jobs passed is neutral, and a run whose Macs
 * still wait or run, so that it has no roll-up yet, gets one as soon as its
 * other jobs are done, and a pending one until then. A run with no roll-up that
 * does not list all of its Windows jobs yet gets a pending one too, Macs or none.
 * Both roll-up names become the one, so that a later run
 * of either shape replaces an earlier one. When a run's jobs cannot be read, a red
 * roll-up stays red, and one still missing is an error.
 */
function judgeByWindows(checks, jobsOf) {
  const out = [];
  const byRun = new Map();
  for (const c of checks) {
    const prefix = [...PLATFORM_PREFIXES, WINDOWS_GATE].find((p) =>
      c.name.startsWith(p),
    );
    const run = runOf(c.html_url);
    const kind = isMac(c.name)
      ? "macs"
      : isRollup(c.name)
        ? "rollups"
        : isWindows(c.name) && "windows";
    // A Windows job stands as itself, and is counted here.
    if (!prefix || !run || !kind || kind === "windows") out.push(c);
    if (!prefix || !run || !kind) continue;
    const key = `${run} ${prefix}`;
    const of = byRun.get(key) ?? {
      run,
      prefix,
      macs: [],
      rollups: [],
      windows: [],
    };
    of[kind].push(c);
    byRun.set(key, of);
  }
  for (const { run, prefix, macs, rollups, windows } of byRun.values()) {
    const name = prefix + (prefix === WINDOWS_GATE ? WINDOWS_ROLLUP : ROLLUP);
    const partial =
      !rollups.length && !everyWindowsJob(windows.map((c) => c.name));
    const red = rollups.some((c) => isRed(c.conclusion));
    const waiting = macs.find((c) => c.status !== "completed");
    const missing =
      waiting &&
      !rollups.some((c) => c.conclusion && !NO_VERDICT.has(c.conclusion));
    let jobs = [];
    if (red || missing) {
      try {
        jobs = jobsOf(run);
      } catch (error) {
        rethrowOutage(error);
        if (missing) throw error;
      }
    }
    const passed = windowsPassed(jobs, prefix);
    const judged = missing && onlyMacsLeft(jobs, prefix);
    // One not finished gives way to the verdict its Windows jobs already are.
    for (const c of rollups)
      if (!judged || c.conclusion)
        out.push({
          ...c,
          name,
          conclusion: isRed(c.conclusion) && passed ? "neutral" : c.conclusion,
        });
    if (judged) {
      const done = withoutMacs(jobs, prefix).map((j) => j.completed_at);
      out.push({
        ...waiting,
        name,
        status: "completed",
        conclusion: passed ? "neutral" : "failure",
        completed_at: latest(done),
      });
    } else if (partial || (missing && !rollups.length))
      out.push({
        ...(waiting ?? windows[0] ?? macs[0]),
        name,
        status: "queued",
        conclusion: null,
        completed_at: null,
      });
    out.push(...macs);
  }
  return out;
}

/**
 * Each job's result in a run, by name, from the jobs of all its attempts: the
 * newest attempt in which it ran to a pass or a failure (a time-out is one), or
 * null when it did in none (no machine, cancelled). A job every attempt skipped is left out.
 */
export function jobResults(jobs) {
  const out = new Map();
  for (const j of jobs) {
    if (j.conclusion === "skipped") continue;
    const had = out.get(j.name) ?? null;
    const ran = PASSED_RUN.has(j.conclusion) || isRed(j.conclusion);
    out.set(j.name, ran && (!had || j.run_attempt > had.run_attempt) ? j : had);
  }
  return out;
}

/** Reads a branch's first-parent commits, a commit's checks and its files. */
export function branchApi(gh = defaultGh) {
  const jobsOf = (run) => runJobs(run, gh);
  // A page of a workflow's runs on a branch, newest first.
  const runsPage = (branch, workflow, page) =>
    lines(
      gh([
        "api",
        `repos/{owner}/{repo}/actions/workflows/${workflow}/runs?branch=${encodeURIComponent(branch)}&per_page=100&page=${page}`,
        "--jq",
        ".workflow_runs[] | {sha: .head_sha, run: .id, attempt: .run_attempt, event, status, conclusion} | tojson",
      ]),
    );
  return {
    jobs: jobsOf,
    // The commits list is date-ordered over every parent, so a sync merge
    // of many main commits can push the first-parent line past a page: read
    // pages until the line reaches `depth`, or the history ends.
    firstParents(branch, depth, maxPages = 10) {
      const by = new Map();
      let first = null;
      for (let page = 1; page <= maxPages; page++) {
        const rows = lines(
          gh([
            "api",
            `repos/{owner}/{repo}/commits?sha=${encodeURIComponent(branch)}&per_page=100&page=${page}`,
            "--jq",
            '.[] | {sha, parents: [.parents[].sha], title: (.commit.message | split("\\n")[0]), date: .commit.committer.date} | tojson',
          ]),
        );
        for (const r of rows) by.set(r.sha, r);
        first ??= rows[0] ?? null;
        const out = [];
        let c = first;
        while (c && out.length < depth) {
          out.push(c);
          c = by.get(c.parents[0]);
        }
        const root = out.length && !out.at(-1).parents[0];
        if (out.length >= depth || root || rows.length < 100) return out;
      }
      throw new Error(
        `${branch}: the first-parent line did not fit in ${maxPages} pages of commits`,
      );
    },
    // Every check on the commit, of every attempt (by default GitHub leaves out
    // the ones a re-run replaced, so a red run being re-run would show no
    // failure), but those of a pull request's runs, left out
    // before the newest of each name is taken, so a PR's pass never hides a
    // push run's failure. A check with no workflow run (an App's) counts. A
    // platform roll-up is judged by its run's Windows jobs (judgeByWindows), so
    // a pass also ends an older roll-up failure's carry; a job that ran and
    // failed is carried by its own name (failedRuns). The Mac jobs' checks are
    // here too, and decide nothing (kept).
    checks(sha) {
      const runs = lines(
        gh([
          "api",
          "--paginate",
          `repos/{owner}/{repo}/commits/${sha}/check-runs?filter=all&per_page=100`,
          "--jq",
          ".check_runs[] | tojson",
        ]),
      );
      const prSuites = new Set(
        runs.length
          ? lines(
              gh([
                "api",
                "--paginate",
                `repos/{owner}/{repo}/actions/runs?head_sha=${sha}&per_page=100`,
                "--jq",
                ".workflow_runs[] | {suite: .check_suite_id, event, branch: .head_branch} | tojson",
              ]),
            )
              .filter(isPullRequestRun)
              .map((r) => r.suite)
          : [],
      );
      return [
        ...withFirstFailure(
          judgeByWindows(
            runs.filter((c) => !prSuites.has(c.check_suite?.id)),
            jobsOf,
          )
            .filter((c) => !NO_VERDICT.has(c.conclusion))
            .map(fromCheckRun),
        ),
        ...lines(
          gh([
            "api",
            "--paginate",
            `repos/{owner}/{repo}/commits/${sha}/statuses?per_page=100`,
            "--jq",
            ".[] | tojson",
          ]),
        )
          .filter(
            (s, i, all) => all.findIndex((x) => x.context === s.context) === i,
          )
          .map((s) => ({ ...fromStatus(s), done: s.updated_at ?? "" })),
      ];
    },
    // Each watched workflow whose verdict on the branch is not green:
    //   `{ workflow, sha, run }`             its newest finished push or
    //       dispatch run there failed (a cancelled or skipped run is no
    //       verdict), or a re-run of a failed run is in progress;
    //   `{ workflow, sha, run, failed }`     a suite (SUITE_JOB) run in which the
    //       jobs `failed` (as checks) last ran, and failed;
    //   `{ workflow, sha, run, rerunning }`  a re-run of a run that passed or
    //       was cancelled is in progress: no verdict until it finishes;
    //   `{ workflow, unreachable }`          no verdict within `maxPages` pages
    //       of runs that may still hold one.
    // branchState holds on the last two rather than read the branch as green.
    // A suite's Mac jobs are left out, and a run with nothing left but them is
    // read as finished. Each workflow is read on its own, page by page, so a
    // busy one cannot push another's runs off a page. A path-filtered workflow
    // runs only on the merges that touch its paths, so its red can sit behind
    // newer merges that never ran it (stickyFailures).
    failedRuns(branch, workflows = PATH_FILTERED_WORKFLOWS, maxPages = 10) {
      const out = [];
      // The conclusion of the attempt before a re-run in progress.
      const previous = (r) =>
        String(
          gh([
            "api",
            `repos/{owner}/{repo}/actions/runs/${r.run}/attempts/${r.attempt - 1}`,
            "--jq",
            ".conclusion",
          ]),
        ).trim();
      // A suite is judged job by job, by the last run in which each job ran to
      // a result, however many newer runs got no machine for it. The newest
      // run with results names the suite's jobs and, when it failed for more
      // than its Macs, is red itself; older runs are read only for the
      // jobs still without a result. A job that never ran holds nothing.
      const suiteFailures = (workflow, job) => {
        const out = [];
        const add = (r, more) =>
          out.push({ workflow, sha: r.sha, run: String(r.run), ...more });
        const hold = () => [...out, { workflow, unreachable: true }];
        let open = null;
        let read = 0;
        for (let page = 1; page <= maxPages; page++) {
          const rows = runsPage(branch, workflow, page);
          for (const r of rows) {
            if (!["push", "workflow_dispatch"].includes(r.event)) continue;
            let going = r.status !== "completed";
            const concluded = !going;
            if (++read > SUITE_RUNS_READ) return hold();
            let jobs;
            try {
              jobs = jobsOf(r.run);
            } catch (error) {
              rethrowOutage(error);
              // Its failure stands; one it may hide in an older run is unknown.
              if (open || going || !isRed(r.conclusion)) return hold();
              add(r);
              return out;
            }
            going &&= !onlyMacsLeft(jobs);
            // A fresh run says nothing until then.
            if (going && !(r.attempt > 1)) continue;
            const results = jobResults(
              jobs.filter(
                (j) =>
                  (j.name === job || j.name.startsWith(job + " / ")) &&
                  !isMac(j.name) &&
                  !isRollup(j.name),
              ),
            );
            const red =
              !open &&
              !going &&
              (!concluded || isRed(r.conclusion)) &&
              !windowsPassed(jobs);
            // The suite skipped, or no job of it got as far as a result.
            if (!going && ![...results.values()].some(Boolean)) {
              if (!red) continue;
              add(r);
              return out;
            }
            open ??= new Set(results.keys());
            const failed = [];
            for (const [name, j] of results) {
              if (!j || !open.delete(name)) continue;
              if (isRed(j.conclusion))
                failed.push({
                  ...fromCheckRun({ ...j, status: "completed" }),
                  firstFailed: j.completed_at ?? "",
                });
            }
            if (failed.length) add(r, { failed });
            else if (going) add(r, { rerunning: true });
            else if (red) add(r);
            if (going || !open.size) return out;
          }
          if (rows.length < 100) return out;
        }
        return hold();
      };
      for (const workflow of workflows) {
        if (SUITE_JOB[workflow]) {
          out.push(...suiteFailures(workflow, SUITE_JOB[workflow]));
          continue;
        }
        let verdict = null;
        let full = true;
        for (let page = 1; page <= maxPages && !verdict && full; page++) {
          const rows = runsPage(branch, workflow, page);
          full = rows.length === 100;
          for (const r of rows) {
            if (!["push", "workflow_dispatch"].includes(r.event)) continue;
            if (r.status !== "completed") {
              // A fresh run says nothing yet: read past it. A re-run stands
              // for its run: red while a red one re-runs, no verdict while a
              // green or cancelled one does.
              if (r.attempt > 1) {
                const before = previous(r);
                verdict = {
                  ...r,
                  conclusion: isRed(before) ? "failure" : null,
                };
                break;
              }
              continue;
            }
            if (NO_VERDICT.has(r.conclusion)) continue;
            verdict = r;
            break;
          }
        }
        if (verdict) {
          const at = { workflow, sha: verdict.sha, run: String(verdict.run) };
          if (verdict.conclusion === null) out.push({ ...at, rerunning: true });
          else if (isRed(verdict.conclusion)) out.push(at);
        } else if (full) out.push({ workflow, unreachable: true });
      }
      return out;
    },
    // The Mac jobs of the branch's platform and release-gate runs whose last
    // result is a failure, `{ name, url, sha }`: information for a person, never
    // a verdict. Read from the newest MAC_RUNS_READ runs, until each Mac job has
    // a result.
    macFailures(branch) {
      const last = new Map();
      const runs = [
        "cross-platform-nightly.yml",
        "release-gates.yml",
        MAC_WORKFLOW,
      ]
        .flatMap((workflow) => runsPage(branch, workflow, 1))
        .filter((r) => ["push", "workflow_dispatch"].includes(r.event))
        .sort((a, b) => b.run - a.run);
      for (const r of runs.slice(0, MAC_RUNS_READ)) {
        const macs = jobsOf(r.run).filter((j) => isMac(j.name));
        for (const [name, j] of jobResults(macs)) {
          const job = name.slice(name.indexOf("Platform: ("));
          last.set(job, last.get(job) ?? (j && { ...j, sha: r.sha }));
        }
        if (last.size && [...last.values()].every(Boolean)) break;
      }
      return [...last.values()]
        .filter((j) => j && isRed(j.conclusion))
        .map((j) => ({ name: j.name, url: j.html_url ?? "", sha: j.sha }));
    },
    // Workflow runs not finished for a commit, including one queued behind a
    // coalesced run, which has no check run yet. The landing dry run and the
    // release's Mac tests are left out: no revert waits on them. So is a PR's run.
    activeRuns(sha) {
      let n = 0;
      for (const status of ACTIVE_RUN_STATES) {
        n += lines(
          gh([
            "api",
            "--paginate",
            `repos/{owner}/{repo}/actions/runs?head_sha=${sha}&status=${status}&per_page=100`,
            "--jq",
            ".workflow_runs[] | {name, event, branch: .head_branch} | tojson",
          ]),
        ).filter(
          (r) =>
            r.name !== LANDING_DRY_RUN &&
            r.name !== MAC_TESTS &&
            !isPullRequestRun(r),
        ).length;
      }
      return n;
    },
    files(sha) {
      return String(
        gh([
          "api",
          `repos/{owner}/{repo}/commits/${sha}`,
          "--jq",
          ".files[].filename",
        ]),
      )
        .split(/\r?\n/)
        .filter(Boolean);
    },
  };
}

// ---- Assessing ---------------------------------------------------------------

const kept = (e) =>
  (e.checks ?? []).filter(
    (c) => !isMac(c.name) && !IGNORED.some((re) => re.test(c.name)),
  );
/** A check's state, a failed check being re-run counted as failed. */
const stateOfCheck = (c) =>
  c.state === "pending" && c.firstFailed ? "fail" : c.state;

/** A commit's own state over all its checks: none, pending, fail or pass. */
export function commitState(e) {
  const st = kept(e).map(stateOfCheck);
  if (!st.length) return "none";
  if (st.includes("pending")) return "pending";
  return st.includes("fail") ? "fail" : "pass";
}

/** A commit's state for the named checks only: fail, pass, running or untested. */
function stateFor(e, names) {
  const ks = kept(e);
  const st = names.map((n) => {
    const c = ks.find((k) => k.name === n);
    return c ? stateOfCheck(c) : "untested";
  });
  if (st.includes("fail")) return "fail";
  if (st.every((x) => x === "pass")) return "pass";
  return st.includes("pending") ? "running" : "untested";
}

const latest = (xs) => xs.filter(Boolean).sort().at(-1) ?? "";
const earliest = (xs) => xs.filter(Boolean).sort()[0] ?? "";
const brief = (e) => ({
  sha: e.sha,
  title: e.title,
  pr: prOf(e.title),
  date: e.date,
});

/**
 * The branch's state from its first-parent history, newest first: each entry
 * `{ sha, title, date, parents, checks }`. Pure.
 */
export function assess(history, now = Date.now()) {
  const tip = history[0]?.sha ?? null;
  const i = history.findIndex((e) => ["pass", "fail"].includes(commitState(e)));
  if (i < 0) return { state: "pending", tip };
  if (commitState(history[i]) === "pass")
    return { state: "green", tip, at: history[i].sha };
  const failing = history[i];
  const names = kept(failing)
    .filter((c) => stateOfCheck(c) === "fail")
    .map((c) => c.name);
  let oldestFail = i;
  let untested = [];
  let pass = -1;
  for (let j = i + 1; j < history.length; j++) {
    const st = stateFor(history[j], names);
    if (st === "fail") {
      oldestFail = j;
      untested = [];
    } else if (st === "pass") {
      pass = j;
      break;
    } else untested.push(j);
  }
  const bounded = pass >= 0;
  const named = untested.length === 0 ? history[oldestFail] : null;
  const failedChecks = (e) =>
    kept(e).filter((c) => names.includes(c.name) && stateOfCheck(c) === "fail");
  const failTimes = (e) => failedChecks(e).map((c) => c.firstFailed || c.done);
  const failedOf = (e) =>
    failedChecks(e).map((c) => ({ name: c.name, url: c.url, id: c.id }));
  // The culprit is named once its failure and its predecessor's pass are in.
  const passedAt = bounded
    ? latest(
        kept(history[pass])
          .filter((c) => names.includes(c.name))
          .map((c) => c.done),
      )
    : "";
  const redAt = named
    ? latest([earliest(failTimes(named)), passedAt]) || named.date
    : earliest(failTimes(failing)) || failing.date;
  const redSince = history[untested.at(-1) ?? oldestFail].date;
  const redHours = (now - Date.parse(redSince)) / 3.6e6;
  const redMinutes = (now - Date.parse(redAt)) / 6e4;
  const culpritAt = named ? oldestFail : -1;
  return {
    state: "red",
    tip,
    failingAt: failing.sha,
    checks: names,
    failed: failedOf(failing),
    culprit: named
      ? {
          ...brief(named),
          merge: (named.parents?.length ?? 1) > 1,
          failed: failedOf(named),
        }
      : null,
    // The merges still to bisect, oldest first, and those with a run going.
    suspects: untested
      .filter((j) => stateFor(history[j], names) === "untested")
      .reverse()
      .map((j) => brief(history[j])),
    running: untested
      .filter((j) => stateFor(history[j], names) === "running")
      .map((j) => history[j].sha),
    // Unbounded: no commit within reach passed these checks, so an older
    // commit may be the cause, or the earlier ones never ran them.
    bounded,
    // A push run still going on a commit after the culprit: a fix may be in it.
    // `active`: a workflow run on it not concluded, a queued one included.
    fixPending:
      culpritAt > 0 &&
      history
        .slice(0, culpritAt)
        .some((e) => e.active || commitState(e) === "pending"),
    redSince,
    redAt,
    redHours,
    redMinutes,
    paused: redHours > RED_PAUSE_HOURS,
  };
}

/** Whether `history` reaches far enough: green, or red with its passing bound. */
function settled(history) {
  const s = assess(history);
  return s.state === "green" || (s.state === "red" && s.bounded);
}

/**
 * Holds a failed check of a path-filtered workflow against the newer merges
 * that never ran it. `sticky` is each workflow whose newest finished run on the
 * branch failed (`branchApi().failedRuns`): its failed checks on that run's
 * commit are copied, marked `carried`, onto every newer commit that has checks
 * of its own and no check of the same name, so a merge green on `build` alone
 * does not read as green while connection integration, say, is still red at
 * its tip. A newer finished report of the name ends the carry; a pending one
 * does not. Pure.
 */
export function stickyFailures(history, sticky) {
  const runs = new Set(sticky.map((r) => String(r.run)));
  if (!runs.size) return history;
  const out = history.slice();
  let held = [];
  for (let j = out.length - 1; j >= 0; j--) {
    const e = out[j];
    const own = kept(e);
    const names = new Set(own.map((c) => c.name));
    if (own.length && held.length) {
      const add = held
        .filter((c) => !names.has(c.name))
        .map((c) => ({ ...c, carried: true }));
      if (add.length) out[j] = { ...e, checks: [...(e.checks ?? []), ...add] };
    }
    const done = new Set(
      own.filter((c) => stateOfCheck(c) !== "pending").map((c) => c.name),
    );
    held = held.filter((c) => !done.has(c.name));
    held.push(
      ...own.filter(
        (c) => runs.has(runOf(c.url) ?? "") && stateOfCheck(c) === "fail",
      ),
    );
  }
  return out;
}

/**
 * A commit's checks with the failed jobs of its suite runs (failedRuns), which
 * its check runs may not show: a re-run that got no machine replaces them. A
 * check of the same name gives way, still going or from an older run on the
 * commit; only a finished one of the same run stands.
 */
function withFailedJobs(checks, { sha }, sticky) {
  const failed = sticky
    .filter((r) => r.sha === sha)
    .flatMap((r) => r.failed ?? [])
    .filter(
      (f) =>
        !checks.some(
          (c) =>
            c.name === f.name &&
            c.state !== "pending" &&
            runOf(c.url) === runOf(f.url),
        ),
    );
  const names = new Set(failed.map((f) => f.name));
  return [...checks.filter((c) => !names.has(c.name)), ...failed];
}

/** Reads and assesses `branch` now. */
export function branchState({
  branch,
  api = branchApi(),
  depth = 20,
  now = Date.now(),
}) {
  const runs = api.failedRuns?.(branch) ?? [];
  const sticky = runs.filter((r) => !r.unreachable && !r.rerunning);
  const unseen = new Set(sticky.map((r) => r.sha));
  let history = [];
  // A held red reaches past `depth`, as far as HELD_REACH.
  const reach = unseen.size ? Math.max(depth, HELD_REACH) : depth;
  for (const c of api.firstParents(branch, reach)) {
    history.push({
      ...c,
      checks: withFailedJobs(api.checks(c.sha), c, sticky),
    });
    unseen.delete(c.sha);
    // Past the bound nothing older can be the culprit, once every red a
    // newer merge may hide is in reach.
    if (!unseen.size && settled(stickyFailures(history, sticky))) break;
  }
  // A suite's verdict, or the commit of a red one, out of reach: hold rather
  // than read the branch as green.
  const clear = (w) => `clear it with: gh workflow run ${w} --ref ${branch}`;
  const lost = [
    ...runs
      .filter((r) => r.unreachable)
      .map(
        (r) => `${r.workflow}: no verdict within reach; ${clear(r.workflow)}`,
      ),
    ...runs
      .filter((r) => r.rerunning)
      .map(
        (r) =>
          `${r.workflow}: waiting for the re-run of run ${r.run} at ${short(r.sha)} to finish`,
      ),
    ...sticky
      .filter((r) => unseen.has(r.sha))
      .map(
        (r) =>
          `${r.workflow ?? "a suite"}: red at ${short(r.sha)}, past ${reach} commits; ${clear(r.workflow ?? "<workflow>")}`,
      ),
  ];
  if (lost.length)
    return { state: "pending", tip: history[0]?.sha ?? null, held: lost };
  history = stickyFailures(history, sticky);
  const s = assess(history, now);
  // A run queued behind a coalesced run has no check yet: read the commits
  // after the culprit's workflow runs, so a fix in one defers the revert.
  if (s.state === "red" && s.culprit && !s.fixPending && api.activeRuns) {
    const at = history.findIndex((e) => e.sha === s.culprit.sha);
    for (const e of history.slice(0, at)) e.active = api.activeRuns(e.sha) > 0;
    return assess(history, now);
  }
  return s;
}

/** The state as the lines a person (or an agent woken by the exit) reads, then the failed Mac jobs. */
export function report(branch, s) {
  return [stateLines(branch, s), ...macLines(s)].join("\n");
}

/** `s` with the branch's failed Mac jobs, for the report. A read that fails says so, and changes nothing else. */
function withMacFailures(s, api, branch) {
  if (!api.macFailures) return s;
  try {
    return { ...s, macs: api.macFailures(branch) };
  } catch (error) {
    return { ...s, macsUnread: error.message };
  }
}

const macLines = (s) => [
  ...(s.macs ?? []).map((m) =>
    `  for information, holds no merge: ${m.name} failed at ${short(m.sha)} ${m.url}`.trimEnd(),
  ),
  ...(s.macsUnread
    ? [`  the Mac jobs' results could not be read: ${s.macsUnread}`]
    : []),
];

function stateLines(branch, s) {
  if (s.state === "green")
    return `${branch} ${short(s.tip)}: green (last finished run at ${short(s.at)})`;
  if (s.state === "pending")
    return s.held
      ? [
          `${branch} ${short(s.tip)}: pending, merges held:`,
          ...s.held.map((h) => `  ${h}`),
        ].join("\n")
      : `${branch} ${short(s.tip)}: pending (no finished run within reach)`;
  const c = s.culprit;
  const head =
    `${branch} ${short(s.tip)}: RED at ${short(s.failingAt)} since ${s.redAt}; merges held except sync merges and PRs labelled ${FIX_LABEL}` +
    (s.paused ? `; red over ${RED_PAUSE_HOURS}h: the maintainer's` : "");
  const failed = s.failed.map((f) => `  ${f.name} ${f.url}`.trimEnd());
  if (!s.bounded) {
    return [
      head,
      `  no commit within reach passed ${s.checks.join(", ")}: the cause may be older, or the earlier merges never ran these checks; nothing is reverted, a person decides`,
      ...failed,
    ].join("\n");
  }
  if (!c) {
    const left = [...s.running, ...s.suspects.map((x) => x.sha)];
    return [
      head,
      `  bisecting the ${left.length} merge(s) the red run covers: ${left.map(short).join(", ")}`,
      ...failed,
    ].join("\n");
  }
  const left = Math.max(0, FIX_WINDOW_MINUTES - s.redMinutes);
  return [
    head,
    `  broken by ${short(c.sha)} ${c.title}${c.pr ? "" : " (no PR number in the title)"}`,
    ...failed,
    left > 0
      ? `  fix forward in a PR labelled ${FIX_LABEL} within ${Math.ceil(left)} min; then ${short(c.sha)} is reverted`
      : `  the fix window is over: revert ${short(c.sha)} (branch-watch --act opens it) and reopen ${c.pr ? `#${c.pr}` : "its PR"}`,
  ].join("\n");
}

// ---- Acting ------------------------------------------------------------------

/** `git` in a directory; throws on a failure, a TransientError when a remote could not be reached. */
export function defaultGit(dir, spawn = spawnSync) {
  return (args) => {
    const r = spawn("git", ["-C", dir, ...args], { encoding: "utf8" });
    if (isGitTransient(r))
      throw new TransientError(
        `git ${args[0]}: ${(r.stderr ?? "").trim().split("\n").pop()}`,
      );
    if (r.status !== 0)
      throw new Error(`git ${args.join(" ")}: ${(r.stderr ?? "").trim()}`);
    return r.stdout;
  };
}

/** The branch a revert of `sha` is pushed to, and the ref a bisect run of `sha` runs on. */
export const revertBranch = (sha) => `revert/${short(sha)}`;
export const bisectBranch = (sha) => `bisect/${short(sha)}`;

/** The open or merged revert PR of `sha`, or null: `{ number, state, url }`. */
export function findRevert({ gh, sha }) {
  const rows = JSON.parse(
    gh([
      "pr",
      "list",
      "--head",
      revertBranch(sha),
      "--state",
      "all",
      "--json",
      "number,state,url",
    ]) || "[]",
  );
  return rows.find((r) => r.state !== "CLOSED") ?? null;
}

/**
 * Opens the revert of the culprit as a PR into `branch`, labelled FIX_LABEL:
 * `git revert -m 1` for a merge commit, a plain revert for a squash, signed
 * off (DCO). A retry reuses a revert branch already pushed. A revert that does
 * not apply leaves the worktree clean and throws. Returns the PR's URL.
 */
export function openRevert({ gh, git, branch, culprit }) {
  const head = revertBranch(culprit.sha);
  const pushed = git(["ls-remote", "--heads", "origin", head]).trim() !== "";
  if (!pushed) {
    git(["fetch", "origin", branch]);
    git(["checkout", "--no-track", "-B", head, `origin/${branch}`]);
    try {
      git([
        "revert",
        "--no-edit",
        "-s",
        ...(culprit.merge ? ["-m", "1"] : []),
        culprit.sha,
      ]);
    } catch (error) {
      for (const clean of [
        ["revert", "--abort"],
        ["reset", "--hard"],
      ]) {
        try {
          git(clean);
        } catch {
          // nothing to abort
        }
      }
      throw new Error(
        `the revert of ${short(culprit.sha)} does not apply cleanly: ${error.message}`,
      );
    }
    git(["push", "origin", `${head}:refs/heads/${head}`]);
  }
  const failing = culprit.failed.map((f) => `- ${f.name}: ${f.url}`).join("\n");
  return gh([
    "pr",
    "create",
    "--base",
    branch,
    "--head",
    head,
    "--label",
    FIX_LABEL,
    "--title",
    `revert: ${culprit.title}`.slice(0, 250),
    "--body",
    `Reverts ${culprit.sha}${culprit.pr ? ` (#${culprit.pr})` : ""}, which turned ${branch} red, after the ${FIX_WINDOW_MINUTES}-minute fix window (docs/release-process.md, "The branch watcher").\n\nFailing:\n${failing}\n\nMerge it like any PR, after its review and its full runs. Start them now: \`gh workflow run build.yml --ref ${head}\` and \`gh workflow run connection-integration-tests.yml --ref ${head}\`. The original PR is reopened once ${branch} is green.`,
  ]).trim();
}

/**
 * Reopens the reverted PR: a new PR from its branch into `branch` (the branch
 * recreated at the original head if it was deleted), with a comment on the
 * original carrying the failing jobs' links. A retry finds the PR it opened.
 * Returns the new PR's URL.
 */
export function reopenOriginal({ gh, branch, culprit }) {
  const pr = JSON.parse(
    gh([
      "pr",
      "view",
      String(culprit.pr),
      "--json",
      "number,title,headRefName,headRefOid,state,isCrossRepository",
    ]),
  );
  const failing = culprit.failed.map((f) => `- ${f.name}: ${f.url}`).join("\n");
  const note = `Reverted from ${branch} (${short(culprit.sha)}): its merge turned the branch red and no fix landed within ${FIX_WINDOW_MINUTES} minutes.\n\nFailing:\n${failing}`;
  if (pr.state === "OPEN") return `#${pr.number}`;
  if (pr.state === "CLOSED") {
    // Closed without merging: GitHub can reopen it as it is.
    gh(["pr", "reopen", String(pr.number)]);
    gh(["pr", "comment", String(pr.number), "--body", note]);
    return `#${pr.number}`;
  }
  // A fork's branch cannot be reopened from here: carry its head in this repository.
  const head = pr.isCrossRepository ? `reland/${pr.number}` : pr.headRefName;
  const already = JSON.parse(
    gh([
      "pr",
      "list",
      "--head",
      head,
      "--base",
      branch,
      "--state",
      "open",
      "--json",
      "url",
    ]) || "[]",
  );
  if (already.length) return already[0].url;
  let exists = false;
  try {
    exists =
      gh([
        "api",
        `repos/{owner}/{repo}/branches/${encodeURIComponent(head)}`,
        "--jq",
        ".name",
      ]).trim() === head;
  } catch (error) {
    rethrowOutage(error);
    exists = false; // 404: the branch was deleted after the merge
  }
  if (!exists) {
    gh([
      "api",
      "-X",
      "POST",
      "repos/{owner}/{repo}/git/refs",
      "-f",
      `ref=refs/heads/${head}`,
      "-f",
      `sha=${pr.headRefOid}`,
    ]);
  }
  const url = gh([
    "pr",
    "create",
    "--base",
    branch,
    "--head",
    head,
    "--title",
    pr.title,
    "--body",
    `Reopens #${pr.number}, reverted from ${branch}.\n\n${note}`,
  ]).trim();
  gh([
    "pr",
    "comment",
    String(pr.number),
    "--body",
    `${note}\n\nReopened as ${url}.`,
  ]);
  return url;
}

/** The spec files a failed check's annotations name (scripts/ci/junit-failures.mjs writes them). */
export function failingSpecs(notes) {
  const out = new Set();
  for (const n of notes ?? []) {
    for (const m of String(n).matchAll(/[\w./-]+\.spec\.[cm]?[jt]sx?/g))
      out.add(m[0]);
  }
  return [...out];
}

/** The spec paths the failed checks' annotations name. */
export function failingSpecPaths({ gh, failed }) {
  const specs = [];
  for (const f of failed) {
    if (!f.id) continue;
    let notes = [];
    try {
      notes = String(
        gh([
          "api",
          `repos/{owner}/{repo}/check-runs/${f.id}/annotations?per_page=100`,
          "--jq",
          ".[].message, .[].path",
        ]),
      ).split(/\r?\n/);
    } catch (error) {
      rethrowOutage(error);
      notes = [];
    }
    specs.push(...failingSpecs(notes));
  }
  return [...new Set(specs)];
}

/**
 * An open FLAKE_LABEL issue naming one of the failing specs by its full path
 * (a bare file name matches nothing), or null: `{ number, specs }`.
 */
export function findFlake({ gh, failed }) {
  const specs = failingSpecPaths({ gh, failed }).filter((p) => p.includes("/"));
  if (!specs.length) return null;
  const issues = JSON.parse(
    gh([
      "issue",
      "list",
      "--label",
      FLAKE_LABEL,
      "--state",
      "open",
      "--limit",
      "100",
      "--json",
      "number,title,body",
    ]) || "[]",
  );
  for (const i of issues) {
    const text = `${i.title}\n${i.body}`;
    const hit = specs.filter((p) => text.includes(p));
    if (hit.length) return { number: i.number, specs: hit };
  }
  return null;
}

/** The next merge to bisect: the one that touched a failing spec, else the oldest. */
export function nextBisect({ suspects, specs, filesOf }) {
  if (specs.length) {
    for (const x of suspects) {
      const files = filesOf(x.sha);
      if (files.some((f) => specs.some((p) => f === p || f.endsWith(`/${p}`))))
        return x;
    }
  }
  return suspects[0] ?? null;
}

/** The workflow files that produced the failed checks, read from their runs. */
function workflowsOf({ gh, failed }) {
  const out = new Set();
  for (const f of failed) {
    const run = runOf(f.url);
    if (!run) continue;
    const file = String(
      gh(["api", `repos/{owner}/{repo}/actions/runs/${run}`, "--jq", ".path"]),
    ).trim();
    if (file) out.add(path.posix.basename(file));
  }
  return [...out];
}

/**
 * Starts the failed workflows on one merge, through a bisect ref at it: a
 * platform failure bisects on the platform runner, since its own workflow is
 * the one dispatched.
 */
export function dispatchBisect({ gh, sha, failed }) {
  const workflows = workflowsOf({ gh, failed });
  if (!workflows.length)
    throw new Error("no workflow run behind the failed checks to bisect with");
  const ref = bisectBranch(sha);
  try {
    gh([
      "api",
      "-X",
      "POST",
      "repos/{owner}/{repo}/git/refs",
      "-f",
      `ref=refs/heads/${ref}`,
      "-f",
      `sha=${sha}`,
    ]);
  } catch (error) {
    if (!/already exists/i.test(error.message)) throw error;
  }
  for (const w of workflows) gh(["workflow", "run", w, "--ref", ref]);
  return { ref, workflows };
}

/** Posts a red only a person can resolve, once: an issue labelled FIX_LABEL. */
export function postForPerson({ gh, memo, branch, key, title, body }) {
  if (memo.posted[key]) return memo.posted[key];
  const marker = `branch-watch:${key}`;
  const open = JSON.parse(
    gh([
      "issue",
      "list",
      "--state",
      "open",
      "--search",
      `"${marker}" in:body`,
      "--json",
      "url",
    ]) || "[]",
  );
  if (open.length) return (memo.posted[key] = open[0].url);
  const text = `${body}\n\n<!-- ${marker} -->`;
  const full = `${branch}: ${title}`;
  let url;
  try {
    url = gh([
      "issue",
      "create",
      "--label",
      FIX_LABEL,
      "--title",
      full,
      "--body",
      text,
    ]);
  } catch (error) {
    rethrowOutage(error);
    url = gh(["issue", "create", "--title", full, "--body", text]);
  }
  return (memo.posted[key] = String(url).trim());
}

/**
 * Merges held on `held` (branchState): after HELD_POST_MINUTES it opens the
 * branch's issue with the held lines (each says how to clear it), and comments
 * on it when they change. Returns "held".
 */
export function heldStep({ s, branch, gh, memo, now }) {
  memo.held ??= { since: now, text: "" };
  if (now - memo.held.since < HELD_POST_MINUTES * 6e4) return "held";
  const body = report(branch, s);
  const url = postForPerson({
    gh,
    memo,
    branch,
    key: `held-${memo.held.since}`,
    title: "merges held: a watched suite's verdict is out of reach",
    body,
  });
  const text = s.held.join("\n");
  if (memo.held.text && memo.held.text !== text)
    gh(["issue", "comment", url, "--body", body]);
  memo.held.text = text;
  return "held";
}

/** A fresh memo: what the watcher has done, kept across restarts. */
export const newMemo = () => ({
  flakes: {},
  bisects: {},
  reverts: {},
  posted: {},
});

export function loadMemo(file) {
  try {
    return { ...newMemo(), ...JSON.parse(readFileSync(file, "utf8")) };
  } catch {
    return newMemo();
  }
}

export function saveMemo(file, memo) {
  mkdirSync(path.dirname(file), { recursive: true });
  writeFileSync(file, `${JSON.stringify(memo, null, 2)}\n`);
}

function dropBisectRefs({ gh, memo }) {
  for (const [sha, b] of Object.entries(memo.bisects)) {
    if (b.dropped) continue;
    try {
      gh([
        "api",
        "-X",
        "DELETE",
        `repos/{owner}/{repo}/git/refs/heads/${bisectBranch(sha)}`,
      ]);
    } catch (error) {
      rethrowOutage(error);
      // already gone
    }
    b.dropped = true;
  }
}

/** Reruns a known flake once and records the sighting; null when it is no known flake. */
function rerunFlake({ gh, s, branch, log }) {
  const flake = findFlake({ gh, failed: s.failed });
  if (!flake) return null;
  for (const run of new Set(s.failed.map((x) => runOf(x.url)).filter(Boolean)))
    gh(["run", "rerun", run, "--failed"]);
  const marker = `<!-- branch-watch sighting ${s.failingAt} -->`;
  const said = String(
    gh([
      "api",
      `repos/{owner}/{repo}/issues/${flake.number}/comments?per_page=100`,
      "--jq",
      ".[].body",
    ]),
  ).includes(marker);
  if (!said) {
    gh([
      "issue",
      "comment",
      String(flake.number),
      "--body",
      `Sighting on ${branch} at ${short(s.failingAt)}: ${s.failed.map((x) => x.url).join(" ")} (${flake.specs.join(", ")}). Rerun once by the branch watcher.\n${marker}`,
    ]);
  }
  log(`known flake #${flake.number}: rerun ${short(s.failingAt)} once`);
  return flake;
}

/** Bisects one more merge, or reports that one is running. */
function bisectStep({ s, branch, gh, api, memo, log, now }) {
  if (s.running.length) return "bisecting";
  const waiting = s.suspects.find((x) => memo.bisects[x.sha]);
  if (waiting) {
    if ((now - memo.bisects[waiting.sha].at) / 6e4 < BISECT_TIMEOUT_MINUTES)
      return "bisecting";
    postForPerson({
      gh,
      memo,
      branch,
      key: `bisect-${short(waiting.sha)}`,
      title: `the bisect run on ${short(waiting.sha)} never reported`,
      body: report(branch, s),
    });
    return "needs-person";
  }
  const next = nextBisect({
    suspects: s.suspects,
    specs: failingSpecPaths({ gh, failed: s.failed }),
    filesOf: (sha) => api.files(sha),
  });
  try {
    memo.bisects[next.sha] = {
      at: now,
      ...dispatchBisect({ gh, sha: next.sha, failed: s.failed }),
    };
  } catch (error) {
    rethrowOutage(error);
    postForPerson({
      gh,
      memo,
      branch,
      key: `bisect-${short(next.sha)}`,
      title: `could not bisect ${short(next.sha)}`,
      body: `${report(branch, s)}\n\n${error.message}`,
    });
    return "needs-person";
  }
  log(`bisecting: ${short(next.sha)} ${next.title}`);
  return "bisect";
}

/**
 * One acting step over the plain-object `memo` (newMemo); returns the action:
 * "flake-rerun", "hold" (in the fix window), "bisect", "bisecting",
 * "await-fix-run" (a later push run still going at the window's end),
 * "revert", "await-revert", "close-revert", "reopen", "needs-person",
 * "backstop", "held" (merges held on an out-of-reach verdict) or "none".
 */
export function actStep({
  s,
  branch,
  gh,
  git,
  memo,
  api = branchApi(gh),
  log = () => {},
  now = Date.now(),
}) {
  if (s.state === "pending" && s.held)
    return heldStep({ s, branch, gh, memo, now });
  delete memo.held;
  if (s.state === "red") {
    if (s.paused) {
      postForPerson({
        gh,
        memo,
        branch,
        key: `backstop-${short(s.failingAt)}`,
        title: `red for over ${RED_PAUSE_HOURS}h`,
        body: report(branch, s),
      });
      return "backstop";
    }
    // Before a red counts as a break: a known flake is rerun once, and its
    // issue gets the sighting. The fix window then counts from the rerun.
    const f = (memo.flakes[s.failingAt] ??= {});
    if (!f.checked) {
      // Marked checked only once the flake lookup answered: an outage
      // propagates first, and the next round looks again.
      const flake = rerunFlake({ gh, s, branch, log });
      f.checked = true;
      if (flake) {
        f.at = now;
        return "flake-rerun";
      }
    }
    const sinceRerun = f.at ? (now - f.at) / 6e4 : Infinity;
    if (sinceRerun < FIX_WINDOW_MINUTES) return "hold";
    if (!s.bounded) {
      postForPerson({
        gh,
        memo,
        branch,
        key: `unbounded-${short(s.failingAt)}`,
        title: "red, and no passing run within reach to bisect from",
        body: `${report(branch, s)}\n\nNo commit within reach passed these checks, so the watcher reverts nothing. When the earlier merges never ran them (a platform suite), run them there (\`gh workflow run <workflow> --ref <a branch at the merge>\`) or name the culprit by hand.`,
      });
      return "needs-person";
    }
    if (!s.culprit) return bisectStep({ s, branch, gh, api, memo, log, now });
    dropBisectRefs({ gh, memo });
    const c = s.culprit;
    const r = (memo.reverts[c.sha] ??= { culprit: c });
    if (Math.min(s.redMinutes, sinceRerun) < FIX_WINDOW_MINUTES) return "hold";
    if (s.fixPending) return "await-fix-run";
    const open = findRevert({ gh, sha: c.sha });
    if (open) {
      r.revert = open;
      return "await-revert";
    }
    try {
      const url = openRevert({ gh, git, branch, culprit: c });
      r.revert = { url, state: "OPEN" };
      log(`opened ${url}, reverting ${short(c.sha)}`);
      return "revert";
    } catch (error) {
      rethrowOutage(error);
      postForPerson({
        gh,
        memo,
        branch,
        key: `revert-${short(c.sha)}`,
        title: `could not revert ${short(c.sha)}`,
        body: `${report(branch, s)}\n\n${error.message}`,
      });
      return "needs-person";
    }
  }
  if (s.state === "green") {
    dropBisectRefs({ gh, memo });
    for (const r of Object.values(memo.reverts)) {
      if (r.done) continue;
      const pr = findRevert({ gh, sha: r.culprit.sha });
      if (!pr) continue;
      if (pr.state === "OPEN") {
        gh([
          "pr",
          "close",
          String(pr.number),
          "--delete-branch",
          "--comment",
          `${branch} is green again at ${short(s.tip)}: a fix landed, so this revert is not needed.`,
        ]);
        r.done = "closed";
        log(`closed revert #${pr.number}: ${branch} is green`);
        return "close-revert";
      }
      if (!r.culprit.pr) {
        r.done = "merged";
        continue;
      }
      r.done = reopenOriginal({ gh, branch, culprit: r.culprit });
      log(`reopened #${r.culprit.pr} as ${r.done}`);
      return "reopen";
    }
  }
  return "none";
}

export function parseArgs(argv) {
  const out = {
    once: false,
    untilGreen: false,
    act: false,
    interval: 300,
    depth: 20,
    json: false,
  };
  for (let i = 0; i < argv.length; i++) {
    const a = argv[i];
    const num = () => {
      const v = Number(argv[++i]);
      if (!(v > 0)) throw new Error(`${a} takes a positive number`);
      return v;
    };
    if (a === "--once") out.once = true;
    else if (a === "--until-green") out.untilGreen = true;
    else if (a === "--act") out.act = true;
    else if (a === "--worktree") out.worktree = argv[++i];
    else if (a === "--state") out.stateFile = argv[++i];
    else if (a === "--interval") out.interval = num();
    else if (a === "--depth") out.depth = num();
    else if (a === "--json") out.json = true;
    else if (!a.startsWith("-") && !out.branch) out.branch = a;
    else throw new Error(`unknown argument: ${a}`);
  }
  if (!isReleaseBranch(out.branch)) {
    throw new Error(
      "usage: branch-watch.mjs <release/x.y[.z]> [--act --worktree <dir> [--state <file>]] [--once] [--until-green] [--interval <s>] [--depth <n>] [--json]",
    );
  }
  if (out.once && out.untilGreen)
    throw new Error("--once and --until-green are exclusive");
  if (out.act && (out.once || out.untilGreen))
    throw new Error("--act runs alone");
  if (out.act && !out.worktree)
    throw new Error(
      "--act needs --worktree <dir>, a scratch worktree for the revert",
    );
  return out;
}

/** Where --act keeps its memo by default: the clone's git directory, shared by its worktrees. */
export function defaultStateFile(git, worktree, branch) {
  const common = git(["rev-parse", "--git-common-dir"]).trim();
  return path.resolve(
    worktree,
    common,
    "branch-watch",
    `${branch.replace(/\//g, "-")}.json`,
  );
}

/** Polls until the state this mode waits for; resolves to the last state. */
export async function watchBranch({
  branch,
  once = false,
  untilGreen = false,
  act = false,
  worktree,
  stateFile,
  interval = 300,
  depth = 20,
  api = branchApi(),
  gh = defaultGh,
  git = worktree ? defaultGit(worktree) : null,
  memo,
  clock = () => Date.now(),
  log = (l) => console.error(l),
  sleep = (ms) => new Promise((r) => setTimeout(r, ms)),
}) {
  const file =
    act && !memo && !stateFile
      ? defaultStateFile(git, worktree, branch)
      : stateFile;
  memo ??= file ? loadMemo(file) : newMemo();
  let last = "";
  let errors = 0;
  for (;;) {
    let s;
    let action = "none";
    try {
      s = withMacFailures(
        branchState({ branch, api, depth, now: clock() }),
        api,
        branch,
      );
      if (act)
        action = actStep({ s, branch, gh, git, memo, api, log, now: clock() });
      errors = 0;
    } catch (error) {
      // An outage waits for GitHub, however long; only other errors count.
      if (error instanceof TransientError) {
        log(`waiting: GitHub unreachable (${error.message})`);
        await sleep(interval * 1000);
        continue;
      }
      if (++errors >= 3) return { state: "error", why: error.message };
      log(`warning: ${error.message}`);
      await sleep(interval * 1000);
      continue;
    } finally {
      if (act && file) saveMemo(file, memo);
    }
    const macs = macLines(s);
    const line = [s.state, s.tip, s.culprit?.sha, action, ...macs].join(" ");
    if (line !== last)
      log([report(branch, s).split("\n")[0], ...macs].join("\n"));
    last = line;
    if (once) return s;
    if (act) {
      if (action === "backstop" || action === "needs-person") return s;
    } else if (untilGreen ? s.state === "green" : s.state === "red") return s;
    await sleep(interval * 1000);
  }
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  let opts;
  try {
    opts = parseArgs(process.argv.slice(2));
  } catch (e) {
    console.error(e.message);
    process.exit(EXIT.error);
  }
  const s = await watchBranch(opts);
  if (s.state === "error") {
    console.error(s.why);
    process.exit(EXIT.error);
  }
  console.log(opts.json ? JSON.stringify(s, null, 2) : report(opts.branch, s));
  process.exit(EXIT[s.state]);
}
