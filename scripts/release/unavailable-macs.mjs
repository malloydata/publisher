#!/usr/bin/env node
// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Which Mac jobs of a macOS and Windows run never ran because GitHub gave them
// no machine. Such a job is unavailable, not failed: it holds no pull request,
// landing or release, and is named wherever it is let through
// (docs/release-process.md, "Mac failures that do not hold a release"). A Mac test that ran and
// failed still counts, on later commits too until that job passes, and Windows
// must always run and pass.
//
//   unavailable-macs.mjs --sha <sha> --run <gate run id>
//
// prints the unavailable Mac jobs of a run of release-gates.yml on <sha>, or
// nothing. release-gates.yml's `mark` job reads it. Any error exits 1, and the
// mark is then decided as if every Mac were needed.

import { execFileSync } from "node:child_process";
import { fileURLToPath } from "node:url";

/** The macOS and Windows roll-up's name inside the workflow that calls it. */
export const ROLLUP = "Platform: (macOS, Windows)";

/** The job-name prefix of the release gates' macOS and Windows jobs. */
export const GATE_PREFIX = "Gate (macOS, Windows) / ";

/** What a gate mark's description says when it passed without every Mac. */
export const NOTE = "Macs unavailable";

/** Job states in which no machine has been given yet. */
const WAITING = new Set(["queued", "waiting", "requested", "pending"]);

const on = (os) => (j) =>
  (j.labels ?? []).some((l) => new RegExp(`^${os}\\b`, "i").test(String(l)));

export const isMacJob = on("macos");
const isWindowsJob = on("windows");

/**
 * Whether a job never got a machine: cancelled with no runner and no step run.
 * One cancelled while running has both. GitHub's "was not acquired by Runner"
 * annotation is not used: a re-run's job can lack it (run 51180342479).
 */
export const neverStarted = (j) =>
  j.conclusion === "cancelled" &&
  !j.runner_id &&
  Array.isArray(j.steps) &&
  j.steps.length === 0;

/** Whether an attempt of a job says nothing about the code: no machine, given up or still queued. */
const idle = (j) => neverStarted(j) || (WAITING.has(j.status) && !j.runner_id);

const lines = (out) =>
  String(out)
    .split("\n")
    .filter(Boolean)
    .map((l) => JSON.parse(l));

/**
 * The jobs of every attempt of a run; `gh` takes gh's arguments and returns its
 * stdout. GitHub reports a job it stopped at its time limit as cancelled, told
 * apart by an annotation: a hang is a failure, so it reads `timed_out` here.
 */
export function runJobs(run, gh, repo = "{owner}/{repo}") {
  const timedOut = (j) =>
    j.conclusion === "cancelled" &&
    !!j.runner_id &&
    lines(
      gh([
        "api",
        "--paginate",
        `repos/${repo}/check-runs/${j.id}/annotations?per_page=100`,
        "--jq",
        ".[].message | tojson",
      ]),
    ).some((m) => m.includes("exceeded the maximum execution time"));
  return lines(
    gh([
      "api",
      "--paginate",
      `repos/${repo}/actions/runs/${run}/jobs?filter=all&per_page=100`,
      "--jq",
      ".jobs[] | {id, name, status, conclusion, run_attempt, runner_id, labels, steps, html_url, started_at, completed_at} | tojson",
    ]),
  ).map((j) => (timedOut(j) ? { ...j, conclusion: "timed_out" } : j));
}

/**
 * The names of a run's Mac jobs that count as unavailable, or none when the run
 * has to be judged as it stands. `jobs` are the run's, of all its attempts;
 * only those whose name starts with `prefix` are read, the roll-up aside.
 * There are some only when every other job is done: each Windows job passed (one
 * that never started did not), and each Mac job passed or never got a machine,
 * in every attempt. This run alone is read: macsToSkip reads the earlier ones.
 */
export function unavailableMacs(jobs, prefix) {
  const byName = new Map();
  for (const j of jobs)
    if (j.name.startsWith(prefix) && j.name !== prefix + ROLLUP)
      byName.set(j.name, [...(byName.get(j.name) ?? []), j]);
  const missing = [];
  let windows = false;
  for (const [name, all] of byName) {
    const last = all.reduce((a, b) => (b.run_attempt > a.run_attempt ? b : a));
    if (isMacJob(last)) {
      if (last.conclusion === "success") continue;
      if (!all.every((j) => j.conclusion === "success" || idle(j))) return [];
      missing.push(name);
    } else {
      const ok = isWindowsJob(last) ? ["success"] : ["success", "skipped"];
      if (!ok.includes(last.conclusion)) return [];
      windows ||= isWindowsJob(last);
    }
  }
  return windows ? missing : [];
}

/** Those names for a message: "server (1/3), server (2/3)". */
export function macNames(names) {
  return names
    .map((n) => n.replace(/^.*Platform: \([^)]*\) /, "").split(", ")[0])
    .join(", ");
}

/** A job's name without the workflow that calls it, so a gate run and a branch's own run compare. */
const bare = (name) => name.slice(name.indexOf("Platform: ("));

/** Each Mac job's last result in a run: whether it passed, for those that ran to one. */
function macResults(jobs) {
  const out = new Map();
  for (const j of [...jobs].sort((a, b) => a.run_attempt - b.run_attempt)) {
    if (!isMacJob(j) || !j.conclusion) continue;
    if (["cancelled", "skipped"].includes(j.conclusion)) continue;
    out.set(bare(j.name), j.conclusion === "success");
  }
  return out;
}

/**
 * The recent runs of the workflows that run the suite, newest first: `sha` is the
 * commit each tested, `ran` the commit whose workflow files it ran.
 */
function suiteRuns(gh, repo) {
  return [
    ["release-gates.yml", "workflow_dispatch"],
    ["cross-platform-nightly.yml", "workflow_dispatch"],
    ["cross-platform-nightly.yml", "push"],
  ]
    .flatMap(([file, event]) =>
      lines(
        gh([
          "api",
          `repos/${repo}/actions/workflows/${file}/runs?event=${event}&per_page=100`,
          "--jq",
          ".workflow_runs[] | {id, title: .display_title, sha: .head_sha, branch: .head_branch} | tojson",
        ]),
      ),
    )
    .map((r) => ({
      ...r,
      ran: r.sha,
      // A gate run on main can test an older commit, which its name gives.
      sha:
        /^Release gates on ([0-9a-f]{40})$/.exec(r.title ?? "")?.[1] ?? r.sha,
    }))
    .sort((a, b) => b.id - a.id);
}

/**
 * The Mac jobs of `run`, a run of the suite on `sha`, that may be gone without:
 * unavailable there (unavailableMacs), and none of them failed the last time it
 * ran. A failure so stays until that same job passes, whatever commits follow.
 * Any of the runs below can hold with a failure. A pass clears one only when
 * the run's workflow files were reviewed, since a dispatch runs its own
 * branch's: files of a commit in `sha`'s history or main's, or for a pull
 * request those of `sha`, the reviewed head, itself.
 * The runs read are those of a commit in `sha`'s history on main or a release
 * branch, or, with `branch` (a pull request's), those of that branch, whose
 * earlier heads a force push can take out of its history. A job no recent run
 * ran has no failure to keep. Throws when a run cannot be read.
 */
export function macsToSkip({
  run,
  sha,
  prefix,
  gh,
  branch = null,
  repo = "{owner}/{repo}",
}) {
  const missing = unavailableMacs(runJobs(run, gh, repo), prefix);
  const open = new Set(missing.map(bare));
  if (!open.size) return [];
  // Each commit is compared once: many runs share one.
  const compared = new Map();
  const isIn = (commit, history) => {
    if (commit === history) return true;
    const range = `${commit}...${history}`;
    if (!compared.has(range)) {
      const status = gh([
        "api",
        `repos/${repo}/compare/${range}`,
        "--jq",
        ".status",
      ]);
      compared.set(
        range,
        ["ahead", "identical"].includes(String(status).trim()),
      );
    }
    return compared.get(range);
  };
  const inHistory = (r) =>
    /^(main|release\/.+)$/.test(r.branch ?? "") && isIn(r.sha, sha);
  const reviewed = (r) =>
    branch ? r.ran === sha : isIn(r.ran, sha) || isIn(r.ran, "main");
  for (const r of suiteRuns(gh, repo)) {
    if (!open.size) break;
    if (String(r.id) === String(run)) continue;
    const same = r.sha === sha;
    if (!same && !(branch ? r.branch === branch : inHistory(r))) continue;
    const results = macResults(runJobs(r.id, gh, repo));
    for (const name of [...open]) {
      if (!results.has(name)) continue;
      if (!results.get(name)) return [];
      if (reviewed(r)) open.delete(name);
    }
  }
  return missing;
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const option = (name) => process.argv[process.argv.indexOf(name) + 1];
  const [sha, run] = [option("--sha"), option("--run")];
  if (!/^[0-9a-f]{40}$/.test(sha ?? "") || !/^\d+$/.test(run ?? "")) {
    console.error(
      "usage: unavailable-macs.mjs --sha <full sha> --run <run id>",
    );
    process.exit(1);
  }
  const gh = (args) =>
    execFileSync("gh", args, { encoding: "utf8", maxBuffer: 64 << 20 });
  const names = macsToSkip({ run, sha, prefix: GATE_PREFIX, gh });
  if (names.length) console.log(macNames(names));
}
