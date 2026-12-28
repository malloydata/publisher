#!/usr/bin/env node
// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// What the Mac jobs of the suite did, for the two rules about them
// (docs/release-process.md, "Mac failures that do not hold a release"). Windows
// must always run and pass.
//
// - A landing or a release waits for no Mac. The Mac tests of the final code run
//   in release-macs.yml, and macTests names each job that has not passed there.
// - A pull request into main goes without a Mac that GitHub gave no machine
//   (macsToSkip), but not past a Mac test that ran and failed, on later commits
//   too until that job passes.
//
//   unavailable-macs.mjs --gate-run <id>
//
// prints what the Mac tests of the commit that run of release-gates.yml tested
// have not passed yet, "Macs not passed: server (1/3) running", or nothing.
// release-gates.yml's `mark` job puts it in the platform mark. Any error exits 1.

import { execFileSync } from "node:child_process";
import { fileURLToPath } from "node:url";

/** The macOS and Windows roll-up's name inside the workflow that calls it. */
export const ROLLUP = "Platform: (macOS, Windows)";

/** The workflow of the final code's Mac tests, its name, which its one job shares, and its Mac jobs. */
export const MAC_WORKFLOW = "release-macs.yml";
export const MAC_TESTS = "Release Mac tests";
export const MAC_JOBS = ["server (1/3)", "server (2/3)", "server (3/3)"];

/** The job of release-gates.yml that starts that workflow. */
export const MAC_START = "Start the Mac tests";

/**
 * The job-name prefix of a platform gate that also runs the Macs: that of a
 * release branch whose release-gates.yml does not start release-macs.yml.
 */
export const GATE_PREFIX = "Gate (macOS, Windows) / ";

/** What a merge into main says of the Macs it went without. */
export const NOTE = "Macs unavailable";

/** What a platform mark, a landing and a release say of Mac jobs that have not passed. */
export const NOT_PASSED = "Macs not passed";

/**
 * Whether `names` hold every Windows job of the suite: the client suites and
 * each server shard, `server (1/n)` to `server (n/n)`. A run still going, or a
 * list cut short, can show fewer, and those say nothing of the rest.
 * cross-platform-tests.yml's matrix is held to this by release-branch-ci.spec.ts.
 */
export function everyWindowsJob(names) {
  const suites = [...names]
    .map((n) => /Platform: \(windows-[^)]*\) (.+)$/.exec(n)?.[1])
    .filter(Boolean);
  const shards = suites
    .map((s) => /^server \((\d+)\/(\d+)\)/.exec(s))
    .filter(Boolean);
  const of = Number(shards[0]?.[2] ?? 0);
  return (
    of > 0 &&
    shards.every((m) => Number(m[2]) === of) &&
    new Set(shards.map((m) => Number(m[1]))).size === of &&
    suites.some((s) => s.includes("SDK"))
  );
}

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
 * that never started did not), and each Mac job passed, or got no machine in its
 * last attempt and passed the last time it ran in this run, if it did.
 * This run alone is read: macsToSkip reads the earlier ones.
 */
export function unavailableMacs(jobs, prefix) {
  const byName = new Map();
  for (const j of jobs)
    if (j.name.startsWith(prefix) && j.name !== prefix + ROLLUP)
      byName.set(j.name, [...(byName.get(j.name) ?? []), j]);
  const missing = [];
  let windows = false;
  for (const [name, all] of byName) {
    const newest = (js) =>
      js.reduce((a, b) => (b.run_attempt > a.run_attempt ? b : a));
    const last = newest(all);
    if (isMacJob(last)) {
      if (last.conclusion === "success") continue;
      if (!idle(last)) return [];
      const ran = all.filter((j) => !idle(j));
      if (ran.length && newest(ran).conclusion !== "success") return [];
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

/** What a Mac job is doing or did, short of a pass. */
const macState = (j) =>
  !j || j.conclusion === "skipped"
    ? "missing"
    : j.conclusion === "cancelled"
      ? "cancelled"
      : j.conclusion
        ? "failed"
        : j.status === "in_progress"
          ? "running"
          : "waiting";

/**
 * Each Mac job of `jobs`, a run's newest attempt, that has not passed:
 * "Macs not passed: server (1/3) running, server (2/3) missing", or "" when all
 * of MAC_JOBS passed.
 */
export function macsNotPassed(jobs) {
  const by = new Map(
    jobs
      .filter((j) => /Platform: \(macos-/.test(j.name))
      .map((j) => [macNames([j.name]), j]),
  );
  const open = MAC_JOBS.filter((n) => by.get(n)?.conclusion !== "success");
  return open.length
    ? `${NOT_PASSED}: ${open.map((n) => `${n} ${macState(by.get(n))}`).join(", ")}`
    : "";
}

/**
 * The newest run of release-macs.yml that tested `sha`: what has not passed in
 * it (macsNotPassed; with no such run, every job is missing) and its link.
 * Throws when GitHub cannot be read.
 */
export function macTests({ gh, sha, repo = "{owner}/{repo}" }) {
  const run = lines(
    gh([
      "api",
      `repos/${repo}/actions/workflows/${MAC_WORKFLOW}/runs?event=workflow_dispatch&per_page=100`,
      "--jq",
      ".workflow_runs[] | {id, title: .display_title, url: .html_url} | tojson",
    ]),
  )
    .filter((r) => r.title === `${MAC_TESTS} on ${sha}`)
    .sort((a, b) => b.id - a.id)[0];
  const jobs = run
    ? lines(
        gh([
          "api",
          "--paginate",
          `repos/${repo}/actions/runs/${run.id}/jobs?filter=latest&per_page=100`,
          "--jq",
          ".jobs[] | {name, status, conclusion} | tojson",
        ]),
      )
    : [];
  return { note: macsNotPassed(jobs), url: run?.url ?? "" };
}

/** macTests of the commit that `run`, a run of release-gates.yml, says it tested. */
export function macTestsOfGate({ gh, run, repo = "{owner}/{repo}" }) {
  const title = gh([
    "api",
    `repos/${repo}/actions/runs/${run}`,
    "--jq",
    ".display_title",
  ]);
  const sha = /^Release gates on ([0-9a-f]{40})$/.exec(
    String(title).trim(),
  )?.[1];
  if (!sha) throw new Error(`run ${run} names no commit it gated`);
  return macTests({ gh, sha, repo });
}

/** A job's name without the workflow that calls it, so a gate run and a branch's own run compare. */
const bare = (name) => name.slice(name.indexOf("Platform: ("));

/** The Mac jobs that ran to a result in a run, in every attempt: whether each passed, and when. */
const macResults = (jobs) =>
  jobs
    .filter(
      (j) =>
        isMacJob(j) &&
        j.conclusion &&
        !["cancelled", "skipped"].includes(j.conclusion),
    )
    .map((j) => ({
      name: bare(j.name),
      ok: j.conclusion === "success",
      at: Date.parse(j.completed_at ?? ""),
    }));

/**
 * The recent runs of the workflows that run the suite, the last to end first:
 * `sha` is the commit each tested, `ran` the commit whose workflow files it ran,
 * `ended` when its last attempt did, or Infinity for one that has not.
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
          ".workflow_runs[] | {id, title: .display_title, sha: .head_sha, branch: .head_branch, status, updated_at} | tojson",
        ]),
      ),
    )
    .map((r) => ({
      ...r,
      ran: r.sha,
      ended:
        (r.status === "completed" && Date.parse(r.updated_at ?? "")) ||
        Infinity,
      // A gate run on main can test an older commit, which its name gives.
      sha:
        /^Release gates on ([0-9a-f]{40})$/.exec(r.title ?? "")?.[1] ?? r.sha,
    }))
    .sort((a, b) => (a.ended === b.ended ? b.id - a.id : b.ended - a.ended));
}

/**
 * The Mac jobs of `run`, a run of the suite on `sha`, that may be gone without:
 * unavailable there (unavailableMacs), and none of them failed the last time it
 * ran. A failure so stays until that same job passes, whatever commits follow.
 * An earlier attempt of `run` that passed counts like any other pass. A pass
 * clears a failure when that job ran later (an old run can be rerun, so the
 * jobs' times decide) and on the commit that failed or one after it: a later
 * pass on an older commit says nothing of what a newer one broke.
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
  const jobs = runJobs(run, gh, repo);
  const missing = unavailableMacs(jobs, prefix);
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
  const reviewed = (r) =>
    branch ? r.ran === sha : isIn(r.ran, sha) || isIn(r.ran, "main");
  // Each job's failures, and its passes in reviewed runs: when, on which commit.
  const failures = [];
  const passes = [];
  const cleared = (name, commit, at) =>
    passes.some(
      (p) =>
        p.name === name && p.at > at && (p.sha === sha || isIn(commit, p.sha)),
    );
  for (const r of suiteRuns(gh, repo)) {
    const own = String(r.id) === String(run);
    const mine = own || r.sha === sha;
    const line = branch
      ? r.branch === branch
      : /^(main|release\/.+)$/.test(r.branch ?? "");
    if (!mine && !line) continue;
    // Whatever failed in it, a pass already read clears.
    if ([...open].every((name) => cleared(name, r.sha, r.ended))) continue;
    if (!mine && !branch && !isIn(r.sha, sha)) continue;
    for (const j of macResults(own ? jobs : runJobs(r.id, gh, repo))) {
      if (!open.has(j.name)) continue;
      // Fails closed: with no time, a failure is never cleared and a pass clears none.
      if (!j.ok)
        failures.push({ name: j.name, sha: r.sha, at: j.at || Infinity });
      else if (j.at && reviewed(r))
        passes.push({ name: j.name, sha: r.sha, at: j.at });
    }
  }
  return failures.every((f) => cleared(f.name, f.sha, f.at)) ? missing : [];
}

/** `gh` for a script that a workflow runs: its stdout, or a throw. */
export const ghOut = (args) =>
  execFileSync("gh", args, { encoding: "utf8", maxBuffer: 64 << 20 });

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const run = process.argv[process.argv.indexOf("--gate-run") + 1];
  if (!/^\d+$/.test(run ?? "")) {
    console.error("usage: unavailable-macs.mjs --gate-run <run id>");
    process.exit(1);
  }
  const { note } = macTestsOfGate({ gh: ghOut, run });
  if (note) console.log(note);
}
