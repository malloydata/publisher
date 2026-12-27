#!/usr/bin/env node
// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Waits for the checks on one commit to finish, then exits with the result,
// so an agent runs it in the background and is woken by its exit instead of
// polling CI in its own turns (docs/release-process.md, "Costs").
//
//   watch-ci.mjs --pr <n>                 the PR's head commit
//   watch-ci.mjs --branch <b>             the branch's head on GitHub
//   watch-ci.mjs --sha <sha>              one commit
//     [--interval <s>] [--timeout <min>] [--settle <s>] [--fail-fast]
//     [--ignore <regex>]... [--json]
//
// The checks are the commit's check runs (latest attempt of each) and its
// commit statuses, each name's newest run. It waits until every one is
// complete, and the verdict is confirmed by one more poll (a workflow started
// by another's end, or a preempted job's re-run, comes a little later); with
// --fail-fast it stops at the first failure. A check whose name matches an --ignore regex
// is left out (default: CodeRabbit, which is requested, never waited for).
// It exits
//
//   0  every check passed (success, neutral or skipped)
//   1  a check failed (failure, cancelled, timed out, action required, …)
//   2  --timeout passed with checks still running
//   3  no check appeared within --settle seconds, GitHub could not be read,
//      or the arguments are wrong
//   4  --pr or --branch: the head moved; watch the new head
//
// and prints one line per change, then the result with each failed check's
// link (or, with --json, the result as JSON on stdout).

import { spawnSync } from "node:child_process";
import { fileURLToPath } from "node:url";

export const EXIT = { pass: 0, fail: 1, timeout: 2, none: 3, moved: 4 };
const PASSED = new Set(["success", "neutral", "skipped"]);

/** One check, from a check run (`gh api …/check-runs`) or a commit status. */
export function fromCheckRun(c) {
  // `stale`: GitHub gave up on a run that may yet be re-run; not a verdict.
  const state =
    c.status !== "completed" || c.conclusion === "stale"
      ? "pending"
      : PASSED.has(c.conclusion)
        ? "pass"
        : "fail";
  return {
    name: c.name,
    state,
    detail: c.status === "completed" ? c.conclusion : c.status,
    url: c.html_url ?? c.details_url ?? "",
    at: c.started_at ?? "",
    done: c.completed_at ?? "",
    id: c.id,
  };
}

/** Each check name's newest run: a push run and a later dispatch (or a
 * re-run) of the same job on one commit are one check. */
export function newestByName(runs) {
  const by = new Map();
  for (const r of runs) {
    const had = by.get(r.name);
    if (!had || String(r.at) > String(had.at)) by.set(r.name, r);
  }
  return [...by.values()];
}

export function fromStatus(s) {
  const state =
    s.state === "success" ? "pass" : s.state === "pending" ? "pending" : "fail";
  return {
    name: s.context,
    state,
    detail: s.state,
    url: s.target_url ?? "",
  };
}

/** The commit's checks in one verdict: pending while any runs, else fail if
 * any failed, else pass; `none` when there is no check at all. */
export function verdict(checks, ignore = []) {
  const kept = checks.filter((c) => !ignore.some((re) => re.test(c.name)));
  const by = (s) => kept.filter((c) => c.state === s);
  const failed = by("fail");
  const pending = by("pending");
  const state = !kept.length
    ? "none"
    : pending.length
      ? "pending"
      : failed.length
        ? "fail"
        : "pass";
  return { state, failed, pending, passed: by("pass"), total: kept.length };
}

/** `gh` through the shell; throws on a failure. */
export function defaultGh(args) {
  const r = spawnSync("gh", args, { encoding: "utf8", maxBuffer: 64 << 20 });
  if (r.error) throw r.error;
  if (r.status !== 0)
    throw new Error(`gh ${args.join(" ")}: ${r.stderr.trim()}`);
  return r.stdout;
}

const lines = (out) =>
  out
    .split("\n")
    .filter(Boolean)
    .map((l) => JSON.parse(l));

/** A check run's failure annotations as short lines: the failed specs a test
 * job named with `::error` (scripts/ci/junit-failures.mjs), which outlive a
 * log GitHub truncated. */
export function failureNotes(raw, max = 20) {
  const notes = raw
    .filter((a) => a.annotation_level === "failure")
    .map((a) =>
      `${a.path && a.path !== ".github" ? `${a.path}${a.start_line ? `:${a.start_line}` : ""} ` : ""}${a.message}`.trim(),
    );
  return notes.length > max
    ? [...notes.slice(0, max), `… and ${notes.length - max} more`]
    : notes;
}

/** Reads the head of a PR or branch, and a commit's checks. */
export function github(gh = defaultGh) {
  return {
    annotations: (id) =>
      failureNotes(
        lines(
          gh([
            "api",
            "--paginate",
            `repos/{owner}/{repo}/check-runs/${id}/annotations?per_page=100`,
            "--jq",
            ".[] | tojson",
          ]),
        ),
      ),
    prHead: (n) =>
      JSON.parse(gh(["pr", "view", String(n), "--json", "headRefOid"]))
        .headRefOid,
    branchHead: (b) =>
      gh([
        "api",
        `repos/{owner}/{repo}/branches/${encodeURIComponent(b)}`,
        "--jq",
        ".commit.sha",
      ]).trim(),
    checks: (sha) => [
      ...newestByName(
        lines(
          gh([
            "api",
            "--paginate",
            `repos/{owner}/{repo}/commits/${sha}/check-runs?per_page=100`,
            "--jq",
            ".check_runs[] | tojson",
          ]),
        ).map(fromCheckRun),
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
        // The statuses list every update, newest first: keep each context's latest.
        .filter(
          (s, i, all) => all.findIndex((x) => x.context === s.context) === i,
        )
        .map(fromStatus),
    ],
  };
}

/** Waits for the checks on the target's commit; resolves to the result. */
export async function watch({
  pr,
  branch,
  sha,
  interval = 60,
  timeout = 180,
  settle = 180,
  failFast = false,
  ignore = [/coderabbit/i],
  api = github(),
  sleep = (ms) => new Promise((r) => setTimeout(r, ms)),
  clock = () => Date.now(),
  log = (l) => console.error(l),
}) {
  const head = () =>
    pr ? api.prHead(pr) : branch ? api.branchHead(branch) : sha;
  const target = pr ? `#${pr}` : branch ? branch : sha.slice(0, 12);
  let commit;
  try {
    commit = head();
  } catch (error) {
    return { result: "none", target, why: error.message };
  }
  const start = clock();
  let last = "";
  let errors = 0;
  // A verdict holds only when the next poll sees the same one: a workflow
  // another's end starts (workflow_run) comes a little later, and
  // rerun-preempted.yml re-runs a job that never got a runner.
  let seen = "";
  for (;;) {
    let v;
    try {
      if (pr || branch) {
        // A newer push replaces (and cancels) a pending run on the old head.
        const now = head();
        if (now !== commit) {
          return { result: "moved", target, sha: commit, moved: now };
        }
      }
      v = verdict(api.checks(commit), ignore);
      errors = 0;
    } catch (error) {
      // A blip reading GitHub is retried; three in a row end the watch.
      if (++errors >= 3) {
        return { result: "none", target, sha: commit, why: error.message };
      }
      log(`warning: ${error.message}`);
      await sleep(interval * 1000);
      continue;
    }
    const line =
      `${target} ${commit.slice(0, 12)}: ${v.state}, ${v.passed.length}/${v.total} passed` +
      (v.failed.length
        ? `, failed ${v.failed.map((c) => c.name).join(", ")}`
        : "") +
      (v.pending.length ? `, ${v.pending.length} running` : "");
    if (line !== last) log(line);
    last = line;
    const elapsed = (clock() - start) / 1000;
    if (v.state === "pass" || v.state === "fail") {
      const key = `${v.state} ${v.total} ${v.failed.map((c) => c.name).join(",")}`;
      if (seen === key) {
        return { result: v.state, target, sha: commit, ...v };
      }
      seen = key;
    } else {
      seen = "";
    }
    if (failFast && v.failed.length) {
      return { result: "fail", target, sha: commit, ...v };
    }
    if (v.state === "none" && elapsed >= settle) {
      return {
        result: "none",
        target,
        sha: commit,
        why: `no check appeared in ${settle}s`,
      };
    }
    if (elapsed >= timeout * 60) {
      return { result: "timeout", target, sha: commit, ...v };
    }
    await sleep(interval * 1000);
  }
}

/** The result as the lines a person (or an agent woken by the exit) reads. */
export function report(r) {
  const at = r.sha ? `${r.target} ${r.sha.slice(0, 12)}` : r.target;
  switch (r.result) {
    case "pass":
      return `CI ${at}: passed (${r.total} checks)`;
    case "fail":
      return [
        `CI ${at}: FAILED ${r.failed.length} of ${r.total}${r.pending.length ? ` (${r.pending.length} still running)` : ""}`,
        ...r.failed.flatMap((c) => [
          `  ${c.name}: ${c.detail} ${c.url}`.trimEnd(),
          ...(c.notes ?? []).map((n) => `    ${n}`),
        ]),
      ].join("\n");
    case "timeout":
      return [
        `CI ${at}: timed out with ${r.pending.length} running`,
        ...r.pending.map((c) => `  ${c.name} ${c.url}`.trimEnd()),
      ].join("\n");
    case "moved":
      return `CI ${r.target}: the head moved from ${r.sha.slice(0, 12)} to ${r.moved.slice(0, 12)}; watch the new head`;
    default:
      return `CI ${at}: ${r.why}`;
  }
}

export function parseArgs(argv) {
  const opts = { ignore: [] };
  for (let i = 0; i < argv.length; i++) {
    const a = argv[i];
    const value = () => {
      const v = argv[++i];
      if (v === undefined) throw new Error(`${a} needs a value`);
      return v;
    };
    if (a === "--pr") opts.pr = Number(value().replace(/^#/, ""));
    else if (a === "--branch") opts.branch = value();
    else if (a === "--sha") opts.sha = value();
    else if (a === "--interval") opts.interval = Number(value());
    else if (a === "--timeout") opts.timeout = Number(value());
    else if (a === "--settle") opts.settle = Number(value());
    else if (a === "--ignore") opts.ignore.push(new RegExp(value(), "i"));
    else if (a === "--fail-fast") opts.failFast = true;
    else if (a === "--json") opts.json = true;
    else throw new Error(`unknown argument ${a}`);
  }
  const targets = ["pr", "branch", "sha"].filter((k) => opts[k] !== undefined);
  if (targets.length !== 1) {
    throw new Error("name one of --pr <n>, --branch <b> or --sha <sha>");
  }
  if (opts.pr !== undefined && !(Number.isInteger(opts.pr) && opts.pr > 0)) {
    throw new Error("--pr takes a PR number");
  }
  for (const k of ["interval", "timeout", "settle"]) {
    if (opts[k] !== undefined && !(opts[k] > 0)) {
      throw new Error(`--${k} takes a positive number`);
    }
  }
  if (!opts.ignore.length) delete opts.ignore;
  return opts;
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  let opts;
  try {
    opts = parseArgs(process.argv.slice(2));
  } catch (error) {
    console.error(`watch-ci: ${error.message}`);
    process.exit(EXIT.none);
  }
  const r = await watch(opts);
  // A failed test job names its failed specs in annotations; a log cut off by
  // GitHub does not. Best effort: a read that fails leaves the link alone.
  for (const c of r.failed ?? []) {
    if (!c.id) continue;
    try {
      c.notes = github().annotations(c.id);
    } catch {}
  }
  if (opts.json) console.log(JSON.stringify(r));
  else console.log(report(r));
  process.exit(EXIT[r.result]);
}
