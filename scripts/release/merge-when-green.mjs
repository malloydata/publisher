#!/usr/bin/env node
// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Merge pull requests once their required checks pass at the head they had when
// this ran, holding any that touch a CODEOWNERS path until the code owner has
// approved that same head.
//
//   node scripts/release/merge-when-green.mjs [--dry-run] [--interval <seconds>]
//     [--wait-timeout <minutes>] [--base <branch>] <pr>...
//
// For each PR it:
//   1. pins the head sha now;
//   2. waits while any run of a workflow that reports a required check is
//      queued, in progress or waiting for that head, so a failure left over
//      from an earlier run (a close and reopen, a rerun) is never read while
//      its replacement is still coming. Runs of other workflows (CodeQL's
//      dynamic run, say) are ignored;
//   3. waits until every status check the base branch's rulesets require
//      (`GET /repos/{owner}/{repo}/rules/branches/{branch}`) has reported by
//      name, and each passed or was skipped (the newest run of each
//      check name counts, so a cancelled run a newer run superseded is
//      ignored). A required check that failed is reported, never retried: a
//      flake gets its `ci:flake` issue first, then a rerun, then this again;
//   4. if a changed file matches a `.github/CODEOWNERS` pattern (gitignore-style
//      globs, the last match wins), requires the owner's approval AT THE PINNED
//      HEAD: an APPROVED review whose commit is the head, or a PR comment by the
//      owner whose first line is exactly
//      "Maintainer review (YYYY-MM-DD): approved at head <first 10 of the sha>",
//      for example "Maintainer review (2026-12-20): approved at head a1b2c3d4e5". The comment
//      form exists because agents open PRs from the owner's account and GitHub
//      takes no review from a PR's author;
//   5. runs `gh pr merge <n> --squash --admin --match-head-commit <sha>`.
//
// A head that moved since pinning is refused, never merged, and a PR found
// merged at another head than the pin is reported as a failure. A GitHub outage
// (a DNS failure, a refused connection, a 5xx) is waited out with backoff, never
// read as a decision. A required check that has not reported or stays pending,
// or a relevant run still queued, after `--wait-timeout` minutes (default 90) ends the run
// with exit 2, naming what is still pending. `--dry-run` prints each decision once and merges nothing.
// `--base` names the branch the PRs target (default `main`); a PR into another
// branch is refused. There is no other merge logic: no labels, no release steps.

import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import {
  checksVerdict,
  ghRun,
  isTransient,
  requiredCheckNames,
  TransientError,
} from "./required-checks.mjs";

export { checksVerdict, isTransient, requiredCheckNames, TransientError };

const CODEOWNERS = new URL("../../.github/CODEOWNERS", import.meta.url);

/** Workflow-run statuses that mean a run for the head has not finished. */
const LIVE_RUN = new Set(["queued", "in_progress", "waiting", "requested", "pending"]);

/** The live statuses that mean a run has not started; these are timed out. */
const NOT_STARTED = new Set(["queued", "waiting", "requested", "pending"]);

/** The longest wait between rounds while GitHub is unreachable, in seconds. */
const MAX_BACKOFF = 900;

// ---- CODEOWNERS ------------------------------------------------------------

/** Rules in file order: `{ pattern, owners }`. Comments and blanks are dropped. */
export function parseCodeowners(text) {
  const rules = [];
  for (const raw of text.split(/\r?\n/)) {
    const line = raw.replace(/(^|\s)#.*$/, "").trim();
    if (!line) continue;
    const [pattern, ...owners] = line.split(/\s+/);
    rules.push({ pattern, owners, regex: patternToRegex(pattern) });
  }
  return rules;
}

/**
 * A gitignore-style pattern as a regex over a repo-relative path. A pattern
 * with no inner slash matches at any depth; a leading slash anchors it at the
 * root; a trailing slash means a directory. Whatever the pattern names, a path
 * under it matches too.
 */
export function patternToRegex(pattern) {
  let p = pattern;
  const dirOnly = p.endsWith("/");
  if (dirOnly) p = p.slice(0, -1);
  const anchored = p.startsWith("/") || p.includes("/");
  if (p.startsWith("/")) p = p.slice(1);
  let body = "";
  for (let i = 0; i < p.length; i++) {
    const c = p[i];
    if (c === "*") {
      if (p[i + 1] === "*") {
        i++;
        if (p[i + 1] === "/") {
          i++;
          body += "(?:.*/)?";
        } else {
          body += ".*";
        }
      } else {
        body += "[^/]*";
      }
    } else if (c === "?") {
      body += "[^/]";
    } else {
      body += c.replace(/[.+^${}()|[\]\\]/g, "\\$&");
    }
  }
  const prefix = anchored ? "^" : "^(?:.*/)?";
  return new RegExp(`${prefix}${body}(?:/.*)?$`);
}

/** The last rule that matches `file`, or null. A rule with no owners unowns it. */
export function ownersOf(rules, file) {
  let hit = null;
  for (const rule of rules) if (rule.regex.test(file)) hit = rule;
  return hit && hit.owners.length ? hit.owners : null;
}

/** The files that are owned, each with its owners. */
export function ownedFiles(rules, files) {
  const out = [];
  for (const file of files) {
    const owners = ownersOf(rules, file);
    if (owners) out.push({ file, owners });
  }
  return out;
}

// ---- Approval --------------------------------------------------------------

const login = (s) => String(s ?? "").replace(/^@/, "").toLowerCase();

/**
 * Whether `owners` approved `head`: an APPROVED review on that commit, or a
 * comment whose first line is exactly
 * "Maintainer review (YYYY-MM-DD): approved at head <first ten of the head>".
 * Team owners (`@org/team`) cannot be checked here and never count.
 */
export function approvedAtHead({ owners, head, reviews, comments }) {
  if (!owners.length) return null;
  const people = new Set(
    owners.filter((o) => !o.includes("/")).map(login),
  );
  const short = head.slice(0, 10);
  // Each person's latest decisive review counts: a later CHANGES_REQUESTED voids an earlier approval.
  const latest = new Map();
  for (const r of reviews ?? []) {
    if (r.state === "COMMENTED" || r.state === "PENDING") continue;
    latest.set(login(r.author?.login), r);
  }
  const review = [...latest].some(
    ([who, r]) => people.has(who) && r.state === "APPROVED" && r.commit?.oid === head,
  );
  if (review) return "review";
  const exact = new RegExp(`^Maintainer review \\(\\d{4}-\\d{2}-\\d{2}\\): approved at head ${short}$`);
  const comment = (comments ?? []).some(
    (c) =>
      people.has(login(c.author?.login)) &&
      exact.test(String(c.body ?? "").split(/\r?\n/)[0].trim()),
  );
  return comment ? "comment" : null;
}

// ---- gh --------------------------------------------------------------------

/** Run `gh`, throwing TransientError for an outage. */
function ghCall(gh, args) {
  const r = gh(args);
  if (isTransient(r)) {
    throw new TransientError(`gh ${args.slice(0, 2).join(" ")}: ${r.stderr.trim().split("\n").pop()}`);
  }
  return r;
}

function ghJson(gh, args, { okStatuses = [0] } = {}) {
  const r = ghCall(gh, args);
  if (!okStatuses.includes(r.status) && !r.stdout) {
    throw new Error(`gh ${args.join(" ")} exited ${r.status}: ${r.stderr}`.trim());
  }
  try {
    return JSON.parse(r.stdout || "null");
  } catch {
    throw new Error(`gh ${args.join(" ")}: ${r.stderr || r.stdout}`.trim());
  }
}

const view = (gh, pr, fields) =>
  ghJson(gh, ["pr", "view", String(pr), "--json", fields]);

/**
 * The runs for `sha` of the workflows that report a required check, that have
 * not finished: `{ name, status, createdAt }`. A workflow counts when one of its
 * runs for this commit holds a check run with a required name. Before any has
 * reported, every workflow on disk counts, and dynamic ones (CodeQL's default
 * setup) never do.
 */
export function liveRuns(gh, sha, required) {
  const want = new Set(required);
  const checkRuns = gh([
    "api", "--paginate", `repos/{owner}/{repo}/commits/${sha}/check-runs?per_page=100`,
    "--jq", '.check_runs[] | [.name, (.check_suite.id | tostring)] | @tsv',
  ]);
  const runs = gh([
    "api", "--paginate", `repos/{owner}/{repo}/actions/runs?head_sha=${sha}&per_page=100`,
    "--jq", '.workflow_runs[] | [.name, .path, .status, .created_at, (.check_suite_id | tostring)] | @tsv',
  ]);
  for (const r of [checkRuns, runs]) {
    if (isTransient(r)) throw new TransientError(`runs for ${sha.slice(0, 10)}: ${r.stderr.trim().split("\n").pop()}`);
    if (r.status !== 0) throw new Error(`could not list the runs for ${sha.slice(0, 10)}: ${r.stderr.trim()}`);
  }
  const rows = (out) => out.split(/\r?\n/).filter(Boolean).map((l) => l.split("\t"));
  const requiredSuites = new Set(rows(checkRuns.stdout).filter(([name]) => want.has(name)).map(([, suite]) => suite));
  const all = rows(runs.stdout).map(([name, path, status, createdAt, suite]) => ({ name, path, status, createdAt, suite }));
  const paths = new Set(all.filter((r) => requiredSuites.has(r.suite)).map((r) => r.path));
  const counts = (r) => (paths.size ? paths.has(r.path) : !r.path.startsWith("dynamic/"));
  return all
    .filter((r) => counts(r) && LIVE_RUN.has(String(r.status).toLowerCase()))
    .map(({ name, status, createdAt }) => ({ name, status, createdAt }));
}

const names = (runs) => [...new Set(runs.map((r) => r.name))].join("; ");

// ---- Decision --------------------------------------------------------------

/**
 * One PR's decision at its pinned head: `{ action, why }` where action is
 * "merge", "merged" (it already was, at the pin), "wait", "timeout" or "skip".
 * `since` is when waiting began and `now` the time, in milliseconds;
 * `waitTimeout` is in seconds.
 */
export function decide({
  gh, rules, pr, pinned, base = "main", required,
  since = Date.now(), now: clock = Date.now(), waitTimeout = 5400,
}) {
  const now = view(gh, pr, "state,headRefOid,baseRefName");
  if (now.state === "MERGED") {
    if (now.headRefOid === pinned) return { action: "merged", why: `merged at ${pinned.slice(0, 10)}` };
    return {
      action: "skip",
      why: `was merged at ${String(now.headRefOid).slice(0, 10)}, not the pinned ${pinned.slice(0, 10)}`,
    };
  }
  if (now.state !== "OPEN") return { action: "skip", why: `is ${now.state}` };
  if (now.headRefOid !== pinned) {
    return {
      action: "skip",
      why: `head moved from ${pinned.slice(0, 10)} to ${now.headRefOid.slice(0, 10)}; refused`,
    };
  }
  if (now.baseRefName !== base) {
    return { action: "skip", why: `targets ${now.baseRefName}, not ${base}; refused` };
  }
  if (isReleaseBase(base)) {
    // TODO(#2912): a PR into release/* needs DCO plus the independent reviewer's
    // marker, not CI. The marker's format is defined by #2912, which is not on
    // main yet; until it is, this mode refuses rather than guess at one.
    return { action: "skip", why: `merging into ${base} needs the review marker #2912 defines; not supported yet` };
  }
  // A run still going for this head may replace a failed check: read nothing until it ends.
  const limit = waitTimeout * 1000;
  const live = liveRuns(gh, pinned, required);
  if (live.length) {
    const stuck = live.filter((r) => NOT_STARTED.has(r.status) && clock - Date.parse(r.createdAt) > limit);
    if (stuck.length) {
      return { action: "timeout", why: `runs queued over ${waitTimeout / 60} minutes: ${names(stuck)}` };
    }
    return { action: "wait", why: `workflow runs not finished: ${names(live)}` };
  }
  const checks = ghJson(gh, [
    "pr", "checks", String(pr), "--required",
    "--json", "name,bucket,state,startedAt,workflow",
  ], { okStatuses: [0, 1, 8] });
  const v = checksVerdict(checks ?? [], required);
  if (v.state === "fail") {
    return {
      action: "skip",
      why:
        `required check failed: ${v.names.join("; ")}. Not retried: if it is a flake, ` +
        "record it on its ci:flake issue first, then rerun the failed jobs and run this again",
    };
  }
  if (v.state === "pending") {
    // No run for the head is going (checked above), so nothing will move a
    // check that is missing or stuck pending, such as a hung DCO status.
    if (clock - since > limit) {
      return {
        action: "timeout",
        why: `required checks still pending after ${waitTimeout / 60} minutes with no run going: ${v.names.join("; ") || "none reported"}`,
      };
    }
    const why = v.names.length ? `required checks pending: ${v.names.join("; ")}` : "no required checks reported yet";
    return { action: "wait", why };
  }
  // Every changed path, and a rename's old path too, so moving a file out of an owned path is caught.
  const listed = ghCall(gh, [
    "api", "--paginate", `repos/{owner}/{repo}/pulls/${pr}/files`,
    "--jq", '.[] | [.filename, (.previous_filename // "")] | @tsv',
  ]);
  if (listed.status !== 0 || !listed.stdout.trim()) {
    return { action: "skip", why: `could not list changed files (gh exited ${listed.status}); refused` };
  }
  const files = listed.stdout.split("\n").flatMap((l) => l.split("\t")).filter(Boolean);
  const owned = ownedFiles(rules, files);
  if (owned.length) {
    const owners = [...new Set(owned.flatMap((o) => o.owners))];
    const { reviews, comments } = view(gh, pr, "reviews,comments");
    // Each owned file needs one of its own owners.
    const unapproved = owned.filter(
      (o) => !approvedAtHead({ owners: o.owners, head: pinned, reviews, comments }),
    );
    if (unapproved.length) {
      const shown = unapproved.slice(0, 3).map((o) => o.file).join(", ");
      return {
        action: "skip",
        why:
          `touches code-owned paths (${shown}${unapproved.length > 3 ? ", ..." : ""}): needs ${owners.join(" or ")}'s ` +
          `approval at ${pinned.slice(0, 10)} (a review on that commit, or a "Maintainer review" comment ` +
          `containing "approved at head ${pinned.slice(0, 10)}"); not merged`,
      };
    }
  }
  return { action: "merge", why: "required checks pass" + (owned.length ? "; owner approved this head" : "") };
}

/** A release branch: `release/<minor>`. */
export const isReleaseBase = (base) => /^release\/[^/]+$/.test(base);

export function parseArgs(argv) {
  const out = { dryRun: false, interval: 120, waitTimeout: 5400, base: "main", prs: [] };
  for (let i = 0; i < argv.length; i++) {
    const a = argv[i];
    if (a === "--dry-run") out.dryRun = true;
    else if (a === "--interval") {
      out.interval = Number(argv[++i]);
      if (!(out.interval > 0)) throw new Error("--interval needs a positive number of seconds");
    }
    else if (a === "--wait-timeout") {
      out.waitTimeout = Number(argv[++i]) * 60;
      if (!(out.waitTimeout > 0)) throw new Error("--wait-timeout needs a positive number of minutes");
    }
    else if (a === "--base") {
      out.base = argv[++i];
      if (!out.base || !(out.base === "main" || isReleaseBase(out.base))) {
        throw new Error(`--base takes main or release/<minor>, not ${out.base ?? "nothing"}`);
      }
    }
    else if (/^\d+$/.test(a)) {
      if (!out.prs.includes(Number(a))) out.prs.push(Number(a));
    }
    else throw new Error(`unknown argument: ${a}`);
  }
  if (!out.prs.length) throw new Error("usage: merge-when-green.mjs [--dry-run] [--interval <s>] [--wait-timeout <min>] [--base <branch>] <pr>...");
  return out;
}

/**
 * Retry `fn` while GitHub is unreachable, sleeping `interval` doubled each time
 * up to MAX_BACKOFF. Any other error is thrown.
 */
async function untilReachable(fn, { log, sleep, interval, what }) {
  for (let outages = 0; ; outages++) {
    try {
      return fn();
    } catch (e) {
      if (!(e instanceof TransientError)) throw e;
      const wait = backoff(interval, outages + 1);
      log(`${what}: GitHub unreachable (${e.message}); retrying in ${wait}s`);
      await sleep(wait * 1000);
    }
  }
}

const backoff = (interval, outages) =>
  outages ? Math.min(Math.max(interval, 1) * 2 ** outages, Math.max(MAX_BACKOFF, interval)) : interval;

/**
 * Pin, wait, decide and merge. Returns `{ merged, held, timedOut }` PR lists;
 * `log` receives each line. `waitTimeout` is in seconds; `now` gives the time in
 * milliseconds.
 */
export async function mergeWhenGreen({
  prs, dryRun = false, gh = ghRun, rules, log = console.log,
  sleep = (ms) => new Promise((r) => setTimeout(r, ms)), interval = 120, base = "main",
  waitTimeout = 5400, now = Date.now,
}) {
  const retry = { log, sleep, interval };
  // TODO(#2912): release/* reads DCO and the reviewer marker, not these.
  const required = isReleaseBase(base)
    ? undefined
    : await untilReachable(() => requiredCheckNames(base, gh), { ...retry, what: `rules for ${base}` });
  if (required && !required.length) throw new Error(`the rules on ${base} require no status checks; refusing to merge on none`);
  const pinned = new Map();
  for (const pr of prs) {
    pinned.set(pr, await untilReachable(() => view(gh, pr, "headRefOid").headRefOid, { ...retry, what: `${pr} pin` }));
  }
  log(`pinned: ${prs.map((p) => `${p}=${pinned.get(p).slice(0, 10)}`).join(" ")}`);
  const result = { merged: [], held: [], timedOut: [] };
  const since = now();
  let pending = [...prs];
  let outages = 0;
  while (pending.length) {
    const next = [];
    let unreachable = false;
    for (const pr of pending) {
      let d;
      try {
        d = decide({ gh, rules, pr, pinned: pinned.get(pr), base, required, since, now: now(), waitTimeout });
      } catch (e) {
        if (e instanceof TransientError) {
          log(`${pr} waiting: GitHub unreachable (${e.message})`);
          unreachable = true;
          next.push(pr);
          continue;
        }
        d = { action: "skip", why: `error: ${e.message}` };
      }
      if (d.action === "merged") {
        log(`${pr} MERGED at ${pinned.get(pr).slice(0, 10)}`);
        result.merged.push(pr);
        continue;
      }
      if (d.action === "timeout") {
        log(`${pr} timed out: ${d.why}`);
        result.timedOut.push(pr);
        continue;
      }
      if (d.action === "wait" && !dryRun) {
        log(`${pr} waiting: ${d.why}`);
        next.push(pr);
        continue;
      }
      if (d.action === "wait") {
        log(`${pr} would wait: ${d.why}`);
        result.held.push(pr);
      } else if (d.action === "skip") {
        log(`${pr} skipped: ${d.why}`);
        result.held.push(pr);
      } else if (dryRun) {
        log(`${pr} would merge at ${pinned.get(pr).slice(0, 10)}: ${d.why}`);
      } else {
        const m = gh(["pr", "merge", String(pr), "--squash", "--admin", "--match-head-commit", pinned.get(pr)]);
        if (m.status === 0) {
          log(`${pr} MERGED at ${pinned.get(pr).slice(0, 10)}`);
          result.merged.push(pr);
        } else if (isTransient(m)) {
          // The merge may have landed; the next round reads the PR's state and checks its head against the pin.
          log(`${pr} merge unanswered, GitHub unreachable: ${m.stderr.trim().split("\n").pop()}`);
          unreachable = true;
          next.push(pr);
        } else {
          log(`${pr} merge refused: ${(m.stderr || m.stdout).trim().split("\n").pop()}`);
          result.held.push(pr);
        }
      }
    }
    pending = next;
    outages = unreachable ? outages + 1 : 0;
    if (pending.length) await sleep(backoff(interval, outages) * 1000);
  }
  return result;
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  try {
    const args = parseArgs(process.argv.slice(2));
    const rules = parseCodeowners(readFileSync(CODEOWNERS, "utf8"));
    const r = await mergeWhenGreen({ ...args, rules });
    process.exit(r.timedOut.length ? 2 : r.held.length ? 1 : 0);
  } catch (e) {
    console.error(e.message);
    process.exit(2);
  }
}
