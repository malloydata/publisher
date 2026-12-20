#!/usr/bin/env node
// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Merge pull requests once their required checks pass at the head they had when
// this ran, holding any that touch a CODEOWNERS path until the code owner has
// approved that same head.
//
//   node scripts/release/merge-when-green.mjs [--dry-run] [--interval <seconds>] [--base <branch>] <pr>...
//
// For each PR it:
//   1. pins the head sha now;
//   2. waits while any workflow run for that head is queued, in progress or
//      waiting, so a failure left over from an earlier run (a close and reopen,
//      a rerun) is never read while its replacement is still coming;
//   3. waits until every status check the base branch's ruleset requires has
//      reported by name, and each passed or was skipped (the newest run of each
//      check name counts, so a cancelled run a newer run superseded is
//      ignored). A required check that failed is reported, never retried: a
//      flake gets its `ci:flake` issue first, then a rerun, then this again;
//   4. if a changed file matches a `.github/CODEOWNERS` pattern (gitignore-style
//      globs, the last match wins), requires the owner's approval AT THE PINNED
//      HEAD: an APPROVED review whose commit is the head, or a PR comment by the
//      owner that starts with "Maintainer review" and contains
//      "approved at head <first 10 characters of the head sha>", for example
//      "Maintainer review (2026-12-20): approved at head a1b2c3d4e5". The comment
//      form exists because agents open PRs from the owner's account and GitHub
//      takes no review from a PR's author;
//   5. runs `gh pr merge <n> --squash --admin --match-head-commit <sha>`.
//
// A head that moved since pinning is refused, never merged. A GitHub outage
// (a DNS failure, a refused connection, a 5xx) is waited out with backoff, never
// read as a decision. `--dry-run` prints each decision once and merges nothing.
// `--base` names the branch the PRs target (default `main`); a PR into another
// branch is refused. There is no other merge logic: no labels, no release steps.

import { spawnSync } from "node:child_process";
import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";

const CODEOWNERS = new URL("../../.github/CODEOWNERS", import.meta.url);

/** The ruleset whose required status checks a PR into each base must pass. */
export const RULESETS = { main: 28422547 /* main-2 */ };

/** Workflow-run statuses that mean a run for the head has not finished. */
const LIVE_RUN = new Set(["queued", "in_progress", "waiting", "requested", "pending"]);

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
 * "Maintainer review" comment naming the head's first ten characters.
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
  const phrase = new RegExp(`(?<![\\w-])approved at head ${short}(?![0-9a-f])`);
  const comment = (comments ?? []).some((c) => {
    const body = String(c.body ?? "");
    return (
      people.has(login(c.author?.login)) &&
      body.startsWith("Maintainer review") &&
      phrase.test(body) &&
      !/\b(not|dis|un)\s*approved\b/i.test(body)
    );
  });
  return comment ? "comment" : null;
}

// ---- Checks ----------------------------------------------------------------

/** A check that succeeded or was skipped. */
const passed = (c) =>
  c.bucket === "pass" || c.bucket === "skipping" || /^(success|skipped|skipping)$/i.test(String(c.state ?? ""));

/**
 * The state of the required checks: "pass", "fail" or "pending". The newest run
 * of each check name decides, so a run a newer run replaced does not count. No
 * required checks yet reads as pending. With `required` (the ruleset's context
 * names), each one must be present and have passed or been skipped: a missing
 * one is pending, since a rerun removes an aggregate check until it reports.
 */
export function checksVerdict(checks, required) {
  const newest = new Map();
  for (const c of checks) {
    const seen = newest.get(c.name);
    // A queued run has no real start time; it is the newest.
    const t = (x) => (!x.startedAt || x.startedAt.startsWith("0001") ? "9999" : x.startedAt);
    if (!seen || t(c) >= t(seen)) {
      newest.set(c.name, c);
    }
  }
  if (newest.size === 0) return { state: "pending", names: [] };
  const by = (bucket) =>
    [...newest.values()].filter((c) => c.bucket === bucket).map((c) => c.name);
  const failed = [...by("fail"), ...by("cancel")];
  if (failed.length) return { state: "fail", names: failed };
  const pending = by("pending");
  if (pending.length) return { state: "pending", names: pending };
  const missing = (required ?? []).filter((name) => !newest.has(name) || !passed(newest.get(name)));
  if (missing.length) return { state: "pending", names: missing, missing: true };
  return { state: "pass", names: [] };
}

// ---- gh --------------------------------------------------------------------

/** Run `gh`; returns `{ status, stdout }`. `gh pr checks` exits non-zero on fail or pending but still prints. */
export function ghRun(args) {
  const r = spawnSync("gh", args, { encoding: "utf8", maxBuffer: 64 << 20 });
  return { status: r.status ?? 1, stdout: r.stdout ?? "", stderr: r.stderr ?? "" };
}

/** GitHub could not be reached or answered 5xx: wait and ask again, never decide on it. */
export class TransientError extends Error {}

const TRANSIENT =
  /ENOTFOUND|EAI_AGAIN|ECONNRESET|ECONNREFUSED|ETIMEDOUT|error connecting to|could not resolve host|i\/o timeout|TLS handshake timeout|connection reset|HTTP 5\d\d|\b50[0234]\b|Bad Gateway|Service Unavailable|Gateway Time-?out/i;

/** Whether a failed `gh` call failed because GitHub was unreachable or erred on its side. */
export function isTransient(r) {
  return r.status !== 0 && TRANSIENT.test(`${r.stderr}\n${r.stdout}`);
}

/** Run `gh`, throwing TransientError for an outage. */
function ghCall(gh, args) {
  const r = gh(args);
  if (isTransient(r)) {
    throw new TransientError(`gh ${args.slice(0, 2).join(" ")}: ${(r.stderr || r.stdout).trim().split("\n").pop()}`);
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

/** The status-check contexts a ruleset requires, by name. */
export function requiredContexts(gh, rulesetId) {
  const ruleset = ghJson(gh, ["api", `repos/{owner}/{repo}/rulesets/${rulesetId}`]);
  const names = (ruleset?.rules ?? [])
    .filter((r) => r.type === "required_status_checks")
    .flatMap((r) => r.parameters?.required_status_checks ?? [])
    .map((c) => c.context);
  if (!names.length) throw new Error(`ruleset ${rulesetId} requires no status checks; refusing to merge on none`);
  return names;
}

/** The names of the workflow runs for `sha` that have not finished. */
export function liveRuns(gh, sha) {
  const runs = ghJson(gh, ["run", "list", "--commit", sha, "--limit", "100", "--json", "name,status"]);
  return (runs ?? []).filter((r) => LIVE_RUN.has(String(r.status).toLowerCase())).map((r) => r.name);
}

// ---- Decision --------------------------------------------------------------

/**
 * One PR's decision at its pinned head: `{ action, why }` where action is
 * "merge", "wait" or "skip".
 */
export function decide({ gh, rules, pr, pinned, base = "main", required }) {
  const now = view(gh, pr, "state,headRefOid,baseRefName");
  if (now.state !== "OPEN") return { action: "skip", why: `is ${now.state}`, state: now.state };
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
  const live = liveRuns(gh, pinned);
  if (live.length) {
    return { action: "wait", why: `workflow runs not finished: ${[...new Set(live)].join("; ")}` };
  }
  const checks = ghJson(gh, [
    "pr", "checks", String(pr), "--required",
    "--json", "name,bucket,state,startedAt",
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
    const why = v.missing
      ? `required checks not yet passed or skipped: ${v.names.join("; ")}`
      : v.names.length ? `required checks pending: ${v.names.join("; ")}` : "no required checks reported yet";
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
  const out = { dryRun: false, interval: 120, base: "main", prs: [] };
  for (let i = 0; i < argv.length; i++) {
    const a = argv[i];
    if (a === "--dry-run") out.dryRun = true;
    else if (a === "--interval") {
      out.interval = Number(argv[++i]);
      if (!(out.interval > 0)) throw new Error("--interval needs a positive number of seconds");
    }
    else if (a === "--base") {
      out.base = argv[++i];
      if (!out.base || !(Object.hasOwn(RULESETS, out.base) || isReleaseBase(out.base))) {
        throw new Error(`--base takes main or release/<minor>, not ${out.base ?? "nothing"}`);
      }
    }
    else if (/^\d+$/.test(a)) {
      if (!out.prs.includes(Number(a))) out.prs.push(Number(a));
    }
    else throw new Error(`unknown argument: ${a}`);
  }
  if (!out.prs.length) throw new Error("usage: merge-when-green.mjs [--dry-run] [--interval <s>] [--base <branch>] <pr>...");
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

/** Pin, wait, decide and merge. Returns `{ merged, held }` PR lists; `log` receives each line. */
export async function mergeWhenGreen({
  prs, dryRun = false, gh = ghRun, rules, log = console.log,
  sleep = (ms) => new Promise((r) => setTimeout(r, ms)), interval = 120, base = "main",
}) {
  const retry = { log, sleep, interval };
  const required = !Object.hasOwn(RULESETS, base)
    ? undefined
    : await untilReachable(() => requiredContexts(gh, RULESETS[base]), { ...retry, what: "ruleset" });
  const pinned = new Map();
  for (const pr of prs) {
    pinned.set(pr, await untilReachable(() => view(gh, pr, "headRefOid").headRefOid, { ...retry, what: `${pr} pin` }));
  }
  log(`pinned: ${prs.map((p) => `${p}=${pinned.get(p).slice(0, 10)}`).join(" ")}`);
  const result = { merged: [], held: [] };
  // PRs whose merge call was sent but whose answer was lost to an outage.
  const sent = new Set();
  let pending = [...prs];
  let outages = 0;
  while (pending.length) {
    const next = [];
    let unreachable = false;
    for (const pr of pending) {
      let d;
      try {
        d = decide({ gh, rules, pr, pinned: pinned.get(pr), base, required });
      } catch (e) {
        if (e instanceof TransientError) {
          log(`${pr} waiting: GitHub unreachable (${e.message})`);
          unreachable = true;
          next.push(pr);
          continue;
        }
        d = { action: "skip", why: `error: ${e.message}` };
      }
      if (d.state === "MERGED" && sent.has(pr)) {
        log(`${pr} MERGED at ${pinned.get(pr).slice(0, 10)}`);
        result.merged.push(pr);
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
          // The merge may have landed; the next round reads the PR's state, and the pin still holds.
          log(`${pr} merge unanswered, GitHub unreachable: ${(m.stderr || m.stdout).trim().split("\n").pop()}`);
          sent.add(pr);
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
    process.exit(r.held.length ? 1 : 0);
  } catch (e) {
    console.error(e.message);
    process.exit(2);
  }
}
