#!/usr/bin/env node
// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Merge pull requests once the checks and reviews their base branch needs are on
// the head they had when this ran.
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
//      flake gets its `ci:flake` issue first, then a rerun, then this again.
//      Into `release/<minor>` the rules require `DCO` only: no CI runs on its PRs;
//   4. checks the reviews AT THE PINNED HEAD, by where the PR goes
//      (docs/release-process.md):
//      - into `main` (a patch, or anything else): if a changed file matches a
//        `.github/CODEOWNERS` pattern (gitignore-style globs, the last match
//        wins), the owner's approval: an APPROVED review whose commit is the
//        head, or a PR comment by the owner whose first line is exactly
//        "Maintainer review (YYYY-MM-DD): approved at head <first 10 of the sha>",
//        for example "Maintainer review (2026-12-20): approved at head a1b2c3d4e5". The comment
//        form exists because agents open PRs from the owner's account and GitHub
//        takes no review from a PR's author;
//      - into `release/<minor>`: no human approval. The independent reviewer's
//        marker, review-tier.mjs --run's result block,
//        `<!-- review: pass @<sha> tier: <tier> checks: drift=pass,typecheck=pass,lint=pass,spec:<path>=pass -->`,
//        whose tier is not below what review-tier.mjs computes from the diff
//        and whose checks are exactly the ones it derives at that sha, each
//        passed, run by the REVIEWER on a scratch worktree of that head (an
//        author's own run counts for nothing: every agent pushes as the
//        maintainer; a low-tier PR merges on the block alone); and when a changed
//        file is on the SECURITY_PATHS list (security-paths.mjs) an agent
//        security review marker, `<!-- security-review: pass @<sha> -->`, each
//        in a comment by a member with write access naming the head (10 or
//        more characters of it), not hidden; or, with no marker at the head,
//        the markers of an earlier head carried across a clean rebase
//        (carriedReview: the same patch, no base change to what its specs
//        read, no lockfile, the always-checks rerun at the head when the base
//        moved by more than documentation, the security review from that
//        same head). The newest marker of a kind naming the head
//        decides, so a later `fail` voids an earlier `pass`, and a marker that
//        is not exactly a pass reads as a fail. And a red branch
//        (branch-watch.mjs) does not hold it: a red holds the PRs it can
//        involve (redHold: a file, unit or derived check shared with the
//        failing specs; for an OS-only red, a PR editing a failing spec or
//        touching an OS-sensitive file), and every PR when it cannot be scoped
//        (classifyRed) or the PR is high tier, until it is green again; a
//        clean sync merge and a PR labelled FIX_LABEL are never held. A sync
//        merge is compared with a clean merge of its parents (syncMergeExtra):
//        equal, it carries no tier, and with no review marker at all its
//        checks may be the CI evidence App's SYNC_CONTEXT status on the head
//        (auto-sync.mjs, which opens one on each push to main); one that
//        brings a security path still needs the security review marker; any
//        difference is tiered and checked as above;
//      - this repository's `release/<major>.<minor>` into `main`, the landing:
//        main's required checks, every check on the branch's tip passed
//        (its push run, the security scans and the nightly PLATFORM_CHECK
//        among them), and an APPROVED review at the head by a member with write access who
//        wrote, or co-authored, no commit on the branch, or, logged as an
//        exception in docs/process-decisions.md on main, the maintainer's
//        approval at the head with the independent review marker;
//   5. runs `gh pr merge <n> --<method> --admin --match-head-commit <sha>`:
//      `--squash` for a PR, `--merge` for a sync merge (a `sync/<minor>-<sha10>`
//      branch whose head is a merge of that main commit into
//      `release/<minor>`: isSyncMerge, realSyncMerge) and
//      LANDING_METHOD for the landing.
//
// With PUBLISHER_AGENT_IDENTITY=apps, a review marker counts only from the
// reviewer App's bot or a maintainer by user id (identities.mjs).
//
// A head that moved since pinning is refused, never merged, and a PR found
// merged at another head than the pin is reported as a failure. A GitHub outage
// (a DNS failure, a refused connection, a 5xx, a rate limit) is waited out with
// backoff, never read as a decision, for no longer than `--wait-timeout`. A required check that has not reported or stays pending,
// or a relevant run still queued, after `--wait-timeout` minutes (default 90) ends the run
// with exit 2, naming what is still pending. `--dry-run` prints each decision once and merges nothing.
// `--base` names the branch the PRs target (default `main`); a PR into another
// branch is refused. There is no other merge logic: no labels, no release steps.

import { spawnSync } from "node:child_process";
import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import {
  annotationsOf,
  branchApi,
  branchState as readBranchState,
  classifyRed,
  FIX_LABEL,
  IGNORED,
} from "./branch-watch.mjs";
import {
  checksVerdict,
  ghRun,
  isTransient,
  requiredCheckNames,
  TransientError,
} from "./required-checks.mjs";
import {
  below,
  computeTier,
  deriveChecks,
  gitRepo,
  isDoc,
} from "./review-tier.mjs";
import { appsOn, prComments } from "./identities.mjs";
import {
  exceptionLogged,
  maintainerSaid,
  markerAtHead,
  MEMBERS,
  newestMarker,
  releaseMinor,
  syncBranch,
} from "./markers.mjs";
import { ALL_SECURITY_PATHS as SECURITY_PATHS } from "./security-paths.mjs";
import {
  alwaysRerunAt,
  baseChangeReasons,
  carriedGates,
  carriedReview,
  carryRefusal,
  gitRebaseCheck,
  isAlwaysRerun,
  isLockfile,
  isSpecInput,
  rebaseCheck,
  securityReviewAt,
  unitOf,
} from "./carry.mjs";

// The carry's rules live in carry.mjs; re-exported for this file's callers and specs.
export { alwaysRerunAt, baseChangeReasons, carriedGates, carriedReview, securityReviewAt, carryRefusal, isAlwaysRerun, isLockfile, isSpecInput, rebaseCheck, unitOf };
import { EVIDENCE_BOT, SYNC_CONTEXT } from "./auto-sync.mjs";
import { latestByContext } from "./statuses.mjs";
// The one place the platform matcher is read: an OS-only red holds a PR only
// when this calls one of its files path- or OS-sensitive. When the
// cross-platform matcher replaces os-sensitive.mjs, only these two lines change.
import { reasons as osReasons } from "../ci/os-sensitive.mjs";
const osSensitive = (file, text) => osReasons(file, text).length > 0;

export { checksVerdict, ghRun, isTransient, requiredCheckNames, TransientError };

const CODEOWNERS = new URL("../../.github/CODEOWNERS", import.meta.url);

/** Workflow-run statuses that mean a run for the head has not finished. */
const LIVE_RUN = new Set(["queued", "in_progress", "waiting", "requested", "pending"]);

/** The live statuses that mean a run has not started; these are timed out. */
const NOT_STARTED = new Set(["queued", "waiting", "requested", "pending"]);

/** The longest wait between rounds while GitHub is unreachable, in seconds. */
const MAX_BACKOFF = 900;

/**
 * How `release/<minor>` lands on `main`: a merge commit, so each PR's squash
 * keeps its title, number and revertable diff on main's history, and bisect
 * reaches it (docs/release-process.md, section 3).
 */
export const LANDING_METHOD = "merge";

/** The log of process exceptions the landing check reads, on main. */
export const PROCESS_DECISIONS = "docs/process-decisions.md";


/** GitHub lists at most this many commits, and this many files, of a pull request. */
const PR_COMMIT_LIMIT = 250;
const PR_FILE_LIMIT = 3000;

/** Repository permissions that may approve a landing or post a review marker. */
const WRITERS = new Set(["admin", "maintain", "write"]);

/**
 * The checks every PR into a release branch runs locally (review-tier.mjs
 * adds the specs its diff needs): `bun run test:drift`, the typecheck, lint.
 */
export const LOCAL_CHECKS = ["drift", "typecheck", "lint"];

/** The one CI check a PR into a release branch needs: the DCO App's. */
export const DCO_CHECK = "DCO";

/** The nightly macOS and Windows roll-up a landing needs on the branch's tip. */
export const PLATFORM_CHECK = "Cross Platform Tests / Platform: (macOS, Windows)";

/**
 * The security scans. They run on each push to a release branch, not on its
 * PRs, so a landing sees them among the tip's checks. A name ending in "*" is
 * a prefix (one check per platform).
 */
export const SECURITY_CHECKS = [
  "Trivy filesystem scan (vulnerabilities)",
  "Trivy config scan (Dockerfiles)",
  "Trivy secret scan",
  "Trivy image scan (built from source, *",
  "CodeQL",
];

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

/** The changed files on the SECURITY_PATHS list. */
export function securityFiles(files, patterns = SECURITY_PATHS) {
  const res = patterns.map(patternToRegex);
  return files.filter((f) => res.some((re) => re.test(f)));
}

// ---- Approval --------------------------------------------------------------

const login = (s) => String(s ?? "").replace(/^@/, "").toLowerCase();

/**
 * Whether `owners` approved `head`: an APPROVED review on that commit, or a
 * comment whose first line is exactly
 * "Maintainer review (YYYY-MM-DD): approved at head <first ten of the head>".
 * Team owners (`@org/team`) cannot be checked here and never count.
 */
export function approvedAtHead({ owners, head, reviews, comments, env = process.env }) {
  if (!owners.length) return null;
  const people = new Set(
    owners.filter((o) => !o.includes("/")).map(login),
  );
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
  // The comment grammar, and who may post it with the agent Apps on, are markers.mjs's.
  const comment = (comments ?? []).some((c) => maintainerSaid({ comment: c, kind: "review", head, people, env }));
  return comment ? "comment" : null;
}

export { exceptionLogged, markerAtHead, newestMarker };

/**
 * How a marker's checks differ from the derived list: `{ missing, extra,
 * failed }`, each a list of check names; all empty when they match.
 */
export function checksDiff(marker, wanted = LOCAL_CHECKS) {
  const results = marker?.results ?? {};
  const have = Object.keys(results);
  return {
    missing: wanted.filter((c) => !(c in results)),
    extra: have.filter((c) => !wanted.includes(c)),
    failed: have.filter((c) => results[c] !== "pass"),
  };
}

/** The tree at a pinned sha, fetched into the clone this runs in on first read. */
function defaultRepoAt(sha) {
  let repo = null;
  const at = () => {
    if (!repo) {
      const f = spawnSync("git", ["fetch", "-q", "origin", sha], { encoding: "utf8" });
      if (f.status !== 0) {
        throw new Error(
          `could not fetch ${sha.slice(0, 10)} to derive its local checks (${(f.stderr ?? "").trim() || `git exited ${f.status}`}); refused`,
        );
      }
      repo = gitRepo(sha);
    }
    return repo;
  };
  return {
    exists: (f) => at().exists(f),
    read: (f) => at().read(f),
    list: () => at().list(),
    grep: (w) => at().grep(w),
  };
}

/**
 * The members who approved `head` by a review and are not in `authors`: each
 * person's latest decisive review counts, as in approvedAtHead.
 */
export function nonAuthorApprovers({ head, reviews, authors, canWrite = () => true }) {
  const latest = new Map();
  for (const r of reviews ?? []) {
    if (r.state === "COMMENTED" || r.state === "PENDING") continue;
    latest.set(login(r.author?.login), r);
  }
  const wrote = new Set([...authors].map(login));
  return [...latest]
    .filter(([who, r]) =>
      who && !wrote.has(who) && MEMBERS.has(r.authorAssociation) &&
      r.state === "APPROVED" && r.commit?.oid === head && canWrite(who))
    .map(([who]) => who);
}

const isReleaseBranch = (ref) => releaseMinor(ref) !== null;

/**
 * A sync of main into a release branch, by its name: this repository's
 * `sync/<minor>-<main sha10>` (markers.mjs, SYNC_BRANCH) into
 * `release/<minor>`, the same minor. The name alone exempts nothing:
 * realSyncMerge checks the head.
 */
export function isSyncMerge({ baseRefName, headRefName, isCrossRepository }) {
  const sync = syncBranch(headRefName);
  return isCrossRepository === false && sync !== null && sync.minor === releaseMinor(baseRefName);
}

/**
 * Whether a sync PR (isSyncMerge) has the shape of a merge of main: its head
 * is a merge commit with exactly two parents, the first on the release branch
 * and the second the main commit its name carries, on `main`. Returns
 * `{ first, second }`, or null. An extra commit on top, or any other shape,
 * is reviewed at its tier like any PR and squashed. The shape says nothing of
 * the tree: decideIntoRelease compares it with a clean merge (syncMergeExtra).
 */
export function realSyncMerge(gh, { baseRefName, headRefName, headRefOid }) {
  const sync = syncBranch(headRefName);
  if (!sync) return null;
  const parents = ghCall(gh, [
    "api", `repos/{owner}/{repo}/commits/${headRefOid}`, "--jq", "[.parents[].sha] | join(\" \")",
  ]);
  if (parents.status !== 0) return null;
  const [first, second, ...more] = parents.stdout.trim().split(/\s+/).filter(Boolean);
  if (!first || !second || more.length || !second.startsWith(sync.sha)) return null;
  // `compare/<sha>...<branch>` is "ahead" or "identical" when the sha is on the branch.
  const on = (sha, branch) => {
    const r = ghCall(gh, [
      "api", `repos/{owner}/{repo}/compare/${sha}...${encodeURIComponent(branch)}`, "--jq", ".status",
    ]);
    return r.status === 0 && ["ahead", "identical"].includes(r.stdout.trim());
  };
  return on(first, baseRefName) && on(second, "main") ? { first, second } : null;
}

/**
 * What a sync merge's head changes beyond a clean merge of its two parents:
 * `git merge-tree --write-tree first second` against the head's tree, as
 * review-tier.mjs reads a diff (`{ file, status, patch, previous }`). Empty
 * when the head is exactly the clean merge. A conflicted merge's tree holds
 * the conflict markers, so its resolutions are the difference. `git` runs one
 * git command and returns spawnSync's result.
 */
export function syncMergeExtra({ first, second, head, git }) {
  const run = (args, ok = [0]) => {
    const r = git(args);
    if (!ok.includes(r.status)) {
      throw new Error(`git ${args[0]} exited ${r.status}: ${(r.stderr ?? "").trim().split("\n").pop()}`);
    }
    return r.stdout ?? "";
  };
  // Exit 1 is a conflicted merge; its tree (the first line) still holds the markers.
  const clean = run(["merge-tree", "--write-tree", "--no-messages", first, second], [0, 1]).split("\n")[0].trim();
  const tree = run(["rev-parse", `${head}^{tree}`]).trim();
  if (clean === tree) return [];
  const STATUS = { A: "added", D: "removed", M: "modified", R: "renamed", T: "modified", C: "added" };
  const fields = run(["diff", "--find-renames", "--name-status", "-z", clean, tree]).split("\0").filter((x) => x !== "");
  const out = [];
  for (let i = 0; i < fields.length; ) {
    const code = fields[i++];
    const renamed = /^[RC]/.test(code);
    const previous = renamed ? fields[i++] : undefined;
    const file = fields[i++];
    const paths = previous ? [previous, file] : [file];
    const text = run(["diff", "--find-renames", clean, tree, "--", ...paths]);
    const at = text.indexOf("\n@@");
    const patch = at < 0 ? null : text.slice(at + 1);
    out.push({
      file, status: STATUS[code[0]] ?? "modified", patch, previous,
      ...(patch == null && code[0] !== "D" && !renamed ? { noPatch: true } : {}),
    });
  }
  return out;
}

/** syncMergeExtra in the clone this runs in, the head fetched first (its parents come with it). */
function defaultMergeExtra({ first, second, head }) {
  const git = (args) => spawnSync("git", args, { encoding: "utf8", maxBuffer: 256 * 1024 * 1024 });
  const f = git(["fetch", "-q", "origin", head]);
  if (f.status !== 0) {
    throw new Error(`could not fetch ${head.slice(0, 10)} (${(f.stderr ?? "").trim() || `git exited ${f.status}`})`);
  }
  return syncMergeExtra({ first, second, head, git });
}

/** The landing: this repository's `release/<minor>` into `main`. */
export function isLanding({ baseRefName, headRefName, isCrossRepository }) {
  return isCrossRepository === false && baseRefName === "main" && isReleaseBranch(headRefName);
}

/**
 * The logins a commit message credits as co-authors, from GitHub noreply
 * addresses (`<id>+<login>@users.noreply.github.com`), and whether any
 * co-author is one no login can be read from. Claude's own address is no
 * person's.
 */
export function coAuthors(message) {
  const logins = [];
  let unknown = false;
  for (const m of String(message ?? "").matchAll(/^co-authored-by:\s*(.*?)\s*<([^>]+)>\s*$/gim)) {
    const email = m[2].toLowerCase();
    if (email === "noreply@anthropic.com") continue;
    const gh = email.match(/^(?:\d+\+)?([a-z0-9-]+)@users\.noreply\.github\.com$/);
    if (gh) logins.push(gh[1]);
    else unknown = true;
  }
  return { logins, unknown };
}

/** The SECURITY_CHECKS state among all of a PR's checks: "pass", "fail" or "pending", with names. */
export function securityChecksVerdict(checks, names = SECURITY_CHECKS) {
  const missing = [];
  const matched = [];
  for (const name of names) {
    const hit = name.endsWith("*")
      ? (checks ?? []).filter((c) => c.name.startsWith(name.slice(0, -1)))
      : (checks ?? []).filter((c) => c.name === name);
    if (hit.length === 0) missing.push(name);
    matched.push(...hit);
  }
  const v = checksVerdict(matched);
  if (v.state === "fail") return v;
  // A skipped scan is no pass: the newest run of each must have passed.
  const newest = new Map();
  for (const c of matched) {
    const seen = newest.get(c.name);
    // As in checksVerdict: no real start time (absent or GitHub's zero) is the newest.
    const t = (x) => (!x.startedAt || x.startedAt.startsWith("0001") ? "9999" : x.startedAt);
    if (!seen || t(c) >= t(seen)) newest.set(c.name, c);
  }
  const skipped = [...newest.values()].filter((c) => c.bucket === "skipping").map((c) => `${c.name} (skipped)`);
  if (missing.length || skipped.length || v.state === "pending") {
    return { state: "pending", names: [...missing.map((n) => `${n} (not reported)`), ...skipped, ...v.names] };
  }
  return v;
}

/** A cached check that a login has write access to the repository. */
function writeAccess(gh) {
  const cache = new Map();
  return (who) => {
    if (!who) return false;
    if (!cache.has(who)) {
      const r = ghCall(gh, ["api", `repos/{owner}/{repo}/collaborators/${who}/permission`, "--jq", ".permission"]);
      cache.set(who, r.status === 0 && WRITERS.has(r.stdout.trim()));
    }
    return cache.get(who);
  };
}

/**
 * The comments a PR's markers are read from. With the agent Apps on
 * (PUBLISHER_AGENT_IDENTITY=apps), read with the author types and ids that
 * markers.mjs's author check needs.
 */
function markerSource(gh, pr, env) {
  if (!appsOn(env)) return view(gh, pr, "comments").comments;
  return prComments((args) => ghCall(gh, args), pr);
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
  branchState = defaultBranchState(gh), repoAt = defaultRepoAt, env = process.env, mergeExtra = defaultMergeExtra,
  redScope = defaultRedScope(gh), rebaseCheck = gitRebaseCheck,
}) {
  const now = view(gh, pr, "state,headRefOid,baseRefName,headRefName,isCrossRepository");
  if (now.state === "MERGED" && now.baseRefName !== base) {
    return { action: "skip", why: `was merged into ${now.baseRefName}, not ${base}` };
  }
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
  const rows = listed.stdout.split("\n").filter(Boolean);
  if (rows.length >= PR_FILE_LIMIT) {
    return { action: "skip", why: `${rows.length} changed files, at GitHub's listing limit, so not every one can be read; refused` };
  }
  const files = rows.flatMap((l) => l.split("\t")).filter(Boolean);
  // Into a release branch its rules require DCO only; the reviews are the reviewer's markers.
  if (isReleaseBranch(now.baseRefName)) {
    return decideIntoRelease({ gh, pr, pinned, now, files, branchState, clock, repoAt, env, mergeExtra, redScope, rebaseCheck });
  }
  if (isLanding(now)) return decideLanding({ gh, rules, pr, pinned, now, env });
  const owned = ownedFiles(rules, files);
  if (owned.length) {
    const owners = [...new Set(owned.flatMap((o) => o.owners))];
    const { reviews } = view(gh, pr, "reviews,comments");
    const comments = markerSource(gh, pr, env);
    // Each owned file needs one of its own owners.
    const unapproved = owned.filter(
      (o) => !approvedAtHead({ owners: o.owners, head: pinned, reviews, comments, env }),
    );
    if (unapproved.length) {
      const shown = unapproved.slice(0, 3).map((o) => o.file).join(", ");
      return {
        action: "skip",
        why:
          `touches code-owned paths (${shown}${unapproved.length > 3 ? ", ..." : ""}): needs ${owners.join(" or ")}'s ` +
          `approval at ${pinned.slice(0, 10)} (a review on that commit, or a comment whose first line is ` +
          `"Maintainer review (YYYY-MM-DD): approved at head ${pinned.slice(0, 10)}"); not merged`,
      };
    }
  }
  return {
    action: "merge", method: "squash",
    why: "required checks pass" + (owned.length ? "; owner approved this head" : ""),
  };
}

/** The branch watcher's state of a release branch, read through `gh`. */
function defaultBranchState(gh) {
  const api = branchApi((args) => {
    const r = ghCall(gh, args);
    if (r.status !== 0) throw new Error(`gh ${args.join(" ")} exited ${r.status}: ${r.stderr ?? ""}`.trim());
    return r.stdout;
  });
  return (branch, now) => readBranchState({ branch, api, now });
}

/**
 * classifyRed over the failed checks' annotations, read through `gh`, once
 * per failing commit and set of check runs. A read that fails for any reason
 * but an outage leaves the red unclassified, which holds every PR.
 */
function defaultRedScope(gh) {
  const seen = new Map();
  const stdout = (args) => {
    const r = ghCall(gh, args);
    if (r.status !== 0) throw new Error(`gh ${args.slice(0, 2).join(" ")} exited ${r.status}: ${(r.stderr ?? "").trim()}`);
    return r.stdout;
  };
  return (b) => {
    const key = `${b.failingAt} ${(b.failed ?? []).map((f) => f.id).join(",")}`;
    if (seen.has(key)) return seen.get(key);
    let scope;
    try {
      scope = classifyRed({ failed: b.failed, notesOf: (f) => annotationsOf({ gh: stdout, id: f.id }) });
    } catch (e) {
      if (e instanceof TransientError) throw e;
      return { classified: false, why: `its failed checks' annotations could not be read (${e.message})` };
    }
    seen.set(key, scope);
    return scope;
  };
}

/** A file's unit (unitOf), or its top directory, or "(root)" for a file at the root. */
const unitOrTop = (f) => unitOf(f) ?? (f.includes("/") ? `${f.split("/")[0]}/` : "(root)");

const listed = (list) => `${list.slice(0, 3).join(", ")}${list.length > 3 ? ", ..." : ""}`;

/**
 * Whether a red branch holds a PR: `{ held, why }`. `scope` is classifyRed's
 * answer; `files` the PR's changed paths; `wanted` the checks derived at its
 * head (`spec:<path>` among them); `repo` its tree (exists, read, list).
 *
 * Held, conservatively: a red that is not classified; a high-tier PR; a
 * failing spec the PR's tree does not hold (what it covers cannot be read).
 * Otherwise held when the PR shares a file, a unit (unitOf, or the top
 * directory) or a derived spec with the failing specs, or touches a root file
 * that is not documentation. An OS-only red (macOS or Windows jobs alone)
 * holds only a PR that edits a failing spec, or that also touches a path- or
 * OS-sensitive file, read with the same rules the branch's push run uses to
 * pick its platform suites (osSensitive).
 */
export function redHold({ scope, files, wanted = [], tier, repo }) {
  if (!scope?.classified) return { held: true, why: `the red cannot be scoped: ${scope?.why ?? "no scope"}` };
  if (tier === "high") return { held: true, why: "the PR is high tier, and a high-tier PR is held on any red" };
  let tree = null;
  const failing = new Set();
  for (const spec of scope.specs) {
    let found = repo.exists(spec) ? [spec] : null;
    if (!found) {
      tree ??= repo.list();
      found = tree.filter((f) => f.endsWith(`/${spec}`));
    }
    if (!found.length) {
      return { held: true, why: `the red names ${spec}, which the PR's tree does not hold, so what it covers cannot be read` };
    }
    for (const f of found) failing.add(f);
  }
  const units = new Set([...failing].map(unitOrTop));
  const reasons = [];
  const same = files.filter((f) => failing.has(f));
  const derived = wanted.filter((c) => c.startsWith("spec:") && failing.has(c.slice(5))).map((c) => c.slice(5));
  const near = files.filter((f) => !failing.has(f) && units.has(unitOrTop(f)));
  const root = files.filter((f) => !f.includes("/") && !isDoc(f));
  if (same.length) reasons.push(`it touches a failing spec (${listed(same)})`);
  if (derived.length) reasons.push(`its derived checks run a failing spec (${listed(derived)})`);
  if (near.length) reasons.push(`it touches the failing specs' unit (${listed(near)})`);
  if (root.length) reasons.push(`it touches a root file every suite reads (${listed(root)})`);
  const where = `the failing specs (${listed([...failing])})`;
  if (scope.osOnly) {
    const read = (f) => {
      try {
        return repo.read(f);
      } catch {
        return null; // removed at the head
      }
    };
    const sensitive = files.filter((f) => osSensitive(f, read(f)));
    const os = `the red is macOS or Windows only (${scope.checks.join(", ")})`;
    // A PR that edits a failing spec is involved whatever the matcher says.
    if (same.length) return { held: true, why: `${os}, and ${reasons[0]}` };
    if (!sensitive.length) {
      return { held: false, why: `${os}, and the PR touches no path- or OS-sensitive file (scripts/ci/os-sensitive.mjs)` };
    }
    if (!reasons.length) {
      return { held: false, why: `${os}; the PR touches OS-sensitive files (${listed(sensitive)}), but none shares a file, unit or derived check with ${where}` };
    }
    return { held: true, why: `${os}, the PR touches OS-sensitive files (${listed(sensitive)}), and ${reasons.join("; ")}` };
  }
  if (reasons.length) return { held: true, why: reasons.join("; ") };
  return { held: false, why: `it shares no file, unit or derived check with ${where}` };
}

/**
 * A PR into release/<minor>: DCO, the independent reviewer's marker with its
 * clean local run, and a branch that is not red. No human approval, no CI.
 */
function decideIntoRelease({ gh, pr, pinned, now, files, branchState, clock, repoAt, env, mergeExtra, redScope, rebaseCheck }) {
  const short = pinned.slice(0, 10);
  // The reviewer's checks ran on the head's tree; a squash onto a base tip the
  // head lacks lands another tree. `behind_by` counts the base's commits the
  // head lacks. A sync merge must sit on the tip; any other PR is refused only
  // when what it lacks could change what it was checked against (behindRefusal).
  const behind = ghCall(gh, [
    "api", `repos/{owner}/{repo}/compare/${encodeURIComponent(now.baseRefName)}...${pinned}`, "--jq", ".behind_by",
  ]);
  if (behind.status !== 0) {
    return { action: "skip", why: `could not compare the head with ${now.baseRefName} (gh exited ${behind.status}); refused` };
  }
  const lacking = Number(behind.stdout.trim());
  const rebase = (why) => ({
    action: "skip",
    why: `rebase onto ${now.baseRefName}: the head lacks ${Number.isInteger(lacking) ? lacking : "some"} of its commits, ` +
      `and ${why}, so the marker's checks ran on a tree other than the one that would land; review the rebased head`,
  });
  if (!Number.isInteger(lacking)) return rebase("the compare answered no count");
  if (lacking > 0 && isSyncMerge(now)) return rebase("a sync merge must merge onto the branch's tip");
  const comments = markerSource(gh, pr, env);
  const canWrite = writeAccess(gh);
  const missing = [];
  const shape = isSyncMerge(now) ? realSyncMerge(gh, now) : null;
  // A sync merge keeps its second parent, so it merges as a merge commit. Its
  // head is compared with a clean merge of its parents: equal, it carries no
  // tier; any difference (a conflict resolution, or a change of its own) is
  // tiered, security-reviewed and held on a red branch like any PR.
  let extra = [];
  if (shape) {
    try {
      extra = mergeExtra({ ...shape, head: pinned });
    } catch (e) {
      return { action: "skip", why: `could not compare the sync merge with a clean merge of its parents (${e.message}); refused` };
    }
  }
  const sync = Boolean(shape);
  const cleanSync = sync && !extra.length;
  // The review depth the diff needs (review-tier.mjs).
  let tier = null;
  let wanted = LOCAL_CHECKS;
  if (sync && !cleanSync) {
    tier = computeTier(extra);
    wanted = deriveChecks(extra, repoAt(pinned));
  } else if (!sync) {
    const listed = ghCall(gh, [
      "api", "--paginate", `repos/{owner}/{repo}/pulls/${pr}/files`,
      "--jq", ".[] | {file: .filename, status, patch, previous: .previous_filename} | tojson",
    ]);
    if (listed.status !== 0) {
      return { action: "skip", why: `could not read the PR's diff for its review tier (gh exited ${listed.status}); refused` };
    }
    const diff = listed.stdout.split("\n").filter(Boolean).map((l) => JSON.parse(l));
    // GitHub omits `patch` for a large or binary file: such a file is read as high tier.
    const parsed = diff.map((f) => ({
      ...f,
      previous: f.previous ?? undefined,
      ...(f.patch == null && f.status !== "removed" ? { noPatch: true } : {}),
    }));
    tier = computeTier(parsed);
    wanted = deriveChecks(parsed, repoAt(pinned));
  }
  if (lacking > 0) {
    const why = behindRefusal({ gh, pinned, base: now.baseRefName, files, wanted, tier: tier?.tier });
    if (why) return rebase(why);
  }
  // With the agent Apps on, the block counts only from the reviewer identity (markerSource).
  let review = newestMarker({ kind: "review", head: pinned, comments, canWrite, env });
  // A tier-less block of the always-checks alone at this head is their rerun
  // on the rebased tree (`review-tier.mjs --run --always`), not a review;
  // carriedReview counts it only when it names the full head (alwaysRerunAt).
  if (!cleanSync && isAlwaysRerun(review)) review = null;
  let rerun = false;
  // No review at this head: one at an earlier head counts across a clean
  // rebase that changed nothing its specs read, with the always-checks rerun
  // here when the base moved by more than documentation (carriedReview).
  let carried = null;
  let notCarried = "";
  // A sync merge's difference from a clean merge can undo a file to its base
  // state, which the PR's own file list no longer shows.
  const secure = securityFiles([...new Set([...files, ...extra.flatMap((f) => [f.file, f.previous].filter(Boolean))])]);
  if (!review && !cleanSync) {
    const c = carriedReview({ comments, canWrite, env, pinned, base: now.baseRefName, files, wanted, tier, secure, rebaseCheck });
    if (c.review) {
      review = c.review;
      carried = c.from;
      rerun = c.rerun;
    } else if (c.why) notCarried = ` (no review carried: ${c.why})`;
  }
  // A clean sync merge with no marker at all may carry its checks as the CI
  // evidence App's status instead: sync-release-branches.yml ran them on its
  // tree. A marker, pass or fail, still decides when there is one.
  const attested = cleanSync && !review && syncAttested(gh, pinned);
  const want =
    `"<!-- review: pass @${short}${tier ? ` tier: ${tier.tier}` : ""} checks: ${wanted.map((c) => `${c}=pass`).join(",")} -->"` +
    ` (review-tier.mjs --run's result block${tier?.tier === "low" ? "; no agent review" : ""})`;
  const diffs = checksDiff(review, wanted);
  if (attested) {
    // The evidence App's status stands in for the block; nothing else to compare.
  } else if (review?.verdict !== "pass") {
    missing.push(`the marker ${want}${cleanSync ? `, or ${SYNC_CONTEXT} passed from ${EVIDENCE_BOT}` : ""}${notCarried}`);
  } else if (tier && !review.tier) {
    missing.push(`a tier in the review marker (${tier.tier}: ${tier.reasons.slice(0, 3).join("; ")}); the form is ${want}`);
  } else if (tier && below(review.tier, tier.tier)) {
    missing.push(
      `a ${tier.tier}-tier review: the marker claims ${review.tier}, the diff needs ${tier.tier} (${tier.reasons.slice(0, 3).join("; ")})`,
    );
  } else if (diffs.missing.length || diffs.extra.length || diffs.failed.length) {
    const why = [
      diffs.missing.length ? `lacks ${diffs.missing.join(", ")}` : "",
      diffs.extra.length ? `lists ${diffs.extra.join(", ")}, which the diff does not derive` : "",
      diffs.failed.length ? `records ${diffs.failed.join(", ")} as not passed` : "",
    ].filter(Boolean).join("; ");
    missing.push(`a result block matching the checks derived at this sha (the marker ${why}); the form is ${want}`);
  }
  const high = tier?.tier === "high" || (review?.tier === "high");
  // A carried review carries the security review only from the same earlier
  // head, named by its full sha (carriedGates decided it; checked again here).
  const securityReviewed = (head) => markerAtHead({ kind: "security-review", head, comments, canWrite, env });
  if ((secure.length || high) && !securityReviewed(pinned) && !(carried && securityReviewAt({ head: carried, comments, canWrite, env }))) {
    const shown = secure.length
      ? `security paths: ${secure.slice(0, 3).join(", ")}${secure.length > 3 ? ", ..." : ""}`
      : "a high-tier change";
    missing.push(
      `an agent security review marker "<!-- security-review: pass @${short} -->" (${shown})` +
        (carried ? `, or one at ${carried}, the head the review is carried from` : ""),
    );
  }
  if (missing.length) {
    return {
      action: "skip",
      why: `into ${now.baseRefName}: needs ${missing.join(" and ")} from a member with write access; not merged`,
    };
  }
  let onRed = "";
  if (!cleanSync) {
    const b = branchState(now.baseRefName, clock);
    if (b.state === "red") {
      const { labels } = view(gh, pr, "labels");
      if (!(labels ?? []).some((l) => l.name === FIX_LABEL)) {
        const red =
          `${now.baseRefName} is red since ${b.redAt ?? b.redSince} (broken by ` +
          `${b.culprit ? (b.culprit.pr ? `#${b.culprit.pr}` : String(b.culprit.sha).slice(0, 10)) : "a merge still being bisected"})`;
        const hold = redHold({
          scope: redScope(b), files, wanted, tier: high ? "high" : tier?.tier, repo: repoAt(pinned),
        });
        if (hold.held) {
          return {
            action: "wait",
            why:
              `${red}: merges held until it is green, except a clean sync merge, a PR labelled ${FIX_LABEL}, ` +
              `or a PR the red cannot involve. Held: ${hold.why}`,
          };
        }
        onRed = `; ${red}, but this PR cannot involve it: ${hold.why}`;
      }
    }
  }
  return {
    action: "merge",
    method: sync ? "merge" : "squash",
    ...(carried ? { carried } : {}),
    why: `required checks (${DCO_CHECK}) pass; ${cleanSync ? "clean sync merge, " : `${sync ? "sync merge, its difference from a clean merge at " : ""}${tier.tier} tier, `}` +
      (attested
        ? `its checks passed on its tree (${SYNC_CONTEXT} from ${EVIDENCE_BOT})`
        : carried
          ? `review carried from ${carried.slice(0, 10)} across a clean rebase (the same diff; the base commits gained change nothing its specs read${rerun ? "; drift, typecheck and lint rerun at this head" : ""})`
          : "reviewed with a clean local run at this head") +
      (secure.length ? "; security review passed" : "") + onRed,
  };
}

/**
 * Whether `sha` carries SYNC_CONTEXT passed, posted by EVIDENCE_BOT: the
 * newest such status counts. That App's key is a secret of the `ci-evidence`
 * environment, which only main reaches, so no branch's workflow can post it.
 */
export function syncAttested(gh, sha) {
  const r = ghCall(gh, [
    "api", "--paginate", `repos/{owner}/{repo}/commits/${sha}/statuses?per_page=100`, "--jq", ".[] | tojson",
  ]);
  if (r.status !== 0) return false;
  const rows = r.stdout.split("\n").filter(Boolean).map((l) => JSON.parse(l));
  return latestByContext(rows, EVIDENCE_BOT).get(SYNC_CONTEXT)?.state === "success";
}

/**
 * Why a PR whose head is behind its release branch may not merge behind, or
 * null when it may (branch CI and the watcher catch the combination): the
 * commits it lacks (`compare/<head>...<base>`) change what its specs read
 * (baseChangeReasons) or touch a security path, or the PR is high tier. A
 * compare that cannot be read, or that lists GitHub's maximum of 300 files,
 * is a refusal. A refused PR rebases; its review may then carry
 * (carriedReview).
 */
export function behindRefusal({ gh, pinned, base, files, wanted = [], tier }) {
  const reasons = tier === "high" ? ["the PR is high tier"] : [];
  const r = ghCall(gh, [
    "api", `repos/{owner}/{repo}/compare/${pinned}...${encodeURIComponent(base)}`,
    "--jq", "(.files | length | tostring), (.files[] | .filename, (.previous_filename // empty))",
  ]);
  if (r.status !== 0) return [...reasons, `the files it lacks could not be read (gh exited ${r.status})`].join("; ");
  const [count, ...lacked] = r.stdout.split("\n").map((l) => l.trim()).filter(Boolean);
  if (!/^\d+$/.test(count ?? "") || Number(count) >= 300) return [...reasons, "the files it lacks could not all be read"].join("; ");
  reasons.push(...baseChangeReasons({ changed: lacked, files, wanted }));
  const secure = securityFiles(lacked);
  if (secure.length) reasons.push(`those commits touch a security path (${listed(secure)})`);
  return reasons.length ? reasons.join("; ") : null;
}

/**
 * Every check on a landing's head, the release branch's tip, passed, and the
 * nightly macOS and Windows roll-up is among them. Checks the branch watcher
 * ignores are left out.
 */
export function tipVerdict(checks) {
  const kept = (checks ?? []).filter((c) => !IGNORED.some((re) => re.test(c.name)));
  const v = checksVerdict(kept);
  if (v.state === "fail") return v;
  const scans = securityChecksVerdict(kept);
  const platform = kept.some((c) => c.name === PLATFORM_CHECK) ? [] : [`${PLATFORM_CHECK} (not reported)`];
  const missing = [...platform, ...(scans.state === "pending" ? scans.names : [])];
  if (v.state === "pending" || missing.length) return { state: "pending", names: [...missing, ...v.names] };
  return v;
}

/**
 * release/<minor> into main: approved at the head by a member who wrote no
 * commit on the branch, or the maintainer's approval with the independent
 * review marker, logged as an exception in docs/process-decisions.md on main.
 */
function decideLanding({ gh, rules, pr, pinned, now, env }) {
  const short = pinned.slice(0, 10);
  const all = ghJson(gh, [
    "pr", "checks", String(pr), "--json", "name,bucket,state,startedAt,workflow",
  ], { okStatuses: [0, 1, 8] });
  const tip = tipVerdict(all ?? []);
  if (tip.state === "fail") {
    return { action: "skip", why: `${now.headRefName} is not green at ${short}: ${tip.names.join("; ")} failed` };
  }
  if (tip.state === "pending") {
    return {
      action: "wait",
      why: `${now.headRefName} at ${short} waits on ${tip.names.join("; ")}` +
        (tip.names.some((n) => n.startsWith(PLATFORM_CHECK))
          ? ` (dispatch it: gh workflow run cross-platform-nightly.yml --ref ${now.headRefName})`
          : ""),
    };
  }
  const listed = ghCall(gh, [
    "api", "--paginate", `repos/{owner}/{repo}/pulls/${pr}/commits`,
    // One JSON object per commit, decoded once: a message carries newlines.
    "--jq", '.[] | {a: (.author.login // ""), c: (.committer.login // ""), m: (.commit.message // "")} | tojson',
  ]);
  if (listed.status !== 0) {
    return { action: "skip", why: `could not list the branch's commits (gh exited ${listed.status}); refused` };
  }
  let rows;
  try {
    rows = listed.stdout.split("\n").filter(Boolean).map((l) => {
      const r = JSON.parse(l);
      return [r.a, r.c, r.m];
    });
  } catch {
    return { action: "skip", why: "could not read the branch's commits; refused" };
  }
  if (rows.length >= PR_COMMIT_LIMIT) {
    return {
      action: "skip",
      why: `the branch has ${rows.length} commits, at GitHub's listing limit, so its authors cannot all be read; refused`,
    };
  }
  if (rows.some(([author]) => !author)) {
    return { action: "skip", why: "a commit on the branch has no GitHub author, so the approver cannot be shown not to have written it; refused" };
  }
  const authors = new Set(
    rows.flatMap(([a, c]) => [a, c]).filter((who) => who && who !== "web-flow"),
  );
  let unattributed = false;
  for (const [, , message] of rows) {
    const text = String(message ?? "");
    const co = coAuthors(text);
    for (const who of co.logins) authors.add(who);
    unattributed ||= co.unknown;
  }
  const { reviews, comments } = view(gh, pr, "reviews,comments");
  const canWrite = writeAccess(gh);
  // A co-author no login can be read from may be the approver: only the
  // exception path is open then.
  const approvers = unattributed ? [] : nonAuthorApprovers({ head: pinned, reviews, authors, canWrite });
  if (approvers.length) {
    return {
      action: "merge", method: LANDING_METHOD, landing: true,
      why: `required checks pass, ${now.headRefName} green at its tip; landing approved at ${short} by ${approvers.join(", ")}, who wrote no commit on ${now.headRefName}`,
    };
  }
  const maintainers = ownersOf(rules, ".github/CODEOWNERS") ?? [];
  const marks = markerSource(gh, pr, env);
  const maintainer = approvedAtHead({ owners: maintainers, head: pinned, reviews, comments: marks, env });
  const reviewed = markerAtHead({ kind: "review", head: pinned, comments: marks, canWrite, env });
  let logged = false;
  if (maintainer && reviewed) {
    const doc = ghCall(gh, [
      "api", "-H", "Accept: application/vnd.github.raw",
      `repos/{owner}/{repo}/contents/${PROCESS_DECISIONS}?ref=main`,
    ]);
    logged = doc.status === 0 && exceptionLogged(doc.stdout, pr);
  }
  if (maintainer && reviewed && logged) {
    return {
      action: "merge", method: LANDING_METHOD, landing: true,
      why: `required checks pass, ${now.headRefName} green at its tip; maintainer approved at ${short} with the independent review, exception logged in ${PROCESS_DECISIONS}`,
    };
  }
  return {
    action: "skip",
    why:
      `landing ${now.headRefName}: needs an approving review at ${short} by a member with write access who wrote ` +
      `no commit on it (authors: ${[...authors].join(", ") || "none"}` +
      `${unattributed ? "; a co-author with no GitHub login, so none counts" : ""}), or the maintainer's approval at ${short} with ` +
      `"<!-- review: pass @${short} -->" and #${pr} in the Exceptions log of ${PROCESS_DECISIONS} on main` +
      ` (maintainer approval: ${maintainer ? "yes" : "no"}, review marker: ${reviewed ? "yes" : "no"}, logged: ${logged ? "yes" : "no"}); not merged`,
  };
}

/**
 * Why a decision's merge method is refused, or null: into `main`, only a
 * release-branch landing is a merge commit; every other PR is a squash.
 */
export function methodRefused(base, d) {
  if (base !== "main" || (d.method ?? "squash") === "squash") return null;
  if (d.landing) return null;
  return `a --${d.method} into main is only for a release branch's landing; refused`;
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
async function untilReachable(fn, { log, sleep, interval, what, expired = () => false }) {
  for (let outages = 0; ; outages++) {
    try {
      return fn();
    } catch (e) {
      if (!(e instanceof TransientError)) throw e;
      if (expired()) throw new OutageTimeout(`${what}: GitHub unreachable past the wait timeout (${e.message})`);
      const wait = backoff(interval, outages + 1);
      log(`${what}: GitHub unreachable (${e.message}); retrying in ${wait}s`);
      await sleep(wait * 1000);
    }
  }
}

/** An outage that outlasted --wait-timeout. */
class OutageTimeout extends Error {}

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
  branchState = defaultBranchState(gh), repoAt = defaultRepoAt, env = process.env, mergeExtra = defaultMergeExtra,
  redScope = defaultRedScope(gh), rebaseCheck = gitRebaseCheck,
}) {
  const since = now();
  // An outage is waited out, but no longer than --wait-timeout.
  const retry = { log, sleep, interval, expired: () => now() - since >= waitTimeout * 1000 };
  // Into release/* the rules require DCO only; the reviewer's markers do the rest.
  // Read on every round, so a check the rules start requiring during the wait is waited for, not merged past.
  const noneRequired = `the rules on ${base} require no status checks; refusing to merge on none`;
  const readRequired = () => untilReachable(() => requiredCheckNames(base, gh), { ...retry, what: `rules for ${base}` });
  let required = await readRequired();
  if (!required.length) throw new Error(noneRequired);
  const pinned = new Map();
  for (const pr of prs) {
    pinned.set(pr, await untilReachable(() => view(gh, pr, "headRefOid").headRefOid, { ...retry, what: `${pr} pin` }));
  }
  log(`pinned: ${prs.map((p) => `${p}=${pinned.get(p).slice(0, 10)}`).join(" ")}`);
  const result = { merged: [], held: [], timedOut: [] };
  let pending = [...prs];
  let outages = 0;
  for (let round = 0; pending.length; round++) {
    if (round) {
      // A failed re-read stops the run, and keeps what it already merged.
      let stop = null;
      try {
        required = await readRequired();
        if (!required.length) stop = { why: noneRequired, into: result.held };
      } catch (e) {
        stop = { why: e.message, into: e instanceof OutageTimeout ? result.timedOut : result.held };
      }
      if (stop) {
        for (const pr of pending) log(`${pr} ${stop.into === result.timedOut ? "timed out" : "skipped"}: ${stop.why}`);
        stop.into.push(...pending);
        break;
      }
    }
    const next = [];
    let unreachable = false;
    for (const pr of pending) {
      let d;
      try {
        d = decide({
          gh, rules, pr, pinned: pinned.get(pr), base, required, since, now: now(), waitTimeout, branchState, repoAt, env,
          mergeExtra, redScope, rebaseCheck,
        });
      } catch (e) {
        if (e instanceof TransientError) {
          log(`${pr} waiting: GitHub unreachable (${e.message})`);
          unreachable = true;
          next.push(pr);
          continue;
        }
        d = { action: "skip", why: `error: ${e.message}` };
      }
      const refused = d.action === "merge" ? methodRefused(base, d) : null;
      if (refused) d = { action: "skip", why: refused };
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
        log(`${pr} would merge (--${d.method ?? "squash"}) at ${pinned.get(pr).slice(0, 10)}: ${d.why}`);
      } else {
        const m = gh([
          "pr", "merge", String(pr), `--${d.method ?? "squash"}`, "--admin", "--match-head-commit", pinned.get(pr),
        ]);
        if (m.status === 0) {
          log(`${pr} MERGED at ${pinned.get(pr).slice(0, 10)}: ${d.why}`);
          // A note for people only: no gate or report reads it as evidence;
          // the carry is derived from git and the markers (carry.mjs
          // verifiedCarry).
          if (d.carried) {
            gh([
              "pr", "comment", String(pr), "--body",
              `Merged at ${pinned.get(pr)}: review carried from ${d.carried} across a clean rebase. ${d.why}. ` +
                "This note is not evidence: the carry is derived again from git and the review markers.",
            ]);
          }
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
