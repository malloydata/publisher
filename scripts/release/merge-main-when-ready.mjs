#!/usr/bin/env node
// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The main-lane merge watcher: squash-merges PRs into `main` once their
// checks are green and every CodeRabbit thread is answered, at the head each
// was pinned to.
//
//   node scripts/release/merge-main-when-ready.mjs <pr>=<full sha> [<pr>=<full sha>...]
//     [--interval <seconds>] [--once]
//
// It merges with `--admin`, which skips branch protection, so it is the only
// gate: every rule branch protection would apply is applied here.
//
// Stateless: each round reads everything it decides on from GitHub, in one
// GraphQL query for every watched PR, plus the names of the checks `main`'s
// rulesets require (required-checks.mjs) and, over REST, a green PR's changed
// files and the permission of each thread replier, so a restart or a crash
// loses nothing. Per PR, in order (decide()):
//   - not found, a base other than `main`, or a release branch's landing on
//     `main` (merge-when-green.mjs merges those): stop;
//   - closed: done; merged at the pin: done; merged at any other head: stop.
//     A PR CodeRabbit never reviewed merges without its review: factory PRs do
//     not wait for CodeRabbit, and nothing asks it afterwards
//     (docs/process-decisions.md, 2026-12-21);
//   - a draft: stop, "draft: not merging";
//   - a head other than the pin (all 40 characters, compared for equality):
//     stop, never merged;
//   - conflicts with `main`: stop; mergeability not computed yet: wait;
//   - checks (required-checks.mjs, checksVerdict): the newest run of each
//     workflow and name decides. One that failed, errored, timed out, failed
//     to start, needs action or was cancelled: stop, naming them. One queued,
//     running or stale, none reported yet, or a check `main` requires that has
//     not reported: wait;
//   - a changed file (a rename's old path included, read over REST) that a
//     `.github/CODEOWNERS` pattern owns, without its owner's
//     approval at the head (merge-when-green.mjs, approvedAtHead: an APPROVED
//     review on the head, or a trusted "Maintainer review (YYYY-MM-DD):
//     approved at head <full sha>" comment that no one but its author
//     edited): hold, a wait;
//   - an unanswered CodeRabbit thread: hold, a wait. A thread is answered when
//     its last comment is a reply from a member (OWNER, MEMBER or COLLABORATOR,
//     not a bot) whose repository permission is write or above, or CodeRabbit
//     resolved it. A thread someone
//     else resolved with no such reply is not answered;
//   - otherwise `gh pr merge <n> --squash --admin --match-head-commit <head>`.
//
// A stop, a hold, a failed merge and a merge each post one short comment on
// the PR, with a hidden marker (markers.mjs, watcherMarker) so the same note
// is never posted twice. Logs go to stdout. CodeRabbit's findings that live
// only in its review body (nitpicks, outside-diff comments) are not seen.
//
// Exit codes: 0 every PR merged or closed; 1 any stopped (a failure, a draft,
// a moved head); 2 `--once` left a PR waiting or holding; 3 a usage error; 4
// an unexpected error; 5 `main`'s rulesets require no checks, so nothing is
// merged (fail closed). A GitHub outage or rate limit is waited out with
// backoff, honouring `retry-after` and the rate-limit reset, never read as a
// decision.
//
// This is the main lane only. merge-when-green.mjs merges into release
// branches and the landing, with the review markers those need.

import { createHash } from "node:crypto";
import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { MEMBERS, watcherMarker, watcherSaid } from "./markers.mjs";
import { approvedAtHead, isLanding, ownedFiles, parseCodeowners } from "./merge-when-green.mjs";
import {
  checksVerdict,
  ghRun,
  isTransient,
  requiredCheckNames,
  TransientError,
} from "./required-checks.mjs";

export const BASE = "main";
export const CODERABBIT = "coderabbitai[bot]";
/** The logins CodeRabbit appears under: GraphQL drops the `[bot]`. */
const CODERABBIT_LOGINS = new Set(["coderabbitai", CODERABBIT]);

/** The longest wait between rounds while GitHub is unreachable, in seconds. */
const MAX_BACKOFF = 900;

export const EXIT = { done: 0, stopped: 1, waiting: 2, usage: 3, crash: 4, noRequired: 5 };

// ---- Arguments ---------------------------------------------------------------

export class UsageError extends Error {}

/** `{ pins: [{ pr, sha }], interval, once }`, or throws UsageError. */
export function parseArgs(argv) {
  const pins = [];
  let interval = 300;
  let once = false;
  for (let i = 0; i < argv.length; i++) {
    const a = argv[i];
    if (a === "--once") once = true;
    else if (a === "--interval") {
      interval = Number(argv[++i]);
      if (!Number.isFinite(interval) || interval < 1) throw new UsageError(`--interval takes seconds, not ${argv[i]}`);
    } else {
      // The full sha: a prefix names every commit that shares it, and one can
      // be ground in seconds.
      const m = /^#?(\d+)=([0-9a-f]{40})$/.exec(a);
      if (!m) throw new UsageError(`expected <pr>=<full 40-character sha>, not ${a}`);
      pins.push({ pr: Number(m[1]), sha: m[2] });
    }
  }
  if (!pins.length) {
    throw new UsageError("usage: merge-main-when-ready.mjs <pr>=<full sha> [...] [--interval 300] [--once]");
  }
  return { pins, interval, once };
}

// ---- The one query -------------------------------------------------------------

const AUTHOR = `author { __typename login ... on User { databaseId } ... on Bot { databaseId } }`;
const CONTEXT_FIELDS = `pageInfo { hasNextPage endCursor }
  nodes { __typename
    ... on CheckRun { name status conclusion startedAt checkSuite { workflowRun { workflow { name } } } }
    ... on StatusContext { context state createdAt } }`;
const THREAD_FIELDS = `pageInfo { hasNextPage endCursor }
  nodes { isResolved resolvedBy { login }
    comments(first: 1) { totalCount nodes { author { login } } }
    last: comments(last: 1) { nodes { authorAssociation author { __typename login } } } }`;

/** The fields read for each PR. */
const PR_FIELDS = `number state isDraft baseRefName headRefName isCrossRepository headRefOid mergeable
  reviews(last: 100) { nodes { state ${AUTHOR} commit { oid } } }
  reviewThreads(first: 100) { ${THREAD_FIELDS} }
  comments(last: 100) { nodes { body ${AUTHOR} authorAssociation isMinimized lastEditedAt editor { login } } }
  commits(last: 1) { nodes { commit { oid statusCheckRollup { contexts(first: 100) { ${CONTEXT_FIELDS} } } } } }`;

/** The one GraphQL query for every watched PR, each under the alias `pr<n>`. */
export function roundQuery(owner, name, prs) {
  const each = prs.map((pr) => `pr${pr}: pullRequest(number: ${pr}) { ${PR_FIELDS} }`).join("\n");
  return `query { repository(owner: "${owner}", name: "${name}") {\n${each}\n} }`;
}

/** A follow-up page of one PR's contexts or threads; needed only past 100 of either. */
function pageQuery(owner, name, pr, kind, after) {
  const body = {
    contexts: `commits(last: 1) { nodes { commit { statusCheckRollup { contexts(first: 100, after: "${after}") { ${CONTEXT_FIELDS} } } } } }`,
    threads: `reviewThreads(first: 100, after: "${after}") { ${THREAD_FIELDS} }`,
  }[kind];
  return `query { repository(owner: "${owner}", name: "${name}") { pr: pullRequest(number: ${pr}) { ${body} } } }`;
}

/** Seconds to wait, from a response's headers, when GitHub asked for a wait. */
export function waitFromHeaders(headers, nowMs = Date.now()) {
  const after = /^retry-after:\s*(\d+)/im.exec(headers)?.[1];
  if (after) return Number(after);
  if (/^x-ratelimit-remaining:\s*0\s*$/im.test(headers)) {
    const reset = /^x-ratelimit-reset:\s*(\d+)/im.exec(headers)?.[1];
    if (reset) return Math.max(1, Number(reset) - Math.floor(nowMs / 1000));
  }
  return null;
}

/**
 * Run one GraphQL query with headers (`gh api -i graphql`). Returns `data`;
 * throws TransientError (with `.wait` seconds when GitHub named one) on an
 * outage or a rate limit, and Error otherwise. A PR that does not exist is a
 * null under its alias, not an error.
 */
export function graphql(gh, query) {
  const r = gh(["api", "-i", "graphql", "-f", `query=${query}`]);
  const text = String(r.stdout ?? "");
  const split = text.search(/\r?\n\r?\n/);
  const headers = split < 0 ? "" : text.slice(0, split);
  const body = split < 0 ? text : text.slice(split).trim();
  const wait = waitFromHeaders(headers);
  // Only the status line, the headers and stderr say whether the call failed:
  // the body carries PR comments, which may say anything. A 403 is a rate
  // limit only when GitHub names a wait; otherwise (a revoked token, a
  // missing scope) it is an error, never waited on.
  const status = /^HTTP\/\S+ (\d{3})\b/m.exec(headers)?.[1] ?? "";
  if (isTransient(r) || /^(5\d\d|429)$/.test(status) || (status === "403" && wait !== null)) {
    throw Object.assign(new TransientError(`GitHub GraphQL: ${(r.stderr || headers.split("\n")[0]).trim()}`), { wait });
  }
  let json;
  try {
    json = JSON.parse(body);
  } catch {
    throw new Error(`GitHub GraphQL answered something that is not JSON: ${r.stderr || body.slice(0, 200)}`);
  }
  const errors = (json.errors ?? []).filter((e) => e.type !== "NOT_FOUND");
  if (errors.some((e) => /RATE_LIMITED/.test(e.type ?? "") || /rate limit/i.test(e.message ?? ""))) {
    throw Object.assign(new TransientError(`GitHub GraphQL: ${errors[0].message}`), { wait });
  }
  if (errors.length) throw new Error(`GitHub GraphQL: ${errors.map((e) => e.message).join("; ")}`);
  if (r.status !== 0 && !json.data) throw new Error(`GitHub GraphQL: ${r.stderr.trim()}`);
  return json.data;
}

/**
 * Read every watched PR: one query, plus a follow-up page only for a PR with
 * more than 100 check contexts or review threads. Returns `Map<pr, node|null>`.
 */
export function readRound(gh, owner, name, prs) {
  const repo = graphql(gh, roundQuery(owner, name, prs)).repository ?? {};
  const out = new Map();
  for (const pr of prs) {
    const node = repo[`pr${pr}`] ?? null;
    if (node) {
      const rollup = node.commits?.nodes?.[0]?.commit?.statusCheckRollup;
      let page = rollup?.contexts?.pageInfo;
      while (page?.hasNextPage) {
        const more = graphql(gh, pageQuery(owner, name, pr, "contexts", page.endCursor)).repository.pr
          .commits.nodes[0].commit.statusCheckRollup.contexts;
        rollup.contexts.nodes.push(...more.nodes);
        page = more.pageInfo;
      }
      page = node.reviewThreads?.pageInfo;
      while (page?.hasNextPage) {
        const more = graphql(gh, pageQuery(owner, name, pr, "threads", page.endCursor)).repository.pr.reviewThreads;
        node.reviewThreads.nodes.push(...more.nodes);
        page = more.pageInfo;
      }
    }
    out.set(pr, node);
  }
  return out;
}

// ---- The decision (pure) -------------------------------------------------------

/** A check run's conclusion, as the bucket checksVerdict reads. STALE is pending. */
const BUCKET = {
  SUCCESS: "pass", NEUTRAL: "pass", SKIPPED: "skipping",
  FAILURE: "fail", ERROR: "fail", TIMED_OUT: "fail", ACTION_REQUIRED: "fail", STARTUP_FAILURE: "fail",
  CANCELLED: "cancel",
};
const STATUS_BUCKET = { SUCCESS: "pass", FAILURE: "fail", ERROR: "fail" };

/** Rollup contexts in the `gh pr checks --json` shape checksVerdict reads. */
export function asChecks(contexts) {
  return (contexts ?? []).map((c) => {
    if (c.__typename === "StatusContext" || "context" in c) {
      return { name: c.context, workflow: "", startedAt: c.createdAt, bucket: STATUS_BUCKET[c.state] ?? "pending", state: c.state };
    }
    return {
      name: c.name,
      workflow: c.checkSuite?.workflowRun?.workflow?.name ?? "",
      startedAt: c.startedAt,
      bucket: c.status === "COMPLETED" ? (BUCKET[c.conclusion] ?? "pending") : "pending",
      state: c.conclusion ?? c.status,
    };
  });
}

/**
 * The state of a head's checks: `{ state: "pass" | "fail" | "pending", names }`.
 * Every reported check counts (a failure anywhere stops the merge), and each
 * check `required` names must have reported and passed.
 */
export function checksState(contexts, required = []) {
  const checks = asChecks(contexts);
  const all = checksVerdict(checks);
  // checksVerdict reads an empty list as "require nothing reported": skip it.
  const req = required.length ? checksVerdict(checks, required) : { state: "pass", names: [] };
  if (all.state === "fail" || req.state === "fail") {
    return { state: "fail", names: [...new Set([...all.names, ...req.names])].sort() };
  }
  if (all.state === "pending" || req.state === "pending") {
    const names = [...new Set([...(all.names.length ? all.names : ["no checks reported yet"]), ...req.names])];
    return { state: "pending", names: names.filter((n) => !(n === "no checks reported yet" && names.length > 1)).sort() };
  }
  return { state: "pass", names: [] };
}

/**
 * Whether a comment's author may answer a CodeRabbit thread: a member by
 * association, not a bot, whose repository permission is write or above
 * (`canWrite`; an association alone does not prove write access).
 */
const trustedReply = (c, canWrite) =>
  Boolean(c) && MEMBERS.has(c.authorAssociation) && c.author?.__typename !== "Bot" &&
  !CODERABBIT_LOGINS.has(c.author?.login) && canWrite(c.author?.login);

/**
 * CodeRabbit threads not answered: a thread CodeRabbit opened whose last
 * comment is not a reply from a write-access author, unless CodeRabbit
 * resolved it.
 */
export function unansweredThreads(threads, canWrite = () => false) {
  return (threads ?? []).filter((t) => {
    if (!CODERABBIT_LOGINS.has(t.comments?.nodes?.[0]?.author?.login)) return false;
    if (t.isResolved && CODERABBIT_LOGINS.has(t.resolvedBy?.login)) return false;
    return !((t.comments?.totalCount ?? 1) > 1 && trustedReply(t.last?.nodes?.[0], canWrite));
  }).length;
}

/**
 * What to do with one PR this round, from its GraphQL node, the checks `main`
 * requires, the CODEOWNERS rules, its changed files and a write-access check:
 * `{ action: "wait" | "merge" | "stop" | "done" | "files", reason, head, note? }`.
 * "files" asks for `files` (changedFiles) and a second call.
 * `note` is the comment to post (once).
 */
export function decide({ pin, node, required = [], rules = [], files, canWrite = () => false, env = process.env }) {
  if (!node) return { action: "stop", reason: "not found", head: null };
  const head = node.headRefOid;
  const say = (reason) => `merge-main-when-ready: ${reason}`;
  const stop = (reason) => ({ action: "stop", reason, head, note: say(reason) });
  const hold = (reason) => ({ action: "wait", reason, head, note: say(reason) });
  if (node.baseRefName !== BASE) return stop(`base is ${node.baseRefName}, not ${BASE}: not merging`);
  // A release branch's landing on main takes a merge commit and its own
  // checks: it is merge-when-green.mjs's, never squashed here.
  if (isLanding(node)) return stop(`a release branch's landing: merge it with merge-when-green.mjs, not here`);
  if (node.state === "CLOSED") return { action: "done", reason: "closed without merging", head };
  if (node.state === "MERGED") {
    if (head !== pin) return { action: "stop", reason: `merged at ${head}, not at the pinned ${pin}`, head };
    return { action: "done", reason: `merged at ${head}`, head, note: say(`merged at ${head}`) };
  }
  if (node.isDraft) return stop("draft: not merging");
  if (head !== pin) return stop(`head moved to ${head} from the pinned ${pin}: not merging`);
  if (node.mergeable === "CONFLICTING") return stop("conflicts with main: not merging");
  if (node.mergeable !== "MERGEABLE") return { action: "wait", reason: "mergeability not computed yet", head };
  const checks = checksState(node.commits?.nodes?.[0]?.commit?.statusCheckRollup?.contexts?.nodes, required);
  if (checks.state === "fail") return stop(`failed: ${checks.names.join(", ")}`);
  if (checks.state === "pending") return { action: "wait", reason: `pending: ${checks.names.join(", ")}`, head };
  // The changed files, a rename's old path included, are read over REST
  // only for a PR that got this far (changedFiles).
  if (!files) return { action: "files", reason: "reading the changed files", head };
  const owned = ownedFiles(rules, files);
  const reviews = node.reviews?.nodes ?? [];
  // A comment someone other than its author edited (or whose editor is not
  // recorded) is not that author's approval.
  const comments = (node.comments?.nodes ?? []).filter(
    (c) => !c.lastEditedAt || (c.editor?.login && c.editor.login.toLowerCase() === c.author?.login?.toLowerCase()),
  );
  const unapproved = owned.filter((o) => !approvedAtHead({ owners: o.owners, head, reviews, comments, env }));
  if (unapproved.length) {
    const shown = unapproved.slice(0, 3).map((o) => o.file).join(", ") + (unapproved.length > 3 ? ", ..." : "");
    return hold(`holding: code-owned files (${shown}) need the owner's approval at ${head}`);
  }
  const open = unansweredThreads(node.reviewThreads?.nodes, canWrite);
  if (open) return hold(`holding: ${open} unanswered CodeRabbit thread${open === 1 ? "" : "s"}`);
  return { action: "merge", reason: "checks green, CodeRabbit threads answered", head };
}

// ---- Comments, posted once -------------------------------------------------------

/** The dedup key of a note: a digest of the head and the text. */
export const noteKey = (head, text) =>
  createHash("sha256").update(`${head ?? ""}\n${text}`).digest("hex").slice(0, 16);

/**
 * Post `text` on `pr` unless an existing comment (`bodies`) carries its
 * marker. Returns "posted", "already" or "failed".
 */
export function postOnce(gh, { repo, pr, head, text, bodies, log }) {
  const key = noteKey(head, text);
  if (watcherSaid(bodies, key)) return "already";
  const r = gh([
    "api", `repos/${repo}/issues/${pr}/comments`, "-f", `body=${text}\n\n${watcherMarker(key)}`, "--silent",
  ]);
  if (r.status !== 0) {
    log(`#${pr}: could not comment (${String(r.stderr).trim().split("\n").pop()}); a later run posts it`);
    return "failed";
  }
  bodies.push(`${text}\n\n${watcherMarker(key)}`);
  return "posted";
}

// ---- REST reads ------------------------------------------------------------------

/** GitHub lists at most this many files of a pull request. */
const PR_FILE_LIMIT = 3000;

/** Repository permissions that count as write access. */
const WRITERS = new Set(["admin", "maintain", "write"]);

function ghCall(gh, args) {
  const r = gh(args);
  if (isTransient(r)) throw new TransientError(`gh ${args.slice(0, 2).join(" ")}: ${String(r.stderr).trim().split("\n").pop()}`);
  return r;
}

/**
 * Every path a PR changes, and a rename's old path too, so moving a file out
 * of an owned path is caught (GraphQL's `files` names only the new path):
 * `{ files }`, or `{ error }` when the list cannot be read whole.
 */
export function changedFiles(gh, repo, pr) {
  const r = ghCall(gh, [
    "api", "--paginate", `repos/${repo}/pulls/${pr}/files`,
    "--jq", '.[] | [.filename, (.previous_filename // "")] | @tsv',
  ]);
  if (r.status !== 0 || !r.stdout.trim()) return { error: `could not list changed files (gh exited ${r.status})` };
  const rows = r.stdout.split("\n").filter(Boolean);
  if (rows.length >= PR_FILE_LIMIT) return { error: `${rows.length} changed files, at GitHub's listing limit` };
  return { files: [...new Set(rows.flatMap((l) => l.split("\t")).filter(Boolean))] };
}

/** A check, cached for one round, that a login has write access to `repo`. */
export function writeAccess(gh, repo) {
  const cache = new Map();
  return (who) => {
    if (!who) return false;
    if (!cache.has(who)) {
      const r = ghCall(gh, ["api", `repos/${repo}/collaborators/${who}/permission`, "--jq", ".permission"]);
      cache.set(who, r.status === 0 && WRITERS.has(r.stdout.trim()));
    }
    return cache.get(who);
  };
}

/** `main`'s rulesets name no required check: refuse rather than merge on nothing. */
export class NoRequiredChecks extends Error {}

// ---- The loop --------------------------------------------------------------------

/** Seconds to wait after `outages` rounds in a row failed to reach GitHub. */
export const backoff = (interval, outages, asked) =>
  asked ? Math.min(Math.max(asked, 1), MAX_BACKOFF) : Math.min(interval * 2 ** Math.max(outages - 1, 0), MAX_BACKOFF);

function repoName(env) {
  const [owner, name] = String(env.GITHUB_REPOSITORY ?? "malloydata/publisher").split("/");
  return { owner, name };
}

const CODEOWNERS = new URL("../../.github/CODEOWNERS", import.meta.url);

/** The parsed `.github/CODEOWNERS` of this checkout. */
export const codeownerRules = () => parseCodeowners(readFileSync(CODEOWNERS, "utf8"));

/**
 * Watch `pins` until each is merged, closed or stopped (or one round, with
 * `once`). Returns the exit code (EXIT).
 */
export async function mergeMainWhenReady({
  pins,
  interval = 300,
  once = false,
  gh = ghRun,
  sleep = (ms) => new Promise((r) => setTimeout(r, ms)),
  log = (line) => console.log(line),
  env = process.env,
  rules = codeownerRules(),
}) {
  const { owner, name } = repoName(env);
  const repo = `${owner}/${name}`;
  const pinOf = new Map(pins.map((p) => [p.pr, p.sha]));
  let active = [...pinOf.keys()];
  const stopped = new Set();
  let outages = 0;
  for (;;) {
    let nodes;
    let required;
    try {
      // The rules of the repository merged into, not gh's default repository.
      required = requiredCheckNames(BASE, (args) => gh(args.map((a) => a.replace("{owner}/{repo}", repo))));
      if (!required.length) {
        throw new NoRequiredChecks(`${BASE}'s rulesets require no status checks; refusing to merge on none (fail closed)`);
      }
      nodes = readRound(gh, owner, name, active);
      outages = 0;
    } catch (error) {
      if (!(error instanceof TransientError)) throw error;
      outages++;
      const wait = backoff(interval, outages, error.wait);
      log(`GitHub unreachable or rate-limited (${error.message}); next round in ${wait}s`);
      if (once) return stopped.size ? EXIT.stopped : EXIT.waiting;
      await sleep(wait * 1000);
      continue;
    }
    const next = [];
    const canWrite = writeAccess(gh, repo);
    for (const pr of active) {
      const node = nodes.get(pr);
      const bodies = (node?.comments?.nodes ?? []).map((c) => c.body);
      let d;
      try {
        const args = { pin: pinOf.get(pr), node, required, rules, canWrite, env };
        d = decide(args);
        if (d.action === "files") {
          const listed = changedFiles(gh, repo, pr);
          d = listed.error
            ? { action: "stop", reason: `${listed.error}: not merging`, head: d.head, note: `merge-main-when-ready: ${listed.error}: not merging` }
            : decide({ ...args, files: listed.files });
        }
      } catch (error) {
        if (!(error instanceof TransientError)) throw error;
        log(`#${pr} wait: GitHub unreachable or rate-limited (${error.message})`);
        next.push(pr);
        continue;
      }
      if (d.action === "merge") {
        const r = gh(["pr", "merge", String(pr), "--repo", repo, "--squash", "--admin", "--match-head-commit", d.head]);
        if (r.status === 0) {
          d = { action: "done", reason: `merged at ${d.head}`, head: d.head, note: `merge-main-when-ready: merged at ${d.head}` };
        } else if (isTransient(r)) {
          // The merge may have happened: the next round reads the PR again.
          d = { action: "wait", reason: `merge call did not answer (${r.stderr.trim().split("\n").pop()})`, head: d.head };
        } else {
          const why = r.stderr.trim().split("\n").pop() || `gh exited ${r.status}`;
          d = { action: "stop", reason: `merge failed: ${why}`, head: d.head, note: `merge-main-when-ready: merge failed: ${why}` };
        }
      }
      log(`#${pr} ${d.action}: ${d.reason}`);
      if (d.note) postOnce(gh, { repo, pr, head: d.head, text: d.note, bodies, log });
      if (d.action === "stop") stopped.add(pr);
      if (d.action === "wait") next.push(pr);
    }
    active = next;
    if (!active.length) return stopped.size ? EXIT.stopped : EXIT.done;
    if (once) return stopped.size ? EXIT.stopped : EXIT.waiting;
    await sleep(interval * 1000);
  }
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  let code;
  try {
    code = await mergeMainWhenReady(parseArgs(process.argv.slice(2)));
  } catch (error) {
    if (error instanceof UsageError) {
      console.error(error.message);
      code = EXIT.usage;
    } else if (error instanceof NoRequiredChecks) {
      console.error(`merge-main-when-ready: ${error.message}`);
      code = EXIT.noRequired;
    } else {
      console.error(`merge-main-when-ready: ${error.stack ?? error}`);
      code = EXIT.crash;
    }
  }
  process.exit(code);
}
