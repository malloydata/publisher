#!/usr/bin/env node
// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The main-lane merge watcher: squash-merges PRs into `main` once their
// checks are green and every CodeRabbit thread is answered, at the head each
// was pinned to.
//
//   node scripts/release/merge-main-when-ready.mjs <pr>=<sha> [<pr>=<sha>...]
//     [--interval <seconds>] [--once]
//
// Stateless: each round reads everything it decides on from GitHub, in one
// GraphQL query for every watched PR, so a restart or a crash loses nothing.
// Per PR, in order (decide()):
//   - not found, or a base other than `main`: stop;
//   - closed: done; merged: done, and if CodeRabbit never reviewed it, an
//     `@coderabbitai review` comment asks for one after the fact (factory PRs
//     do not wait for CodeRabbit, docs/process-decisions.md 2026-12-21);
//   - a draft: stop, "draft: not merging";
//   - a head other than the pin (the sha, or a prefix of it): stop, never merged;
//   - conflicts with `main`: stop;
//   - a changed file a `.github/CODEOWNERS` pattern owns: stop. Those need the
//     owner's approval, which merge-when-green.mjs checks and this does not;
//   - any check whose newest run (per workflow and name) failed, errored,
//     timed out, failed to start or needs action: stop, naming them. A
//     cancelled run neither fails nor blocks, as a newer run replaced it;
//   - any check still queued or running, or none reported yet: wait;
//   - a top-level CodeRabbit review comment with no reply, on a thread not
//     resolved: stop, "holding: <n> unanswered CodeRabbit threads";
//   - otherwise `gh pr merge <n> --squash --admin --match-head-commit <head>`.
//
// A stop, a failed merge and a merge each post one short comment on the PR,
// with a hidden marker (markers.mjs, watcherMarker) so the same note is never
// posted twice. Logs go to stdout.
//
// Exit 0 when every PR is merged or closed, 1 when any stopped, and 2 when
// `--once` (or nothing else) leaves a PR still waiting. A GitHub outage or
// rate limit is waited out with backoff, honouring `retry-after` and the
// rate-limit reset, never read as a decision.
//
// This is the main lane only. merge-when-green.mjs merges into release
// branches and the landing, with the review markers those need.

import { createHash } from "node:crypto";
import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { watcherMarker, watcherSaid } from "./markers.mjs";
import { ownersOf, parseCodeowners } from "./merge-when-green.mjs";
import { ghRun, isTransient, TransientError } from "./required-checks.mjs";

export const BASE = "main";
export const CODERABBIT = "coderabbitai[bot]";
/** The logins CodeRabbit appears under: GraphQL drops the `[bot]`. */
const CODERABBIT_LOGINS = new Set(["coderabbitai", CODERABBIT]);

/** Check-run conclusions and status states that stop a merge. */
const FAILED = new Set(["FAILURE", "ERROR", "TIMED_OUT", "ACTION_REQUIRED", "STARTUP_FAILURE"]);
/** Status-context states still waiting. */
const STATUS_PENDING = new Set(["PENDING", "EXPECTED"]);

/** The longest wait between rounds while GitHub is unreachable, in seconds. */
const MAX_BACKOFF = 900;

// ---- Arguments ---------------------------------------------------------------

/** `{ pins: [{ pr, sha }], interval, once }`, or throws on a bad argument. */
export function parseArgs(argv) {
  const pins = [];
  let interval = 300;
  let once = false;
  for (let i = 0; i < argv.length; i++) {
    const a = argv[i];
    if (a === "--once") once = true;
    else if (a === "--interval") {
      interval = Number(argv[++i]);
      if (!Number.isFinite(interval) || interval < 1) throw new Error(`--interval takes seconds, not ${argv[i]}`);
    } else {
      const m = /^#?(\d+)=([0-9a-f]{7,40})$/.exec(a);
      if (!m) throw new Error(`expected <pr>=<sha> (7 to 40 hex characters), not ${a}`);
      pins.push({ pr: Number(m[1]), sha: m[2] });
    }
  }
  if (!pins.length) throw new Error("usage: merge-main-when-ready.mjs <pr>=<sha> [...] [--interval 300] [--once]");
  return { pins, interval, once };
}

// ---- The one query -------------------------------------------------------------

const CONTEXT_FIELDS = `pageInfo { hasNextPage endCursor }
  nodes { __typename
    ... on CheckRun { name status conclusion startedAt checkSuite { workflowRun { workflow { name } } } }
    ... on StatusContext { context state createdAt } }`;
const FILE_FIELDS = `pageInfo { hasNextPage endCursor } nodes { path }`;
const THREAD_FIELDS = `pageInfo { hasNextPage endCursor }
  nodes { isResolved comments(first: 1) { totalCount nodes { author { login } } } }`;

/** The fields read for each PR. */
const PR_FIELDS = `number state isDraft baseRefName headRefOid mergeable
  reviews(first: 1, author: "${CODERABBIT}") { totalCount }
  reviewThreads(first: 100) { ${THREAD_FIELDS} }
  files(first: 100) { ${FILE_FIELDS} }
  comments(last: 100) { nodes { body } }
  commits(last: 1) { nodes { commit { oid statusCheckRollup { contexts(first: 100) { ${CONTEXT_FIELDS} } } } } }`;

/** The one GraphQL query for every watched PR, each under the alias `pr<n>`. */
export function roundQuery(owner, name, prs) {
  const each = prs.map((pr) => `pr${pr}: pullRequest(number: ${pr}) { ${PR_FIELDS} }`).join("\n");
  return `query { repository(owner: "${owner}", name: "${name}") {\n${each}\n} }`;
}

/** A follow-up page of one PR's contexts, threads or files; needed only past 100 of one. */
function pageQuery(owner, name, pr, kind, after) {
  const body = {
    contexts: `commits(last: 1) { nodes { commit { statusCheckRollup { contexts(first: 100, after: "${after}") { ${CONTEXT_FIELDS} } } } } }`,
    threads: `reviewThreads(first: 100, after: "${after}") { ${THREAD_FIELDS} }`,
    files: `files(first: 100, after: "${after}") { ${FILE_FIELDS} }`,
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
  // Only the status line and stderr say whether the call failed: the body
  // carries PR comments, which may say anything.
  if (isTransient(r) || /^HTTP\/\S+ (?:5\d\d|403|429)\b/m.test(headers)) {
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
 * more than 100 check contexts, review threads or files. Returns `Map<pr, node|null>`.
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
      page = node.files?.pageInfo;
      while (page?.hasNextPage) {
        const more = graphql(gh, pageQuery(owner, name, pr, "files", page.endCursor)).repository.pr.files;
        node.files.nodes.push(...more.nodes);
        page = more.pageInfo;
      }
    }
    out.set(pr, node);
  }
  return out;
}

// ---- The decision (pure) -------------------------------------------------------

/**
 * The state of a head's checks from its rollup contexts:
 * `{ state: "pass" | "fail" | "pending", names }`. The newest run of each
 * workflow and name decides, so a rerun that passed replaces the failure.
 */
export function checksState(contexts) {
  const newest = new Map();
  for (const c of contexts ?? []) {
    const isRun = c.__typename === "CheckRun" || "conclusion" in c;
    const name = isRun ? c.name : c.context;
    const key = `${isRun ? (c.checkSuite?.workflowRun?.workflow?.name ?? "") : "status"}\u0000${name}`;
    const at = (isRun ? c.startedAt : c.createdAt) ?? "9999";
    const seen = newest.get(key);
    if (!seen || at >= seen.at) newest.set(key, { at, name, isRun, c });
  }
  if (!newest.size) return { state: "pending", names: ["no checks reported yet"] };
  const failed = [];
  const pending = [];
  for (const { name, isRun, c } of newest.values()) {
    if (isRun) {
      if (c.status !== "COMPLETED") pending.push(name);
      else if (FAILED.has(c.conclusion)) failed.push(`${name} (${String(c.conclusion).toLowerCase()})`);
    } else if (STATUS_PENDING.has(c.state)) pending.push(name);
    else if (FAILED.has(c.state)) failed.push(`${name} (${String(c.state).toLowerCase()})`);
  }
  if (failed.length) return { state: "fail", names: [...new Set(failed)].sort() };
  if (pending.length) return { state: "pending", names: [...new Set(pending)].sort() };
  return { state: "pass", names: [] };
}

/** Top-level CodeRabbit review comments with no reply, on a thread not resolved. */
export function unansweredThreads(threads) {
  return (threads ?? []).filter(
    (t) =>
      !t.isResolved &&
      t.comments?.totalCount === 1 &&
      CODERABBIT_LOGINS.has(t.comments.nodes?.[0]?.author?.login),
  ).length;
}

const CODEOWNERS = new URL("../../.github/CODEOWNERS", import.meta.url);

/** The parsed `.github/CODEOWNERS` of this checkout. */
export const codeownerRules = () => parseCodeowners(readFileSync(CODEOWNERS, "utf8"));

/**
 * What to do with one PR this round, from its GraphQL node and the
 * CODEOWNERS rules alone:
 * `{ action: "wait" | "merge" | "stop" | "done", reason, head, note?, askReview? }`.
 * `note` is the comment to post (once); `askReview` asks CodeRabbit for a
 * review after a merge it never reviewed.
 */
export function decide({ pin, node, rules = [] }) {
  if (!node) return { action: "stop", reason: "not found", head: null };
  const head = node.headRefOid;
  const askReview = (node.reviews?.totalCount ?? 0) === 0;
  const stop = (reason) => ({ action: "stop", reason, head, note: `merge-main-when-ready: ${reason}` });
  if (node.baseRefName !== BASE) return stop(`base is ${node.baseRefName}, not ${BASE}: not merging`);
  if (node.state === "CLOSED") return { action: "done", reason: "closed without merging", head };
  if (node.state === "MERGED") {
    return { action: "done", reason: `merged at ${head}`, head, note: `merge-main-when-ready: merged at ${head}`, askReview };
  }
  if (node.isDraft) return stop("draft: not merging");
  if (!head.startsWith(pin)) return stop(`head moved to ${head} from the pinned ${pin}: not merging`);
  if (node.mergeable === "CONFLICTING") return stop("conflicts with main: not merging");
  const owned = (node.files?.nodes ?? []).map((f) => f.path).filter((f) => ownersOf(rules, f));
  if (owned.length) {
    const shown = owned.slice(0, 3).join(", ") + (owned.length > 3 ? `, and ${owned.length - 3} more` : "");
    return stop(`changes code-owned files (${shown}): needs the owner's approval, through merge-when-green.mjs`);
  }
  const checks = checksState(node.commits?.nodes?.[0]?.commit?.statusCheckRollup?.contexts?.nodes);
  if (checks.state === "fail") return stop(`failed: ${checks.names.join(", ")}`);
  if (checks.state === "pending") return { action: "wait", reason: `pending: ${checks.names.join(", ")}`, head };
  const open = unansweredThreads(node.reviewThreads?.nodes);
  if (open) return stop(`holding: ${open} unanswered CodeRabbit thread${open === 1 ? "" : "s"}`);
  return { action: "merge", reason: "checks green, CodeRabbit threads answered", head, askReview };
}

// ---- Comments, posted once -------------------------------------------------------

/** The dedup key of a note: a digest of the head and the text. */
export const noteKey = (head, text) =>
  createHash("sha256").update(`${head ?? ""}\n${text}`).digest("hex").slice(0, 16);

export const ASK_REVIEW = "@coderabbitai review";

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

// ---- The loop --------------------------------------------------------------------

/** Seconds to wait after `outages` rounds in a row failed to reach GitHub. */
export const backoff = (interval, outages, asked) =>
  asked ? Math.min(Math.max(asked, 1), MAX_BACKOFF) : Math.min(interval * 2 ** Math.max(outages - 1, 0), MAX_BACKOFF);

function repoName(env) {
  const [owner, name] = String(env.GITHUB_REPOSITORY ?? "malloydata/publisher").split("/");
  return { owner, name };
}

/**
 * Watch `pins` until each is merged, closed or stopped (or one round, with
 * `once`). Returns the exit code.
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
  const pinOf = new Map(pins.map((p) => [p.pr, p.sha]));
  let active = [...pinOf.keys()];
  const stopped = new Set();
  let outages = 0;
  for (;;) {
    let nodes;
    try {
      nodes = readRound(gh, owner, name, active);
      outages = 0;
    } catch (error) {
      if (!(error instanceof TransientError)) throw error;
      outages++;
      const wait = backoff(interval, outages, error.wait);
      log(`GitHub unreachable or rate-limited (${error.message}); next round in ${wait}s`);
      if (once) return stopped.size ? 1 : 2;
      await sleep(wait * 1000);
      continue;
    }
    const next = [];
    for (const pr of active) {
      const node = nodes.get(pr);
      const bodies = (node?.comments?.nodes ?? []).map((c) => c.body);
      let d = decide({ pin: pinOf.get(pr), node, rules });
      if (d.action === "merge") {
        const r = gh(["pr", "merge", String(pr), "--repo", `${owner}/${name}`, "--squash", "--admin", "--match-head-commit", d.head]);
        if (r.status === 0) {
          d = { action: "done", reason: `merged at ${d.head}`, head: d.head, note: `merge-main-when-ready: merged at ${d.head}`, askReview: d.askReview };
        } else if (isTransient(r)) {
          // The merge may have happened: the next round reads the PR again.
          d = { action: "wait", reason: `merge call did not answer (${r.stderr.trim().split("\n").pop()})`, head: d.head };
        } else {
          const why = r.stderr.trim().split("\n").pop() || `gh exited ${r.status}`;
          d = { action: "stop", reason: `merge failed: ${why}`, head: d.head, note: `merge-main-when-ready: merge failed: ${why}` };
        }
      }
      log(`#${pr} ${d.action}: ${d.reason}`);
      if (d.note) postOnce(gh, { repo: `${owner}/${name}`, pr, head: d.head, text: d.note, bodies, log });
      if (d.action === "done" && d.askReview) {
        if (postOnce(gh, { repo: `${owner}/${name}`, pr, head: d.head, text: ASK_REVIEW, bodies, log }) === "posted") {
          log(`#${pr}: CodeRabbit had not reviewed it; asked for a review after the merge`);
        }
      }
      if (d.action === "stop") stopped.add(pr);
      if (d.action === "wait") next.push(pr);
    }
    active = next;
    if (!active.length) return stopped.size ? 1 : 0;
    if (once) return stopped.size ? 1 : 2;
    await sleep(interval * 1000);
  }
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  let args;
  try {
    args = parseArgs(process.argv.slice(2));
  } catch (error) {
    console.error(error.message);
    process.exit(2);
  }
  process.exit(await mergeMainWhenReady(args));
}
