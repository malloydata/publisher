#!/usr/bin/env node
// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// One poller for every merge watcher on a machine, so that N watched PRs cost
// one GitHub GraphQL query a minute instead of several REST calls per PR.
//
//   node scripts/release/pr-poller.mjs [--dir <d>] [--interval <s>] [--page-size <n>]
//     [--repo <owner/name>] [--once]
//   node scripts/release/pr-poller.mjs register <pr> [--head <sha>] [--base <branch>] [--pid <pid>] [--dir <d>]
//   node scripts/release/pr-poller.mjs unregister <pr> [--pid <pid>] [--dir <d>]
//   node scripts/release/pr-poller.mjs show <pr> [--head <sha>] [--pid <pid>] [--dir <d>]
//
// The directory (`--dir`, else PUBLISHER_PR_POLLER_DIR, else
// `<tmpdir>/publisher-pr-poller`) holds:
//   - `watch/<pr>.<pid>.json`: one file per watcher of a PR. A watcher writes it
//     to register and deletes it to unregister; the poller deletes one whose
//     process has exited, so a killed watcher stops costing calls;
//   - `state.json`: what the poller last read, written atomically (a temporary
//     file renamed over it), so a reader sees the previous state or the next,
//     never half of one;
//   - `poller.pid`: the running poller, so a second one refuses to start.
// The directory is created with mode 0700. A directory or state file owned by
// another user, or writable by group or others, is not read (the default
// `<tmpdir>` is the shared `/tmp` on Linux): watchers read GitHub directly.
//
// Each interval the poller reads every watched PR in one GraphQL query (pages
// of `--page-size` PRs): head oid, draft, mergeable and merge state, labels,
// every check context of the head with whether GitHub requires it for the PR,
// the head's check suites (the workflow runs liveRuns reads), CodeRabbit's
// review count and its review threads with whether a member with write access
// replied, and the latest commit status of each base branch. A connection cut
// short by its page limit marks the PR `complete: false`, and a watcher then
// reads that PR directly. Each base branch's required checks (its rulesets)
// are read once and kept for the poller's lifetime.
//
// Without it a watcher makes about five calls a round for each PR, so 25 PRs at
// a 60-second interval pass GitHub's 5,000 an hour. With it they make one
// GraphQL query a minute, plus a few calls per PR when it is decided.
//
// The state is for waiting, not for deciding. merge-when-green.mjs --poller
// waits on it and makes every decision it acts on (a merge, a refusal, a
// timeout) from its own direct reads, as it always has, so the same checks
// decide the same merges. `show` prints one PR's entry for a shell watcher;
// with `--head` it exits 4 with "head moved from X to Y" and unregisters when
// the PR's head is no longer the pinned one.

import { closeSync, fsyncSync, mkdirSync, openSync, readdirSync, readFileSync, renameSync, rmSync, statSync, writeSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { ghRun, isTransient, newestPerRun, requiredCheckNames } from "./required-checks.mjs";

/** Seconds between polls. */
export const DEFAULT_INTERVAL = 60;

/** PRs per GraphQL query. Each costs about one rate-limit point per two PRs. */
export const PAGE_SIZE = 25;

/** A state older than this many intervals, or MIN_MAX_AGE seconds, is not read. */
const STALE_INTERVALS = 3;
const MIN_MAX_AGE = 180;

/** A polledAt more than this many milliseconds ahead of the reader's clock is stale. */
const CLOCK_SKEW = 30_000;

/** The longest wait, in intervals, after the poller's own errors in a row. */
const MAX_BACKOFF_INTERVALS = 8;

/** Associations that mean write access, as the CodeRabbit-thread check reads them. */
const WRITE_ASSOCIATIONS = new Set(["OWNER", "MEMBER", "COLLABORATOR"]);

/** Page sizes of the nested connections; one cut short marks the PR incomplete. */
const LIMITS = { labels: 50, contexts: 100, suites: 100, threads: 50, comments: 10 };

export const defaultDir = (env = process.env) =>
  env.PUBLISHER_PR_POLLER_DIR || join(tmpdir(), "publisher-pr-poller");

const watchDir = (dir) => join(dir, "watch");
export const statePath = (dir) => join(dir, "state.json");
const watchFile = (dir, pr, pid) => join(watchDir(dir), `${pr}.${pid}.json`);

// ---- Files -----------------------------------------------------------------

/**
 * Write `text` to `file` atomically: a temporary file beside it, flushed, then
 * renamed over it. A reader opens the old file or the new one, never a partial
 * write, and a crash mid-write leaves the old file in place.
 */
export function writeAtomic(file, text) {
  const tmp = `${file}.${process.pid}.${Math.random().toString(36).slice(2)}.tmp`;
  const fd = openSync(tmp, "w", 0o600);
  try {
    writeSync(fd, text);
    fsyncSync(fd);
  } finally {
    closeSync(fd);
  }
  try {
    renameSync(tmp, file);
  } catch (e) {
    rmSync(tmp, { force: true });
    throw e;
  }
}

/**
 * Why `path` must not be trusted, or null: it is owned by another user, or
 * writable by group or others. A path that does not exist is null; the reader
 * finds it missing. Windows has no owner or mode bits here, so nothing is
 * refused there (its temporary directory is per user).
 */
export function untrusted(path, { uid = process.getuid?.() } = {}) {
  if (uid === undefined) return null;
  let st;
  try {
    st = statSync(path);
  } catch (e) {
    return e.code === "ENOENT" ? null : `${path} cannot be read (${e.code ?? e.message})`;
  }
  if (st.uid !== uid) return `${path} is owned by uid ${st.uid}, not ${uid}`;
  if (st.mode & 0o022) return `${path} is writable by group or others (mode ${(st.mode & 0o777).toString(8)})`;
  return null;
}

/** Create `dir` (mode 0700) and return why it must not be used, or null. */
function ensureDir(dir, opts) {
  try {
    mkdirSync(dir, { recursive: true, mode: 0o700 });
  } catch (e) {
    return `${dir} cannot be created (${e.code ?? e.message})`;
  }
  return untrusted(dir, opts);
}

const isAlive = (pid) => {
  try {
    process.kill(pid, 0);
    return true;
  } catch (e) {
    return e.code === "EPERM";
  }
};

/**
 * Register a watcher of `pr`: `{ pr, head, base, pid, since }` in the watch
 * directory. Returns the file, or null in a directory that must not be used,
 * where the watcher reads GitHub directly.
 */
export function register(dir, { pr, head = null, base = null, pid = process.pid, now = Date.now(), uid } = {}) {
  if (ensureDir(dir, { uid }) || ensureDir(watchDir(dir), { uid })) return null;
  const file = watchFile(dir, pr, pid);
  writeAtomic(file, JSON.stringify({ pr: Number(pr), head, base, pid, since: new Date(now).toISOString() }) + "\n");
  return file;
}

/** Remove a watcher's registration; nothing happens if it has none. */
export function unregister(dir, { pr, pid = process.pid }) {
  rmSync(watchFile(dir, pr, pid), { force: true });
}

/**
 * Every registration whose process is alive. A registration of an exited
 * process is deleted, and a file being written (not yet renamed) is skipped.
 */
export function watchers(dir, { alive = isAlive } = {}) {
  let names;
  try {
    names = readdirSync(watchDir(dir));
  } catch {
    return [];
  }
  const out = [];
  for (const name of names) {
    const m = name.match(/^(\d+)\.(\d+)\.json$/);
    if (!m) continue;
    const file = join(watchDir(dir), name);
    if (!alive(Number(m[2]))) {
      rmSync(file, { force: true });
      continue;
    }
    try {
      out.push(JSON.parse(readFileSync(file, "utf8")));
    } catch {
      // Unreadable: skipped this round.
    }
  }
  return out;
}

/**
 * The state file as `{ state }`, or `{ why }` when there is none, it does not
 * parse, or it or its directory must not be trusted.
 */
export function loadState(dir, opts = {}) {
  const refused = untrusted(dir, opts) ?? untrusted(statePath(dir), opts);
  if (refused) return { why: `poller state refused: ${refused}` };
  let text;
  try {
    text = readFileSync(statePath(dir), "utf8");
  } catch {
    return { why: "no poller state" };
  }
  try {
    const state = JSON.parse(text);
    if (state && typeof state === "object" && !Array.isArray(state)) return { state };
  } catch {
    // Reported below.
  }
  return { why: "poller state is unreadable" };
}

/** The state file, or null when there is none, it does not parse, or it is not trusted. */
export function readState(dir, opts) {
  return loadState(dir, opts).state ?? null;
}

/**
 * One PR's entry from a state that is fresh and complete: `{ entry }`, or
 * `{ why }` naming why it cannot be read (no poller, a stale state, the PR not
 * polled yet, a connection cut short, an error).
 */
export function snapshot(dir, pr, { now = Date.now(), state, uid } = {}) {
  if (state === undefined) {
    const loaded = loadState(dir, { uid });
    if (!loaded.state) return { why: loaded.why };
    state = loaded.state;
  }
  if (!state) return { why: "no poller state" };
  const at = typeof state.polledAt === "string" ? Date.parse(state.polledAt) : NaN;
  const interval = Number(state.interval);
  const maxAge = Math.max(STALE_INTERVALS * (interval > 0 ? interval : DEFAULT_INTERVAL), MIN_MAX_AGE) * 1000;
  // A time ahead of the reader's clock would never age: stale, as one too old is.
  if (!Number.isFinite(at) || now - at > maxAge || at - now > CLOCK_SKEW) {
    return { why: `poller state is stale (${state.polledAt ?? "no time"})` };
  }
  const entry = state.prs?.[String(pr)];
  if (!entry) return { why: "not polled yet" };
  if (entry.error) return { why: `poller error: ${entry.error}` };
  if (!entry.complete) return { why: `poller read incomplete (${(entry.incomplete ?? []).join(", ")})` };
  return { entry };
}

// ---- The query -------------------------------------------------------------

const prFields = (n) => `
    number state isDraft headRefOid headRefName baseRefName isCrossRepository mergeable mergeStateStatus
    labels(first: ${LIMITS.labels}) { pageInfo { hasNextPage } nodes { name } }
    coderabbitReviews: reviews(author: "coderabbitai", first: 1) { totalCount }
    reviewThreads(first: ${LIMITS.threads}) { pageInfo { hasNextPage } nodes {
      isResolved
      comments(first: ${LIMITS.comments}) { pageInfo { hasNextPage } nodes { author { login } authorAssociation } }
    } }
    commits(last: 1) { nodes { commit {
      oid
      statusCheckRollup { contexts(first: ${LIMITS.contexts}) { pageInfo { hasNextPage } nodes {
        __typename
        ... on CheckRun {
          name status conclusion startedAt isRequired(pullRequestNumber: ${n})
          checkSuite { databaseId workflowRun { workflow { name } } }
        }
        ... on StatusContext { context state createdAt isRequired(pullRequestNumber: ${n}) }
      } } }
      checkSuites(first: ${LIMITS.suites}) { pageInfo { hasNextPage } nodes {
        databaseId status
        workflowRun { createdAt file { path } workflow { name } }
      } }
    } } }`;

/** One GraphQL query for `prs` and the latest commit status of each of `bases`. */
export function buildQuery({ owner, name, prs, bases = [] }) {
  const pulls = prs.map((n) => {
    if (!Number.isInteger(n) || n <= 0) throw new Error(`not a PR number: ${n}`);
    return `  pr${n}: pullRequest(number: ${n}) {${prFields(n)}\n  }`;
  });
  const refs = bases.map(
    (b, i) =>
      `  base${i}: ref(qualifiedName: ${JSON.stringify(`refs/heads/${b}`)}) { target { ... on Commit { oid statusCheckRollup { state } } } }`,
  );
  return `query {\n rateLimit { cost remaining resetAt }\n repository(owner: ${JSON.stringify(owner)}, name: ${JSON.stringify(name)}) {\n${[...pulls, ...refs].join("\n")}\n }\n}`;
}

/** gh's bucket for a check state (`gh pr checks`). A state it does not name is pending. */
export function bucketOf(state) {
  switch (state) {
    case "SUCCESS":
      return "pass";
    case "SKIPPED":
    case "NEUTRAL":
      return "skipping";
    case "ERROR":
    case "FAILURE":
    case "TIMED_OUT":
    case "ACTION_REQUIRED":
    case "STARTUP_FAILURE":
      return "fail";
    case "CANCELLED":
      return "cancel";
    default:
      return "pending";
  }
}

/**
 * A rollup context as `gh pr checks --json name,bucket,state,startedAt,workflow`
 * reports it, with `required` (GitHub's isRequired for the PR) and the check
 * suite it belongs to.
 */
export function checkOf(c) {
  if (c.__typename === "StatusContext") {
    return {
      name: c.context, state: c.state, bucket: bucketOf(c.state), startedAt: c.createdAt ?? "",
      workflow: "", required: Boolean(c.isRequired), suite: null,
    };
  }
  const state = c.status === "COMPLETED" ? (c.conclusion ?? "") : (c.status ?? "");
  return {
    name: c.name, state, bucket: bucketOf(state), startedAt: c.startedAt ?? "",
    workflow: c.checkSuite?.workflowRun?.workflow?.name ?? "", required: Boolean(c.isRequired),
    suite: c.checkSuite?.databaseId == null ? null : String(c.checkSuite.databaseId),
  };
}

const login = (a) => String(a?.login ?? "").replace(/\[bot\]$/, "").toLowerCase();

/**
 * A PR node of the query as the state's entry. `checks` is the newest run of
 * each check (newestPerRun), `checkRuns` and `runs` are what liveRuns reads
 * from the REST API, as `[name, suite]` rows and `{ name, path, status,
 * createdAt, suite }` (a run with no workflow file is a dynamic one, as REST
 * names it), and `codeRabbit` counts its reviews and threads, and the threads
 * no member with write access answered.
 */
export function mapPullRequest(node) {
  const incomplete = [];
  const cut = (conn, what) => {
    if (conn?.pageInfo?.hasNextPage) incomplete.push(what);
    return conn?.nodes ?? [];
  };
  const commit = node.commits?.nodes?.[0]?.commit ?? null;
  if (!commit) incomplete.push("no head commit");
  else if (commit.oid !== node.headRefOid) incomplete.push("head commit is not the PR's head");
  const contexts = cut(commit?.statusCheckRollup?.contexts, "check contexts");
  const suites = cut(commit?.checkSuites, "check suites");
  const all = contexts.map(checkOf);
  const threads = cut(node.reviewThreads, "review threads").map((t) => {
    const comments = cut(t.comments, "thread comments");
    const [root, ...replies] = comments;
    return {
      resolved: Boolean(t.isResolved),
      author: login(root?.author),
      answered: replies.some((c) => WRITE_ASSOCIATIONS.has(c.authorAssociation)),
    };
  });
  const rabbit = threads.filter((t) => t.author === "coderabbitai");
  return {
    number: node.number,
    state: node.state,
    isDraft: Boolean(node.isDraft),
    headRefOid: node.headRefOid,
    headRefName: node.headRefName,
    baseRefName: node.baseRefName,
    isCrossRepository: Boolean(node.isCrossRepository),
    mergeable: node.mergeable ?? null,
    mergeStateStatus: node.mergeStateStatus ?? null,
    labels: cut(node.labels, "labels").map((l) => l.name),
    checks: newestPerRun(all),
    checkRuns: all.filter((c) => c.suite !== null).map((c) => [c.name, c.suite]),
    runs: suites
      .filter((s) => s.workflowRun)
      .map((s) => ({
        name: s.workflowRun.workflow?.name ?? "",
        path: s.workflowRun.file?.path ?? `dynamic/${s.workflowRun.workflow?.name ?? s.databaseId}`,
        status: String(s.status ?? "").toLowerCase(),
        createdAt: s.workflowRun.createdAt ?? "",
        suite: String(s.databaseId),
      })),
    codeRabbit: {
      reviews: node.coderabbitReviews?.totalCount ?? 0,
      threads: rabbit.length,
      unanswered: rabbit.filter((t) => !t.answered).length,
    },
    complete: incomplete.length === 0,
    ...(incomplete.length ? { incomplete: [...new Set(incomplete)] } : {}),
  };
}

/** The query's answer as `{ prs, bases }` entries; a PR GitHub could not read carries `error`. */
export function mapResponse(body, { prs, bases = [] }) {
  const repo = body?.data?.repository ?? {};
  const errors = body?.errors ?? [];
  const out = { prs: {}, bases: {} };
  for (const n of prs) {
    const node = repo[`pr${n}`];
    const err = errors.find((e) => (e.path ?? []).includes(`pr${n}`));
    out.prs[String(n)] = node ? mapPullRequest(node) : { number: n, error: err?.message ?? "not returned" };
  }
  bases.forEach((b, i) => {
    const t = repo[`base${i}`]?.target;
    out.bases[b] = t ? { oid: t.oid, status: t.statusCheckRollup?.state ?? null } : { error: "not returned" };
  });
  return out;
}

// ---- The poller ------------------------------------------------------------

/** The repository of the clone this runs in, `{ owner, name }`. */
function currentRepo(gh) {
  const r = gh(["repo", "view", "--json", "owner,name", "--jq", '.owner.login + "/" + .name']);
  if (r.status !== 0) throw new Error(`could not read the repository: ${r.stderr.trim()}`);
  const [owner, name] = r.stdout.trim().split("/");
  return { owner, name };
}

/**
 * Read every watched PR once and write the state. `cache.required` keeps each
 * base branch's required checks for the poller's lifetime. Returns the state
 * written. A transient failure keeps the previous state's PRs (its polledAt
 * ages, so watchers stop reading it once it is stale) and records the error.
 */
export function pollOnce({ dir, gh = ghRun, repo, pageSize = PAGE_SIZE, interval = DEFAULT_INTERVAL, now = Date.now, alive, cache = {} }) {
  const regs = watchers(dir, { alive });
  const prs = [...new Set(regs.map((w) => Number(w.pr)))].sort((a, b) => a - b);
  const previous = readState(dir);
  const state = {
    repo: `${repo.owner}/${repo.name}`, interval, polledAt: new Date(now()).toISOString(),
    watchers: regs.map(({ pr, pid, head }) => ({ pr, pid, head })), prs: {}, bases: {}, required: {}, cost: 0,
  };
  const refused = ensureDir(dir);
  if (refused) throw new Error(`refusing the poller directory: ${refused}`);
  cache.required ??= {};
  const bases = new Set();
  for (let i = 0; i < prs.length; i += pageSize) {
    const page = prs.slice(i, i + pageSize);
    // The bases are learned from the PRs: from the last state, or the registrations.
    const pageBases = [...new Set(page.flatMap((n) => [
      previous?.prs?.[String(n)]?.baseRefName,
      ...regs.filter((w) => Number(w.pr) === n).map((w) => w.base),
    ]).filter(Boolean))];
    const query = buildQuery({ ...repo, prs: page, bases: pageBases });
    const r = gh(["api", "graphql", "-f", `query=${query}`]);
    let body = null;
    try {
      body = JSON.parse(r.stdout || "null");
    } catch {
      body = null;
    }
    if (!body?.data) {
      const why = (r.stderr || r.stdout || "no answer").trim().split("\n").pop();
      if (isTransient(r) && previous) {
        const kept = { ...previous, error: why, errorAt: state.polledAt };
        writeAtomic(statePath(dir), JSON.stringify(kept, null, 1) + "\n");
        return kept;
      }
      for (const n of page) state.prs[String(n)] = { number: n, error: why };
      continue;
    }
    state.cost += body.data.rateLimit?.cost ?? 0;
    state.rateLimit = body.data.rateLimit ?? null;
    const mapped = mapResponse(body, { prs: page, bases: pageBases });
    Object.assign(state.prs, mapped.prs);
    Object.assign(state.bases, mapped.bases);
    for (const e of Object.values(mapped.prs)) if (e.baseRefName) bases.add(e.baseRefName);
  }
  for (const b of bases) {
    if (!(b in cache.required)) {
      try {
        cache.required[b] = requiredCheckNames(b, gh);
      } catch {
        // Read again next round.
      }
    }
    if (b in cache.required) state.required[b] = cache.required[b];
  }
  writeAtomic(statePath(dir), JSON.stringify(state, null, 1) + "\n");
  return state;
}

/** Take the poller lock, or throw naming the poller that holds it. */
function lock(dir) {
  const refused = ensureDir(dir);
  if (refused) throw new Error(`refusing the poller directory: ${refused}`);
  const file = join(dir, "poller.pid");
  let other = 0;
  try {
    other = Number(readFileSync(file, "utf8").trim());
  } catch {
    // No poller has run here.
  }
  if (other && other !== process.pid && isAlive(other)) throw new Error(`a poller is already running (pid ${other}) in ${dir}`);
  writeAtomic(file, `${process.pid}\n`);
  return () => {
    try {
      if (readFileSync(file, "utf8").trim() === String(process.pid)) rmSync(file, { force: true });
    } catch {
      // Already gone.
    }
  };
}

export function parseArgs(argv, env = process.env) {
  const out = { command: "poll", dir: defaultDir(env), interval: DEFAULT_INTERVAL, pageSize: PAGE_SIZE, once: false };
  const rest = [...argv];
  if (["register", "unregister", "show"].includes(rest[0])) {
    out.command = rest.shift();
    out.pr = Number(rest.shift());
    if (!Number.isInteger(out.pr) || out.pr <= 0) throw new Error(`${out.command} needs a PR number`);
  }
  for (let i = 0; i < rest.length; i++) {
    const a = rest[i];
    const value = () => {
      const v = rest[++i];
      if (v === undefined) throw new Error(`${a} needs a value`);
      return v;
    };
    if (a === "--dir") out.dir = value();
    else if (a === "--once") out.once = true;
    else if (a === "--interval") {
      out.interval = Number(value());
      if (!(out.interval > 0)) throw new Error("--interval needs a positive number of seconds");
    } else if (a === "--page-size") {
      out.pageSize = Number(value());
      if (!Number.isInteger(out.pageSize) || out.pageSize <= 0) throw new Error("--page-size needs a positive integer");
    } else if (a === "--repo") {
      const [owner, name, more] = value().split("/");
      if (!owner || !name || more !== undefined) throw new Error("--repo takes owner/name");
      out.repo = { owner, name };
    } else if (a === "--head") {
      out.head = value();
      if (!/^[0-9a-f]{40}$/.test(out.head)) throw new Error("--head needs a full 40-character sha");
    } else if (a === "--base") out.base = value();
    else if (a === "--pid") {
      out.pid = Number(value());
      if (!Number.isInteger(out.pid) || out.pid <= 0) throw new Error("--pid needs a process id");
    } else throw new Error(`unknown argument: ${a}`);
  }
  return out;
}

/**
 * `show`: print the PR's entry and return the exit code: 0 with a fresh entry,
 * 3 when there is none to read (the watcher reads GitHub itself), 4 when the
 * head moved from `head` (the registration of `pid` is removed).
 */
export function show({ dir, pr, head, pid, log = console.log, now = Date.now() }) {
  const s = snapshot(dir, pr, { now });
  if (!s.entry) {
    log(JSON.stringify({ pr, unavailable: s.why }));
    return 3;
  }
  if (head && s.entry.headRefOid !== head) {
    log(`${pr} head moved from ${head} to ${s.entry.headRefOid}; not merging`);
    if (pid) unregister(dir, { pr, pid });
    return 4;
  }
  log(JSON.stringify(s.entry));
  return 0;
}

async function main() {
  const args = parseArgs(process.argv.slice(2));
  // A shell watcher's registration lives as long as the shell that ran this.
  const pid = args.pid ?? process.ppid;
  if (args.command === "register") {
    log(register(args.dir, { pr: args.pr, head: args.head ?? null, base: args.base ?? null, pid }));
    return 0;
  }
  if (args.command === "unregister") {
    unregister(args.dir, { pr: args.pr, pid });
    return 0;
  }
  if (args.command === "show") return show({ dir: args.dir, pr: args.pr, head: args.head, pid });
  const repo = args.repo ?? currentRepo(ghRun);
  const release = lock(args.dir);
  const stop = () => {
    release();
    process.exit(0);
  };
  process.on("SIGINT", stop);
  process.on("SIGTERM", stop);
  const cache = {};
  try {
    return await pollLoop({ dir: args.dir, repo, pageSize: args.pageSize, interval: args.interval, once: args.once, cache });
  } finally {
    release();
  }
}

/**
 * Poll every `interval` seconds until stopped, or once with `once`. An error in
 * a round is logged and the next round waits longer, doubling up to
 * MAX_BACKOFF_INTERVALS intervals, so the poller keeps polling; its state
 * ages meanwhile and watchers read GitHub directly. Returns the exit code of
 * `once`: 0, or 1 when that round failed.
 */
export async function pollLoop({
  dir, repo, pageSize = PAGE_SIZE, interval = DEFAULT_INTERVAL, once = false, cache = {}, poll = pollOnce,
  sleep = (ms) => new Promise((r) => setTimeout(r, ms)), logLine = log, logError = (l) => console.error(l),
  rounds = Infinity,
}) {
  let failures = 0;
  for (let round = 0; round < rounds; round++) {
    try {
      const s = poll({ dir, repo, pageSize, interval, cache });
      failures = 0;
      const n = Object.keys(s.prs ?? {}).length;
      logLine(`${s.polledAt} polled ${n} PR${n === 1 ? "" : "s"}, cost ${s.cost ?? 0}${s.error ? `; GitHub unreachable: ${s.error}` : ""}`);
      if (once) return 0;
    } catch (e) {
      failures++;
      if (once) {
        logError(`poll failed: ${e?.message ?? e}`);
        return 1;
      }
      const wait = interval * Math.min(2 ** (failures - 1), MAX_BACKOFF_INTERVALS);
      logError(`poll failed: ${e?.message ?? e}; polling again in ${wait}s`);
      await sleep(wait * 1000);
      continue;
    }
    await sleep(interval * 1000);
  }
  return 0;
}

function log(line) {
  console.log(line);
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  main().then(
    (code) => process.exit(code),
    (e) => {
      console.error(e.message);
      process.exit(2);
    },
  );
}
