// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Specs for scripts/release/pr-poller.mjs and merge-when-green.mjs's --poller
// mode: a fake `gh` answers from recorded JSON, so nothing touches the network.

import { describe, expect, it } from "bun:test";
import { chmodSync, existsSync, mkdirSync, mkdtempSync, readdirSync, readFileSync, statSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { mergeWhenGreen, parseArgs as mwgArgs, parseCodeowners } from "./merge-when-green.mjs";
import {
  bucketOf,
  buildQuery,
  mapPullRequest,
  mapResponse,
  parseArgs,
  pollLoop,
  pollOnce,
  readState,
  register,
  show,
  snapshot,
  statePath,
  unregister,
  untrusted,
  watchers,
  writeAtomic,
} from "./pr-poller.mjs";
import { checksVerdict } from "./required-checks.mjs";

const HEAD = "a1b2c3d4e5f60718293a4b5c6d7e8f9012345678";
const MOVED = "0000000000ffffffffffffffffffffffffffffff";
const T0 = Date.parse("2026-12-21T12:00:00Z");
const tmp = () => mkdtempSync(join(tmpdir(), "pr-poller-"));
const posix = process.platform !== "win32";
const rules = parseCodeowners("/.github/CODEOWNERS @kylenesbit\n");

/** A pull request node as the poller's query returns it. */
function prNode(over: Record<string, unknown> = {}) {
  const run = (name: string, conclusion: string | null, startedAt: string | null, suite: number, workflow: string | null, isRequired = false) => ({
    __typename: "CheckRun", name, status: conclusion ? "COMPLETED" : "IN_PROGRESS", conclusion, startedAt, isRequired,
    checkSuite: { databaseId: suite, workflowRun: workflow ? { workflow: { name: workflow } } : null },
  });
  return {
    number: 7, state: "OPEN", isDraft: false, headRefOid: HEAD, headRefName: "fix/x", baseRefName: "main",
    isCrossRepository: false, mergeable: "MERGEABLE", mergeStateStatus: "BLOCKED",
    labels: { pageInfo: { hasNextPage: false }, nodes: [{ name: "agent-ok" }] },
    coderabbitReviews: { totalCount: 1 },
    reviewThreads: {
      pageInfo: { hasNextPage: false },
      nodes: [
        // Answered by a member.
        { isResolved: true, comments: { pageInfo: { hasNextPage: false }, nodes: [
          { author: { login: "coderabbitai" }, authorAssociation: "NONE" },
          { author: { login: "kylenesbit" }, authorAssociation: "MEMBER" },
        ] } },
        // Answered only by someone without write access.
        { isResolved: false, comments: { pageInfo: { hasNextPage: false }, nodes: [
          { author: { login: "coderabbitai" }, authorAssociation: "NONE" },
          { author: { login: "drive-by" }, authorAssociation: "CONTRIBUTOR" },
        ] } },
        // Not CodeRabbit's.
        { isResolved: false, comments: { pageInfo: { hasNextPage: false }, nodes: [{ author: { login: "kylenesbit" }, authorAssociation: "OWNER" }] } },
      ],
    },
    commits: { nodes: [{ commit: {
      oid: HEAD,
      statusCheckRollup: { contexts: { pageInfo: { hasNextPage: false }, nodes: [
        // A cancelled run superseded by a newer success of the same check.
        run("ci", "CANCELLED", "2026-12-21T10:00:00Z", 11, "build", true),
        run("ci", "SUCCESS", "2026-12-21T11:00:00Z", 12, "build", true),
        run("lint", null, null, 12, "build"),
        run("CodeRabbit", "SKIPPED", "2026-12-21T10:00:00Z", 13, null),
        { __typename: "StatusContext", context: "DCO", state: "SUCCESS", createdAt: "2026-12-21T09:00:00Z", isRequired: true },
      ] } },
      checkSuites: { pageInfo: { hasNextPage: false }, nodes: [
        { databaseId: 12, status: "IN_PROGRESS", workflowRun: { createdAt: "2026-12-21T10:59:00Z", file: { path: ".github/workflows/build.yml" }, workflow: { name: "build" } } },
        { databaseId: 14, status: "COMPLETED", workflowRun: { createdAt: "2026-12-21T10:00:00Z", file: null, workflow: { name: "CodeQL" } } },
        { databaseId: 13, status: "QUEUED", workflowRun: null },
      ] },
    } }] },
    ...over,
  };
}

describe("the poller's GraphQL query", () => {
  it("asks for each PR by alias, with isRequired for that PR, and each base's latest commit", () => {
    const q = buildQuery({ owner: "malloydata", name: "publisher", prs: [7, 12], bases: ["main", "release/0.29"] });
    expect(q).toContain("pr7: pullRequest(number: 7)");
    expect(q).toContain("pr12: pullRequest(number: 12)");
    expect(q).toContain("isRequired(pullRequestNumber: 12)");
    expect(q).toContain('base1: ref(qualifiedName: "refs/heads/release/0.29")');
    expect(q).toContain('repository(owner: "malloydata", name: "publisher")');
  });
  it("refuses anything but a PR number", () => {
    expect(() => buildQuery({ owner: "o", name: "n", prs: [Number("7) { x }") as number] })).toThrow("not a PR number");
  });
});

describe("mapping the GraphQL response", () => {
  it("maps a PR as gh pr checks and liveRuns read it", () => {
    const e = mapPullRequest(prNode());
    expect(e).toMatchObject({
      number: 7, state: "OPEN", isDraft: false, headRefOid: HEAD, baseRefName: "main", isCrossRepository: false,
      mergeable: "MERGEABLE", mergeStateStatus: "BLOCKED", labels: ["agent-ok"], complete: true,
    });
    // The newest run of each check, in gh's shape.
    expect(e.checks).toEqual([
      { name: "ci", state: "SUCCESS", bucket: "pass", startedAt: "2026-12-21T11:00:00Z", workflow: "build", required: true, suite: "12" },
      { name: "lint", state: "IN_PROGRESS", bucket: "pending", startedAt: "", workflow: "build", required: false, suite: "12" },
      { name: "CodeRabbit", state: "SKIPPED", bucket: "skipping", startedAt: "2026-12-21T10:00:00Z", workflow: "", required: false, suite: "13" },
      { name: "DCO", state: "SUCCESS", bucket: "pass", startedAt: "2026-12-21T09:00:00Z", workflow: "", required: true, suite: null },
    ]);
    expect(e.checkRuns).toEqual([["ci", "11"], ["ci", "12"], ["lint", "12"], ["CodeRabbit", "13"]]);
    // Only Actions suites are runs; one with no workflow file is dynamic, as REST names its path.
    expect(e.runs).toEqual([
      { name: "build", path: ".github/workflows/build.yml", status: "in_progress", createdAt: "2026-12-21T10:59:00Z", suite: "12" },
      { name: "CodeQL", path: "dynamic/CodeQL", status: "completed", createdAt: "2026-12-21T10:00:00Z", suite: "14" },
    ]);
    expect(e.codeRabbit).toEqual({ reviews: 1, threads: 2, unanswered: 1 });
  });
  it("gives the verdict the full list gives", () => {
    const e = mapPullRequest(prNode());
    const all = prNode().commits.nodes[0].commit.statusCheckRollup.contexts.nodes.length;
    expect(e.checks.length).toBeLessThan(all);
    expect(checksVerdict(e.checks.filter((c: { required: boolean }) => c.required), ["ci", "DCO"]).state).toBe("pass");
  });
  it("buckets states as gh does, and a failure to start as a failure", () => {
    expect(["SUCCESS", "NEUTRAL", "FAILURE", "CANCELLED", "STARTUP_FAILURE", "EXPECTED", "QUEUED"].map(bucketOf))
      .toEqual(["pass", "skipping", "fail", "cancel", "fail", "pending", "pending"]);
  });
  it("marks a PR incomplete when a connection is cut short or the head commit is not the head", () => {
    const cut = prNode({ labels: { pageInfo: { hasNextPage: true }, nodes: [] } });
    expect(mapPullRequest(cut)).toMatchObject({ complete: false, incomplete: ["labels"] });
    expect(mapPullRequest(prNode({ headRefOid: MOVED }))).toMatchObject({ complete: false, incomplete: ["head commit is not the PR's head"] });
  });
  it("carries a PR GitHub could not read as an error, and each base's status", () => {
    const body = {
      data: { rateLimit: { cost: 1 }, repository: { pr7: prNode(), pr8: null, base0: { target: { oid: HEAD, statusCheckRollup: { state: "FAILURE" } } } } },
      errors: [{ path: ["repository", "pr8"], message: "Could not resolve to a PullRequest with the number of 8." }],
    };
    const m = mapResponse(body, { prs: [7, 8], bases: ["main"] });
    expect(m.prs["7"].complete).toBe(true);
    expect(m.prs["8"]).toEqual({ number: 8, error: "Could not resolve to a PullRequest with the number of 8." });
    expect(m.bases).toEqual({ main: { oid: HEAD, status: "FAILURE" } });
  });
});

describe("the state file", () => {
  it("is written atomically: no partial file and no temporary file is left", () => {
    const dir = tmp();
    const file = join(dir, "state.json");
    writeAtomic(file, "old\n");
    const big = JSON.stringify({ x: "y".repeat(1 << 20) });
    writeAtomic(file, big);
    expect(readFileSync(file, "utf8")).toBe(big);
    expect(readdirSync(dir)).toEqual(["state.json"]);
  });
  it("keeps the old file, and removes its temporary file, when the rename fails", () => {
    const dir = tmp();
    mkdirSync(join(dir, "taken"));
    writeFileSync(join(dir, "taken", "x"), "");
    expect(() => writeAtomic(join(dir, "taken"), "new")).toThrow();
    expect(readdirSync(dir)).toEqual(["taken"]);
  });
  it("is read only while fresh and complete", () => {
    const dir = tmp();
    expect(snapshot(dir, 7, { now: T0 }).why).toBe("no poller state");
    const state = (polledAt: number, prs: Record<string, unknown>) => ({ interval: 60, polledAt: new Date(polledAt).toISOString(), prs });
    const entry = mapPullRequest(prNode());
    expect(snapshot(dir, 7, { now: T0, state: state(T0 - 60_000, { 7: entry }) }).entry).toEqual(entry);
    expect(snapshot(dir, 7, { now: T0, state: state(T0 - 181_000, { 7: entry }) }).why).toContain("stale");
    // A time ahead of the clock never ages, so beyond a small skew it is stale too.
    expect(snapshot(dir, 7, { now: T0, state: state(T0 + 10_000, { 7: entry }) }).entry).toEqual(entry);
    expect(snapshot(dir, 7, { now: T0, state: state(T0 + 60_000, { 7: entry }) }).why).toContain("stale");
    expect(snapshot(dir, 7, { now: T0, state: state(T0, {}) }).why).toBe("not polled yet");
    expect(snapshot(dir, 7, { now: T0, state: state(T0, { 7: { ...entry, complete: false, incomplete: ["labels"] } }) }).why).toContain("incomplete");
  });
});

describe.if(posix)("a state directory that must not be trusted", () => {
  it("is created with mode 0700, and its state file 0600", () => {
    const dir = join(tmp(), "poller");
    register(dir, { pr: 7, pid: 1 });
    expect(statSync(dir).mode & 0o777).toBe(0o700);
    writeAtomic(statePath(dir), "{}");
    expect(statSync(statePath(dir)).mode & 0o777).toBe(0o600);
  });
  it("is refused when owned by another user or writable by group or others", () => {
    const dir = tmp();
    writeAtomic(statePath(dir), JSON.stringify({ interval: 60, polledAt: new Date(T0).toISOString(), prs: {} }));
    expect(untrusted(dir)).toBeNull();
    expect(snapshot(dir, 7, { now: T0, uid: process.getuid!() + 1 }).why).toMatch(/^poller state refused: .* is owned by uid/);
    expect(register(dir, { pr: 7, pid: 1, uid: process.getuid!() + 1 })).toBeNull();
    chmodSync(statePath(dir), 0o666);
    expect(snapshot(dir, 7, { now: T0 }).why).toContain("writable by group or others");
    expect(readState(dir)).toBeNull();
    chmodSync(statePath(dir), 0o600);
    chmodSync(dir, 0o777);
    expect(snapshot(dir, 7, { now: T0 }).why).toContain("writable by group or others");
    expect(register(dir, { pr: 7, pid: 1 })).toBeNull();
    expect(() => pollOnce({ dir, gh: () => { throw new Error("no call"); }, repo: { owner: "o", name: "n" } })).toThrow("refusing");
  });
});

describe("registration", () => {
  it("registers and unregisters a watcher, and drops one whose process exited", () => {
    const dir = tmp();
    register(dir, { pr: 7, head: HEAD, base: "main", pid: 101, now: T0 });
    register(dir, { pr: 8, pid: 202, now: T0 });
    expect(watchers(dir, { alive: () => true }).map((w: { pr: number }) => w.pr).sort()).toEqual([7, 8]);
    unregister(dir, { pr: 7, pid: 101 });
    expect(watchers(dir, { alive: () => true }).map((w: { pr: number }) => w.pr)).toEqual([8]);
    expect(watchers(dir, { alive: (pid: number) => pid !== 202 })).toEqual([]);
    expect(readdirSync(join(dir, "watch"))).toEqual([]);
  });
});

/** A gh that answers the poller's query from `nodes`, and the rules read; records each call. */
function pollerGh(nodes: Record<number, unknown>, opts: { transient?: boolean } = {}) {
  const calls: string[][] = [];
  const gh = (args: string[]) => {
    calls.push(args);
    if (args[0] === "api" && args[1] === "graphql") {
      if (opts.transient) return { status: 1, stdout: "", stderr: "HTTP 502: Bad Gateway" };
      const repository: Record<string, unknown> = {};
      for (const [n, node] of Object.entries(nodes)) repository[`pr${n}`] = node;
      repository.base0 = { target: { oid: HEAD, statusCheckRollup: { state: "SUCCESS" } } };
      return { status: 0, stdout: JSON.stringify({ data: { rateLimit: { cost: 1, remaining: 4999 }, repository } }), stderr: "" };
    }
    if (args[0] === "api" && args[2]?.includes("/rules/branches/")) return { status: 0, stdout: "ci\nDCO\n", stderr: "" };
    throw new Error(`unexpected gh ${args.join(" ")}`);
  };
  return { gh, calls };
}

describe("pollOnce", () => {
  const repo = { owner: "malloydata", name: "publisher" };
  it("reads every watched PR in one query and writes the state", () => {
    const dir = tmp();
    register(dir, { pr: 7, head: HEAD, pid: 1 });
    register(dir, { pr: 7, head: HEAD, pid: 2 });
    register(dir, { pr: 9, head: HEAD, pid: 3 });
    const { gh, calls } = pollerGh({ 7: prNode(), 9: prNode({ number: 9 }) });
    const cache = {};
    const s = pollOnce({ dir, gh, repo, now: () => T0, alive: () => true, cache });
    expect(calls.filter((c) => c[1] === "graphql")).toHaveLength(1);
    expect(Object.keys(s.prs)).toEqual(["7", "9"]);
    expect(readState(dir)).toEqual(s);
    expect(s.required).toEqual({ main: ["ci", "DCO"] });
    // The rules are cached for the poller's lifetime.
    pollOnce({ dir, gh, repo, now: () => T0 + 60_000, alive: () => true, cache });
    expect(calls.filter((c) => c[2]?.includes("/rules/branches/"))).toHaveLength(1);
    expect(readState(dir).bases).toEqual({ main: { oid: HEAD, status: "SUCCESS" } });
  });
  it("pages the watched PRs", () => {
    const dir = tmp();
    for (const pr of [1, 2, 3]) register(dir, { pr, pid: pr });
    const { gh, calls } = pollerGh({ 1: prNode({ number: 1 }), 2: prNode({ number: 2 }), 3: prNode({ number: 3 }) });
    pollOnce({ dir, gh, repo, pageSize: 2, now: () => T0, alive: () => true });
    expect(calls.filter((c) => c[1] === "graphql")).toHaveLength(2);
  });
  it("keeps the last state through an outage, so it goes stale rather than wrong", () => {
    const dir = tmp();
    register(dir, { pr: 7, pid: 1 });
    pollOnce({ dir, gh: pollerGh({ 7: prNode() }).gh, repo, now: () => T0, alive: () => true });
    const s = pollOnce({ dir, gh: pollerGh({}, { transient: true }).gh, repo, now: () => T0 + 600_000, alive: () => true });
    expect(s.polledAt).toBe(new Date(T0).toISOString());
    expect(s.error).toContain("502");
    expect(snapshot(dir, 7, { now: T0 + 600_000 }).why).toContain("stale");
  });
});

describe("the poll loop", () => {
  it("logs an error in a round, backs off, and keeps polling", async () => {
    let n = 0;
    const waits: number[] = [];
    const errors: string[] = [];
    const lines: string[] = [];
    const poll = () => {
      if (++n <= 4) throw new Error(`boom ${n}`);
      return { polledAt: "t", prs: {}, cost: 1 };
    };
    const code = await pollLoop({
      dir: "/unused", repo: { owner: "o", name: "n" }, interval: 60, poll, rounds: 6,
      sleep: async (ms: number) => { waits.push(ms / 1000); }, logLine: (l: string) => lines.push(l), logError: (l: string) => errors.push(l),
    });
    expect(code).toBe(0);
    expect(n).toBe(6);
    expect(waits).toEqual([60, 120, 240, 480, 60, 60]);
    expect(errors[0]).toBe("poll failed: boom 1; polling again in 60s");
    expect(lines).toHaveLength(2);
  });
  it("caps the back-off, and with --once exits 1 on an error", async () => {
    const waits: number[] = [];
    const poll = () => { throw new Error("down"); };
    await pollLoop({ dir: "/unused", repo: { owner: "o", name: "n" }, interval: 10, poll, rounds: 6, sleep: async (ms: number) => { waits.push(ms / 1000); }, logError: () => {} });
    expect(waits).toEqual([10, 20, 40, 80, 80, 80]);
    expect(await pollLoop({ dir: "/unused", repo: { owner: "o", name: "n" }, once: true, poll, logError: () => {} })).toBe(1);
  });
});

describe("show, for a shell watcher", () => {
  it("prints the entry, and exits 4 and unregisters when the head moved", () => {
    const dir = tmp();
    register(dir, { pr: 7, head: HEAD, pid: 55 });
    writeAtomic(statePath(dir), JSON.stringify({ interval: 60, polledAt: new Date(T0).toISOString(), prs: { 7: mapPullRequest(prNode({ headRefOid: MOVED, commits: { nodes: [{ commit: { ...prNode().commits.nodes[0].commit, oid: MOVED } }] } })) } }));
    const lines: string[] = [];
    expect(show({ dir, pr: 7, head: HEAD, pid: 55, log: (l: string) => lines.push(l), now: T0 })).toBe(4);
    expect(lines[0]).toBe(`7 head moved from ${HEAD} to ${MOVED}; not merging`);
    expect(existsSync(join(dir, "watch", "7.55.json"))).toBe(false);
    expect(show({ dir, pr: 8, log: () => {}, now: T0 })).toBe(3);
  });
  it("exits 4 for a PR merged at another head", () => {
    const dir = tmp();
    register(dir, { pr: 7, head: HEAD, pid: 55 });
    const moved = mapPullRequest(prNode({ headRefOid: MOVED, commits: { nodes: [{ commit: { ...prNode().commits.nodes[0].commit, oid: MOVED } }] } }));
    writeAtomic(statePath(dir), JSON.stringify({ interval: 60, polledAt: new Date(T0).toISOString(), prs: { 7: { ...moved, state: "MERGED" } } }));
    const lines: string[] = [];
    expect(show({ dir, pr: 7, head: HEAD, pid: 55, log: (l: string) => lines.push(l), now: T0 })).toBe(4);
    expect(lines[0]).toBe(`7 head moved from ${HEAD} to ${MOVED}; not merging`);
    expect(existsSync(join(dir, "watch", "7.55.json"))).toBe(false);
  });
  it("parses its commands", () => {
    expect(parseArgs(["show", "7", "--head", HEAD, "--dir", "/d"], {})).toMatchObject({ command: "show", pr: 7, head: HEAD, dir: "/d" });
    expect(() => parseArgs(["register", "x"], {})).toThrow("needs a PR number");
    expect(() => parseArgs(["show", "7", "--head", HEAD.slice(0, 10)], {})).toThrow("full 40-character");
    expect(parseArgs([], { PUBLISHER_PR_POLLER_DIR: "/p" }).dir).toBe("/p");
  });
});

// ---- merge-when-green.mjs --poller ------------------------------------------

type Fx = { head?: string; checks?: unknown[]; runs?: unknown[] };

/** A gh for merge-when-green's direct reads of one PR into main touching README.md. */
function directGh(fx: Fx) {
  const calls: string[][] = [];
  const merges: string[][] = [];
  const gh = (args: string[]) => {
    calls.push(args);
    const ok = (stdout: string, status = 0) => ({ status, stdout, stderr: "" });
    const fields = args[args.indexOf("--json") + 1];
    if (args[0] === "pr" && args[1] === "merge") {
      merges.push(args);
      return ok("");
    }
    if (args[0] === "api" && args[2]?.includes("/rules/branches/")) return ok("ci\n");
    if (args[0] === "api" && args[2]?.includes("/check-runs")) return ok("ci\t12\n");
    if (args[0] === "api" && args[2]?.includes("/actions/runs")) return ok("");
    if (args[0] === "api" && args[2]?.endsWith("/files")) return ok("README.md\t\n");
    if (args[0] === "pr" && args[1] === "checks") return ok(JSON.stringify(fx.checks ?? []), 8);
    if (fields === "headRefOid") return ok(JSON.stringify({ headRefOid: HEAD }));
    if (fields === "labels") return ok(JSON.stringify({ labels: [] }));
    if (fields === "title,body,author") return ok(JSON.stringify({ title: "fix: x", body: "", author: { login: "colleague" } }));
    if (fields?.startsWith("state,headRefOid,baseRefName,headRefName,isCrossRepository")) {
      return ok(JSON.stringify({ state: "OPEN", headRefOid: fx.head ?? HEAD, baseRefName: "main", headRefName: "fix/x", isCrossRepository: false, mergeable: "MERGEABLE" }));
    }
    throw new Error(`unexpected gh ${args.join(" ")}`);
  };
  return { gh, calls, merges };
}

const passing = [{ name: "ci", bucket: "pass", state: "SUCCESS", startedAt: "2026-12-21T11:00:00Z", workflow: "build" }];
const pendingCheck = [{ name: "ci", bucket: "pending", state: "IN_PROGRESS", startedAt: "", workflow: "build" }];

/** A poller entry for PR 7 with `ci` in `bucket`. */
function entry(bucket: "pass" | "pending" | "fail", head = HEAD) {
  const state = { pass: "SUCCESS", pending: "IN_PROGRESS", fail: "FAILURE" }[bucket];
  return {
    number: 7, state: "OPEN", isDraft: false, headRefOid: head, headRefName: "fix/x", baseRefName: "main", isCrossRepository: false,
    labels: [], complete: true, checkRuns: [["ci", "12"]], runs: [],
    checks: [{ name: "ci", bucket, state, startedAt: bucket === "pending" ? "" : "2026-12-21T11:00:00Z", workflow: "build", required: true, suite: "12" }],
  };
}

async function watch(dir: string | null, fx: Fx, onSleep: (round: number) => void = () => {}, onMerge: () => void = () => {}) {
  const { gh: direct, calls, merges } = directGh(fx);
  const gh = (args: string[]) => {
    const r = direct(args);
    if (args[0] === "pr" && args[1] === "merge") onMerge();
    return r;
  };
  const lines: string[] = [];
  let clock = T0;
  let rounds = 0;
  const result = await mergeWhenGreen({
    prs: [7], gh, rules, log: (l: string) => lines.push(l), interval: 60, now: () => clock,
    sleep: async (ms: number) => {
      clock += ms;
      onSleep(++rounds);
      if (rounds > 20) throw new Error("never settled");
    },
    branchState: () => ({ state: "green" }), env: {},
    platformMatch: () => ({ match: false, reasons: [] }),
    poller: dir ? { dir } : null,
  });
  return { result, calls, merges, lines: lines.join("\n") };
}

const putState = (dir: string, e: unknown, at: number) =>
  writeAtomic(statePath(dir), JSON.stringify({ interval: 60, polledAt: new Date(at).toISOString(), prs: { 7: e } }));

describe("merge-when-green --poller", () => {
  it("waits on the poller's state without calling GitHub, then decides from GitHub", async () => {
    const dir = tmp();
    putState(dir, entry("pending"), T0);
    const fx: Fx = { checks: passing };
    const r = await watch(dir, fx, (round) => {
      // Two rounds wait on the state; then the poller reads the checks as passed.
      putState(dir, entry(round < 2 ? "pending" : "pass"), T0 + round * 60_000);
    });
    expect(r.result.merged).toEqual([7]);
    expect(r.lines).toContain("7 waiting: required checks pending: ci (poller)");
    // Start: the rules and the pin. The waiting rounds: nothing. The decision: rules, view, runs, checks, files, merge.
    const reads = r.calls.map((c) => c.slice(0, 3).join(" "));
    expect(reads.slice(0, 2)).toEqual([
      "api --paginate repos/{owner}/{repo}/rules/branches/main",
      "pr view 7",
    ]);
    expect(r.calls.filter((c) => c[2]?.includes("/check-runs"))).toHaveLength(1);
    expect(r.calls.filter((c) => c[1] === "checks")).toHaveLength(1);
    expect(r.merges).toEqual([["pr", "merge", "7", "--squash", "--admin", "--subject", "fix: x (#7)", "--match-head-commit", HEAD]]);
    // Unregistered once settled.
    expect(readdirSync(join(dir, "watch"))).toEqual([]);
  });
  it("decides a failure from GitHub, never from the state alone", async () => {
    const dir = tmp();
    putState(dir, entry("fail"), T0);
    const r = await watch(dir, { checks: passing });
    // GitHub says the check passed: the state's failure merged nothing on its own, and blocked nothing either.
    expect(r.result.merged).toEqual([7]);
  });
  it("exits with the head moved from X to Y, and unregisters", async () => {
    const dir = tmp();
    putState(dir, entry("pending", MOVED), T0);
    const r = await watch(dir, { head: MOVED, checks: passing });
    expect(r.result.held).toEqual([7]);
    expect(r.merges).toEqual([]);
    expect(r.lines).toContain(`7 skipped: head moved from ${HEAD.slice(0, 10)} to ${MOVED.slice(0, 10)}; refused`);
    expect(readdirSync(join(dir, "watch"))).toEqual([]);
  });
  it("falls back to GitHub with no poller running, as without the flag", async () => {
    const dir = tmp();
    const fx: Fx = { checks: pendingCheck };
    const withPoller = await watch(dir, fx, () => { fx.checks = passing; });
    const fx2: Fx = { checks: pendingCheck };
    const without = await watch(null, fx2, () => { fx2.checks = passing; });
    expect(withPoller.result).toEqual(without.result);
    expect(withPoller.calls).toEqual(without.calls);
    expect(withPoller.lines).toContain("7: poller state unavailable (no poller state); reading GitHub");
  });
  it("falls back to GitHub when the poller's state is stale", async () => {
    const dir = tmp();
    putState(dir, entry("pending"), T0 - 600_000);
    const r = await watch(dir, { checks: passing });
    expect(r.result.merged).toEqual([7]);
    expect(r.lines).toContain("poller state is stale");
  });
  it("falls back to GitHub when the poller's state is corrupt", async () => {
    const dir = tmp();
    writeFileSync(statePath(dir), '{"interval": 60, "polledAt": "2026-12-21T1');
    const r = await watch(dir, { checks: passing });
    expect(r.result.merged).toEqual([7]);
    expect(r.lines).toContain("7: poller state unavailable (poller state is unreadable); reading GitHub");
  });
  it("falls back to GitHub when the poller's state is dated in the future", async () => {
    const dir = tmp();
    putState(dir, entry("pending"), T0 + 3_600_000);
    const fx: Fx = { checks: pendingCheck };
    const r = await watch(dir, fx, () => { fx.checks = passing; });
    expect(r.result.merged).toEqual([7]);
    expect(r.lines).toContain("poller state is stale");
    expect(r.lines).not.toContain("(poller)");
  });
  it.if(posix)("falls back to GitHub when the poller's state is group- or world-writable", async () => {
    const dir = tmp();
    putState(dir, entry("pending"), T0);
    chmodSync(statePath(dir), 0o666);
    const r = await watch(dir, { checks: passing });
    expect(r.result.merged).toEqual([7]);
    expect(r.lines).toMatch(/is writable by group or others \(mode \d+\)\); reading GitHub/);
    chmodSync(statePath(dir), 0o600);
    chmodSync(dir, 0o777);
    const r2 = await watch(dir, { checks: passing });
    expect(r2.result.merged).toEqual([7]);
    expect(r2.lines).toMatch(/is writable by group or others \(mode \d+\)\); reading GitHub/);
  });
  it.if(posix && process.getuid?.() !== 0)("falls back to GitHub when the poller's directory is another user's", async () => {
    // The root directory is root's: nothing is registered there and nothing read.
    expect(untrusted("/")).toContain("is owned by uid");
    const r = await watch("/", { checks: passing });
    expect(r.result.merged).toEqual([7]);
    expect(r.lines).toMatch(/7: poller state unavailable \(poller state refused: \/ is owned by uid \d+, not \d+\); reading GitHub/);
    expect(existsSync("/watch")).toBe(false);
  });
  it.if(posix && process.getuid?.() !== 0)("unregisters only what it registered, and logs an unregister that fails", async () => {
    // A directory it must not use, whose watch directory cannot be searched: removing a file there fails with EACCES.
    const dir = tmp();
    mkdirSync(join(dir, "watch"));
    chmodSync(join(dir, "watch"), 0o000);
    chmodSync(dir, 0o777);
    try {
      const r = await watch(dir, { checks: passing });
      expect(r.result.merged).toEqual([7]);
      expect(r.lines).not.toContain("could not unregister");
    } finally {
      chmodSync(dir, 0o700);
      chmodSync(join(dir, "watch"), 0o700);
    }
    // A registration whose removal fails is logged, and the run goes on.
    const dir2 = tmp();
    const r2 = await watch(dir2, { checks: passing }, () => {}, () => chmodSync(join(dir2, "watch"), 0o000));
    chmodSync(join(dir2, "watch"), 0o700);
    expect(r2.result.merged).toEqual([7]);
    expect(r2.lines).toMatch(/7: could not unregister from the poller \(.*EACCES/);
  });
  it("does not wait on the poller in a dry run: it says it would wait, once", async () => {
    const dir = tmp();
    putState(dir, entry("pending"), T0);
    const { gh } = directGh({ checks: pendingCheck });
    const lines: string[] = [];
    const result = await mergeWhenGreen({
      prs: [7], gh, rules, dryRun: true, log: (l: string) => lines.push(l), interval: 60, now: () => T0,
      sleep: async () => { throw new Error("a dry run never sleeps"); },
      branchState: () => ({ state: "green" }), env: {},
      platformMatch: () => ({ match: false, reasons: [] }),
      poller: { dir },
    });
    expect(result.held).toEqual([7]);
    expect(lines.join("\n")).toContain("7 would wait: required checks pending: ci");
    expect(lines.join("\n")).not.toContain("(poller)");
    expect(existsSync(join(dir, "watch"))).toBe(false);
  });
  it("is chosen by --poller or --poller-dir", () => {
    expect(mwgArgs(["7"]).poller).toBeNull();
    expect(mwgArgs(["--poller", "7"], { PUBLISHER_PR_POLLER_DIR: "/p" }).poller).toEqual({ dir: "/p" });
    expect(mwgArgs(["--poller-dir", "/q", "7"]).poller).toEqual({ dir: "/q" });
  });
});
