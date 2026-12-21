// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Specs for scripts/release/merge-main-when-ready.mjs: the decision as a pure
// function over a fake GraphQL node, the one query per round, and comment
// dedup. A fake `gh` answers, so nothing touches the network.

import { describe, expect, it } from "bun:test";
import { watcherMarker } from "./markers.mjs";
import { parseCodeowners } from "./merge-when-green.mjs";
import {
  ASK_REVIEW,
  backoff,
  checksState,
  decide,
  mergeMainWhenReady,
  noteKey,
  parseArgs,
  roundQuery,
  unansweredThreads,
  waitFromHeaders,
} from "./merge-main-when-ready.mjs";

const HEAD = "a1b2c3d4e5f60718293a4b5c6d7e8f9012345678";
const MOVED = "0000000000ffffffffffffffffffffffffffffff";

const run = (name: string, status: string, conclusion: string | null, startedAt = "2026-12-21T10:00:00Z", workflow = "CI") => ({
  __typename: "CheckRun", name, status, conclusion, startedAt, checkSuite: { workflowRun: { workflow: { name: workflow } } },
});
const green = [run("Lint", "COMPLETED", "SUCCESS"), run("Typecheck", "COMPLETED", "SKIPPED"), { __typename: "StatusContext", context: "DCO", state: "SUCCESS", createdAt: "2026-12-21T10:00:00Z" }];
const crThread = (replies = 0, isResolved = false, login = "coderabbitai") => ({
  isResolved, comments: { totalCount: 1 + replies, nodes: [{ author: { login } }] },
});

/** A PR's GraphQL node, open and green, CodeRabbit reviewed, every thread answered. */
function node(over: Record<string, unknown> = {}, contexts: unknown[] = green) {
  return {
    number: 1, state: "OPEN", isDraft: false, baseRefName: "main", headRefOid: HEAD, mergeable: "MERGEABLE",
    reviews: { totalCount: 1 },
    reviewThreads: { pageInfo: { hasNextPage: false }, nodes: [crThread(1)] },
    files: { pageInfo: { hasNextPage: false }, nodes: [{ path: "scripts/release/x.mjs" }] },
    comments: { nodes: [] as { body: string }[] },
    commits: { nodes: [{ commit: { oid: HEAD, statusCheckRollup: { contexts: { pageInfo: { hasNextPage: false }, nodes: contexts } } } }] },
    ...over,
  };
}

describe("parseArgs", () => {
  it("reads pins, the interval and --once", () => {
    expect(parseArgs(["12=abcdef1", "#34=" + HEAD, "--interval", "60", "--once"])).toEqual({
      pins: [{ pr: 12, sha: "abcdef1" }, { pr: 34, sha: HEAD }], interval: 60, once: true,
    });
    expect(parseArgs(["5=abcdef1"]).interval).toBe(300);
  });
  it("refuses a bare PR, a short sha and no PRs", () => {
    expect(() => parseArgs(["12"])).toThrow("<pr>=<sha>");
    expect(() => parseArgs(["12=abc"])).toThrow("<pr>=<sha>");
    expect(() => parseArgs(["--once"])).toThrow("usage");
  });
});

describe("decide", () => {
  it("merges a green, answered PR at its head", () => {
    expect(decide({ pin: HEAD.slice(0, 9), node: node() })).toMatchObject({ action: "merge", head: HEAD, askReview: false });
  });
  it("waits while checks are pending, or none have reported", () => {
    const d = decide({ pin: HEAD, node: node({}, [...green, run("npx test", "IN_PROGRESS", null)]) });
    expect(d).toMatchObject({ action: "wait", reason: "pending: npx test" });
    expect(d.note).toBeUndefined();
    expect(decide({ pin: HEAD, node: node({}, [{ __typename: "StatusContext", context: "DCO", state: "PENDING" }]) }).action).toBe("wait");
    expect(decide({ pin: HEAD, node: node({}, []) }).reason).toBe("pending: no checks reported yet");
  });
  it("stops on a failed, errored, timed-out or action-required check, naming each", () => {
    const d = decide({
      pin: HEAD,
      node: node({}, [...green, run("npx test", "COMPLETED", "FAILURE"), run("Release", "COMPLETED", "TIMED_OUT"),
        run("Gate", "COMPLETED", "ACTION_REQUIRED"), { __typename: "StatusContext", context: "ext", state: "ERROR" },
        run("Pending", "QUEUED", null)]),
    });
    expect(d).toMatchObject({ action: "stop", reason: "failed: Gate (action_required), Release (timed_out), ext (error), npx test (failure)" });
    expect(d.note).toBe(`merge-main-when-ready: ${d.reason}`);
  });
  it("reads only the newest run of each workflow and check", () => {
    const rerun = [run("npx test", "COMPLETED", "FAILURE", "2026-12-21T09:00:00Z"), run("npx test", "COMPLETED", "SUCCESS", "2026-12-21T11:00:00Z")];
    expect(checksState(rerun).state).toBe("pass");
    expect(checksState([...rerun].reverse()).state).toBe("pass");
    expect(checksState([run("x", "COMPLETED", "CANCELLED")]).state).toBe("pass");
    // The same name in two workflows: each counts.
    expect(checksState([run("t", "COMPLETED", "SUCCESS", undefined, "A"), run("t", "COMPLETED", "FAILURE", undefined, "B")]).state).toBe("fail");
  });
  it("says a draft is not merged", () => {
    expect(decide({ pin: HEAD, node: node({ isDraft: true }) })).toMatchObject({ action: "stop", note: "merge-main-when-ready: draft: not merging" });
  });
  it("stops when the head moved from the pin", () => {
    expect(decide({ pin: HEAD, node: node({ headRefOid: MOVED }) })).toMatchObject({
      action: "stop", reason: `head moved to ${MOVED} from the pinned ${HEAD}: not merging`,
    });
  });
  it("stops on a base other than main, a conflict, or a missing PR", () => {
    expect(decide({ pin: HEAD, node: node({ baseRefName: "release/0.30" }) }).reason).toContain("base is release/0.30");
    expect(decide({ pin: HEAD, node: node({ mergeable: "CONFLICTING" }) }).reason).toContain("conflicts");
    expect(decide({ pin: HEAD, node: null })).toMatchObject({ action: "stop", reason: "not found" });
  });
  it("refuses a PR that changes a code-owned file", () => {
    const rules = parseCodeowners("/.github/CODEOWNERS @owner\n/docs/authorize.md @owner\n");
    const files = { nodes: ["a.ts", "docs/authorize.md", ".github/CODEOWNERS", "b.ts"].map((path) => ({ path })) };
    expect(decide({ pin: HEAD, node: node({ files }), rules })).toMatchObject({
      action: "stop", reason: "changes code-owned files (docs/authorize.md, .github/CODEOWNERS): needs the owner's approval, through merge-when-green.mjs",
    });
    expect(decide({ pin: HEAD, node: node(), rules }).action).toBe("merge");
  });
  it("holds on unanswered CodeRabbit threads, once green, and says how many", () => {
    const threads = { pageInfo: { hasNextPage: false }, nodes: [crThread(0), crThread(0, false, "coderabbitai[bot]"), crThread(1), crThread(0, true), { isResolved: false, comments: { totalCount: 1, nodes: [{ author: { login: "someone" } }] } }] };
    expect(unansweredThreads(threads.nodes)).toBe(2);
    expect(decide({ pin: HEAD, node: node({ reviewThreads: threads }) })).toMatchObject({
      action: "stop", note: "merge-main-when-ready: holding: 2 unanswered CodeRabbit threads",
    });
    // Pending checks come first: a hold is only said of a green PR.
    expect(decide({ pin: HEAD, node: node({ reviewThreads: threads }, [run("t", "QUEUED", null)]) }).action).toBe("wait");
  });
  it("merges a PR CodeRabbit never reviewed and asks for the review afterwards", () => {
    expect(decide({ pin: HEAD, node: node({ reviews: { totalCount: 0 }, reviewThreads: { nodes: [] } }) })).toMatchObject({ action: "merge", askReview: true });
  });
  it("is done with a merged or closed PR", () => {
    expect(decide({ pin: HEAD, node: node({ state: "MERGED", reviews: { totalCount: 0 } }) })).toMatchObject({
      action: "done", note: `merge-main-when-ready: merged at ${HEAD}`, askReview: true,
    });
    const closed = decide({ pin: HEAD, node: node({ state: "CLOSED" }) });
    expect(closed).toMatchObject({ action: "done", reason: "closed without merging" });
    expect(closed.note).toBeUndefined();
  });
});

/** A fake gh: answers the round query from `nodes` (by PR), records every call. */
function fakeGh(rounds: Record<number, unknown>[], opts: { mergeStatus?: number; mergeStderr?: string; outage?: number } = {}) {
  const calls: string[][] = [];
  const queries: string[] = [];
  const posted: { pr: number; body: string }[] = [];
  let round = 0;
  let outage = opts.outage ?? 0;
  const gh = (args: string[]) => {
    calls.push(args);
    if (args[0] === "api" && args[2] === "graphql") {
      if (outage) {
        outage--;
        return { status: 1, stdout: "HTTP/2.0 403 Forbidden\r\nRetry-After: 42\r\n\r\n{\"message\":\"You have exceeded a secondary rate limit\"}", stderr: "gh: You have exceeded a secondary rate limit (HTTP 403)" };
      }
      const q = args[4].slice("query=".length);
      queries.push(q);
      const data = rounds[Math.min(round++, rounds.length - 1)];
      const repository: Record<string, unknown> = {};
      for (const m of q.matchAll(/pr(\d+): pullRequest/g)) repository[`pr${m[1]}`] = data[Number(m[1])] ?? null;
      return { status: 0, stdout: `HTTP/2.0 200 OK\r\nX-Ratelimit-Remaining: 4000\r\n\r\n${JSON.stringify({ data: { repository } })}`, stderr: "" };
    }
    if (args[0] === "pr" && args[1] === "merge") return { status: opts.mergeStatus ?? 0, stdout: "", stderr: opts.mergeStderr ?? "" };
    if (args[0] === "api" && /issues\/\d+\/comments$/.test(args[1])) {
      posted.push({ pr: Number(args[1].match(/issues\/(\d+)/)![1]), body: args[3].slice("body=".length) });
      return { status: 0, stdout: "", stderr: "" };
    }
    throw new Error(`unexpected gh ${args.join(" ")}`);
  };
  return { gh, calls, queries, posted };
}

const quiet = { log: () => {}, sleep: async () => {}, env: { GITHUB_REPOSITORY: "o/r" }, rules: [] };

describe("one query per round", () => {
  it("names every watched PR in one query, by alias", () => {
    const q = roundQuery("o", "r", [1, 2, 3]);
    expect(q.match(/pullRequest\(number:/g)).toHaveLength(3);
    for (const f of ["pr1:", "pr2:", "pr3:", "headRefOid", "isDraft", "statusCheckRollup", "reviewThreads", "isResolved", "files(first: 100)", 'author: "coderabbitai[bot]"', "comments(last: 100)"]) {
      expect(q).toContain(f);
    }
  });
  it("reads three PRs with one GraphQL call a round, and drops the finished ones", async () => {
    const pending = node({}, [run("t", "IN_PROGRESS", null)]);
    const { gh, calls, queries } = fakeGh([
      { 1: pending, 2: node({ state: "CLOSED" }), 3: pending },
      { 1: node({ state: "MERGED" }), 3: node({ state: "MERGED" }) },
    ]);
    const code = await mergeMainWhenReady({ pins: [1, 2, 3].map((pr) => ({ pr, sha: HEAD })), gh, ...quiet });
    expect(code).toBe(0);
    expect(calls.filter((a) => a[2] === "graphql")).toHaveLength(2);
    expect(queries[0].match(/pullRequest/g)).toHaveLength(3);
    expect(queries[1].match(/pullRequest/g)).toHaveLength(2);
  });
  it("merges at the head with --admin --match-head-commit, then notes it", async () => {
    const { gh, calls, posted } = fakeGh([{ 7: node() }]);
    expect(await mergeMainWhenReady({ pins: [{ pr: 7, sha: HEAD.slice(0, 7) }], gh, ...quiet })).toBe(0);
    expect(calls.find((a) => a[1] === "merge")).toEqual(["pr", "merge", "7", "--repo", "o/r", "--squash", "--admin", "--match-head-commit", HEAD]);
    expect(posted.map((p) => p.body.split("\n")[0])).toEqual([`merge-main-when-ready: merged at ${HEAD}`]);
  });
  it("asks CodeRabbit for a review after merging a PR it never reviewed", async () => {
    const { gh, posted } = fakeGh([{ 7: node({ reviews: { totalCount: 0 } }) }]);
    await mergeMainWhenReady({ pins: [{ pr: 7, sha: HEAD }], gh, ...quiet });
    expect(posted.map((p) => p.body.split("\n")[0])).toEqual([`merge-main-when-ready: merged at ${HEAD}`, ASK_REVIEW]);
  });
  it("exits 1 on a stop, and 2 when --once leaves a PR waiting", async () => {
    const { gh } = fakeGh([{ 1: node({ isDraft: true }), 2: node({}, [run("t", "QUEUED", null)]) }]);
    expect(await mergeMainWhenReady({ pins: [{ pr: 1, sha: HEAD }, { pr: 2, sha: HEAD }], gh, once: true, ...quiet })).toBe(1);
    const waiting = fakeGh([{ 2: node({}, [run("t", "QUEUED", null)]) }]);
    expect(await mergeMainWhenReady({ pins: [{ pr: 2, sha: HEAD }], gh: waiting.gh, once: true, ...quiet })).toBe(2);
    expect(waiting.calls.some((a) => a[1] === "merge")).toBe(false);
  });
  it("stops with the reason when the merge is refused", async () => {
    const { gh, posted } = fakeGh([{ 7: node() }], { mergeStatus: 1, mergeStderr: "GraphQL: Head branch was modified" });
    expect(await mergeMainWhenReady({ pins: [{ pr: 7, sha: HEAD }], gh, ...quiet })).toBe(1);
    expect(posted[0].body).toStartWith("merge-main-when-ready: merge failed: GraphQL: Head branch was modified");
  });
  it("waits out a secondary rate limit for its retry-after, deciding nothing", async () => {
    const waits: number[] = [];
    const { gh, calls } = fakeGh([{ 7: node({ state: "MERGED" }) }], { outage: 1 });
    const code = await mergeMainWhenReady({ pins: [{ pr: 7, sha: HEAD }], gh, ...quiet, sleep: async (ms: number) => { waits.push(ms); } });
    expect(code).toBe(0);
    expect(waits).toEqual([42_000]);
    expect(calls.filter((a) => a[2] === "graphql")).toHaveLength(2);
  });
  it("reads the wait from retry-after or the rate-limit reset", () => {
    expect(waitFromHeaders("HTTP/2.0 429\r\nretry-after: 7")).toBe(7);
    expect(waitFromHeaders("X-Ratelimit-Remaining: 0\nX-Ratelimit-Reset: 1100", 1_000_000)).toBe(100);
    expect(waitFromHeaders("X-Ratelimit-Remaining: 12\nX-Ratelimit-Reset: 1100", 1_000_000)).toBeNull();
    expect(backoff(300, 1, null)).toBe(300);
    expect(backoff(300, 3, null)).toBe(900);
    expect(backoff(300, 1, 42)).toBe(42);
  });
});

describe("comment dedup", () => {
  it("posts a decision once, keyed by the head and the text", async () => {
    const note = "merge-main-when-ready: draft: not merging";
    const already = node({ isDraft: true, comments: { nodes: [{ body: `${note}\n\n${watcherMarker(noteKey(HEAD, note))}` }] } });
    const { gh, posted } = fakeGh([{ 1: already }]);
    expect(await mergeMainWhenReady({ pins: [{ pr: 1, sha: HEAD }], gh, once: true, ...quiet })).toBe(1);
    expect(posted).toEqual([]);
  });
  it("posts again when the decision or the head changed", async () => {
    const old = "merge-main-when-ready: holding: 1 unanswered CodeRabbit thread";
    const n = node({ isDraft: true, comments: { nodes: [{ body: `${old}\n\n${watcherMarker(noteKey(HEAD, old))}` }] } });
    const { gh, posted } = fakeGh([{ 1: n }]);
    await mergeMainWhenReady({ pins: [{ pr: 1, sha: HEAD }], gh, once: true, ...quiet });
    expect(posted).toHaveLength(1);
    expect(posted[0].body).toContain(watcherMarker(noteKey(HEAD, "merge-main-when-ready: draft: not merging")));
    expect(noteKey(HEAD, old)).not.toBe(noteKey(MOVED, old));
  });
  it("does not ask CodeRabbit twice after a restart", async () => {
    const asked = `${ASK_REVIEW}\n\n${watcherMarker(noteKey(HEAD, ASK_REVIEW))}`;
    const merged = `merge-main-when-ready: merged at ${HEAD}`;
    const n = node({ state: "MERGED", reviews: { totalCount: 0 }, comments: { nodes: [{ body: `${merged}\n\n${watcherMarker(noteKey(HEAD, merged))}` }, { body: asked }] } });
    const { gh, posted } = fakeGh([{ 1: n }]);
    expect(await mergeMainWhenReady({ pins: [{ pr: 1, sha: HEAD }], gh, ...quiet })).toBe(0);
    expect(posted).toEqual([]);
  });
});
