// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Specs for scripts/release/merge-main-when-ready.mjs: the decision as a pure
// function over a fake GraphQL node, the one query per round, and comment
// dedup. A fake `gh` answers, so nothing touches the network.

import { describe, expect, it } from "bun:test";
import { watcherMarker } from "./markers.mjs";
import { parseCodeowners } from "./merge-when-green.mjs";
import { TransientError } from "./required-checks.mjs";
import {
  backoff,
  changedFiles,
  checksState,
  decide,
  EXIT,
  graphql,
  mergeMainWhenReady,
  noteKey,
  NoRequiredChecks,
  parseArgs,
  roundQuery,
  unansweredThreads,
  UsageError,
  waitFromHeaders,
} from "./merge-main-when-ready.mjs";

const HEAD = "a1b2c3d4e5f60718293a4b5c6d7e8f9012345678";
const MOVED = "0000000000ffffffffffffffffffffffffffffff";
/** Shares HEAD's first 39 characters: a ground prefix. */
const TWIN = HEAD.slice(0, 39) + "9";
const OFF = { PUBLISHER_AGENT_IDENTITY: "" };

const run = (name: string, status: string, conclusion: string | null, startedAt = "2026-12-21T10:00:00Z", workflow = "CI") => ({
  __typename: "CheckRun", name, status, conclusion, startedAt, checkSuite: { workflowRun: { workflow: { name: workflow } } },
});
const dco = { __typename: "StatusContext", context: "DCO", state: "SUCCESS", createdAt: "2026-12-21T10:00:00Z" };
const green = [run("Lint", "COMPLETED", "SUCCESS"), run("Typecheck", "COMPLETED", "SKIPPED"), dco];

const kyle = { __typename: "User", login: "kylenesbit" };
const crBot = { __typename: "Bot", login: "coderabbitai" };
/** A CodeRabbit thread: its last comment's author, and who resolved it. */
const crThread = (
  last: { author: { __typename: string; login: string }; authorAssociation: string } | null,
  resolvedBy: string | null = null,
) => ({
  isResolved: Boolean(resolvedBy),
  resolvedBy: resolvedBy ? { login: resolvedBy } : null,
  comments: { totalCount: last ? 2 : 1, nodes: [{ author: { login: "coderabbitai" } }] },
  last: { nodes: [last ?? { author: crBot, authorAssociation: "NONE" }] },
});
const answered = crThread({ author: kyle, authorAssociation: "OWNER" });

/** A PR's GraphQL node, open and green, CodeRabbit reviewed, every thread answered. */
function node(over: Record<string, unknown> = {}, contexts: unknown[] = green) {
  return {
    number: 1, state: "OPEN", isDraft: false, baseRefName: "main", headRefOid: HEAD, mergeable: "MERGEABLE",
    reviews: { nodes: [] as unknown[] },
    reviewThreads: { pageInfo: { hasNextPage: false }, nodes: [answered] },
    files: { pageInfo: { hasNextPage: false }, nodes: [{ path: "scripts/release/x.mjs" }] },
    comments: { nodes: [] as { body: string }[] },
    commits: { nodes: [{ commit: { oid: HEAD, statusCheckRollup: { contexts: { pageInfo: { hasNextPage: false }, nodes: contexts } } } }] },
    ...over,
  };
}
/** Every login but these has write access. */
const READ_ONLY = new Set(["readonly-member"]);
const canWrite = (who: string) => !READ_ONLY.has(who);
const at = (n: ReturnType<typeof node>, extra: Record<string, unknown> = {}) =>
  decide({ pin: HEAD, node: n, env: OFF, files: ["scripts/release/x.mjs"], canWrite, ...extra });

describe("parseArgs", () => {
  it("reads full-sha pins, the interval and --once", () => {
    expect(parseArgs(["12=" + HEAD, "#34=" + MOVED, "--interval", "60", "--once"])).toEqual({
      pins: [{ pr: 12, sha: HEAD }, { pr: 34, sha: MOVED }], interval: 60, once: true,
    });
    expect(parseArgs(["5=" + HEAD]).interval).toBe(300);
  });
  it("S3: refuses a pin that is not the full 40-character sha", () => {
    expect(() => parseArgs([`12=${HEAD.slice(0, 39)}`])).toThrow(UsageError);
    expect(() => parseArgs([`12=${HEAD.slice(0, 7)}`])).toThrow("full 40-character sha");
    expect(() => parseArgs(["12"])).toThrow(UsageError);
    expect(() => parseArgs(["--once"])).toThrow("usage");
  });
});

describe("decide", () => {
  it("merges a green, answered PR at its head", () => {
    expect(at(node())).toMatchObject({ action: "merge", head: HEAD });
  });
  it("S3: compares the pin for equality, so a head sharing its prefix is a moved head", () => {
    expect(at(node({ headRefOid: TWIN }))).toMatchObject({ action: "stop", reason: `head moved to ${TWIN} from the pinned ${HEAD}: not merging` });
    expect(decide({ pin: HEAD.slice(0, 7), node: node(), env: OFF }).action).toBe("stop");
  });
  it("waits while checks are pending, or none have reported", () => {
    const d = at(node({}, [...green, run("npx test", "IN_PROGRESS", null)]));
    expect(d).toMatchObject({ action: "wait", reason: "pending: npx test" });
    expect(d.note).toBeUndefined();
    expect(at(node({}, [{ __typename: "StatusContext", context: "DCO", state: "PENDING" }])).action).toBe("wait");
    expect(at(node({}, [])).reason).toBe("pending: no checks reported yet");
  });
  it("S1: waits while a check main requires has not reported, though every reported one passed", () => {
    const d = at(node(), { required: ["Lint", "npx test", "DCO"] });
    expect(d).toMatchObject({ action: "wait", reason: "pending: npx test (not reported)" });
    expect(at(node(), { required: ["Lint", "DCO"] }).action).toBe("merge");
  });
  it("stops on a failed, errored, timed-out, startup-failed or action-required check, naming each", () => {
    const d = at(node({}, [...green, run("npx test", "COMPLETED", "FAILURE"), run("Release", "COMPLETED", "TIMED_OUT"),
      run("Gate", "COMPLETED", "ACTION_REQUIRED"), run("Boot", "COMPLETED", "STARTUP_FAILURE"),
      { __typename: "StatusContext", context: "ext", state: "ERROR" }, run("Pending", "QUEUED", null)]));
    expect(d).toMatchObject({ action: "stop", reason: "failed: Boot, Gate, Release, ext, npx test" });
    expect(d.note).toBe(`merge-main-when-ready: ${d.reason}`);
  });
  it("S2: a cancelled newest run is a failure and a stale one is pending, never green", () => {
    expect(checksState([run("npx test", "COMPLETED", "CANCELLED")])).toEqual({ state: "fail", names: ["npx test"] });
    expect(checksState([run("npx test", "COMPLETED", "STALE")]).state).toBe("pending");
    expect(at(node({}, [...green, run("npx test", "COMPLETED", "CANCELLED")])).action).toBe("stop");
    // A cancelled run a newer run replaced does not count.
    expect(checksState([run("t", "COMPLETED", "CANCELLED", "2026-12-21T09:00:00Z"), run("t", "COMPLETED", "SUCCESS", "2026-12-21T11:00:00Z")]).state).toBe("pass");
  });
  it("reads only the newest run of each workflow and check", () => {
    const rerun = [run("npx test", "COMPLETED", "FAILURE", "2026-12-21T09:00:00Z"), run("npx test", "COMPLETED", "SUCCESS", "2026-12-21T11:00:00Z")];
    expect(checksState(rerun).state).toBe("pass");
    expect(checksState([...rerun].reverse()).state).toBe("pass");
    // The same name in two workflows: each counts.
    expect(checksState([run("t", "COMPLETED", "SUCCESS", undefined, "A"), run("t", "COMPLETED", "FAILURE", undefined, "B")]).state).toBe("fail");
  });
  it("says a draft is not merged", () => {
    expect(at(node({ isDraft: true }))).toMatchObject({ action: "stop", note: "merge-main-when-ready: draft: not merging" });
  });
  it("stops on a base other than main, a conflict, or a missing PR; waits on unknown mergeability", () => {
    expect(at(node({ baseRefName: "release/0.30" })).reason).toContain("base is release/0.30");
    expect(at(node({ mergeable: "CONFLICTING" })).reason).toContain("conflicts");
    expect(at(node({ mergeable: "UNKNOWN" })).action).toBe("wait");
    expect(decide({ pin: HEAD, node: null })).toMatchObject({ action: "stop", reason: "not found" });
  });
  it("stops on a release branch's landing on main, which merge-when-green.mjs merges", () => {
    const landing = at(node({ headRefName: "release/0.30", isCrossRepository: false }));
    expect(landing).toMatchObject({ action: "stop", reason: expect.stringContaining("merge-when-green.mjs") });
    expect(at(node({ headRefName: "fix/x", isCrossRepository: false })).action).toBe("merge");
  });

  describe("(a) code-owned files", () => {
    const rules = parseCodeowners("/.github/CODEOWNERS @kylenesbit\n/docs/authorize.md @kylenesbit\n");
    const files = ["a.ts", "docs/authorize.md", ".github/CODEOWNERS"];
    const said = (sha: string, author = kyle, authorAssociation = "OWNER") => ({
      body: `Maintainer review (2026-12-21): approved at head ${sha}`, author, authorAssociation,
    });
    it("holds, as a wait, until the owner approves the head", () => {
      const d = at(node(), { rules, files });
      expect(d).toMatchObject({ action: "wait", note: `merge-main-when-ready: holding: code-owned files (docs/authorize.md, .github/CODEOWNERS) need the owner's approval at ${HEAD}` });
    });
    it("merges with the maintainer's recorded approval at the full head", () => {
      expect(at(node({ comments: { nodes: [said(HEAD)] } }), { rules, files }).action).toBe("merge");
      const review = { state: "APPROVED", author: kyle, commit: { oid: HEAD } };
      expect(at(node({ reviews: { nodes: [review] } }), { rules, files }).action).toBe("merge");
    });
    it("reads a rename's old path: moving .github/CODEOWNERS away still needs the owner", () => {
      const gh = (args: string[]) => ({ status: 0, stdout: "docs/owners.txt\t.github/CODEOWNERS\nb.ts\t\n", stderr: "" });
      const listed = changedFiles(gh, "o/r", 7);
      expect(listed).toEqual({ files: ["docs/owners.txt", ".github/CODEOWNERS", "b.ts"] });
      expect(at(node(), { rules, files: listed.files })).toMatchObject({ action: "wait", reason: expect.stringContaining(".github/CODEOWNERS") });
      expect(changedFiles(() => ({ status: 1, stdout: "", stderr: "HTTP 404" }), "o/r", 7)).toHaveProperty("error");
    });
    it("asks for the changed files only of a PR that reached the owner check", () => {
      expect(decide({ pin: HEAD, node: node(), env: OFF, canWrite }).action).toBe("files");
      expect(decide({ pin: HEAD, node: node({}, [run("t", "QUEUED", null)]), env: OFF, canWrite }).action).toBe("wait");
    });
    it("does not count an approval at an older head, a short sha or another author", () => {
      expect(at(node({ comments: { nodes: [said(MOVED)] } }), { rules, files }).action).toBe("wait");
      expect(at(node({ comments: { nodes: [said(HEAD.slice(0, 10))] } }), { rules, files }).action).toBe("wait");
      expect(at(node({ comments: { nodes: [said(HEAD, { __typename: "User", login: "someone" }, "NONE")] } }), { rules, files }).action).toBe("wait");
      // Edited by someone else, or with no editor recorded: not the owner's word.
      const edited = (editor: string | null) => ({ ...said(HEAD), lastEditedAt: "2026-12-21T11:00:00Z", editor: editor ? { login: editor } : null });
      expect(at(node({ comments: { nodes: [edited("someone")] } }), { rules, files }).action).toBe("wait");
      expect(at(node({ comments: { nodes: [edited(null)] } }), { rules, files }).action).toBe("wait");
      expect(at(node({ comments: { nodes: [edited("kylenesbit")] } }), { rules, files }).action).toBe("merge");
      const old = { state: "APPROVED", author: kyle, commit: { oid: MOVED } };
      expect(at(node({ reviews: { nodes: [old] } }), { rules, files }).action).toBe("wait");
    });
  });

  it("F1: only a write-access author, not a bot, answers a CodeRabbit thread", () => {
    const cases: [unknown, number][] = [
      [answered, 0],
      [crThread({ author: { __typename: "User", login: "member" }, authorAssociation: "MEMBER" }), 0],
      [crThread({ author: { __typename: "User", login: "collab" }, authorAssociation: "COLLABORATOR" }), 0],
      [crThread(null), 1],
      [crThread({ author: { __typename: "User", login: "drive-by" }, authorAssociation: "NONE" }), 1],
      [crThread({ author: { __typename: "User", login: "contributor" }, authorAssociation: "CONTRIBUTOR" }), 1],
      [crThread({ author: { __typename: "Bot", login: "some-app" }, authorAssociation: "MEMBER" }), 1],
      // CodeRabbit pushed back last: not settled.
      [crThread({ author: crBot, authorAssociation: "NONE" }), 1],
    ];
    for (const [t, n] of cases) expect([t, unansweredThreads([t], canWrite)]).toEqual([t, n]);
    // A member by association whose permission is read only does not answer.
    const readOnly = crThread({ author: { __typename: "User", login: "readonly-member" }, authorAssociation: "MEMBER" });
    expect(unansweredThreads([readOnly], canWrite)).toBe(1);
    expect(at(node({ reviewThreads: { nodes: [readOnly] } })).action).toBe("wait");
    // A thread someone else opened is not CodeRabbit's.
    expect(unansweredThreads([{ isResolved: false, comments: { totalCount: 1, nodes: [{ author: { login: "someone" } }] }, last: { nodes: [] } }])).toBe(0);
  });
  it("(b) a resolved thread counts only when CodeRabbit resolved it, or it has a trusted reply", () => {
    expect(unansweredThreads([crThread(null, "coderabbitai")], canWrite)).toBe(0);
    expect(unansweredThreads([crThread(null, "kylenesbit")], canWrite)).toBe(1);
    expect(unansweredThreads([crThread({ author: kyle, authorAssociation: "OWNER" }, "kylenesbit")], canWrite)).toBe(0);
  });
  it("F3: holds on unanswered CodeRabbit threads as a wait, once green, and says how many", () => {
    const threads = { nodes: [crThread(null), crThread(null), answered] };
    expect(at(node({ reviewThreads: threads }))).toMatchObject({
      action: "wait", note: "merge-main-when-ready: holding: 2 unanswered CodeRabbit threads",
    });
    // Pending checks come first: a hold is only said of a green PR.
    const pending = at(node({ reviewThreads: threads }, [run("t", "QUEUED", null)]));
    expect(pending.action).toBe("wait");
    expect(pending.note).toBeUndefined();
  });
  it("merges a PR CodeRabbit never reviewed, without waiting for it", () => {
    expect(at(node({ reviewThreads: { nodes: [] } }))).toMatchObject({ action: "merge" });
  });
  it("is done with a PR merged at the pin or closed; one merged elsewhere is a stop", () => {
    expect(at(node({ state: "MERGED" }))).toEqual({
      action: "done", reason: `merged at ${HEAD}`, head: HEAD, note: `merge-main-when-ready: merged at ${HEAD}`,
    });
    const closed = at(node({ state: "CLOSED" }));
    expect(closed).toMatchObject({ action: "done", reason: "closed without merging" });
    expect(closed.note).toBeUndefined();
    const elsewhere = at(node({ state: "MERGED", headRefOid: MOVED }));
    expect(elsewhere).toMatchObject({ action: "stop", reason: `merged at ${MOVED}, not at the pinned ${HEAD}` });
    expect(elsewhere.note).toBeUndefined();
  });
});

/** A fake gh: answers the round query from `rounds` (by PR), the required checks, and records every call. */
function fakeGh(
  rounds: Record<number, unknown>[],
  opts: { mergeStatus?: number; mergeStderr?: string; outage?: number; required?: string[]; files?: string[] } = {},
) {
  const calls: string[][] = [];
  const queries: string[] = [];
  const posted: { pr: number; body: string }[] = [];
  let round = 0;
  let outage = opts.outage ?? 0;
  const gh = (args: string[]) => {
    calls.push(args);
    if (args[0] === "api" && args[2]?.includes("/rules/branches/")) {
      return { status: 0, stdout: (opts.required ?? ["DCO"]).join("\n"), stderr: "" };
    }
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
    if (args[0] === "api" && args[1] === "--paginate" && /pulls\/\d+\/files$/.test(args[2])) {
      return { status: 0, stdout: (opts.files ?? ["scripts/release/x.mjs\t"]).join("\n"), stderr: "" };
    }
    const perm = /collaborators\/([^/]+)\/permission$/.exec(args[1] ?? "");
    if (args[0] === "api" && perm) return { status: 0, stdout: READ_ONLY.has(perm[1]) ? "read" : "write", stderr: "" };
    if (args[0] === "pr" && args[1] === "merge") return { status: opts.mergeStatus ?? 0, stdout: "", stderr: opts.mergeStderr ?? "" };
    if (args[0] === "api" && /issues\/\d+\/comments$/.test(args[1])) {
      posted.push({ pr: Number(args[1].match(/issues\/(\d+)/)![1]), body: args[3].slice("body=".length) });
      return { status: 0, stdout: "", stderr: "" };
    }
    throw new Error(`unexpected gh ${args.join(" ")}`);
  };
  return { gh, calls, queries, posted };
}

const quiet = { log: () => {}, sleep: async () => {}, env: { GITHUB_REPOSITORY: "o/r", ...OFF }, rules: [] };
const pin = (pr: number) => ({ pr, sha: HEAD });

describe("one query per round", () => {
  it("names every watched PR in one query, by alias", () => {
    const q = roundQuery("o", "r", [1, 2, 3]);
    expect(q.match(/pullRequest\(number:/g)).toHaveLength(3);
    for (const f of ["pr1:", "pr2:", "pr3:", "headRefOid", "headRefName", "isCrossRepository", "isDraft", "statusCheckRollup", "reviewThreads", "isResolved",
      "resolvedBy", "authorAssociation", "comments(last: 100)", "commit { oid }"]) {
      expect(q).toContain(f);
    }
  });
  it("reads three PRs with one GraphQL call a round, and drops the finished ones", async () => {
    const pending = node({}, [run("t", "IN_PROGRESS", null)]);
    const { gh, calls, queries } = fakeGh([
      { 1: pending, 2: node({ state: "CLOSED" }), 3: pending },
      { 1: node({ state: "MERGED" }), 3: node({ state: "MERGED" }) },
    ]);
    expect(await mergeMainWhenReady({ pins: [1, 2, 3].map(pin), gh, ...quiet })).toBe(EXIT.done);
    expect(calls.filter((a) => a[2] === "graphql")).toHaveLength(2);
    expect(queries[0].match(/pullRequest/g)).toHaveLength(3);
    expect(queries[1].match(/pullRequest/g)).toHaveLength(2);
  });
  it("S1: reads main's required checks each round and does not merge while one is missing", async () => {
    const { gh, calls } = fakeGh([{ 7: node() }], { required: ["DCO", "npx test"] });
    expect(await mergeMainWhenReady({ pins: [pin(7)], gh, once: true, ...quiet })).toBe(EXIT.waiting);
    expect(calls.some((a) => a[2] === "repos/o/r/rules/branches/main")).toBe(true);
    expect(calls.some((a) => a[1] === "merge")).toBe(false);
  });
  it("refuses to merge when main requires no checks (fail closed)", async () => {
    const { gh, calls } = fakeGh([{ 7: node() }], { required: [] });
    await expect(mergeMainWhenReady({ pins: [pin(7)], gh, ...quiet })).rejects.toBeInstanceOf(NoRequiredChecks);
    expect(calls.some((a) => a[1] === "merge")).toBe(false);
    expect(EXIT.noRequired).toBe(5);
  });
  it("(a) holds a PR that renames a code-owned file away, reading the old path over REST", async () => {
    const rules = parseCodeowners("/.github/CODEOWNERS @kylenesbit\n");
    const { gh, calls } = fakeGh([{ 7: node() }], { files: ["docs/owners.txt\t.github/CODEOWNERS"] });
    expect(await mergeMainWhenReady({ pins: [pin(7)], gh, once: true, ...quiet, rules })).toBe(EXIT.waiting);
    expect(calls.some((a) => a[1] === "merge")).toBe(false);
  });
  it("F1: a read-only member's reply does not release a held PR", async () => {
    const readOnly = crThread({ author: { __typename: "User", login: "readonly-member" }, authorAssociation: "MEMBER" });
    const { gh, calls } = fakeGh([{ 7: node({ reviewThreads: { nodes: [readOnly] } }) }]);
    expect(await mergeMainWhenReady({ pins: [pin(7)], gh, once: true, ...quiet })).toBe(EXIT.waiting);
    expect(calls.some((a) => a[1]?.includes("collaborators/readonly-member/permission"))).toBe(true);
    expect(calls.some((a) => a[1] === "merge")).toBe(false);
  });
  it("merges at the head with --admin --match-head-commit, then notes it", async () => {
    const { gh, calls, posted } = fakeGh([{ 7: node() }]);
    expect(await mergeMainWhenReady({ pins: [pin(7)], gh, ...quiet })).toBe(EXIT.done);
    expect(calls.find((a) => a[1] === "merge")).toEqual(["pr", "merge", "7", "--repo", "o/r", "--squash", "--admin", "--match-head-commit", HEAD]);
    expect(posted.map((p) => p.body.split("\n")[0])).toEqual([`merge-main-when-ready: merged at ${HEAD}`]);
  });
  it("posts no @coderabbitai comment after merging a PR CodeRabbit never reviewed", async () => {
    const { gh, posted } = fakeGh([{ 7: node({ reviewThreads: { nodes: [] } }) }]);
    expect(await mergeMainWhenReady({ pins: [pin(7)], gh, ...quiet })).toBe(EXIT.done);
    expect(posted.map((p) => p.body.split("\n")[0])).toEqual([`merge-main-when-ready: merged at ${HEAD}`]);
    expect(posted.some((p) => p.body.includes("@coderabbitai"))).toBe(false);
  });
  it("F3: keeps watching a held PR and merges it once its threads are answered", async () => {
    const { gh, posted } = fakeGh([{ 7: node({ reviewThreads: { nodes: [crThread(null)] } }) }, { 7: node() }]);
    expect(await mergeMainWhenReady({ pins: [pin(7)], gh, ...quiet })).toBe(EXIT.done);
    expect(posted.map((p) => p.body.split("\n")[0])).toEqual([
      "merge-main-when-ready: holding: 1 unanswered CodeRabbit thread", `merge-main-when-ready: merged at ${HEAD}`,
    ]);
  });
  it("exits 1 on a stop, and 2 when --once leaves a PR waiting", async () => {
    const { gh } = fakeGh([{ 1: node({ isDraft: true }), 2: node({}, [run("t", "QUEUED", null)]) }]);
    expect(await mergeMainWhenReady({ pins: [pin(1), pin(2)], gh, once: true, ...quiet })).toBe(EXIT.stopped);
    const waiting = fakeGh([{ 2: node({}, [run("t", "QUEUED", null)]) }]);
    expect(await mergeMainWhenReady({ pins: [pin(2)], gh: waiting.gh, once: true, ...quiet })).toBe(EXIT.waiting);
    expect(waiting.calls.some((a) => a[1] === "merge")).toBe(false);
  });
  it("F4: an unexpected error throws, for the caller's own exit code", async () => {
    const gh = (args: string[]) =>
      args[2] === "graphql"
        ? { status: 1, stdout: "HTTP/2.0 200 OK\r\n\r\n{\"errors\":[{\"type\":\"INTERNAL\",\"message\":\"boom\"}]}", stderr: "" }
        : { status: 0, stdout: "DCO", stderr: "" };
    await expect(mergeMainWhenReady({ pins: [pin(7)], gh, ...quiet })).rejects.toThrow("boom");
    expect(EXIT).toEqual({ done: 0, stopped: 1, waiting: 2, usage: 3, crash: 4, noRequired: 5 });
  });
  it("stops with the reason when the merge is refused", async () => {
    const { gh, posted } = fakeGh([{ 7: node() }], { mergeStatus: 1, mergeStderr: "GraphQL: Head branch was modified" });
    expect(await mergeMainWhenReady({ pins: [pin(7)], gh, ...quiet })).toBe(EXIT.stopped);
    expect(posted[0].body).toStartWith("merge-main-when-ready: merge failed: GraphQL: Head branch was modified");
  });
  it("waits out a secondary rate limit for its retry-after, deciding nothing", async () => {
    const waits: number[] = [];
    const { gh, calls } = fakeGh([{ 7: node({ state: "MERGED" }) }], { outage: 1 });
    const code = await mergeMainWhenReady({ pins: [pin(7)], gh, ...quiet, sleep: async (ms: number) => { waits.push(ms); } });
    expect(code).toBe(EXIT.done);
    expect(waits).toEqual([42_000]);
    expect(calls.filter((a) => a[2] === "graphql")).toHaveLength(2);
  });
  it("N2: a 403 without a named wait is an error, not an outage", () => {
    const gh = () => ({ status: 1, stdout: "HTTP/2.0 403 Forbidden\r\n\r\n{\"message\":\"Resource not accessible by integration\"}", stderr: "gh: Resource not accessible (HTTP 403)" });
    let error: unknown;
    try {
      graphql(gh, "query {}");
    } catch (e) {
      error = e;
    }
    expect(String(error)).toContain("Resource not accessible");
    expect(error).not.toBeInstanceOf(TransientError);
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
    expect(await mergeMainWhenReady({ pins: [pin(1)], gh, once: true, ...quiet })).toBe(EXIT.stopped);
    expect(posted).toEqual([]);
  });
  it("posts a hold once across restarts", async () => {
    const first = fakeGh([{ 1: node({ reviewThreads: { nodes: [crThread(null)] } }) }]);
    await mergeMainWhenReady({ pins: [pin(1)], gh: first.gh, once: true, ...quiet });
    expect(first.posted).toHaveLength(1);
    const again = fakeGh([{ 1: node({ reviewThreads: { nodes: [crThread(null)] }, comments: { nodes: [{ body: first.posted[0].body }] } }) }]);
    expect(await mergeMainWhenReady({ pins: [pin(1)], gh: again.gh, once: true, ...quiet })).toBe(EXIT.waiting);
    expect(again.posted).toEqual([]);
  });
  it("posts again when the decision or the head changed", async () => {
    const old = "merge-main-when-ready: holding: 1 unanswered CodeRabbit thread";
    const n = node({ isDraft: true, comments: { nodes: [{ body: `${old}\n\n${watcherMarker(noteKey(HEAD, old))}` }] } });
    const { gh, posted } = fakeGh([{ 1: n }]);
    await mergeMainWhenReady({ pins: [pin(1)], gh, once: true, ...quiet });
    expect(posted).toHaveLength(1);
    expect(posted[0].body).toContain(watcherMarker(noteKey(HEAD, "merge-main-when-ready: draft: not merging")));
    expect(noteKey(HEAD, old)).not.toBe(noteKey(MOVED, old));
  });
  it("does not repeat the merged note after a restart", async () => {
    const merged = `merge-main-when-ready: merged at ${HEAD}`;
    const n = node({ state: "MERGED", comments: { nodes: [{ body: `${merged}\n\n${watcherMarker(noteKey(HEAD, merged))}` }] } });
    const { gh, posted } = fakeGh([{ 1: n }]);
    expect(await mergeMainWhenReady({ pins: [pin(1)], gh, ...quiet })).toBe(EXIT.done);
    expect(posted).toEqual([]);
  });
});
