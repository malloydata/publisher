// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Specs for scripts/release/merge-when-green.mjs against recorded `gh` JSON:
// a fake `gh` answers from fixtures, so nothing touches the network.

import { describe, expect, it } from "bun:test";
import {
  approvedAtHead,
  checksVerdict,
  isTransient,
  mergeWhenGreen,
  ownersOf,
  parseArgs,
  parseCodeowners,
} from "./merge-when-green.mjs";
import { requiredCheckNames } from "./required-checks.mjs";

const T0 = Date.parse("2026-12-20T12:00:00Z");
const MIN = 60_000;

const HEAD = "a1b2c3d4e5f60718293a4b5c6d7e8f9012345678";
const OLD = "0000000000ffffffffffffffffffffffffffffff";
const rules = parseCodeowners(`
# comment
/.github/CODEOWNERS      @kylenesbit
/docs/authorize.md       @kylenesbit
/packages/server/src/mcp/tools/ @kylenesbit
/packages/server/src/service/model/annotation_*.ts @kylenesbit
*.golden.json            @kylenesbit
/docs/authorize.md       @someone-else
/packages/server/src/mcp/tools/free.ts
`);

describe("CODEOWNERS matching", () => {
  it("matches an anchored file and a directory's contents", () => {
    expect(ownersOf(rules, ".github/CODEOWNERS")).toEqual(["@kylenesbit"]);
    expect(ownersOf(rules, "packages/server/src/mcp/tools/a/b.ts")).toEqual(["@kylenesbit"]);
    expect(ownersOf(rules, "docs/other.md")).toBeNull();
  });
  it("matches a glob within one directory only", () => {
    expect(ownersOf(rules, "packages/server/src/service/model/annotation_x.ts")).toEqual(["@kylenesbit"]);
    expect(ownersOf(rules, "packages/server/src/service/model/sub/annotation_x.ts")).toBeNull();
    expect(ownersOf(rules, "packages/server/src/service/model/annotation_x.js")).toBeNull();
  });
  it("matches an unanchored glob at any depth", () => {
    expect(ownersOf(rules, "a/b/tools_list.golden.json")).toEqual(["@kylenesbit"]);
  });
  it("lets the last match win, including a rule with no owner", () => {
    expect(ownersOf(rules, "docs/authorize.md")).toEqual(["@someone-else"]);
    expect(ownersOf(rules, "packages/server/src/mcp/tools/free.ts")).toBeNull();
  });
});

describe("approvedAtHead", () => {
  const owners = ["@kylenesbit"];
  const review = (oid: string, state = "APPROVED", who = "kylenesbit") => ({
    author: { login: who }, state, commit: { oid },
  });
  const comment = (body: string, who = "kylenesbit") => ({ author: { login: who }, body });
  it("takes an approving review on the head", () => {
    expect(approvedAtHead({ owners, head: HEAD, reviews: [review(HEAD)], comments: [] })).toBe("review");
  });
  it("refuses a review on an old head, a non-approval, or another user", () => {
    for (const r of [review(OLD), review(HEAD, "COMMENTED"), review(HEAD, "APPROVED", "bot")]) {
      expect(approvedAtHead({ owners, head: HEAD, reviews: [r], comments: [] })).toBeNull();
    }
  });
  it("takes a dated Maintainer review comment naming the head", () => {
    const c = comment(`Maintainer review (2026-12-20): approved at head ${HEAD.slice(0, 10)}\n\nNotes follow.`);
    expect(approvedAtHead({ owners, head: HEAD, reviews: [], comments: [c] })).toBe("comment");
  });
  it("refuses an undated or reworded comment", () => {
    for (const body of [
      `Maintainer review: approved at head ${HEAD.slice(0, 10)}`,
      `Maintainer review (Dec 20): approved at head ${HEAD.slice(0, 10)}`,
      `Maintainer review (2026-12-20): approved at head ${HEAD.slice(0, 10)}.`,
      `Maintainer review (2026-12-20): approved at head ${HEAD.slice(0, 12)}`,
      `Re: Maintainer review (2026-12-20): approved at head ${HEAD.slice(0, 10)}`,
    ]) {
      expect(approvedAtHead({ owners, head: HEAD, reviews: [], comments: [comment(body)] })).toBeNull();
    }
  });
  it("a later CHANGES_REQUESTED voids an earlier approval", () => {
    const rs = [review(HEAD), review(HEAD, "CHANGES_REQUESTED")];
    expect(approvedAtHead({ owners, head: HEAD, reviews: rs, comments: [] })).toBeNull();
  });
  it("refuses a negated comment", () => {
    for (const body of [
      `Maintainer review: NOT approved at head ${HEAD.slice(0, 10)}`,
      `Maintainer review: disapproved at head ${HEAD.slice(0, 10)}`,
    ]) {
      expect(approvedAtHead({ owners, head: HEAD, reviews: [], comments: [comment(body)] })).toBeNull();
    }
  });
  it("refuses a comment at an old head, without the prefix, or by someone else", () => {
    const cs = [
      comment(`Maintainer review (2026-12-20): approved at head ${OLD.slice(0, 10)}`),
      comment(`LGTM, approved at head ${HEAD.slice(0, 10)}`),
      comment(`Maintainer review (2026-12-20): approved at head ${HEAD.slice(0, 10)}`, "stranger"),
    ];
    for (const c of cs) expect(approvedAtHead({ owners, head: HEAD, reviews: [], comments: [c] })).toBeNull();
  });
});

describe("checksVerdict", () => {
  const c = (name: string, bucket: string, startedAt = "2026-12-20T10:00:00Z") => ({ name, bucket, startedAt });
  it("passes, fails and waits", () => {
    expect(checksVerdict([c("a", "pass"), c("b", "pass")]).state).toBe("pass");
    expect(checksVerdict([c("a", "pass"), c("b", "fail")])).toMatchObject({ state: "fail", names: ["b"] });
    expect(checksVerdict([c("a", "pass"), c("b", "pending")]).state).toBe("pending");
    expect(checksVerdict([]).state).toBe("pending");
  });
  it("ignores a cancelled run a newer run superseded", () => {
    const v = checksVerdict([c("a", "cancel", "2026-12-20T09:00:00Z"), c("a", "pass", "2026-12-20T10:00:00Z")]);
    expect(v.state).toBe("pass");
  });
  it("a queued rerun is newer than an old pass", () => {
    const v = checksVerdict([c("a", "pass"), { name: "a", bucket: "pending", startedAt: "0001-01-01T00:00:00Z" }]);
    expect(v.state).toBe("pending");
  });
  it("counts a cancelled newest run as a failure", () => {
    expect(checksVerdict([c("a", "pass", "2026-12-20T09:00:00Z"), c("a", "cancel", "2026-12-20T10:00:00Z")]).state).toBe("fail");
  });
});

type Fixture = {
  state?: string;
  head?: string;
  base?: string;
  checks?: unknown[];
  files?: string[];
  reviews?: unknown[];
  comments?: unknown[];
  mergeStatus?: number;
  filesStatus?: number;
  /** The ruleset's required contexts; default ["ci"]. */
  required?: string[];
  /** Workflow runs for the head. */
  runs?: { name: string; status: string; path?: string; createdAt?: string; suite?: string }[];
  /** Check runs on the head: [name, check suite id]. */
  checkRuns?: [string, string][];
  /** The head GitHub reports for a merged PR. */
  mergedHead?: string;
  /** This many gh calls fail with a DNS error before any answers. */
  outage?: number;
  /** The merge call answers 502, and the merge lands anyway. */
  mergeLost?: boolean;
};

/** A fake gh answering from recorded JSON; records every call and the merge calls. */
function fakeGh(fx: Fixture, headSequence?: string[]) {
  const merges: string[][] = [];
  const calls: string[][] = [];
  let views = 0;
  const gh = (args: string[]) => {
    calls.push(args);
    const [, sub] = args;
    const fields = args[args.indexOf("--json") + 1];
    const out = (v: unknown) => ({ status: 0, stdout: JSON.stringify(v), stderr: "" });
    if (fx.outage) {
      fx.outage--;
      return { status: 1, stdout: "", stderr: "error connecting to api.github.com: dial tcp: lookup api.github.com: ENOTFOUND" };
    }
    const tsv = (rows: string[][]) => ({ status: 0, stdout: rows.map((r) => r.join("\t")).join("\n"), stderr: "" });
    if (args[0] === "pr" && args[1] === "merge") {
      merges.push(args);
      if (fx.mergeLost) {
        fx.state = "MERGED";
        return { status: 1, stdout: "", stderr: "HTTP 502: Bad Gateway (https://api.github.com/graphql)" };
      }
      return { status: fx.mergeStatus ?? 0, stdout: "", stderr: "" };
    }
    if (args[0] === "api" && args[2]?.includes("/rules/branches/")) {
      return tsv((fx.required ?? ["ci"]).map((n) => [n]));
    }
    if (args[0] === "api" && args[2]?.includes("/check-runs")) return tsv(fx.checkRuns ?? []);
    if (args[0] === "api" && args[2]?.includes("/actions/runs")) {
      return tsv((fx.runs ?? []).map((r) => [
        r.name, r.path ?? `.github/workflows/${r.name}.yml`, r.status, r.createdAt ?? new Date(T0).toISOString(), r.suite ?? "0",
      ]));
    }
    if (args[0] === "api") {
      return fx.filesStatus
        ? { status: fx.filesStatus, stdout: "", stderr: "406" }
        : { status: 0, stdout: (fx.files ?? []).map((f) => (f.includes("<-") ? f.split("<-").join("\t") : `${f}\t`)).join("\n"), stderr: "" };
    }
    if (sub === "checks") return { status: 8, stdout: JSON.stringify(fx.checks ?? []), stderr: "" };
    if (fields === "headRefOid") return out({ headRefOid: headSequence?.[views++] ?? fx.head ?? HEAD });
    if (fields === "state,headRefOid,baseRefName") {
      return out({
        state: fx.state ?? "OPEN",
        headRefOid: (fx.state === "MERGED" && fx.mergedHead) || (headSequence?.[Math.min(views, headSequence.length - 1)] ?? fx.head ?? HEAD),
        baseRefName: fx.base ?? "main",
      });
    }
    if (fields === "reviews,comments") return out({ reviews: fx.reviews ?? [], comments: fx.comments ?? [] });
    throw new Error(`unexpected gh ${args.join(" ")}`);
  };
  return { gh, merges, calls };
}

const pass = [{ name: "ci", bucket: "pass", startedAt: "2026-12-20T10:00:00Z" }];
async function run(
  fx: Fixture,
  opts: { dryRun?: boolean; heads?: string[]; base?: string; afterSleep?: (fx: Fixture) => void; waitTimeout?: number } = {},
) {
  const { gh, merges, calls } = fakeGh(fx, opts.heads);
  const lines: string[] = [];
  const sleeps: number[] = [];
  let clock = T0;
  const result = await mergeWhenGreen({
    prs: [7], gh, rules, dryRun: opts.dryRun, base: opts.base, log: (l: string) => lines.push(l),
    now: () => clock, waitTimeout: opts.waitTimeout,
    sleep: async (ms: number) => {
      sleeps.push(ms);
      clock += ms;
      if (sleeps.length > 200) throw new Error("never settled");
      if (opts.afterSleep) opts.afterSleep(fx);
      else fx.checks = pass;
    },
    interval: 1,
  });
  return { result, merges, calls, sleeps, lines: lines.join("\n") };
}

describe("mergeWhenGreen", () => {
  it("merges an unowned PR pinned to its head", async () => {
    const r = await run({ checks: pass, files: ["README.md"] });
    expect(r.merges).toEqual([["pr", "merge", "7", "--squash", "--admin", "--match-head-commit", HEAD]]);
    expect(r.result.merged).toEqual([7]);
  });
  it("waits for pending checks, then merges", async () => {
    const r = await run({ checks: [{ name: "ci", bucket: "pending" }], files: ["README.md"] });
    expect(r.result.merged).toEqual([7]);
  });
  it("skips a failing required check", async () => {
    const r = await run({ checks: [{ name: "ci", bucket: "fail" }], files: ["README.md"] });
    expect(r.merges).toEqual([]);
    expect(r.lines).toContain("required check failed: ci");
  });
  it("holds an owned PR with no approval", async () => {
    const r = await run({ checks: pass, files: ["docs/givens.md", ".github/CODEOWNERS"] });
    expect(r.merges).toEqual([]);
    expect(r.lines).toContain(`approval at ${HEAD.slice(0, 10)}`);
  });
  it("merges an owned PR approved by a review at the head", async () => {
    const reviews = [{ author: { login: "kylenesbit" }, state: "APPROVED", commit: { oid: HEAD } }];
    const r = await run({ checks: pass, files: [".github/CODEOWNERS"], reviews });
    expect(r.result.merged).toEqual([7]);
  });
  it("merges an owned PR approved by a comment at the head", async () => {
    const comments = [{ author: { login: "kylenesbit" }, body: `Maintainer review (2026-12-20): approved at head ${HEAD.slice(0, 10)}` }];
    const r = await run({ checks: pass, files: [".github/CODEOWNERS"], comments });
    expect(r.result.merged).toEqual([7]);
  });
  it("refuses a comment approval at an old head", async () => {
    const comments = [{ author: { login: "kylenesbit" }, body: `Maintainer review (2026-12-20): approved at head ${OLD.slice(0, 10)}` }];
    const r = await run({ checks: pass, files: [".github/CODEOWNERS"], comments });
    expect(r.merges).toEqual([]);
  });
  it("refuses when the changed files cannot be listed", async () => {
    const r = await run({ checks: pass, files: [], filesStatus: 1 });
    expect(r.merges).toEqual([]);
    expect(r.lines).toContain("could not list changed files");
  });
  it("holds a PR that renames a file out of an owned path", async () => {
    const r = await run({ checks: pass, files: ["notes/x.md<-.github/CODEOWNERS"] });
    expect(r.merges).toEqual([]);
  });
  it("needs an owner for each owned file", async () => {
    const comments = [{ author: { login: "kylenesbit" }, body: `Maintainer review (2026-12-20): approved at head ${HEAD.slice(0, 10)}` }];
    const r = await run({ checks: pass, files: [".github/CODEOWNERS", "docs/authorize.md"], comments });
    expect(r.merges).toEqual([]);
    expect(r.lines).toContain("docs/authorize.md");
  });
  it("refuses a head that moved since pinning", async () => {
    const r = await run({ checks: pass, files: ["README.md"] }, { heads: [HEAD, OLD] });
    expect(r.merges).toEqual([]);
    expect(r.lines).toContain("head moved");
  });
  it("refuses a PR that is no longer open", async () => {
    const r = await run({ checks: pass, files: ["README.md"], state: "MERGED" });
    expect(r.merges).toEqual([]);
  });
  it("--dry-run decides without merging or waiting", async () => {
    const ok = await run({ checks: pass, files: ["README.md"] }, { dryRun: true });
    expect(ok.merges).toEqual([]);
    expect(ok.lines).toContain("would merge");
    const pending = await run({ checks: [{ name: "ci", bucket: "pending" }], files: [] }, { dryRun: true });
    expect(pending.lines).toContain("would wait");
  });
});

describe("1. the pinned head", () => {
  it("merges with --match-head-commit at the head it pinned", async () => {
    const r = await run({ checks: pass, files: ["README.md"] });
    expect(r.merges[0].slice(-2)).toEqual(["--match-head-commit", HEAD]);
  });
  it("never merges a head pushed after pinning", async () => {
    const r = await run({ checks: [{ name: "ci", bucket: "pending" }], files: ["README.md"] }, { heads: [HEAD, OLD, OLD] });
    expect(r.merges).toEqual([]);
    expect(r.lines).toContain(`head moved from ${HEAD.slice(0, 10)} to ${OLD.slice(0, 10)}`);
  });
});

describe("2. every context the ruleset requires, by name", () => {
  it("reads the required contexts from the rules on the branch, every ruleset at once", () => {
    const { gh, calls } = fakeGh({ required: ["DCO", "npx test", "Release", "DCO"] });
    expect(requiredCheckNames("main", gh)).toEqual(["DCO", "npx test", "Release"]);
    expect(calls[0].slice(0, 3)).toEqual(["api", "--paginate", "repos/{owner}/{repo}/rules/branches/main"]);
    expect(requiredCheckNames("release/0.29", gh) && calls[1][2]).toBe("repos/{owner}/{repo}/rules/branches/release%2F0.29");
  });
  it("refuses rules that require nothing", async () => {
    await expect(run({ checks: pass, files: ["README.md"], required: [] })).rejects.toThrow("require no status checks");
  });
  it("a missing required context is pending, not a pass", () => {
    const v = checksVerdict(pass, ["ci", "DCO"]);
    expect(v).toMatchObject({ state: "pending", names: ["DCO (not reported)"], missing: ["DCO"] });
  });
  it("ignores checks the rules do not require", () => {
    expect(checksVerdict([...pass, { name: "CodeQL", bucket: "fail", startedAt: "x" }], ["ci"]).state).toBe("pass");
  });
  it("a skipped required context counts as passed", () => {
    const checks = [...pass, { name: "DCO", bucket: "skipping", state: "SKIPPED", startedAt: "2026-12-20T10:00:00Z" }];
    expect(checksVerdict(checks, ["ci", "DCO"]).state).toBe("pass");
    expect(checksVerdict([{ name: "DCO", state: "skipped", startedAt: "x" }], ["DCO"]).state).toBe("pass");
  });
  it("waits for a required context that has not reported, then merges", async () => {
    const r = await run(
      { checks: pass, files: ["README.md"], required: ["ci", "Typecheck"] },
      { afterSleep: (fx) => { fx.checks = [...pass, { name: "Typecheck", bucket: "pass", startedAt: "2026-12-20T11:00:00Z" }]; } },
    );
    expect(r.lines).toContain("required checks pending: Typecheck (not reported)");
    expect(r.result.merged).toEqual([7]);
  });
});

describe("3. queued and running workflow runs", () => {
  it("reads no failure while a run for the head is queued, in progress or waiting", async () => {
    for (const status of ["queued", "in_progress", "waiting"]) {
      const stale = [{ name: "ci", bucket: "fail", startedAt: "2026-12-20T09:00:00Z" }];
      const r = await run(
        { checks: stale, files: ["README.md"], runs: [{ name: "Build", status }] },
        { afterSleep: (fx) => { fx.runs = [{ name: "Build", status: "completed" }]; fx.checks = pass; } },
      );
      expect(r.lines).toContain("workflow runs not finished: Build");
      expect(r.lines).not.toContain("required check failed");
      expect(r.result.merged).toEqual([7]);
    }
  });
  it("asks for the runs of the pinned head", async () => {
    const r = await run({ checks: pass, files: ["README.md"], runs: [{ name: "Build", status: "completed" }] });
    expect(r.calls.some((c) => c[2] === `repos/{owner}/{repo}/actions/runs?head_sha=${HEAD}&per_page=100`)).toBe(true);
  });
  it("ignores a dynamic run, such as CodeQL's default setup", async () => {
    const runs = [{ name: "CodeQL", status: "queued", path: "dynamic/github-code-scanning/codeql" }];
    const r = await run({ checks: pass, files: ["README.md"], runs });
    expect(r.result.merged).toEqual([7]);
    expect(r.sleeps).toEqual([]);
  });
  it("once a workflow has reported a required check, ignores the others", async () => {
    const runs = [
      { name: "build", status: "completed", suite: "11" },
      { name: "nightly-spelling", status: "queued", suite: "22" },
    ];
    const r = await run({ checks: pass, files: ["README.md"], runs, checkRuns: [["ci", "11"], ["spelling", "22"]] });
    expect(r.result.merged).toEqual([7]);
  });
  it("waits for a rerun of a workflow that reports a required check", async () => {
    const runs = [
      { name: "build", status: "completed", suite: "11" },
      { name: "build", status: "queued", suite: "12" },
    ];
    const r = await run(
      { checks: pass, files: ["README.md"], runs, checkRuns: [["ci", "11"]] },
      { afterSleep: (fx) => { fx.runs = [runs[0]]; } },
    );
    expect(r.lines).toContain("workflow runs not finished: build");
    expect(r.result.merged).toEqual([7]);
  });
});

describe("4. network outages", () => {
  it("recognises DNS failures and 5xx, not ordinary errors", () => {
    expect(isTransient({ status: 1, stdout: "", stderr: "lookup api.github.com: ENOTFOUND" })).toBe(true);
    expect(isTransient({ status: 1, stdout: "", stderr: "HTTP 503: Service Unavailable" })).toBe(true);
    expect(isTransient({ status: 1, stdout: "", stderr: "HTTP 404: Not Found" })).toBe(false);
    expect(isTransient({ status: 0, stdout: "502", stderr: "" })).toBe(false);
    // stdout is the payload: an error message in it is never an outage.
    expect(isTransient({ status: 1, stdout: "HTTP 502: Bad Gateway ENOTFOUND", stderr: "HTTP 404: Not Found" })).toBe(false);
  });
  it("retries through an outage with backoff, then merges", async () => {
    const r = await run({ checks: pass, files: ["README.md"], outage: 4 });
    expect(r.result.merged).toEqual([7]);
    expect(r.lines).toContain("GitHub unreachable");
    // Each consecutive outage doubles the wait.
    expect(r.sleeps.slice(0, 3)).toEqual([2000, 4000, 8000]);
  });
  it("waits out an outage mid-decision instead of holding the PR", async () => {
    const fx: Fixture = { checks: [{ name: "ci", bucket: "pending" }], files: ["README.md"] };
    let round = 0;
    const r = await run(fx, {
      afterSleep: (f) => {
        round++;
        if (round === 1) f.outage = 1;
        f.checks = pass;
      },
    });
    expect(r.lines).toContain("7 waiting: GitHub unreachable");
    expect(r.result).toMatchObject({ merged: [7], held: [] });
  });
  it("reports a merge whose answer was lost but which landed", async () => {
    const r = await run({ checks: pass, files: ["README.md"], mergeLost: true });
    expect(r.merges.length).toBe(1);
    expect(r.result).toMatchObject({ merged: [7], held: [] });
  });
});

describe("a PR that reads as merged", () => {
  it("counts when it merged at the pinned head", async () => {
    const r = await run({ checks: pass, files: ["README.md"], state: "MERGED" });
    expect(r.result).toMatchObject({ merged: [7], held: [] });
  });
  it("fails when it merged at another head", async () => {
    const r = await run({ checks: pass, files: ["README.md"], state: "MERGED", mergedHead: OLD });
    expect(r.result).toMatchObject({ merged: [], held: [7] });
    expect(r.lines).toContain(`was merged at ${OLD.slice(0, 10)}, not the pinned ${HEAD.slice(0, 10)}`);
  });
  it("fails when a merge whose answer was lost landed at another head", async () => {
    const r = await run({ checks: pass, files: ["README.md"], mergeLost: true, mergedHead: OLD });
    expect(r.result).toMatchObject({ merged: [], held: [7] });
  });
});

describe("--wait-timeout", () => {
  it("times out a required check that never reports, naming it", async () => {
    const r = await run(
      { checks: pass, files: ["README.md"], required: ["ci", "Typecheck"] },
      { waitTimeout: 120, afterSleep: () => {} },
    );
    expect(r.result).toMatchObject({ merged: [], held: [], timedOut: [7] });
    expect(r.lines).toContain("required checks still pending after 2 minutes with no run going: Typecheck (not reported)");
  });
  it("times out a required check that reported but stays pending with no run going", async () => {
    const hung = [...pass, { name: "DCO", bucket: "pending", startedAt: "2026-12-20T10:00:00Z" }];
    const r = await run(
      { checks: hung, files: ["README.md"], required: ["ci", "DCO"] },
      { waitTimeout: 120, afterSleep: () => {} },
    );
    expect(r.result).toMatchObject({ merged: [], held: [], timedOut: [7] });
    expect(r.lines).toContain("required checks still pending after 2 minutes with no run going: DCO");
  });
  it("times out a run queued too long, but not one in progress", async () => {
    const old = new Date(T0 - 120 * MIN).toISOString();
    const queued = await run({ checks: pass, files: ["README.md"], runs: [{ name: "build", status: "queued", createdAt: old }] }, { afterSleep: () => {} });
    expect(queued.result.timedOut).toEqual([7]);
    expect(queued.lines).toContain("runs queued over 90 minutes: build");
    const running = await run(
      { checks: pass, files: ["README.md"], runs: [{ name: "build", status: "in_progress", createdAt: old }] },
      { afterSleep: (fx) => { fx.runs = []; } },
    );
    expect(running.result.merged).toEqual([7]);
  });
  it("is read in minutes", () => {
    expect(parseArgs(["1"]).waitTimeout).toBe(5400);
    expect(parseArgs(["--wait-timeout", "10", "1"]).waitTimeout).toBe(600);
    expect(() => parseArgs(["--wait-timeout", "0", "1"])).toThrow();
  });
});

describe("5. annotation and API surface PRs", () => {
  const files = ["packages/server/src/mcp/tools/a.ts"];
  it("merges with the dated Maintainer review comment from the owner at the pinned head", async () => {
    const comments = [{ author: { login: "kylenesbit" }, body: `Maintainer review (2026-12-20): approved at head ${HEAD.slice(0, 10)}` }];
    const r = await run({ checks: pass, files, comments });
    expect(r.result.merged).toEqual([7]);
  });
  it("holds without it, or with it from another account or at another head", async () => {
    for (const comments of [
      [],
      [{ author: { login: "someone" }, body: `Maintainer review (2026-12-20): approved at head ${HEAD.slice(0, 10)}` }],
      [{ author: { login: "kylenesbit" }, body: `Maintainer review (2026-12-20): approved at head ${OLD.slice(0, 10)}` }],
    ]) {
      const r = await run({ checks: pass, files, comments });
      expect(r.merges).toEqual([]);
      expect(r.lines).toContain(`approved at head ${HEAD.slice(0, 10)}`);
    }
  });
});

describe("6. a failed check is reported, not retried", () => {
  it("holds the PR, names the failed checks and points at ci:flake", async () => {
    const checks = [
      { name: "ci", bucket: "fail", startedAt: "2026-12-20T10:00:00Z" },
      { name: "npx test", bucket: "cancel", startedAt: "2026-12-20T10:00:00Z" },
    ];
    const r = await run({ checks, files: ["README.md"], required: ["ci", "npx test"] });
    expect(r.merges).toEqual([]);
    expect(r.result.held).toEqual([7]);
    expect(r.lines).toContain("required check failed: ci; npx test");
    expect(r.lines).toContain("ci:flake");
    expect(r.sleeps).toEqual([]);
    expect(r.calls.some((c) => c[0] === "run" && c[1] === "rerun")).toBe(false);
  });
});

describe("--base", () => {
  it("refuses a PR into another branch", async () => {
    const r = await run({ checks: pass, files: ["README.md"], base: "release/0.29" });
    expect(r.merges).toEqual([]);
    expect(r.lines).toContain("targets release/0.29, not main");
  });
  it("into release/*, refuses until #2912's marker format lands", async () => {
    const r = await run({ checks: pass, files: ["README.md"], base: "release/0.29" }, { base: "release/0.29" });
    expect(r.merges).toEqual([]);
    expect(r.lines).toContain("#2912");
    expect(r.calls.some((c) => c[0] === "api" && c[2]?.includes("/rules/branches/"))).toBe(false);
  });
});

describe("parseArgs", () => {
  it("reads PR numbers and flags", () => {
    expect(parseArgs(["--dry-run", "1", "2"])).toMatchObject({ dryRun: true, prs: [1, 2] });
    expect(() => parseArgs([])).toThrow();
    expect(() => parseArgs(["x"])).toThrow();
  });
  it("reads --base main or release/<minor> only", () => {
    expect(parseArgs(["1"]).base).toBe("main");
    expect(parseArgs(["--base", "release/0.29", "1"]).base).toBe("release/0.29");
    for (const b of ["develop", "toString", "release/a/b"]) expect(() => parseArgs(["--base", b, "1"])).toThrow("--base");
    expect(() => parseArgs(["--base"])).toThrow();
  });
});

describe("the real CODEOWNERS", () => {
  it("parses and owns its own file", async () => {
    const text = await Bun.file(new URL("../../.github/CODEOWNERS", import.meta.url)).text();
    const real = parseCodeowners(text);
    expect(ownersOf(real, ".github/CODEOWNERS")).toEqual(["@kylenesbit"]);
    expect(ownersOf(real, "README.md")).toBeNull();
  });
});
