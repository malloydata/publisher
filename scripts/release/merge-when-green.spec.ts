// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Specs for scripts/release/merge-when-green.mjs against recorded `gh` JSON:
// a fake `gh` answers from fixtures, so nothing touches the network.

import { describe, expect, it } from "bun:test";
import {
  approvedAtHead,
  checksVerdict,
  coAuthors,
  exceptionLogged,
  isForwardMerge,
  isLanding,
  isTransient,
  LANDING_METHOD,
  LOCAL_CHECKS,
  markerAtHead,
  mergeWhenGreen,
  checksDiff,
  newestMarker,
  nonAuthorApprovers,
  ownersOf,
  parseArgs,
  parseCodeowners,
  securityChecksVerdict,
  securityFiles,
  tipVerdict,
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
  /** Like outage, but the read of the rules still answers: an outage inside one PR's decision. */
  decisionOutage?: number;
  /** The merge call answers 502, and the merge lands anyway. */
  mergeLost?: boolean;
  headRef?: string;
  /** The branch's commits, as "author\tcommitter[\tmessage]" rows. */
  commits?: string[];
  decisions?: string;
  cross?: boolean;
  /** Every check, required or not (the security scans); defaults to `checks` plus passing scans. */
  allChecks?: unknown[];
  /** Logins without write access. */
  readOnly?: string[];
  labels?: string[];
  /** The tree at the head: spec files by path, with their text. */
  repo?: Record<string, string>;
  /** Each file's unified diff, for the review tier. */
  patches?: Record<string, string>;
  removed?: string[];
  /** Files whose diff GitHub omits (large or binary). */
  noPatch?: string[];
  /** The branch watcher's state of the base branch (default green). */
  branch?: Record<string, unknown>;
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
    if (fx.decisionOutage && !(args[0] === "api" && args[2]?.includes("/rules/branches/"))) {
      fx.decisionOutage--;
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
      return tsv((fx.required ?? (args[2].includes("release") ? ["DCO"] : ["ci"])).map((n) => [n]));
    }
    if (args[0] === "api" && args[2]?.includes("/check-runs")) return tsv(fx.checkRuns ?? []);
    if (args[0] === "api" && args[2]?.includes("/actions/runs")) {
      return tsv((fx.runs ?? []).map((r) => [
        r.name, r.path ?? `.github/workflows/${r.name}.yml`, r.status, r.createdAt ?? new Date(T0).toISOString(), r.suite ?? "0",
      ]));
    }
    if (args[0] === "api" && args.some((a) => a.endsWith("/commits"))) {
      // As production's jq emits it: one JSON object per commit.
      const rows = (fx.commits ?? []).map((row) => {
        const [a, c, message = "chore: x"] = row.split("\t");
        return JSON.stringify({ a, c, m: message });
      });
      return { status: 0, stdout: rows.join("\n"), stderr: "" };
    }
    if (args[0] === "api" && args.some((a) => a.endsWith("/permission"))) {
      const who = args.find((a) => a.endsWith("/permission"))!.split("/").at(-2)!;
      return { status: 0, stdout: (fx.readOnly ?? []).includes(who) ? "read\n" : "write\n", stderr: "" };
    }
    if (args[0] === "api" && args.some((a) => a.includes("/contents/"))) {
      return fx.decisions === undefined
        ? { status: 1, stdout: "", stderr: "404" }
        : { status: 0, stdout: fx.decisions, stderr: "" };
    }
    if (args[0] === "api" && args.some((a) => a.endsWith("/files")) && args.some((a) => a.includes("tojson"))) {
      const rows = (fx.files ?? []).map((f) => {
        const [file, previous] = f.split("<-");
        return JSON.stringify({ file, status: fx.removed?.includes(file) ? "removed" : previous ? "renamed" : "modified", patch: fx.noPatch?.includes(file) ? null : (fx.patches?.[file] ?? ""), previous: previous ?? null });
      });
      return { status: 0, stdout: rows.join("\n"), stderr: "" };
    }
    if (args[0] === "api") {
      return fx.filesStatus
        ? { status: fx.filesStatus, stdout: "", stderr: "406" }
        : { status: 0, stdout: (fx.files ?? []).map((f) => (f.includes("<-") ? f.split("<-").join("\t") : `${f}\t`)).join("\n"), stderr: "" };
    }
    if (sub === "checks" && !args.includes("--required")) {
      return { status: 8, stdout: JSON.stringify(fx.allChecks ?? [...(fx.checks ?? []), ...scansPass]), stderr: "" };
    }
    if (sub === "checks") return { status: 8, stdout: JSON.stringify(fx.checks ?? []), stderr: "" };
    if (fields === "headRefOid") return out({ headRefOid: headSequence?.[views++] ?? fx.head ?? HEAD });
    if (fields === "state,headRefOid,baseRefName,headRefName,isCrossRepository") {
      return out({
        isCrossRepository: fx.cross ?? false,
        state: fx.state ?? "OPEN",
        headRefOid: (fx.state === "MERGED" && fx.mergedHead) || (headSequence?.[Math.min(views, headSequence.length - 1)] ?? fx.head ?? HEAD),
        baseRefName: fx.base ?? "main",
        headRefName: fx.headRef ?? "fix/x",
      });
    }
    if (fields === "reviews,comments") return out({ reviews: fx.reviews ?? [], comments: fx.comments ?? [] });
    if (fields === "labels") return out({ labels: (fx.labels ?? []).map((name) => ({ name })) });
    throw new Error(`unexpected gh ${args.join(" ")}`);
  };
  return { gh, merges, calls };
}

const pass = [{ name: "ci", bucket: "pass", startedAt: "2026-12-20T10:00:00Z" }];
const scan = (name: string, bucket = "pass") => ({ name, bucket, startedAt: "2026-12-20T10:00:00Z" });
const scansPass = [
  "Trivy filesystem scan (vulnerabilities)",
  "Trivy config scan (Dockerfiles)",
  "Trivy secret scan",
  "Trivy image scan (built from source, linux/amd64)",
  "Trivy image scan (built from source, linux/arm64)",
  "CodeQL",
].map((n) => scan(n));
const dco = scan("DCO");
const platform = scan("Cross Platform Tests / Platform: (macOS, Windows)");
function fakeRepo(files: Record<string, string> = {}) {
  return {
    exists: (f: string) => f in files,
    read: (f: string) => files[f] ?? "",
    grep: (word: string) => Object.keys(files).filter((f) => files[f].includes(word)),
  };
}

async function run(
  fx: Fixture,
  opts: { dryRun?: boolean; heads?: string[]; base?: string; afterSleep?: (fx: Fixture) => void; waitTimeout?: number } = {},
) {
  const { gh, merges, calls } = fakeGh(fx, opts.heads);
  const lines: string[] = [];
  const sleeps: number[] = [];
  let clock = T0;
  const result = await mergeWhenGreen({
    prs: [7], gh, rules, dryRun: opts.dryRun, base: opts.base ?? (fx.base?.startsWith("release/") ? fx.base : undefined),
    log: (l: string) => lines.push(l),
    now: () => clock, waitTimeout: opts.waitTimeout,
    sleep: async (ms: number) => {
      sleeps.push(ms);
      clock += ms;
      if (sleeps.length > 200) throw new Error("never settled");
      if (opts.afterSleep) opts.afterSleep(fx);
      else fx.checks = pass;
    },
    interval: 1,
    branchState: () => fx.branch ?? { state: "green" },
    repoAt: () => fakeRepo(fx.repo),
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
  it("reads the rules again each round, so a check required mid-wait that fails is not merged past", async () => {
    const r = await run(
      { checks: [{ name: "ci", bucket: "pending" }], files: ["README.md"], required: ["ci"] },
      {
        afterSleep: (fx) => {
          fx.required = ["ci", "Typecheck"];
          fx.checks = [...pass, { name: "Typecheck", bucket: "fail", startedAt: "2026-12-20T11:00:00Z" }];
        },
      },
    );
    expect(r.merges).toEqual([]);
    expect(r.result).toMatchObject({ merged: [], held: [7] });
    expect(r.lines).toContain("required check failed: Typecheck");
    expect(r.calls.filter((c) => c[0] === "api" && c[2]?.includes("/rules/branches/")).length).toBe(2);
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
        if (round === 1) f.decisionOutage = 1;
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
  it("fails when it merged into another base", async () => {
    const r = await run({ checks: pass, files: ["README.md"], state: "MERGED", base: "release/0.29" }, { base: "main" });
    expect(r.result).toMatchObject({ merged: [], held: [7] });
    expect(r.lines).toContain("was merged into release/0.29, not main");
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
    const r = await run({ checks: pass, files: ["README.md"], base: "release/0.29" }, { base: "main" });
    expect(r.merges).toEqual([]);
    expect(r.lines).toContain("targets release/0.29, not main");
  });
});

const SHORT = HEAD.slice(0, 10);
const member = (body: string, authorAssociation = "OWNER") => ({
  author: { login: "kylenesbit" }, authorAssociation, body,
});
const ALWAYS_PASS = "drift=pass,typecheck=pass,lint=pass";
const reviewed = member(`Review done.\n<!-- review: pass @${SHORT} tier: medium checks: ${ALWAYS_PASS} -->`);
const reviewedAt = (tier: string, specs: string[] = []) =>
  member(
    `<!-- review: pass @${SHORT} tier: ${tier} checks: ${[ALWAYS_PASS, ...specs.map((x) => `spec:${x}=pass`)].join(",")} -->`,
  );
const secReviewed = member(`<!-- security-review: pass @${SHORT} -->`);

describe("markerAtHead", () => {
  it("takes a member's pass naming the head", () => {
    expect(markerAtHead({ kind: "review", head: HEAD, comments: [reviewed] })).toBe(true);
  });
  it("refuses an old head, a short sha, a non-member, or another kind", () => {
    for (const c of [
      member(`<!-- review: pass @${OLD.slice(0, 10)} -->`),
      member(`<!-- review: pass @${HEAD.slice(0, 7)} -->`),
      member(`<!-- review: pass @${SHORT} -->`, "NONE"),
      member(`<!-- review: pass @${SHORT} -->`, "CONTRIBUTOR"),
    ]) {
      expect(markerAtHead({ kind: "review", head: HEAD, comments: [c] })).toBe(false);
    }
    expect(markerAtHead({ kind: "review", head: HEAD, comments: [secReviewed] })).toBe(false);
    expect(markerAtHead({ kind: "security-review", head: HEAD, comments: [reviewed] })).toBe(false);
  });
  it("reads the result block a review marker carries", () => {
    expect(newestMarker({ kind: "review", head: HEAD, comments: [reviewed] })).toEqual({
      verdict: "pass", tier: "medium", checks: LOCAL_CHECKS,
      results: { drift: "pass", typecheck: "pass", lint: "pass" },
    });
    const partial = newestMarker({
      kind: "review", head: HEAD,
      comments: [member(`<!-- review: pass @${SHORT} checks: drift=pass, lint=fail,\n spec:a/b.spec.ts=pass -->`)],
    });
    expect(checksDiff(partial, [...LOCAL_CHECKS, "spec:c/d.spec.ts"])).toEqual({
      missing: ["typecheck", "spec:c/d.spec.ts"], extra: ["spec:a/b.spec.ts"], failed: ["lint"],
    });
    const bare = newestMarker({ kind: "review", head: HEAD, comments: [member(`<!-- review: pass @${SHORT} -->`)] });
    expect(bare).toEqual({ verdict: "pass", checks: [], results: {} });
    expect(checksDiff(bare).missing).toEqual(LOCAL_CHECKS);
  });
  it("lets a later fail at the head void an earlier pass", () => {
    const fail = member(`<!-- security-review: fail @${SHORT} -->`);
    expect(markerAtHead({ kind: "security-review", head: HEAD, comments: [secReviewed, fail] })).toBe(false);
    expect(markerAtHead({ kind: "security-review", head: HEAD, comments: [fail, secReviewed] })).toBe(true);
  });
});

describe("securityFiles", () => {
  it("picks the listed paths only", () => {
    expect(securityFiles([
      "packages/server/src/service/governance/authorize.ts",
      "packages/server/src/storage/migrations/0028_settings_and_secrets.ts",
      ".github/workflows/build.yml",
      "scripts/release/train.mjs",
      "packages/server/src/redaction.ts",
      "packages/server/src/service/query/query.ts",
      "packages/server/src/query/q.ts",
      "scripts/dev/pre-push.sh",
    ])).toEqual([
      "packages/server/src/service/governance/authorize.ts",
      "packages/server/src/storage/migrations/0028_settings_and_secrets.ts",
      ".github/workflows/build.yml",
      "scripts/release/train.mjs",
      "packages/server/src/redaction.ts",
    ]);
  });
});

describe("landing helpers", () => {
  it("names a forward merge", () => {
    const same = { isCrossRepository: false };
    expect(isForwardMerge({ ...same, baseRefName: "release/0.29", headRefName: "main" })).toBe(true);
    expect(isForwardMerge({ ...same, baseRefName: "release/0.29", headRefName: "forward/0.29-0.28.4" })).toBe(true);
    expect(isForwardMerge({ ...same, baseRefName: "release/0.29", headRefName: "feat/x" })).toBe(false);
    expect(isForwardMerge({ ...same, baseRefName: "main", headRefName: "forward/x" })).toBe(false);
    expect(isForwardMerge({ isCrossRepository: true, baseRefName: "release/0.29", headRefName: "main" })).toBe(false);
    expect(isLanding({ ...same, baseRefName: "main", headRefName: "release/0.29" })).toBe(true);
    expect(isLanding({ ...same, baseRefName: "main", headRefName: "release/foo" })).toBe(false);
    expect(isLanding({ isCrossRepository: true, baseRefName: "main", headRefName: "release/0.29" })).toBe(false);
  });
  it("counts only a member's approval at the head who wrote no commit", () => {
    const r = (who: string, oid = HEAD, state = "APPROVED", authorAssociation = "MEMBER") => ({
      author: { login: who }, state, commit: { oid }, authorAssociation,
    });
    const authors = new Set(["kylenesbit"]);
    expect(nonAuthorApprovers({ head: HEAD, authors, reviews: [r("kylenesbit"), r("ada")] })).toEqual(["ada"]);
    expect(nonAuthorApprovers({ head: HEAD, authors, reviews: [r("ada", OLD)] })).toEqual([]);
    expect(nonAuthorApprovers({ head: HEAD, authors, reviews: [r("ada", HEAD, "APPROVED", "NONE")] })).toEqual([]);
    expect(nonAuthorApprovers({ head: HEAD, authors, reviews: [r("ada"), r("ada", HEAD, "CHANGES_REQUESTED")] })).toEqual([]);
  });
  it("reads co-authors' logins from noreply addresses", () => {
    expect(coAuthors("fix\n\nCo-authored-by: Ada <123+ada@users.noreply.github.com>\nCo-Authored-By: Claude <noreply@anthropic.com>"))
      .toEqual({ logins: ["ada"], unknown: false });
    expect(coAuthors("fix\n\nCo-authored-by: Bob <bob@example.com>")).toEqual({ logins: [], unknown: true });
  });
  it("needs every security scan reported and passing", () => {
    expect(securityChecksVerdict(scansPass).state).toBe("pass");
    // A skipped scan is no pass, even when an older run of it passed.
    const skipped = scansPass.map((c) =>
      c.name === "CodeQL" ? { ...c, bucket: "skipping", startedAt: "2099-01-01T00:00:00Z" } : c,
    );
    expect(securityChecksVerdict([...scansPass, ...skipped.filter((c) => c.name === "CodeQL")])).toMatchObject({
      state: "pending", names: ["CodeQL (skipped)"],
    });
    // GitHub's zero start time on a skipped check still makes it the newest.
    const zero = { ...scansPass.find((c) => c.name === "CodeQL")!, bucket: "skipping", startedAt: "0001-01-01T00:00:00Z" };
    expect(securityChecksVerdict([...scansPass, zero])).toMatchObject({ state: "pending", names: ["CodeQL (skipped)"] });
    expect(securityChecksVerdict(scansPass.filter((c) => c.name !== "CodeQL"))).toMatchObject({
      state: "pending", names: ["CodeQL (not reported)"],
    });
    expect(securityChecksVerdict([...scansPass.slice(1), scan(scansPass[0].name, "fail")]).state).toBe("fail");
    expect(securityChecksVerdict(scansPass.filter((c) => !c.name.startsWith("Trivy image"))).state).toBe("pending");
  });
  it("needs every check on a landing's tip, the scans and the platform roll-up among them", () => {
    expect(tipVerdict([...pass, ...scansPass, platform]).state).toBe("pass");
    expect(tipVerdict([...pass, platform]).state).toBe("pending");
    expect(tipVerdict([...pass, ...scansPass, platform, scan("CodeRabbit", "fail")]).state).toBe("pass");
  });
  it("finds a PR only in the Exceptions log section", () => {
    const doc = "# Decisions\n\n#7 is mentioned here\n\n## Exceptions log\n\n| 2026-12-21 | #2950 | no other engineer |\n\n## Later\n#8\n";
    expect(exceptionLogged(doc, 2950)).toBe(true);
    expect(exceptionLogged(doc, 295)).toBe(false);
    expect(exceptionLogged(doc, 7)).toBe(false);
    expect(exceptionLogged(doc, 8)).toBe(false);
  });
});

describe("mergeWhenGreen into a release branch", () => {
  // No CI on the PR: `checks` (required) is empty, and DCO is the one check.
  const into = { base: "release/0.29", required: ["DCO"], checks: [dco] };
  it("squash-merges with the review marker and no human approval", async () => {
    const r = await run({ ...into, files: ["packages/server/src/service/query/q.ts"], comments: [reviewed] });
    expect(r.merges).toEqual([["pr", "merge", "7", "--squash", "--admin", "--match-head-commit", HEAD]]);
  });
  it("ignores CODEOWNERS on a release branch", async () => {
    // api-doc.yaml is code-owned on main; here it makes the PR high tier, not an owner's approval.
    const r = await run({
      ...into, files: ["packages/server/src/query/q.ts", "api-doc.yaml"], comments: [reviewedAt("high"), secReviewed],
    });
    expect(r.result.merged).toEqual([7]);
  });
  it("holds a PR with no review marker", async () => {
    const r = await run({ ...into, files: ["README.md"] });
    expect(r.merges).toEqual([]);
    expect(r.lines).toContain(`<!-- review: pass @${SHORT} tier: low checks: ${ALWAYS_PASS} -->`);
    expect(r.lines).toContain("no agent review");
  });
  it("holds a review marker that does not record the reviewer's clean local run", async () => {
    const bare = await run({ ...into, files: ["README.md"], comments: [member(`<!-- review: pass @${SHORT} tier: low -->`)] });
    expect(bare.merges).toEqual([]);
    expect(bare.lines).toContain("lacks drift, typecheck, lint");
    const partial = await run({
      ...into, files: ["README.md"], comments: [member(`<!-- review: pass @${SHORT} tier: low checks: drift=pass,typecheck=pass -->`)],
    });
    expect(partial.merges).toEqual([]);
    expect(partial.lines).toContain("lacks lint");
    const failed = await run({
      ...into, files: ["README.md"], comments: [reviewed, member(`<!-- review: fail @${SHORT} checks: ${ALWAYS_PASS} -->`)],
    });
    expect(failed.merges).toEqual([]);
  });
  it("needs no CI on the PR but DCO, and waits for or refuses DCO", async () => {
    const ok = await run({ ...into, files: ["README.md"], comments: [reviewed], checks: [dco, { name: "npx test", bucket: "fail", startedAt: "x" }] });
    expect(ok.result.merged).toEqual([7]);
    const failed = await run({ ...into, files: ["README.md"], comments: [reviewed], checks: [scan("DCO", "fail")] });
    expect(failed.merges).toEqual([]);
    expect(failed.lines).toContain("required check failed: DCO");
    const waiting = await run({ ...into, files: ["README.md"], comments: [reviewed], checks: [] }, { dryRun: true });
    expect(waiting.lines).toContain("DCO (not reported)");
  });
  it("holds merges while the branch is red, then resumes once it is green", async () => {
    const red = { state: "red", redAt: "2026-12-20T10:00:00Z", culprit: { sha: OLD, pr: 41 } };
    const held = await run({ ...into, files: ["README.md"], comments: [reviewed], branch: red }, { dryRun: true });
    expect(held.merges).toEqual([]);
    expect(held.lines).toContain("merges held until it is green");
    expect(held.lines).toContain("#41");
    // Held, polled again, merged once the watcher reads green.
    const fx = { ...into, files: ["README.md"], comments: [reviewed] };
    const { gh, merges } = fakeGh(fx);
    const states = [red, red, { state: "green" }];
    const lines: string[] = [];
    const result = await mergeWhenGreen({
      prs: [7], gh, rules, base: "release/0.29", log: (l: string) => lines.push(l), sleep: async () => { states.shift(); }, interval: 0,
      branchState: () => states[0], repoAt: () => fakeRepo(),
    });
    expect(result.merged).toEqual([7]);
    expect(merges).toHaveLength(1);
    expect(lines.filter((l) => l.includes("waiting"))).toHaveLength(2);
  });
  it("merges a branch-fix PR or a forward merge into a red branch", async () => {
    const red = { state: "red", redAt: "2026-12-20T10:00:00Z", culprit: { sha: OLD, pr: 41 } };
    const fix = await run({ ...into, files: ["README.md"], comments: [reviewed], branch: red, labels: ["branch-fix"] });
    expect(fix.result.merged).toEqual([7]);
    const forward = await run({ ...into, headRef: "main", files: ["README.md"], comments: [reviewed], branch: red });
    expect(forward.merges[0][3]).toBe("--merge");
  });
  it("reads a malformed or differently written fail as a fail", () => {
    for (const body of [
      `<!-- review: fail @${SHORT} majors: 2 -->`,
      `<!-- review: fail @${SHORT} checks: drift (typecheck failed) -->`,
      `<!-- review: FAIL @${SHORT} -->`,
      `<!-- review: fail @${SHORT.toUpperCase()} -->`,
      `<!-- review: pass @${SHORT} checks: drift=pass, typecheck=pass; lint=pass -->`,
      `<!-- review: pass @${SHORT} local-checks: drift,typecheck,lint,targeted -->`,
    ]) {
      expect(markerAtHead({ kind: "review", head: HEAD, comments: [reviewed, member(body)] })).toBe(false);
    }
  });
  it("refuses a marker that claims a lower tier than the diff needs", async () => {
    const code = await run({ ...into, files: ["packages/server/src/service/query/q.ts"], comments: [reviewedAt("low")] });
    expect(code.merges).toEqual([]);
    expect(code.lines).toContain("claims low, the diff needs medium");
    const docs = await run({
      ...into, files: ["docs/x.md", "packages/sdk/src/a.spec.ts"],
      comments: [reviewedAt("low", ["packages/sdk/src/a.spec.ts"])],
    });
    expect(docs.result.merged).toEqual([7]);
  });
  it("refuses a result block whose checks differ from the ones derived at the pinned sha", async () => {
    const fx = {
      ...into,
      files: ["packages/server/src/service/query/q.ts"],
      repo: {
        "packages/server/src/service/query/q.spec.ts": 'import { q } from "./q";',
        "packages/server/src/service/run.spec.ts": 'import { q } from "./query/q.js";',
        "packages/server/src/service/other.spec.ts": 'import { qq } from "./query/qq";',
      },
    };
    const specs = ["packages/server/src/service/query/q.spec.ts", "packages/server/src/service/run.spec.ts"];
    const lacking = await run({ ...fx, comments: [reviewedAt("medium", specs.slice(0, 1))] });
    expect(lacking.merges).toEqual([]);
    expect(lacking.lines).toContain("lacks spec:packages/server/src/service/run.spec.ts");
    const extra = await run({ ...fx, comments: [reviewedAt("medium", [...specs, "packages/server/src/service/other.spec.ts"])] });
    expect(extra.lines).toContain("which the diff does not derive");
    const failing = await run({
      ...fx,
      comments: [member(`<!-- review: pass @${SHORT} tier: medium checks: ${ALWAYS_PASS},spec:${specs[0]}=pass,spec:${specs[1]}=fail -->`)],
    });
    expect(failing.lines).toContain("as not passed");
    const ok = await run({ ...fx, comments: [reviewedAt("medium", specs)] });
    expect(ok.result.merged).toEqual([7]);
  });
  it("needs a high-tier review and the security review for a migration or workflow", async () => {
    for (const file of ["packages/server/src/storage/migrations/0040_x.ts", ".github/workflows/build.yml"]) {
      const medium = await run({ ...into, files: [file], comments: [reviewed, secReviewed] });
      expect(medium.merges).toEqual([]);
      const noSec = await run({ ...into, files: [file], comments: [reviewedAt("high")] });
      expect(noSec.merges).toEqual([]);
      expect(noSec.lines).toContain("security-review: pass");
      const ok = await run({ ...into, files: [file], comments: [reviewedAt("high"), secReviewed] });
      expect(ok.result.merged).toEqual([7]);
    }
  });
  it("reads a file GitHub shows no diff for as high tier", async () => {
    const r = await run({ ...into, files: ["docs/big.md"], noPatch: ["docs/big.md"], comments: [reviewedAt("low")] });
    expect(r.merges).toEqual([]);
    expect(r.lines).toContain("the diff needs high");
  });
  it("upgrades a tests-only diff that deletes a test", async () => {
    const r = await run({
      ...into, files: ["packages/sdk/src/a.spec.ts"], removed: ["packages/sdk/src/a.spec.ts"], comments: [reviewedAt("low")],
    });
    expect(r.lines).toContain("claims low, the diff needs medium");
  });
  it("holds a security-path PR until the security review passes at the head", async () => {
    const files = ["packages/server/src/service/governance/given.ts"];
    const held = await run({ ...into, files, comments: [reviewed] });
    expect(held.merges).toEqual([]);
    expect(held.lines).toContain("security-review: pass");
    expect(held.lines).toContain("given.ts");
    const ok = await run({ ...into, files, comments: [reviewedAt("high"), secReviewed] });
    expect(ok.result.merged).toEqual([7]);
  });
  it("catches a rename out of a security path", async () => {
    const r = await run({ ...into, files: ["notes/x.ts<-packages/server/src/redaction.ts"], comments: [reviewed] });
    expect(r.merges).toEqual([]);
  });
  it("ignores a marker from a member without write access, or a hidden one", async () => {
    const r = await run({ ...into, files: ["README.md"], comments: [reviewed], readOnly: ["kylenesbit"] });
    expect(r.merges).toEqual([]);
    const hidden = await run({ ...into, files: ["README.md"], comments: [{ ...reviewed, isMinimized: true }] });
    expect(hidden.merges).toEqual([]);
  });
  it("squashes a fork's branch named like a forward merge", async () => {
    const r = await run({ ...into, cross: true, headRef: "main", files: ["README.md"], comments: [reviewed] });
    expect(r.merges[0][3]).toBe("--squash");
  });
  it("merges a forward merge with a merge commit", async () => {
    const r = await run({ ...into, headRef: "forward/0.29-0.28.4", files: ["README.md"], comments: [reviewed] });
    expect(r.merges[0][3]).toBe("--merge");
  });
});

describe("mergeWhenGreen landing a release branch on main", () => {
  const tipGreen = [...pass, ...scansPass, platform];
  const landing = { base: "main", headRef: "release/0.29", checks: pass, allChecks: tipGreen, files: ["api-doc.yaml"] };
  const approve = (who: string, authorAssociation = "MEMBER") => ({
    author: { login: who }, state: "APPROVED", commit: { oid: HEAD }, authorAssociation,
  });
  const maintainerOk = member(`Maintainer review (2026-12-21): approved at head ${SHORT}`);
  it("lands with a merge commit when a non-author approves the head", async () => {
    const r = await run({ ...landing, commits: ["kylenesbit\tweb-flow"], reviews: [approve("ada")] });
    expect(LANDING_METHOD).toBe("merge");
    expect(r.merges).toEqual([["pr", "merge", "7", "--merge", "--admin", "--match-head-commit", HEAD]]);
  });
  it("needs the branch green at its tip, the nightly platform suites included", async () => {
    const commits = ["kylenesbit\tweb-flow"];
    const noNightly = await run(
      { ...landing, commits, reviews: [approve("ada")], allChecks: [...pass, ...scansPass] }, { dryRun: true },
    );
    expect(noNightly.lines).toContain("Platform: (macOS, Windows) (not reported)");
    expect(noNightly.lines).toContain("gh workflow run cross-platform-nightly.yml --ref release/0.29");
    const red = await run({ ...landing, commits, reviews: [approve("ada")], allChecks: [...tipGreen, scan("npx test", "fail")] });
    expect(red.merges).toEqual([]);
    expect(red.lines).toContain("is not green");
    const quarantine = scan("Cross Platform Tests / Linux: quarantined tests (not required)", "fail");
    const ok = await run({ ...landing, commits, reviews: [approve("ada")], allChecks: [...tipGreen, quarantine] });
    expect(ok.result.merged).toEqual([7]);
  });
  it("refuses an approval from someone who wrote a commit on the branch", async () => {
    const r = await run({ ...landing, commits: ["kylenesbit\tweb-flow", "ada\tada"], reviews: [approve("ada")] });
    expect(r.merges).toEqual([]);
    expect(r.lines).toContain("who wrote no commit");
  });
  it("counts a co-author as an author", async () => {
    const commits = ["kylenesbit\tweb-flow\tfeat: x (#9)\n\nCo-authored-by: Ada <1+ada@users.noreply.github.com>"];
    const r = await run({ ...landing, commits, reviews: [approve("ada")] });
    expect(r.merges).toEqual([]);
    const unknown = await run({
      ...landing, commits: ["kylenesbit\tweb-flow\tfeat: x\n\nCo-authored-by: Bob <bob@example.com>"], reviews: [approve("ada")],
    });
    expect(unknown.merges).toEqual([]);
    expect(unknown.lines).toContain("no GitHub login");
  });
  it("refuses an approver without write access", async () => {
    const r = await run({ ...landing, commits: ["kylenesbit\tweb-flow"], reviews: [approve("ada")], readOnly: ["ada"] });
    expect(r.merges).toEqual([]);
  });
  it("sends a fork's release/* branch, or a non-release name, through CODEOWNERS", async () => {
    const fork = await run({ ...landing, files: [".github/CODEOWNERS"], cross: true, commits: ["kylenesbit\tweb-flow"], reviews: [approve("ada")] });
    expect(fork.merges).toEqual([]);
    expect(fork.lines).toContain("code-owned");
    const odd = await run({ ...landing, files: [".github/CODEOWNERS"], headRef: "release/foo", commits: ["kylenesbit\tweb-flow"], reviews: [approve("ada")] });
    expect(odd.lines).toContain("code-owned");
  });
  it("refuses a commit with no GitHub author", async () => {
    const r = await run({ ...landing, commits: ["\tweb-flow"], reviews: [approve("ada")] });
    expect(r.merges).toEqual([]);
    expect(r.lines).toContain("no GitHub author");
  });
  it("takes the maintainer's approval only with the review marker and a logged exception", async () => {
    const commits = ["kylenesbit\tweb-flow"];
    const logged = "## Exceptions log\n| 2026-12-21 | #7 | no other engineer could review |\n";
    const noLog = await run({ ...landing, commits, comments: [maintainerOk, reviewed] });
    expect(noLog.merges).toEqual([]);
    expect(noLog.lines).toContain("logged: no");
    const noMarker = await run({ ...landing, commits, comments: [maintainerOk], decisions: logged });
    expect(noMarker.merges).toEqual([]);
    const ok = await run({ ...landing, commits, comments: [maintainerOk, reviewed], decisions: logged });
    expect(ok.merges[0][3]).toBe("--merge");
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

describe("a release/* PR still requires DCO, re-read each round", () => {
  const into = { base: "release/0.29", files: ["README.md"], comments: [reviewed] };
  const rulesCalls = (calls: string[][]) =>
    calls.filter((c) => c[0] === "api" && c[2] === "repos/{owner}/{repo}/rules/branches/release%2F0.29");
  it("waits for DCO, then merges once it passes", async () => {
    const r = await run({ ...into, checks: [] }, { afterSleep: (fx) => (fx.checks = [dco]) });
    expect(r.lines).toContain("DCO (not reported)");
    expect(r.result.merged).toEqual([7]);
    expect(rulesCalls(r.calls).length).toBe(2);
  });
  it("refuses a release/* PR whose DCO failed", async () => {
    const r = await run({ ...into, checks: [scan("DCO", "fail")] });
    expect(r.merges).toEqual([]);
    expect(r.lines).toContain("required check failed: DCO");
  });
});

describe("main through the merge queue, as the reviewer App", () => {
  const APPS = { PUBLISHER_AGENT_IDENTITY: "apps", PUBLISHER_AGENT_MAIN_MERGE: "queue" };
  const app = (body: string) => ({
    author: { __typename: "Bot", login: "publisher-agent-reviewer", databaseId: 1 }, authorAssociation: "CONTRIBUTOR", body,
  });
  const kyle = (body: string) => ({
    author: { __typename: "User", login: "kylenesbit", databaseId: 148360916 }, authorAssociation: "OWNER", body,
  });
  type Q = {
    comments?: unknown[];
    approve?: number;
    enqueue?: { status: number; stderr?: string };
    /** The queue's answers to each state read, in order; the last repeats. */
    states?: { state: string; headRefOid?: string; isInMergeQueue: boolean }[];
    enqueueOutage?: boolean;
  };
  async function runQueue(fx: Fixture, q: Q = {}, opts: { dryRun?: boolean; env?: Record<string, string>; waitTimeout?: number } = {}) {
    const inner = fakeGh(fx);
    const envs: unknown[] = [];
    const approvals: string[][] = [];
    const enqueues: string[][] = [];
    let reads = 0;
    const gh = (args: string[], o?: { env?: unknown }) => {
      const ok = (stdout: string) => ({ status: 0, stdout, stderr: "" });
      if (args[0] === "api" && args[1] === "graphql" && args.some((a) => a.includes("comments(first"))) {
        return ok((q.comments ?? []).map((c) => JSON.stringify(c)).join("\n"));
      }
      if (args[0] === "api" && args.includes("POST")) {
        envs.push(o?.env);
        approvals.push(args);
        return { status: q.approve ?? 0, stdout: "", stderr: q.approve ? "HTTP 422: Unprocessable" : "" };
      }
      if (args[0] === "pr" && args[1] === "view" && args.includes("id")) return ok("PR_node\n");
      if (args[0] === "pr" && args[1] === "merge") envs.push(o?.env);
      if (args[0] === "api" && args[1] === "graphql" && args.some((a) => a.includes("enqueuePullRequest"))) {
        envs.push(o?.env);
        enqueues.push(args);
        if (q.enqueueOutage) {
          q.enqueueOutage = false;
          return { status: 1, stdout: "", stderr: "HTTP 502: Bad Gateway (https://api.github.com/graphql)" };
        }
        return q.enqueue ? { stdout: "", stderr: "", ...q.enqueue } : ok("QUEUED\n");
      }
      if (args[0] === "api" && args[1] === "graphql" && args.some((a) => a.includes("isInMergeQueue"))) {
        const states = q.states ?? [{ state: "MERGED", isInMergeQueue: false }];
        const s = states[Math.min(reads++, states.length - 1)];
        return ok(JSON.stringify({ headRefOid: HEAD, ...s }));
      }
      return inner.gh(args);
    };
    const lines: string[] = [];
    let clock = T0;
    const result = await mergeWhenGreen({
      prs: [7], gh, rules, dryRun: opts.dryRun, log: (l: string) => lines.push(l),
      base: fx.base ?? "main", now: () => clock, waitTimeout: opts.waitTimeout, interval: 1,
      sleep: async (ms: number) => {
        clock += ms;
      },
      branchState: () => ({ state: "green" }), repoAt: () => fakeRepo(),
      env: opts.env ?? APPS,
      asMerger: (into: string) => ({ GH_TOKEN: `reviewer-for-${into}` }),
    });
    return { result, merges: inner.merges, approvals, enqueues, envs, lines: lines.join("\n") };
  }
  const passMarker = app(`<!-- review: pass @${SHORT} tier: medium -->`);

  it("approves the pinned head as the reviewer App and enqueues it, never --admin", async () => {
    const r = await runQueue({ checks: pass, files: ["README.md"] }, { comments: [passMarker] });
    expect(r.merges).toEqual([]);
    expect(r.approvals).toHaveLength(1);
    expect(r.approvals[0]).toContain(`commit_id=${HEAD}`);
    expect(r.approvals[0]).toContain("event=APPROVE");
    expect(r.enqueues[0]).toContain(`oid=${HEAD}`);
    expect(r.envs).toEqual([{ GH_TOKEN: "reviewer-for-main" }, { GH_TOKEN: "reviewer-for-main" }]);
    expect(r.result.merged).toEqual([7]);
    expect(r.lines).toContain("7 QUEUED at");
  });
  it("waits while the PR is in the queue, then reports the merge", async () => {
    const r = await runQueue({ checks: pass, files: ["README.md"] }, {
      comments: [passMarker],
      states: [{ state: "OPEN", isInMergeQueue: true }, { state: "OPEN", isInMergeQueue: true }, { state: "MERGED", isInMergeQueue: false }],
    });
    expect(r.lines).toContain("in the merge queue");
    expect(r.result.merged).toEqual([7]);
  });
  it("holds a PR the queue dropped", async () => {
    const r = await runQueue({ checks: pass, files: ["README.md"] }, {
      comments: [passMarker], states: [{ state: "OPEN", isInMergeQueue: false }],
    });
    expect(r.result.held).toEqual([7]);
    expect(r.lines).toContain("left the merge queue unmerged");
  });
  it("times out a PR stuck in the queue", async () => {
    const r = await runQueue({ checks: pass, files: ["README.md"] }, {
      comments: [passMarker], states: [{ state: "OPEN", isInMergeQueue: true }],
    }, { waitTimeout: 60 });
    expect(r.result.timedOut).toEqual([7]);
  });
  it("approves nothing without the independent review marker at the head", async () => {
    const r = await runQueue({ checks: pass, files: ["README.md"] }, { comments: [] });
    expect(r.approvals).toEqual([]);
    expect(r.result.held).toEqual([7]);
    expect(r.lines).toContain("needs the independent review marker");
  });
  it("counts no marker from a person who is not a maintainer, or from Kyle's login without his id", async () => {
    const stranger = {
      author: { __typename: "User", login: "someone", databaseId: 5 }, authorAssociation: "MEMBER",
      body: `<!-- review: pass @${SHORT} tier: medium -->`,
    };
    const squatter = {
      author: { __typename: "User", login: "publisher-agent-reviewer", databaseId: 6 }, authorAssociation: "NONE",
      body: `<!-- review: pass @${SHORT} tier: medium -->`,
    };
    const r = await runQueue({ checks: pass, files: ["README.md"] }, { comments: [stranger, squatter] });
    expect(r.approvals).toEqual([]);
    expect(r.result.held).toEqual([7]);
  });
  it("takes a maintainer's marker by user id", async () => {
    const r = await runQueue({ checks: pass, files: ["README.md"] }, { comments: [kyle(`<!-- review: pass @${SHORT} tier: low -->`)] });
    expect(r.result.merged).toEqual([7]);
  });
  it("a later fail marker voids the pass", async () => {
    const r = await runQueue({ checks: pass, files: ["README.md"] }, {
      comments: [passMarker, app(`<!-- review: fail @${SHORT} tier: medium -->`)],
    });
    expect(r.approvals).toEqual([]);
  });
  it("needs the security review on a security path", async () => {
    const files = ["scripts/release/merge-when-green.mjs"];
    const r = await runQueue({ checks: pass, files }, { comments: [app(`<!-- review: pass @${SHORT} tier: high -->`)] });
    expect(r.approvals).toEqual([]);
    expect(r.lines).toContain("security-review: pass");
    const ok = await runQueue({ checks: pass, files }, {
      comments: [app(`<!-- review: pass @${SHORT} tier: high -->`), app(`<!-- security-review: pass @${SHORT} -->`)],
    });
    expect(ok.result.merged).toEqual([7]);
  });
  it("needs the code owner's GitHub review on an owned file; the comment form does not meet the ruleset", async () => {
    const files = ["packages/server/src/mcp/tools/x.ts"];
    const comment = kyle(`Maintainer review (2026-12-21): approved at head ${SHORT}`);
    const high = [app(`<!-- review: pass @${SHORT} tier: high -->`), app(`<!-- security-review: pass @${SHORT} -->`)];
    const r = await runQueue({ checks: pass, files, comments: [comment] }, { comments: high });
    expect(r.approvals).toEqual([]);
    expect(r.lines).toContain("a review is needed");
    const reviews = [{ author: { login: "kylenesbit" }, state: "APPROVED", commit: { oid: HEAD } }];
    const ok = await runQueue({ checks: pass, files, reviews }, { comments: high });
    expect(ok.result.merged).toEqual([7]);
  });
  it("leaves the landing to the maintainer", async () => {
    const r = await runQueue({ checks: pass, files: ["README.md"], headRef: "release/0.29" }, { comments: [passMarker] });
    expect(r.approvals).toEqual([]);
    expect(r.lines).toContain("the maintainer lands it");
  });
  it("holds a PR whose approval or entry GitHub refuses", async () => {
    const r = await runQueue({ checks: pass, files: ["README.md"] }, {
      comments: [passMarker], enqueue: { status: 1, stderr: "GraphQL: Pull request is not mergeable" },
    });
    expect(r.result.held).toEqual([7]);
    expect(r.lines).toContain("merge queue refused: GraphQL: Pull request is not mergeable");
    const a = await runQueue({ checks: pass, files: ["README.md"] }, { comments: [passMarker], approve: 1 });
    expect(a.enqueues).toEqual([]);
    expect(a.result.held).toEqual([7]);
  });
  it("after an unanswered enqueue, reads the queue rather than enqueueing again", async () => {
    const r = await runQueue({ checks: pass, files: ["README.md"] }, { comments: [passMarker], enqueueOutage: true });
    expect(r.enqueues).toHaveLength(1);
    expect(r.result.merged).toEqual([7]);
  });
  it("--dry-run says what it would do and approves nothing", async () => {
    const r = await runQueue({ checks: pass, files: ["README.md"] }, { comments: [passMarker] }, { dryRun: true });
    expect(r.approvals).toEqual([]);
    expect(r.lines).toContain("would approve");
  });
  it("with the switch off, main merges as today, with the maintainer's login and --admin", async () => {
    for (const env of [{}, { PUBLISHER_AGENT_IDENTITY: "apps" }]) {
      const r = await runQueue({ checks: pass, files: ["README.md"] }, {}, { env });
      expect(r.approvals).toEqual([]);
      expect(r.envs).toEqual([env]);
      expect(r.merges).toEqual([["pr", "merge", "7", "--squash", "--admin", "--match-head-commit", HEAD]]);
    }
  });
  it("refuses to start with the queue asked for but the Apps off, or a misspelt value", async () => {
    await expect(runQueue({ checks: pass, files: ["README.md"] }, {}, { env: { PUBLISHER_AGENT_MAIN_MERGE: "queue" } }))
      .rejects.toThrow("needs PUBLISHER_AGENT_IDENTITY=apps");
    await expect(runQueue({ checks: pass, files: ["README.md"] }, {}, { env: { ...APPS, PUBLISHER_AGENT_MAIN_MERGE: "yes" } }))
      .rejects.toThrow('takes "queue" or nothing');
  });
  it("with the Apps on, merges into release/* as the reviewer App", async () => {
    const r = await runQueue(
      { checks: [dco], files: ["README.md"], base: "release/0.29", comments: [member(`<!-- review: pass @${SHORT} tier: low checks: ${ALWAYS_PASS} -->`)] },
      {}, { env: { PUBLISHER_AGENT_IDENTITY: "apps" } },
    );
    expect(r.merges).toHaveLength(1);
    expect(r.envs).toEqual([{ GH_TOKEN: "reviewer-for-release/0.29" }]);
  });
});
