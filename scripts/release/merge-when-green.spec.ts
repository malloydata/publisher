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
  isSyncMerge,
  isLanding,
  isTransient,
  LANDING_METHOD,
  LOCAL_CHECKS,
  markerAtHead,
  methodRefused,
  mergeWhenGreen,
  checksDiff,
  newestMarker,
  rebaseCheck,
  nonAuthorApprovers,
  ownersOf,
  parseArgs,
  parseCodeowners,
  securityChecksVerdict,
  securityFiles,
  syncMergeExtra,
  tipVerdict,
} from "./merge-when-green.mjs";
import { isGitTransient, requiredCheckNames } from "./required-checks.mjs";

const T0 = Date.parse("2026-12-20T12:00:00Z");
const MIN = 60_000;

const HEAD = "a1b2c3d4e5f60718293a4b5c6d7e8f9012345678";
const OLD = "0000000000ffffffffffffffffffffffffffffff";
/** A sync PR's head: a merge of the release branch (P1) and main at MAIN_AT. */
const P1 = "1111111111aaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const MAIN_AT = "2222222222bbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
const SYNC = `sync/0.29-${MAIN_AT.slice(0, 10)}`;
const pureSync = (base = "release/0.29") => ({
  headRef: SYNC, parents: [P1, MAIN_AT], onBranch: { [P1]: [base], [MAIN_AT]: ["main"] },
});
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
  /** The head commit's parents, for a sync merge. */
  parents?: string[];
  /** Which branches each sha is on (the compare API). */
  onBranch?: Record<string, string[]>;
  /** The comments GraphQL returns with author types and ids (the agent Apps' read). */
  gqlComments?: unknown[];
  /** A sync merge head's difference from a clean merge of its parents (syncMergeExtra); default none. */
  mergeExtra?: { file: string; status: string; patch: string | null; previous?: string }[];
  /** The head's commit statuses, newest first. */
  statuses?: { context: string; state: string; creator: { login: string } }[];
  /** classifyRed's answer for a red branch; default unclassified. */
  scope?: Record<string, unknown>;
  /** How many of the base's commits the head lacks (the compare API's behind_by); default 0. */
  behindBy?: number;
  /** The files the base's commits the head lacks touch (compare head...base); null: the read fails. */
  lackedFiles?: string[] | null;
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
    if (args[0] === "pr" && args[1] === "comment") return { status: 0, stdout: "", stderr: "" };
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
    if (args[0] === "api" && args[2]?.includes("/statuses")) {
      return { status: 0, stdout: (fx.statuses ?? []).map((x) => JSON.stringify(x)).join("\n"), stderr: "" };
    }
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
    if (args[0] === "api" && args[1] === "graphql") {
      return { status: 0, stdout: (fx.gqlComments ?? []).map((c) => JSON.stringify(c)).join("\n"), stderr: "" };
    }
    if (args[0] === "api" && /\/commits\/[0-9a-f]{40}$/.test(args[1] ?? "")) {
      return { status: 0, stdout: `${(fx.parents ?? [OLD]).join(" ")}\n`, stderr: "" };
    }
    if (args[0] === "api" && (args[1] ?? "").includes("/compare/") && args.some((a) => a.startsWith("(.files"))) {
      if (fx.lackedFiles === null) return { status: 1, stdout: "", stderr: "HTTP 404: Not Found" };
      const lacked = fx.lackedFiles ?? [];
      return { status: 0, stdout: [String(lacked.length), ...lacked].join("\n") + "\n", stderr: "" };
    }
    if (args[0] === "api" && (args[1] ?? "").includes("/compare/") && args.includes(".behind_by")) {
      return { status: 0, stdout: `${fx.behindBy ?? 0}\n`, stderr: "" };
    }
    if (args[0] === "api" && (args[1] ?? "").includes("/compare/")) {
      const [sha, branch] = args[1].split("/compare/")[1].split("...");
      const on = (fx.onBranch?.[sha] ?? []).includes(decodeURIComponent(branch));
      return { status: 0, stdout: on ? "ahead\n" : "diverged\n", stderr: "" };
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
    if (fields === "comments") return out({ comments: fx.comments ?? [] });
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
    list: () => Object.keys(files),
    grep: (word: string) => Object.keys(files).filter((f) => files[f].includes(word)),
  };
}

async function run(
  fx: Fixture,
  opts: {
    dryRun?: boolean; heads?: string[]; base?: string; afterSleep?: (fx: Fixture) => void; waitTimeout?: number;
    env?: Record<string, string>;
    mergeExtra?: () => unknown;
    redScope?: () => unknown;
    rebaseCheck?: (o: { from: string; head: string; base: string }) => unknown;
  } = {},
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
    mergeExtra: opts.mergeExtra ?? (() => fx.mergeExtra ?? []),
    redScope: opts.redScope ?? (() => fx.scope ?? { classified: false, why: "no failed check is named" }),
    rebaseCheck: opts.rebaseCheck ?? (() => { throw new Error("no rebase check in this spec"); }),
    env: opts.env ?? {},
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

describe("a failed re-read of the rules stops the run without losing it", () => {
  it("an outage on the rules read gives up at --wait-timeout", async () => {
    const r = await run(
      { checks: [{ name: "ci", bucket: "pending" }], files: ["README.md"] },
      { waitTimeout: 600, afterSleep: (fx) => { fx.outage = 1e6; } },
    );
    expect(r.result).toEqual({ merged: [], held: [], timedOut: [7] });
    expect(r.lines).toContain("past the wait timeout");
    expect(r.sleeps.reduce((a, b) => a + b, 0)).toBeLessThan(600_000 + 3_600_000);
  });
  it("an outage on the first read gives up at --wait-timeout too", async () => {
    await expect(run({ checks: pass, files: ["README.md"], outage: 1e6 }, { waitTimeout: 600 })).rejects.toThrow(
      "past the wait timeout",
    );
  });
  it("rules that turn empty mid-run hold the PRs left and return the result", async () => {
    const r = await run(
      { checks: [{ name: "ci", bucket: "pending" }], files: ["README.md"] },
      { afterSleep: (fx) => { fx.required = []; } },
    );
    expect(r.result).toEqual({ merged: [], held: [7], timedOut: [] });
    expect(r.lines).toContain("require no status checks");
    expect(r.merges).toEqual([]);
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

describe("git transport failures", () => {
  const t = (stderr: string) => isGitTransient({ status: 128, stdout: "", stderr });
  it("waits on a network failure or a 5xx", () => {
    for (const stderr of [
      "fatal: unable to access 'https://github.com/x/y/': Could not resolve host: github.com",
      "fatal: unable to access 'https://github.com/x/y/': Failed to connect to github.com port 443",
      "error: RPC failed; HTTP 502 curl 22 The requested URL returned error: 502\nfatal: the remote end hung up unexpectedly",
      "fatal: unable to access 'https://github.com/x/y/': The requested URL returned error: 429",
      "fatal: unable to access 'https://github.com/x/y/': TLS handshake timeout",
      "fatal: unable to access 'https://github.com/x/y/': OpenSSL SSL_read: SSL_ERROR_SYSCALL, errno 54",
      "fetch-pack: unexpected disconnect while reading sideband packet\nfatal: early EOF",
    ]) {
      expect([stderr, t(stderr)]).toEqual([stderr, true]);
    }
  });
  it("fails on the remote's answer, and on a path that merely says TLS", () => {
    for (const stderr of [
      "error: RPC failed; HTTP 400 curl 22 The requested URL returned error: 400\nfatal: the remote end hung up unexpectedly",
      "fatal: unable to access 'https://github.com/x/y/': The requested URL returned error: 403",
      " ! [rejected]        revert/c0ffee1234 -> revert/c0ffee1234 (non-fast-forward)",
      "error: could not revert c0ffee1... packages/server/src/mtls_config.ts: conflict",
      "fatal: couldn't find remote ref refs/heads/gone",
    ]) {
      expect([stderr, t(stderr)]).toEqual([stderr, false]);
    }
    expect(isGitTransient({ status: 0, stdout: "", stderr: "Could not resolve host" })).toBe(false);
  });
});

describe("4. network outages", () => {
  it("recognises DNS failures and 5xx, not ordinary errors", () => {
    expect(isTransient({ status: 1, stdout: "", stderr: "lookup api.github.com: ENOTFOUND" })).toBe(true);
    expect(isTransient({ status: 1, stdout: "", stderr: "HTTP 503: Service Unavailable" })).toBe(true);
    expect(isTransient({ status: 1, stdout: "", stderr: "HTTP 404: Not Found" })).toBe(false);
    expect(isTransient({ status: 1, stdout: "", stderr: "HTTP 403: Must have admin rights to Repository." })).toBe(false);
  });
  it("reads a rate limit as an outage: 429, a 403 for a primary or secondary limit, a Retry-After", () => {
    for (const stderr of [
      "HTTP 429: Too Many Requests",
      "gh: You have exceeded a secondary rate limit. (HTTP 403)",
      "HTTP 403: API rate limit exceeded for user ID 1.",
      "HTTP 403: retry-after: 30",
      "GraphQL: API rate limit exceeded for user ID 1.",
    ]) {
      expect(isTransient({ status: 1, stdout: "", stderr })).toBe(true);
    }
    for (const stderr of [
      "HTTP 422: Validation Failed (retry-after must be a number)",
      "HTTP 404: Not Found; see docs/retry-after.md",
      "HTTP 403: Resource not accessible by integration",
    ]) {
      expect([stderr, isTransient({ status: 1, stdout: "", stderr })]).toEqual([stderr, false]);
    }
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
      results: { drift: "pass", typecheck: "pass", lint: "pass" }, named: SHORT,
    });
    const partial = newestMarker({
      kind: "review", head: HEAD,
      comments: [member(`<!-- review: pass @${SHORT} checks: drift=pass, lint=fail,\n spec:a/b.spec.ts=pass -->`)],
    });
    expect(checksDiff(partial, [...LOCAL_CHECKS, "spec:c/d.spec.ts"])).toEqual({
      missing: ["typecheck", "spec:c/d.spec.ts"], extra: ["spec:a/b.spec.ts"], failed: ["lint"],
    });
    const bare = newestMarker({ kind: "review", head: HEAD, comments: [member(`<!-- review: pass @${SHORT} -->`)] });
    expect(bare).toEqual({ verdict: "pass", checks: [], results: {}, named: SHORT });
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
  it("names a sync merge by branch, base and minor", () => {
    const same = { isCrossRepository: false };
    expect(isSyncMerge({ ...same, baseRefName: "release/0.29", headRefName: SYNC })).toBe(true);
    expect(isSyncMerge({ ...same, baseRefName: "release/0.28.6", headRefName: `sync/0.28.6-${MAIN_AT.slice(0, 10)}` })).toBe(true);
    expect(isSyncMerge({ ...same, baseRefName: "release/0.30", headRefName: SYNC })).toBe(false);
    for (const head of ["main", "forward/0.29-0.28.4", "sync/0.29-main", "feat/x"]) {
      expect(isSyncMerge({ ...same, baseRefName: "release/0.29", headRefName: head })).toBe(false);
    }
    expect(isSyncMerge({ ...same, baseRefName: "main", headRefName: SYNC })).toBe(false);
    expect(isSyncMerge({ isCrossRepository: true, baseRefName: "release/0.29", headRefName: SYNC })).toBe(false);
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
  it("merges a branch-fix PR or a sync merge into a red branch", async () => {
    const red = { state: "red", redAt: "2026-12-20T10:00:00Z", culprit: { sha: OLD, pr: 41 } };
    const fix = await run({ ...into, files: ["README.md"], comments: [reviewed], branch: red, labels: ["branch-fix"] });
    expect(fix.result.merged).toEqual([7]);
    const sync = await run({ ...into, ...pureSync(), files: ["README.md"], comments: [reviewed], branch: red });
    expect(sync.merges[0][3]).toBe("--merge");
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
  it("squashes a fork's branch named like a sync merge", async () => {
    const r = await run({ ...into, ...pureSync(), cross: true, files: ["README.md"], comments: [reviewed] });
    expect(r.merges[0][3]).toBe("--squash");
  });
  it("merges a sync merge with a merge commit", async () => {
    const r = await run({ ...into, ...pureSync(), files: ["README.md"], comments: [reviewed] });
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

describe("sync merges are checked, not named", () => {
  const into = { base: "release/0.29", required: ["DCO"], checks: [dco], files: ["packages/server/src/service/query/q.ts"] };
  const conflictsOnly = member(`<!-- review: pass @${SHORT} checks: ${ALWAYS_PASS} -->`);
  it("merges a pure merge of main as a merge, untiered, into release/0.29 and release/0.28.6", async () => {
    expect((await run({ ...into, ...pureSync(), comments: [conflictsOnly] })).merges[0][3]).toBe("--merge");
    const patchLine = {
      ...into, base: "release/0.28.6", ...pureSync("release/0.28.6"), headRef: `sync/0.28.6-${MAIN_AT.slice(0, 10)}`,
    };
    expect((await run({ ...patchLine, comments: [conflictsOnly] })).merges[0][3]).toBe("--merge");
  });
  it("reviews a sync/ branch that is not a pure merge of its main commit at its tier, and squashes it", async () => {
    for (const shape of [
      { parents: [OLD] }, // an extra commit on top of the merge
      { parents: [P1, OLD], onBranch: { [P1]: ["release/0.29"], [OLD]: ["main"] } }, // not the main sha it names
      { parents: [P1, MAIN_AT], onBranch: { [MAIN_AT]: ["main"] } }, // first parent off the branch
      { parents: [P1, MAIN_AT], onBranch: { [P1]: ["release/0.29"] } }, // second parent off main
      { parents: [P1, MAIN_AT, OLD], onBranch: { [P1]: ["release/0.29"], [MAIN_AT]: ["main"] } },
    ]) {
      const held = await run({ ...into, ...pureSync(), comments: [conflictsOnly], ...shape });
      expect(held.merges).toEqual([]);
      expect(held.lines).toContain(`needs the marker "<!-- review: pass @${SHORT} tier: `);
      const tiered = await run({ ...into, ...pureSync(), comments: [reviewed], ...shape });
      expect(tiered.merges[0][3]).toBe("--squash");
    }
  });
  it("tiers a sync/ branch of another minor", async () => {
    const r = await run({ ...into, base: "release/0.30", ...pureSync("release/0.30"), comments: [conflictsOnly] });
    expect(r.merges).toEqual([]);
    expect(r.lines).toContain(`needs the marker "<!-- review: pass @${SHORT} tier: `);
  });
  it("squashes and gates a sync/ PR into main like any PR", async () => {
    const r = await run({ base: "main", ...pureSync("main"), checks: pass, files: [".github/CODEOWNERS"] }, { base: "main" });
    expect(r.merges).toEqual([]);
    expect(r.lines).toContain("touches code-owned paths");
    const ok = await run({ base: "main", ...pureSync("main"), checks: pass, files: ["README.md"] }, { base: "main" });
    expect(ok.merges[0][3]).toBe("--squash");
  });
  it("no longer exempts main or a forward/ branch by name", async () => {
    for (const headRef of ["main", `forward/0.29-${MAIN_AT.slice(0, 10)}`]) {
      const r = await run({ ...into, ...pureSync(), headRef, comments: [conflictsOnly] });
      expect(r.merges).toEqual([]);
    }
  });
});

describe("review markers with the agent Apps on (PUBLISHER_AGENT_IDENTITY=apps)", () => {
  const into = { base: "release/0.29", required: ["DCO"], checks: [dco], files: ["packages/server/src/service/query/q.ts"] };
  const apps = { env: { PUBLISHER_AGENT_IDENTITY: "apps" } };
  const body = `<!-- review: pass @${SHORT} tier: medium checks: ${ALWAYS_PASS} -->`;
  const by = (author: Record<string, unknown>) => ({ author, authorAssociation: "NONE", body, isMinimized: false });
  it("takes the block from the reviewer App's bot or a maintainer by id", async () => {
    for (const author of [
      { __typename: "Bot", login: "publisher-agent-reviewer", databaseId: 1 },
      { __typename: "User", login: "kylenesbit", databaseId: 148360916 },
    ]) {
      const r = await run({ ...into, gqlComments: [by(author)] }, apps);
      expect(r.result.merged).toEqual([7]);
    }
  });
  it("ignores the block from anyone else, write access or not", async () => {
    for (const author of [
      { __typename: "User", login: "publisher-agent-reviewer", databaseId: 2 },
      { __typename: "Bot", login: "publisher-agent-author", databaseId: 3 },
      { __typename: "User", login: "kylenesbit", databaseId: 4 },
    ]) {
      const r = await run({ ...into, comments: [reviewed], gqlComments: [{ ...by(author), authorAssociation: "OWNER" }] }, apps);
      expect(r.merges).toEqual([]);
      expect(r.lines).toContain("needs the marker");
    }
  });
  it("keeps today's rule with the switch off", async () => {
    const r = await run({ ...into, comments: [reviewed], gqlComments: [] });
    expect(r.result.merged).toEqual([7]);
  });
});

describe("merge commits into main", () => {
  it("are refused unless the decision is a release-branch landing", () => {
    expect(methodRefused("main", { method: "squash" })).toBeNull();
    expect(methodRefused("main", {})).toBeNull();
    expect(methodRefused("main", { method: "merge" })).toContain("only for a release branch's landing");
    expect(methodRefused("main", { method: "rebase" })).toContain("refused");
    expect(methodRefused("main", { method: "merge", landing: true })).toBeNull();
    expect(methodRefused("release/0.29", { method: "merge" })).toBeNull();
  });
  it("a landing still merges as a merge commit; an ordinary PR into main as a squash", async () => {
    const landed = await run({
      base: "main", headRef: "release/0.29", checks: pass, allChecks: [...pass, ...scansPass, scan("Cross Platform Tests / Platform: (macOS, Windows)")],
      files: ["README.md"], commits: ["kylenesbit\tweb-flow"],
      reviews: [{ author: { login: "ada" }, state: "APPROVED", commit: { oid: HEAD }, authorAssociation: "MEMBER" }],
    });
    expect(landed.merges[0][3]).toBe("--merge");
    const plain = await run({ checks: pass, files: ["README.md"] });
    expect(plain.merges[0][3]).toBe("--squash");
  });
});

describe("a sync merge is compared with a clean merge of its parents", () => {
  const into = { base: "release/0.29", required: ["DCO"], checks: [dco], files: ["packages/server/src/service/query/q.ts"] };
  const conflictsOnly = member(`<!-- review: pass @${SHORT} checks: ${ALWAYS_PASS} -->`);
  const evil = [{ file: "packages/server/src/service/query/q.ts", status: "modified", patch: "@@ -1 +1 @@\n-a\n+b" }];
  it("tiers an evil merge (right name and parents, a change of its own in the tree), and still merges it as a merge", async () => {
    const untiered = await run({ ...into, ...pureSync(), mergeExtra: evil, comments: [conflictsOnly] });
    expect(untiered.merges).toEqual([]);
    expect(untiered.lines).toContain(`needs the marker "<!-- review: pass @${SHORT} tier: `);
    const tiered = await run({ ...into, ...pureSync(), mergeExtra: evil, comments: [reviewed] });
    expect(tiered.merges[0][3]).toBe("--merge");
    const dry = await run({ ...into, ...pureSync(), mergeExtra: evil, comments: [reviewed] }, { dryRun: true });
    expect(dry.lines).toContain("would merge (--merge)");
    expect(dry.lines).toContain("its difference from a clean merge at medium tier");
  });
  it("holds an evil merge on a red branch unless it carries branch-fix; a clean one goes in", async () => {
    const branch = { state: "red", redAt: "2026-12-20T00:00:00Z", culprit: { pr: 9 } };
    const held = await run({ ...into, ...pureSync(), mergeExtra: evil, comments: [reviewed], branch }, { dryRun: true });
    expect(held.lines).toContain("merges held until it is green");
    const fix = await run({ ...into, ...pureSync(), mergeExtra: evil, comments: [reviewed], branch, labels: ["branch-fix"] });
    expect(fix.merges[0][3]).toBe("--merge");
    const clean = await run({ ...into, ...pureSync(), comments: [conflictsOnly], branch });
    expect(clean.merges[0][3]).toBe("--merge");
  });
  it("refuses, never merges, when the comparison with a clean merge fails", async () => {
    const r = await run({ ...into, ...pureSync(), comments: [conflictsOnly] }, {
      mergeExtra: () => {
        throw new Error("git merge-tree exited 128: bad object");
      },
    });
    expect(r.merges).toEqual([]);
    expect(r.result.held).toEqual([7]);
    expect(r.lines).toContain("could not compare the sync merge with a clean merge");
  });
  it("merges a resolved conflict as a merge once its difference is reviewed at its tier", async () => {
    const resolution = [{ file: "packages/server/src/service/query/q.ts", status: "modified", patch: "@@ -1,5 +1 @@\n-<<<<<<< x\n-a\n-=======\n-b\n->>>>>>> y\n+ab" }];
    const r = await run({ ...into, ...pureSync(), mergeExtra: resolution, comments: [reviewed] });
    expect(r.merges[0][3]).toBe("--merge");
  });
  it("wants a security review when the difference touches a security path the PR's files do not show", async () => {
    const undone = [{ file: "scripts/release/merge-when-green.mjs", status: "modified", patch: "@@ -1 +1 @@\n-a\n+b" }];
    const r = await run({ ...into, ...pureSync(), mergeExtra: undone, comments: [reviewedAt("high")] });
    expect(r.merges).toEqual([]);
    expect(r.lines).toContain("security paths: scripts/release/merge-when-green.mjs");
    const ok = await run({ ...into, ...pureSync(), mergeExtra: undone, comments: [reviewedAt("high"), secReviewed] });
    expect(ok.merges[0][3]).toBe("--merge");
  });
});

describe("syncMergeExtra, on a real repository", () => {
  const { mkdtempSync, writeFileSync } = require("node:fs") as typeof import("node:fs");
  const { join } = require("node:path") as typeof import("node:path");
  const { tmpdir } = require("node:os") as typeof import("node:os");
  const { spawnSync } = require("node:child_process") as typeof import("node:child_process");
  const dir = mkdtempSync(join(tmpdir(), "sync-merge-"));
  const git = (args: string[]) => spawnSync("git", ["-C", dir, ...args], {
    encoding: "utf8",
    env: { ...process.env, GIT_AUTHOR_NAME: "t", GIT_AUTHOR_EMAIL: "t@t", GIT_COMMITTER_NAME: "t", GIT_COMMITTER_EMAIL: "t@t" },
  });
  const sh = (args: string[]) => {
    const r = git(args);
    if (r.status !== 0) throw new Error(r.stderr);
    return r.stdout.trim();
  };
  const put = (f: string, text: string) => writeFileSync(join(dir, f), text);
  sh(["init", "-q", "-b", "main"]);
  put("a.txt", "a\n");
  put("b.txt", "b\n");
  sh(["add", "."]);
  sh(["commit", "-qm", "base"]);
  sh(["checkout", "-qb", "rel"]);
  put("a.txt", "a on rel\n");
  sh(["commit", "-qam", "rel"]);
  sh(["checkout", "-q", "main"]);
  put("b.txt", "b on main\n");
  sh(["commit", "-qam", "main"]);
  const first = sh(["rev-parse", "rel"]);
  const second = sh(["rev-parse", "main"]);
  const mergeAs = (edit: () => void) => {
    sh(["checkout", "-q", "--detach", first]);
    sh(["merge", "-q", "--no-ff", "--no-edit", second]);
    edit();
    sh(["add", "-A"]);
    sh(["commit", "-q", "--amend", "--no-edit", "--allow-empty"]);
    return sh(["rev-parse", "HEAD"]);
  };
  it("is empty for a clean merge", () => {
    expect(syncMergeExtra({ first, second, head: mergeAs(() => {}), git })).toEqual([]);
  });
  it("names a change of the merge's own", () => {
    const head = mergeAs(() => put("c.txt", "evil\n"));
    expect(syncMergeExtra({ first, second, head, git }).map((f: { file: string; status: string }) => [f.file, f.status]))
      .toEqual([["c.txt", "added"]]);
  });
  it("reads a conflicted merge (merge-tree exit 1) as its resolution, never as an error", () => {
    sh(["checkout", "-q", "--detach", first]);
    put("b.txt", "b on rel\n");
    sh(["commit", "-qam", "rel touches b"]);
    const relB = sh(["rev-parse", "HEAD"]);
    const r = git(["merge", "-q", "--no-ff", "--no-edit", second]);
    expect(r.status).not.toBe(0);
    put("b.txt", "b resolved\n");
    sh(["add", "-A"]);
    sh(["commit", "-q", "--no-edit"]);
    const head = sh(["rev-parse", "HEAD"]);
    const extra = syncMergeExtra({ first: relB, second, head, git });
    expect(extra.map((f: { file: string }) => f.file)).toEqual(["b.txt"]);
    expect(extra[0].patch).toContain("+b resolved");
  });
  it("catches a merge that drops main's side of a file", () => {
    const head = mergeAs(() => put("b.txt", "b\n"));
    const extra = syncMergeExtra({ first, second, head, git });
    expect(extra.map((f: { file: string }) => f.file)).toEqual(["b.txt"]);
    expect(extra[0].patch).toContain("-b on main");
  });
});

describe("a PR into release/* behind its branch", () => {
  const files = ["packages/sdk/src/a.ts"];
  const into = { base: "release/0.29", required: ["DCO"], checks: [dco], files, comments: [reviewed], behindBy: 3 };
  const held = async (fx: Partial<Fixture>, why: string) => {
    const r = await run({ ...into, ...fx });
    expect(r.merges).toEqual([]);
    expect(r.result.held).toEqual([7]);
    expect(r.lines).toContain("rebase onto release/0.29: the head lacks 3 of its commits");
    expect(r.lines).toContain(why);
    return r;
  };
  it("merges behind when what it lacks is disjoint from it", async () => {
    const r = await run({ ...into, lackedFiles: ["packages/server/src/x.ts", "README.md"] });
    expect(r.result.merged).toEqual([7]);
    const compare = r.calls.find((c) => c.some((a) => a.startsWith("(.files")));
    expect(compare?.[1]).toBe(`repos/{owner}/{repo}/compare/${HEAD}...release%2F0.29`);
  });
  it("refuses when those commits touch a file it touches", async () => {
    await held({ lackedFiles: ["packages/sdk/src/a.ts"] }, "touch files it touches (packages/sdk/src/a.ts)");
  });
  it("refuses when those commits touch its package, or its scripts/, .github/ or docs/ unit", async () => {
    await held({ lackedFiles: ["packages/sdk/src/other.ts"] }, "touch its package (packages/sdk/src/other.ts)");
    for (const [mine, theirs] of [["scripts/a.mjs", "scripts/b.mjs"], [".github/a.yml", ".github/b.yml"], ["docs/a.md", "docs/b.md"]]) {
      await held({ files: [mine], lackedFiles: [theirs] }, `touch its package (${theirs})`);
    }
  });
  it("refuses when those commits touch a lockfile", async () => {
    for (const lock of ["bun.lock", "package-lock.json", "packages/server/package.json"]) {
      await held({ lackedFiles: [lock] }, `touch a lockfile (${lock})`);
    }
  });
  it("refuses when those commits touch a security path", async () => {
    await held({ lackedFiles: ["packages/server/src/redaction.ts"] }, "touch a security path (packages/server/src/redaction.ts)");
  });
  it("refuses when those commits touch an input of every spec: scripts/, examples/, a package.json, the root config", async () => {
    for (const f of ["scripts/ci/x.mjs", "examples/storefront/a.malloy", "tsconfig.json"]) {
      await held({ lackedFiles: [f] }, `touch an input of every spec (${f})`);
    }
    await held({ lackedFiles: ["packages/app/package.json"] }, "touch a lockfile (packages/app/package.json)");
  });
  it("refuses when those commits touch a spec its derived checks run", async () => {
    const repo = { "packages/app/a.spec.ts": 'import { a } from "../sdk/src/a";' };
    await held(
      { repo, lackedFiles: ["packages/app/a.spec.ts"], comments: [reviewedAt("medium", ["packages/app/a.spec.ts"])] },
      "touch a spec its checks run (packages/app/a.spec.ts)",
    );
  });
  it("refuses when those commits touch any dependency manifest", async () => {
    for (const lock of ["uv.lock", "packages/skills/pyproject.toml", "bun.lockb"]) {
      await held({ lackedFiles: [lock] }, `touch a lockfile (${lock})`);
    }
  });
  it("refuses a high-tier PR behind its branch, whatever it lacks: it rebases, and its review may carry", async () => {
    await held({ lackedFiles: ["README.md"], comments: [reviewedAt("high"), secReviewed], noPatch: files }, "the PR is high tier");
  });
  it("refuses when the files it lacks cannot be read", async () => {
    await held({ lackedFiles: null }, "the files it lacks could not be read");
  });
  it("merges a PR at the branch's tip without reading what it lacks", async () => {
    const r = await run({ ...into, behindBy: 0, lackedFiles: null });
    expect(r.result.merged).toEqual([7]);
  });
});

describe("a sync merge into release/* must sit on the branch's tip", () => {
  const into = { base: "release/0.29", required: ["DCO"], checks: [dco], files: ["README.md"], comments: [reviewed] };
  it("refuses a sync merge whose first parent is no longer the tip, whatever it lacks", async () => {
    const r = await run({ ...into, ...pureSync(), behindBy: 1, lackedFiles: [] });
    expect(r.merges).toEqual([]);
    expect(r.lines).toContain("rebase onto release/0.29: the head lacks 1 of its commits, and a sync merge must merge onto the branch's tip");
  });
  it("merges a sync merge at the tip", async () => {
    expect((await run({ ...into, ...pureSync(), behindBy: 0 })).merges[0][3]).toBe("--merge");
  });
});

describe("a red branch holds only the PRs it can involve", () => {
  const red = { state: "red", redAt: "2026-12-21T05:53:00Z", culprit: { sha: OLD, pr: 41 } };
  const into = { base: "release/0.29", required: ["DCO"], checks: [dco], branch: red };
  const server = { classified: true, specs: ["src/service/query/q.spec.ts"], osOnly: false, checks: ["Linux: server unit (1/2)"] };
  const tree = {
    "packages/server/src/service/query/q.spec.ts": 'import { q } from "./q";',
    "packages/sdk/src/a.spec.ts": 'import { a } from "./a";',
    "scripts/release/review-cases.spec.ts": "x",
  };
  const sdk = { files: ["packages/sdk/src/a.ts"], repo: tree, comments: [reviewedAt("medium", ["packages/sdk/src/a.spec.ts"])] };
  const heldBy = async (fx: Partial<Fixture>, why: string) => {
    const r = await run({ ...into, ...fx }, { dryRun: true });
    expect(r.merges).toEqual([]);
    expect(r.lines).toContain("would wait");
    expect(r.lines).toContain("merges held until it is green");
    expect(r.lines).toContain(`Held: ${why}`);
    return r;
  };
  it("holds every PR while the red cannot be scoped: no failed spec named, a build or infrastructure failure", async () => {
    await heldBy({ ...sdk, scope: { classified: false, why: "Typecheck names no failed spec" } }, "the red cannot be scoped: Typecheck names no failed spec");
  });
  it("merges a PR in another unit, and says why it was let through", async () => {
    const r = await run({ ...into, ...sdk, scope: server });
    expect(r.result.merged).toEqual([7]);
    expect(r.lines).toContain("release/0.29 is red since 2026-12-21T05:53:00Z (broken by #41), but this PR cannot involve it: it shares no file, unit or derived check with the failing specs (packages/server/src/service/query/q.spec.ts)");
  });
  it("resolves a spec path the test runner gave relative to its package", async () => {
    await heldBy(
      { files: ["packages/server/src/service/other.ts"], repo: tree, comments: [reviewed], scope: server },
      "it touches the failing specs' unit (packages/server/src/service/other.ts)",
    );
  });
  it("holds a PR that touches a failing spec, or whose derived checks run one", async () => {
    await heldBy(
      { files: ["packages/server/src/service/query/q.spec.ts"], repo: tree, comments: [reviewedAt("low", ["packages/server/src/service/query/q.spec.ts"])], scope: server },
      "it touches a failing spec (packages/server/src/service/query/q.spec.ts)",
    );
    const scripts = { ...server, specs: ["scripts/x.spec.ts"] };
    const crossing = { ...tree, "scripts/x.spec.ts": 'import { a } from "../packages/sdk/src/a";' };
    await heldBy(
      { files: ["packages/sdk/src/a.ts"], repo: crossing, comments: [reviewedAt("medium", ["packages/sdk/src/a.spec.ts", "scripts/x.spec.ts"])], scope: scripts },
      "its derived checks run a failing spec (scripts/x.spec.ts)",
    );
  });
  it("holds a PR that touches a root file every suite reads, but not a root doc", async () => {
    await heldBy({ files: ["tsconfig.json"], repo: tree, comments: [reviewed], scope: server }, "it touches a root file every suite reads (tsconfig.json)");
    const doc = await run({ ...into, files: ["README.md"], repo: tree, comments: [reviewed], scope: server });
    expect(doc.result.merged).toEqual([7]);
  });
  it("holds a high-tier PR on any red, even one it cannot involve", async () => {
    await heldBy(
      { files: [".github/workflows/x.yml"], repo: tree, comments: [reviewedAt("high"), secReviewed], scope: server },
      "the PR is high tier, and a high-tier PR is held on any red",
    );
  });
  it("holds every PR when a failing spec is not in its tree", async () => {
    await heldBy({ ...sdk, scope: { ...server, specs: ["src/gone.spec.ts"] } }, "the red names src/gone.spec.ts, which the PR's tree does not hold");
  });
  it("lets an OS-only red hold only a PR that touches a path- or OS-sensitive file", async () => {
    const windows = {
      classified: true, specs: ["src/service/query/q.spec.ts"], osOnly: true,
      checks: ["Cross Platform Tests / Platform: (windows-latest) server (2/4)"],
    };
    const plain = { ...tree, "packages/server/src/service/query/r.ts": "export const r = 1;" };
    const quiet = await run({ ...into, files: ["packages/server/src/service/query/r.ts"], repo: plain, comments: [reviewed], scope: windows });
    expect(quiet.result.merged).toEqual([7]);
    expect(quiet.lines).toContain("the red is macOS or Windows only (Cross Platform Tests / Platform: (windows-latest) server (2/4)), and the PR touches no path- or OS-sensitive file");
    const pathy = { ...tree, "packages/server/src/service/query/r.ts": 'import path from "node:path";\nexport const r = path.join("a", "b");' };
    await heldBy(
      { files: ["packages/server/src/service/query/r.ts"], repo: pathy, comments: [reviewed], scope: windows },
      "the red is macOS or Windows only (Cross Platform Tests / Platform: (windows-latest) server (2/4)), the PR touches OS-sensitive files (packages/server/src/service/query/r.ts), and it touches the failing specs' unit",
    );
  });
  it("holds a PR that edits a failing spec on an OS-only red, whatever the matcher says", async () => {
    const windows = {
      classified: true, specs: ["src/service/query/q.spec.ts"], osOnly: true,
      checks: ["Cross Platform Tests / Platform: (windows-latest) server (2/4)"],
    };
    await heldBy(
      { files: ["packages/server/src/service/query/q.spec.ts"], repo: tree, comments: [reviewedAt("low", ["packages/server/src/service/query/q.spec.ts"])], scope: windows },
      "the red is macOS or Windows only (Cross Platform Tests / Platform: (windows-latest) server (2/4)), and it touches a failing spec (packages/server/src/service/query/q.spec.ts)",
    );
  });
  it("lets the 0.28.6 Windows-only scripts red through to a server PR", async () => {
    const crlf = {
      classified: true, specs: ["scripts/release/review-cases.spec.ts"], osOnly: true,
      checks: ["Cross Platform Tests / Platform: (windows-latest) SDK, Console, skills, examples, scripts, CLI"],
    };
    const pathy = { ...tree, "packages/server/src/service/query/r.ts": 'import fs from "node:fs";' };
    const r = await run({ ...into, files: ["packages/server/src/service/query/r.ts"], repo: pathy, comments: [reviewed], scope: crlf });
    expect(r.result.merged).toEqual([7]);
    expect(r.lines).toContain("none shares a file, unit or derived check with the failing specs (scripts/release/review-cases.spec.ts)");
    await heldBy({ files: ["scripts/release/other.mjs"], repo: tree, comments: [reviewed], scope: crlf }, "the red is macOS or Windows only");
  });
  it("still merges a branch-fix PR or a clean sync merge on an unscoped red", async () => {
    const fix = await run({ ...into, ...sdk, labels: ["branch-fix"] });
    expect(fix.result.merged).toEqual([7]);
    const sync = await run({ ...into, ...pureSync(), files: ["README.md"], comments: [reviewed] });
    expect(sync.merges[0][3]).toBe("--merge");
  });
});

describe("a clean sync merge the workflow checked merges with no marker", () => {
  const into = { base: "release/0.29", required: ["DCO"], checks: [dco], files: ["README.md"] };
  const evidence = (state = "success", login = "malloy-publisher-ci-evidence[bot]") => ({
    context: "publisher/sync-checks", state, creator: { login },
  });
  it("takes the CI evidence App's publisher/sync-checks in place of the review marker, and merges it as a merge commit", async () => {
    const r = await run({ ...into, ...pureSync(), statuses: [evidence()] });
    expect(r.merges[0][3]).toBe("--merge");
    expect(r.lines).toContain("its checks passed on its tree (publisher/sync-checks from malloy-publisher-ci-evidence[bot])");
  });
  it("merges it while the branch is red, so a fix on main reaches a red branch", async () => {
    const red = { state: "red", redAt: "2026-12-21T05:53:00Z", culprit: { sha: OLD, pr: 41 } };
    const r = await run({ ...into, ...pureSync(), statuses: [evidence()], branch: red });
    expect(r.result.merged).toEqual([7]);
  });
  it("counts the status only from the evidence App, only passed, and only the newest", async () => {
    for (const statuses of [[evidence("success", "kylenesbit")], [evidence("failure")], [evidence("failure"), evidence()], []]) {
      const r = await run({ ...into, ...pureSync(), statuses }, { dryRun: true });
      expect(r.merges).toEqual([]);
      expect(r.lines).toContain("or publisher/sync-checks passed from malloy-publisher-ci-evidence[bot]");
    }
  });
  it("still needs the security review when the sync brings a security path, attested or not", async () => {
    const secure = { ...into, ...pureSync(), files: ["README.md", "packages/server/src/redaction.ts"], statuses: [evidence()] };
    const held = await run(secure);
    expect(held.merges).toEqual([]);
    expect(held.lines).toContain(`an agent security review marker "<!-- security-review: pass @${SHORT} -->" (security paths: packages/server/src/redaction.ts)`);
    const reviewed = await run({ ...secure, comments: [member(`<!-- security-review: pass @${SHORT} -->`)] });
    expect(reviewed.merges[0][3]).toBe("--merge");
  });
  it("lets a marker decide when there is one: a fail at the head is not outvoted by the status", async () => {
    const r = await run({ ...into, ...pureSync(), statuses: [evidence()], comments: [member(`<!-- review: fail @${SHORT} -->`)] });
    expect(r.merges).toEqual([]);
  });
  it("never stands in for the review of a sync with a difference from a clean merge, or of any other PR", async () => {
    const evil = await run(
      { ...into, ...pureSync(), statuses: [evidence()] },
      { mergeExtra: () => [{ file: "packages/server/src/a.ts", status: "modified", patch: "@@ -1 +1 @@\n-a\n+b" }] },
    );
    expect(evil.merges).toEqual([]);
    const plain = await run({ ...into, statuses: [evidence()] });
    expect(plain.merges).toEqual([]);
  });
});

describe("a review carried across a clean rebase", () => {
  // The PR was reviewed at OLD, then rebased onto release/0.29 to HEAD.
  const OLD_SHORT = OLD.slice(0, 10);
  const at = (sha: string, body: string) => member(body.replaceAll(SHORT, sha));
  const reviewedOld = at(OLD, `<!-- review: pass @${SHORT} tier: medium checks: ${ALWAYS_PASS} -->`);
  const rerun = member(`<!-- review: pass @${HEAD} checks: ${ALWAYS_PASS} -->`);
  const into = { base: "release/0.29", required: ["DCO"], checks: [dco], files: ["packages/sdk/src/a.ts"], comments: [reviewedOld, rerun] };
  const clean = { samePatch: true, gained: ["packages/server/src/x.ts", "packages/server/src/redaction.ts", "README.md"] };
  const asked: unknown[] = [];
  const rebaseCheck = (r: unknown) => (o: unknown) => {
    asked.push(o);
    return r;
  };
  const heldWith = async (fx: Partial<Fixture>, r: unknown, why: string) => {
    const out = await run({ ...into, ...fx }, { rebaseCheck: rebaseCheck(r) });
    expect(out.merges).toEqual([]);
    expect(out.lines).toContain(why);
    return out;
  };
  it("merges on the earlier head's marker with the always-checks rerun here, and records it on the PR", async () => {
    asked.length = 0;
    const r = await run(into, { rebaseCheck: rebaseCheck(clean) });
    expect(r.result.merged).toEqual([7]);
    expect(asked).toEqual([{ from: OLD, head: HEAD, base: "release/0.29" }]);
    expect(r.lines).toContain(`review carried from ${OLD_SHORT} across a clean rebase`);
    expect(r.lines).toContain("drift, typecheck and lint rerun at this head");
    const note = r.calls.find((c) => c[0] === "pr" && c[1] === "comment");
    expect(note?.join(" ")).toContain(`Merged at ${HEAD}: review carried from ${OLD} across a clean rebase.`);
    expect(note?.join(" ")).toContain("This note is not evidence");
  });
  it("reads nothing from a comment that says a review was carried: a forged one changes no decision", async () => {
    const forged = member(`<!-- carried: review @${HEAD} from @${OLD} -->\nMerged at ${HEAD}: review carried from ${OLD} across a clean rebase.`);
    for (const [comments, r] of [
      [[forged, reviewedOld, rerun], { ...clean, samePatch: false }],
      [[forged, rerun], clean],
      [[forged, reviewedOld], clean],
    ] as const) {
      const out = await run({ ...into, comments: [...comments] }, { rebaseCheck: rebaseCheck(r) });
      expect(out.merges).toEqual([]);
      const without = await run({ ...into, comments: comments.filter((c) => c !== forged) }, { rebaseCheck: rebaseCheck(r) });
      expect(out.lines.replace(/\s+/g, " ")).toBe(without.lines.replace(/\s+/g, " "));
    }
  });
  it("counts the always-checks rerun only when it names the full head", async () => {
    const shortRerun = member(`<!-- review: pass @${SHORT} checks: ${ALWAYS_PASS} -->`);
    const out = await run({ ...into, comments: [reviewedOld, shortRerun] }, { rebaseCheck: rebaseCheck(clean) });
    expect(out.merges).toEqual([]);
    expect(out.lines).toContain("so drift, typecheck and lint must run again on this head");
  });
  it("needs the always-checks rerun at this head when the base moved by more than documentation, a security path included", async () => {
    await heldWith({ comments: [reviewedOld] }, clean, "the base moved (packages/server/src/x.ts, packages/server/src/redaction.ts), so drift, typecheck and lint must run again on this head");
    const docs = await run({ ...into, comments: [reviewedOld] }, { rebaseCheck: rebaseCheck({ samePatch: true, gained: ["docs/a.md", "README.md"] }) });
    expect(docs.result.merged).toEqual([7]);
    const failed = await heldWith(
      { comments: [reviewedOld, member(`<!-- review: pass @${HEAD} checks: drift=pass,typecheck=fail,lint=pass -->`)] }, clean, "needs a tier in the review marker",
    );
    expect(failed.lines).not.toContain("carried from");
  });
  it("(a) refuses a rebase that changed the PR's own diff", async () => {
    await heldWith({}, { ...clean, samePatch: false }, `no review carried: ${OLD_SHORT}: the rebase changed the PR's own diff`);
  });
  it("(b) refuses when the base gained a change to its files, its unit, a spec its checks run or an input of every spec", async () => {
    await heldWith({}, { ...clean, gained: ["packages/sdk/src/a.ts"] }, "those commits touch files it touches");
    await heldWith({}, { ...clean, gained: ["packages/sdk/src/b.ts"] }, "those commits touch its package (packages/sdk/src/b.ts)");
    for (const f of ["tsconfig.json", "scripts/release/forward.mjs", "examples/storefront/x.malloy"]) {
      await heldWith({}, { ...clean, gained: [f] }, `those commits touch an input of every spec (${f})`);
    }
    const repo = { "packages/app/a.spec.ts": 'import { a } from "../sdk/src/a";' };
    const marker = at(OLD, `<!-- review: pass @${SHORT} tier: medium checks: ${ALWAYS_PASS},spec:packages/app/a.spec.ts=pass -->`);
    await heldWith({ repo, comments: [marker, rerun] }, { ...clean, gained: ["packages/app/a.spec.ts"] }, "those commits touch a spec its checks run");
  });
  it("(b) refuses when the derived check list at the new head differs from the marker's", async () => {
    const repo = { "packages/sdk/src/a.spec.ts": 'import { a } from "./a";' };
    await heldWith({ repo }, clean, "the checks derived at the head differ from the marker's (spec:packages/sdk/src/a.spec.ts)");
  });
  it("(c) refuses when the base gained a lockfile or dependency manifest", async () => {
    await heldWith({}, { ...clean, gained: ["bun.lock"] }, "those commits touch a lockfile (bun.lock)");
  });
  it("(d) carries a high-tier review only with the security review of the same earlier head", async () => {
    const files = ["packages/server/src/service/governance/given.ts"];
    const high = at(OLD, `<!-- review: pass @${SHORT} tier: high checks: ${ALWAYS_PASS} -->`);
    const sec = at(OLD, `<!-- security-review: pass @${SHORT} -->`);
    const elsewhere = { samePatch: true, gained: ["packages/sdk/src/b.ts", "packages/sdk/src/c.ts"] };
    const ok = await run({ ...into, files, comments: [high, sec, rerun] }, { rebaseCheck: rebaseCheck(elsewhere) });
    expect(ok.result.merged).toEqual([7]);
    const noSec = await heldWith({ files, comments: [high, rerun] }, elsewhere, `no security review names ${HEAD} or ${OLD}`);
    expect(noSec.lines).toContain("security-review: pass");
    const atNew = await run({ ...into, files, comments: [high, rerun, member(`<!-- security-review: pass @${HEAD} -->`)] }, { rebaseCheck: rebaseCheck(elsewhere) });
    expect(atNew.result.merged).toEqual([7]);
    const prefix = await heldWith({ files, comments: [high, rerun, member(`<!-- security-review: pass @${OLD_SHORT} -->`)] }, elsewhere, `no security review names ${HEAD} or ${OLD}`);
    expect(prefix.merges).toEqual([]);
    const otherSec = await heldWith({ files, comments: [high, rerun, member(`<!-- security-review: pass @${P1} -->`)] }, elsewhere, "security-review: pass");
    expect(otherSec.merges).toEqual([]);
  });
  it("refuses a carried marker whose tier is below the diff's, or that has none", async () => {
    const files = ["packages/server/src/service/governance/given.ts"];
    const elsewhere = { samePatch: true, gained: ["packages/sdk/src/b.ts"] };
    const sec = at(OLD, `<!-- security-review: pass @${SHORT} -->`);
    const low = at(OLD, `<!-- review: pass @${SHORT} tier: low checks: ${ALWAYS_PASS} -->`);
    await heldWith({ files, comments: [low, sec, rerun] }, elsewhere, "the marker claims low, the diff needs high");
  });
  it("carries nothing from a head whose newest marker failed, or when the rebase cannot be read", async () => {
    await heldWith({ comments: [reviewedOld, at(OLD, `<!-- review: fail @${SHORT} -->`), rerun] }, clean, `the marker "<!-- review: pass @${SHORT}`);
    const out = await run(into, { rebaseCheck: () => { throw new Error("could not fetch it"); } });
    expect(out.merges).toEqual([]);
    expect(out.lines).toContain(`no review carried: ${OLD_SHORT}: could not fetch it`);
  });
  it("carries only from a marker naming a full sha, never a prefix", async () => {
    asked.length = 0;
    const out = await run({ ...into, comments: [member(`<!-- review: pass @${OLD_SHORT} tier: medium checks: ${ALWAYS_PASS} -->`), rerun] }, { rebaseCheck: rebaseCheck(clean) });
    expect(out.merges).toEqual([]);
    expect(asked).toEqual([]);
  });
  it("lets a review marker at the head decide, pass or fail, before any carry", async () => {
    const failed = await run({ ...into, comments: [reviewedOld, member(`<!-- review: fail @${SHORT} -->`)] }, { rebaseCheck: rebaseCheck(clean) });
    expect(failed.merges).toEqual([]);
    expect(failed.lines).not.toContain("carried");
  });
});

describe("rebaseCheck, on a real repository", () => {
  const { mkdtempSync, writeFileSync } = require("node:fs") as typeof import("node:fs");
  const { join } = require("node:path") as typeof import("node:path");
  const { tmpdir } = require("node:os") as typeof import("node:os");
  const { spawnSync } = require("node:child_process") as typeof import("node:child_process");
  const origin = mkdtempSync(join(tmpdir(), "carry-origin-"));
  const env = { ...process.env, GIT_AUTHOR_NAME: "t", GIT_AUTHOR_EMAIL: "t@t", GIT_COMMITTER_NAME: "t", GIT_COMMITTER_EMAIL: "t@t" };
  const sh = (dir: string, args: string[]) => {
    const r = spawnSync("git", ["-C", dir, ...args], { encoding: "utf8", env });
    if (r.status !== 0) throw new Error(r.stderr);
    return r.stdout.trim();
  };
  const put = (f: string, text: string) => writeFileSync(join(origin, f), text);
  sh(origin, ["init", "-q", "-b", "release/0.29"]);
  sh(origin, ["config", "uploadpack.allowAnySHA1InWant", "true"]);
  put("a.txt", "one\ntwo\nthree\n");
  put("b.txt", "b\n");
  sh(origin, ["add", "."]);
  sh(origin, ["commit", "-qm", "base"]);
  sh(origin, ["checkout", "-qb", "pr"]);
  put("a.txt", "one\ntwo changed\nthree\n");
  sh(origin, ["commit", "-qam", "pr"]);
  const from = sh(origin, ["rev-parse", "HEAD"]);
  sh(origin, ["checkout", "-q", "release/0.29"]);
  put("b.txt", "b gained\n");
  sh(origin, ["commit", "-qam", "gained"]);
  sh(origin, ["checkout", "-q", "pr"]);
  sh(origin, ["rebase", "-q", "release/0.29"]);
  const head = sh(origin, ["rev-parse", "HEAD"]);
  sh(origin, ["commit", "-q", "--amend", "-m", "pr", "--allow-empty"]);
  put("a.txt", "one\ntwo  changed\nthree\n");
  sh(origin, ["commit", "-qam", "whitespace only"]);
  const spaced = sh(origin, ["rev-parse", "HEAD"]);
  sh(origin, ["checkout", "-q", "release/0.29"]);
  const clone = mkdtempSync(join(tmpdir(), "carry-clone-"));
  sh(clone, ["init", "-q"]);
  sh(clone, ["remote", "add", "origin", origin]);
  const git = (args: string[], input?: string) => spawnSync("git", ["-C", clone, ...args], { encoding: "utf8", input, env });
  it("reads a clean rebase as the same patch, and names what the base gained", () => {
    expect(rebaseCheck({ from, head, base: "release/0.29", git })).toMatchObject({ samePatch: true, gained: ["b.txt"] });
  });
  it("reads a whitespace change as another patch", () => {
    expect(rebaseCheck({ from, head: spaced, base: "release/0.29", git }).samePatch).toBe(false);
  });
});
