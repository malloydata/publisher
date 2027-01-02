// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Specs for scripts/release/merge-when-green.mjs against recorded `gh` JSON:
// a fake `gh` answers from fixtures, so nothing touches the network.

import { describe, expect, it } from "bun:test";
import {
  approvedAtHead,
  askReasons,
  checksVerdict,
  coAuthors,
  exceptionLogged,
  exceptionPath,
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
  nonAuthorApprovers,
  ownersOf,
  parseArgs,
  parseCodeowners,
  securityChecksVerdict,
  securityFiles,
  syncMergeExtra,
  tipVerdict,
  defaultGit,
  TransientError,
} from "./merge-when-green.mjs";
import { mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { branchState as readBranchState } from "./branch-watch.mjs";
import { fsTree, run as upgradeGuide } from "./upgrade-guide.mjs";
import { isGitTransient, requiredCheckNames } from "./required-checks.mjs";

const T0 = Date.parse("2026-12-20T12:00:00Z");
const MIN = 60_000;

const HEAD = "a1b2c3d4e5f60718293a4b5c6d7e8f9012345678";
const OLD = "0000000000ffffffffffffffffffffffffffffff";
/** The release branch's tip, and the tree the PR gives on it. */
const TIP = "3333333333cccccccccccccccccccccccccccccc";
const TREE = "4444444444dddddddddddddddddddddddddddddd";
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
    const c = comment(`Maintainer review (2026-12-20): approved at head ${HEAD}\n\nNotes follow.`);
    expect(approvedAtHead({ owners, head: HEAD, reviews: [], comments: [c] })).toBe("comment");
  });
  it("refuses an undated or reworded comment", () => {
    for (const body of [
      `Maintainer review: approved at head ${HEAD}`,
      `Maintainer review (Dec 20): approved at head ${HEAD}`,
      `Maintainer review (2026-12-20): approved at head ${HEAD}.`,
      `Maintainer review (2026-12-20): approved at head ${HEAD.slice(0, 12)}`,
      `Maintainer review (2026-12-20): approved at head ${HEAD.slice(0, 10)}`,
      `Re: Maintainer review (2026-12-20): approved at head ${HEAD}`,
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
      `Maintainer review: NOT approved at head ${HEAD}`,
      `Maintainer review: disapproved at head ${HEAD}`,
    ]) {
      expect(approvedAtHead({ owners, head: HEAD, reviews: [], comments: [comment(body)] })).toBeNull();
    }
  });
  it("refuses a comment at an old head, without the prefix, or by someone else", () => {
    const cs = [
      comment(`Maintainer review (2026-12-20): approved at head ${OLD}`),
      comment(`LGTM, approved at head ${HEAD}`),
      comment(`Maintainer review (2026-12-20): approved at head ${HEAD}`, "stranger"),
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

type GateRun = { id: number; sha?: string; title?: string; at?: string; status?: string; jobs: { name: string; status: string; conclusion: string | null; startedAt?: string }[] };
/** A job of a run as REST gives it, from the bucket `gh pr checks` would show. */
const jobOf = ({ name, bucket }: { name: string; bucket: string }) => ({
  name,
  status: bucket === "pending" ? "queued" : "completed",
  conclusion: ({ pass: "success", fail: "failure", cancel: "cancelled", skipping: "skipped" } as Record<string, string>)[bucket] ?? null,
});

type FullRun = { id?: number; event?: string; sha?: string; status?: string; conclusion?: string | null };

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
  /** Files on main, by path, that the contents API answers; any other path is a 404. */
  onMain?: Record<string, string>;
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
  /** Files GitHub lists with no status. */
  noStatus?: string[];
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
  /** How many of the base's commits the head lacks (the compare API's behind_by); default 0. */
  behindBy?: number;
  /** The files the base's commits the head lacks touch (compare head...base), "new<-old" a rename; null: the read fails. */
  lackedFiles?: string[] | null;
  /** GitHub's merge state of the PR (default MERGEABLE). */
  mergeable?: string;
  /** The PR's changed_files count (default: the files listed). */
  changedFiles?: number;
  /** The cross-platform matcher's file read exits with this status. */
  matchStatus?: number;
  /** PLATFORM_CHECK runs by commit sha: [id, status, conclusion]. */
  platform?: Record<string, ([string, string, string] | [string, string, string, string])[]>;
  /** The macOS and Windows runs at the head: their jobs, by run id. */
  platformRuns?: Record<number, { name: string }[]>;
  /** The runs of release-macs.yml, or "down" when they cannot be read; default none. */
  macRuns?: { id: number; title: string; jobs: object[] }[] | "down";
  /** The branch's runs of release-gates.yml; default one at the head, run 9, with the gate jobs in `allChecks`. */
  gateRuns?: GateRun[];
  /** Checks of a gate's name that `gh pr checks` lists, from another workflow or App. */
  forged?: unknown[];
  /** The gates whose reuse a run posted on the head, and the run each roll-up names. */
  reusedFrom?: Record<string, number>;
  /** The read of those runs, or of their jobs, exits 1. */
  gatesDown?: "runs" | "jobs";
  /** Commits' trees by sha; default each its own. */
  trees?: Record<string, string>;
  /** Earlier gate runs, whose jobs are in platformRuns: the commit and branch each tested. */
  earlierRuns?: { id: number; sha: string; branch: string }[];
  /** Who opened the PR, as `gh pr view` names them; default a colleague into main, and the agents' account into a release branch. */
  author?: { login: string; is_bot?: boolean };
  title?: string;
  body?: string;
  /** Comments a design approval links, by REST id, as GraphQL's node. */
  linked?: Record<string, unknown>;
  /** The dispatched full runs, by workflow; default one of each, passed at the head. */
  fullRuns?: Partial<Record<"build.yml" | "connection-integration-tests.yml", FullRun[]>>;
  /** What landed on the release branch, where it is not what was tested. */
  landed?: { head?: string; base?: string; parents?: string[]; tree?: string };
  /** `gh workflow run` fails with a server error every time. */
  dispatchDown?: boolean;
};

/** A fake gh answering from recorded JSON; records every call and the merge calls. */
function fakeGh(fx: Fixture, headSequence?: string[]) {
  const merges: string[][] = [];
  const calls: string[][] = [];
  const dispatches: string[][] = [];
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
    // As production's jq prints a listed file: name, old name, status.
    const fileRow = (f: string) => {
      const [file, previous = ""] = f.split("<-");
      const status = fx.noStatus?.includes(file) ? "" : fx.removed?.includes(file) ? "removed" : previous ? "renamed" : "modified";
      return [file, previous, status].join("\t");
    };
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
    if (args[0] === "workflow" && args[1] === "run") {
      dispatches.push(args);
      if (fx.dispatchDown) return { status: 1, stdout: "", stderr: "HTTP 502: Bad Gateway" };
      return { status: 0, stdout: "", stderr: "" };
    }
    const full = /\/actions\/workflows\/(build|connection-integration-tests)\.yml\/runs\?event=workflow_dispatch&head_sha=([0-9a-f]{40})&/.exec(args[1] ?? "");
    if (full) {
      const of = fx.fullRuns?.[`${full[1]}.yml` as "build.yml"] ?? [{}];
      return tsv(of.map((run) => [JSON.stringify({
        id: 1, event: "workflow_dispatch", sha: full[2], tree: TREE, status: "completed", conclusion: "success", url: `https://github.com/o/r/${full[1]}`, ...run,
      })]));
    }
    if (args[0] === "api" && args[1]?.includes("/git/ref/heads/release/")) return tsv([[TIP]]);
    if (fields === "state,headRefOid,baseRefName,mergeCommit") {
      const sent = merges.find((m) => m[2] === args[2]);
      return out(sent && !fx.mergeStatus
        ? { state: "MERGED", headRefOid: fx.landed?.head ?? HEAD, baseRefName: fx.landed?.base ?? fx.base ?? "release/0.29", mergeCommit: { oid: "landed" } }
        : { state: "OPEN", headRefOid: HEAD, baseRefName: fx.base, mergeCommit: null });
    }
    if (args[0] === "api" && args[1]?.endsWith("/git/commits/landed")) {
      const merged = merges.at(-1)!.includes("--merge") ? [TIP, HEAD] : [TIP];
      return tsv([[[fx.landed?.tree ?? TREE, ...(fx.landed?.parents ?? merged)].join(" ")]]);
    }
    // The branch's gate runs and their jobs. As on GitHub, `gh pr checks` never lists them (below).
    const gateRuns = fx.gateRuns ??
      [{ id: 9, jobs: ((fx.allChecks ?? []) as { name: string; bucket: string }[]).filter((c) => c.name.startsWith("Gate (")).map(jobOf) }];
    if (args[0] === "api" && args[1]?.includes("/release-gates.yml/runs?event=workflow_dispatch&branch=")) {
      if (fx.gatesDown === "runs") return { status: 1, stdout: "", stderr: "HTTP 403: Forbidden" };
      return tsv(gateRuns.map(({ id, sha = HEAD, title = `Release gates on ${sha}`, at = "2026-12-20T10:00:00Z", status = "completed" }) => [JSON.stringify({ id, sha, title, at, status })]));
    }
    const macRuns = fx.macRuns ?? [];
    if (args[0] === "api" && args[1]?.includes("/release-macs.yml/runs")) {
      if (macRuns === "down") return { status: 1, stdout: "", stderr: "HTTP 403: Forbidden" };
      return tsv(macRuns.map(({ id, title }) => [JSON.stringify({ id, title, url: `https://github.com/o/r/actions/runs/${id}` })]));
    }
    const ofMacs = macRuns !== "down" && macRuns.find((r) => args[2]?.includes(`/runs/${r.id}/jobs?filter=latest`));
    if (ofMacs) return tsv(ofMacs.jobs.map((j) => [JSON.stringify(j)]));
    if (args[0] === "api" && args[2]?.includes("/jobs?filter=latest")) {
      if (fx.gatesDown === "jobs") return { status: 1, stdout: "", stderr: "HTTP 403: Forbidden" };
      const id = Number(/runs\/(\d+)\/jobs/.exec(args[2])![1]);
      // A job starts with its run unless it says otherwise.
      const of = gateRuns.find((r) => r.id === id)!;
      return tsv(of.jobs.map((j) => [JSON.stringify({ startedAt: of.at ?? "2026-12-20T10:00:00Z", ...j })]));
    }
    if (args[0] === "api" && args[2]?.includes("/check-runs?check_name=Gate")) {
      expect(args[4]).toContain('.app.slug == "github-actions" and .output.title == "Reused: same tree"');
      const from = fx.reusedFrom?.[decodeURIComponent(/check_name=([^&]+)/.exec(args[2])![1])];
      return tsv(from ? [[JSON.stringify({
        id: 1, url: "https://github.com/o/r/runs/1", // details_url, as GitHub rewrites it
        said: `Passed in https://github.com/o/r/actions/runs/${from}, a run of a commit with this tree (upgrade test passed from 0.29.0).`,
      })]] : []);
    }
    if (args[0] === "api" && args[1]?.includes("/git/commits/")) {
      const sha = args[1].split("/").at(-1)!;
      return tsv([[fx.trees?.[sha] ?? sha]]);
    }
    if (args[0] === "api" && args[1]?.includes("/check-runs?check_name=")) {
      const sha = args[1].split("/commits/")[1].split("/")[0];
      return tsv(fx.platform?.[sha] ?? []);
    }
    if (args[0] === "api" && args[2]?.includes("/check-runs?filter=all")) {
      const prefix = JSON.parse(/startswith\((".*?")\)/.exec(args[4])![1]);
      const at = Object.entries(fx.platformRuns ?? {})
        .filter(([id, jobs]) => jobs.some((j) => j.name.startsWith(prefix)) && !fx.earlierRuns?.some((r) => r.id === Number(id)));
      return tsv(at.map(([id]) => [`https://github.com/o/r/actions/runs/${id}/job/1`]));
    }
    if (args[0] === "api" && args[1]?.includes("/actions/workflows/")) {
      const mine = args[1].includes("release-gates.yml") ? fx.earlierRuns ?? [] : [];
      return tsv(mine.map((r) => [JSON.stringify({ ...r, title: "" })]));
    }
    if (args[0] === "api" && args[2]?.includes("/jobs?filter=all")) {
      const id = /runs\/(\d+)\/jobs/.exec(args[2])![1];
      return tsv((fx.platformRuns?.[Number(id)] ?? []).map((j) => [JSON.stringify(j)]));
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
    if (args[0] === "api" && args[1]?.includes("/issues/comments/")) {
      const id = args[1].split("/").at(-1)!;
      return fx.linked?.[id] ? { status: 0, stdout: `${id}\n`, stderr: "" } : { status: 1, stdout: "", stderr: "HTTP 404" };
    }
    if (args[0] === "api" && args[1] === "graphql" && args[3]?.startsWith("id=")) return out(fx.linked?.[args[3].slice(3)] ?? null);
    if (args[0] === "api" && args[1] === "graphql") {
      return { status: 0, stdout: (fx.gqlComments ?? []).map((c) => JSON.stringify(c)).join("\n"), stderr: "" };
    }
    if (args[0] === "api" && /\/commits\/[0-9a-f]{40}$/.test(args[1] ?? "")) {
      return { status: 0, stdout: `${(fx.parents ?? [OLD]).join(" ")}\n`, stderr: "" };
    }
    if (args[0] === "api" && (args[1] ?? "").includes("/compare/") && args.some((a) => a.startsWith("(.files"))) {
      if (fx.lackedFiles === null) return { status: 1, stdout: "", stderr: "HTTP 404: Not Found" };
      const lacked = fx.lackedFiles ?? [];
      return { status: 0, stdout: [String(lacked.length), ...lacked.map(fileRow)].join("\n") + "\n", stderr: "" };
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
      const at = /\/contents\/(.+)\?ref=main$/.exec(args.find((a) => a.includes("/contents/"))!)?.[1] ?? "";
      const text = fx.onMain?.[at];
      return text === undefined ? { status: 1, stdout: "", stderr: "404" } : { status: 0, stdout: text, stderr: "" };
    }
    if (args[0] === "api" && args.some((a) => a.endsWith("/files")) && args.some((a) => a.includes("{filename"))) {
      // The cross-platform matcher's read: GitHub's own field names.
      if (fx.matchStatus) return { status: fx.matchStatus, stdout: "", stderr: "HTTP 406" };
      const rows = (fx.files ?? []).map((f) => {
        const [filename, previous] = f.split("<-");
        const patch = fx.noPatch?.includes(filename) ? null : (fx.patches?.[filename] ?? "");
        return JSON.stringify({ filename, previous_filename: previous ?? null, patch, changes: patch === "" ? 0 : 1 });
      });
      return { status: 0, stdout: rows.join("\n"), stderr: "" };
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
        : { status: 0, stdout: (fx.files ?? []).map(fileRow).join("\n"), stderr: "" };
    }
    if (sub === "checks" && !args.includes("--required")) {
      return { status: 8, stdout: JSON.stringify([
        ...((fx.allChecks ?? [...(fx.checks ?? []), ...scansPass]) as { name: string }[]).filter((c) => !c.name.startsWith("Gate (")), ...(fx.forged ?? []),
      ]), stderr: "" };
    }
    if (sub === "checks") return { status: 8, stdout: JSON.stringify(fx.checks ?? []), stderr: "" };
    if (fields === "headRefOid") return out({ headRefOid: headSequence?.[views++] ?? fx.head ?? HEAD });
    if (fields?.startsWith("state,headRefOid,baseRefName,headRefName,isCrossRepository")) {
      return out({
        ...(fields.endsWith(",mergeable") ? { mergeable: fx.mergeable ?? "MERGEABLE" } : {}),
        isCrossRepository: fx.cross ?? false,
        state: fx.state ?? "OPEN",
        headRefOid: (fx.state === "MERGED" && fx.mergedHead) || (headSequence?.[Math.min(views, headSequence.length - 1)] ?? fx.head ?? HEAD),
        baseRefName: fx.base ?? "main",
        headRefName: fx.headRef ?? "fix/x",
      });
    }
    if (fields === "title,body,author") {
      return out({ title: fx.title ?? "fix: x", body: fx.body ?? "", author: fx.author ?? { login: fx.base?.startsWith("release/") ? "kylenesbit" : "colleague", is_bot: false } });
    }
    if (fields === "reviews,comments") return out({ reviews: fx.reviews ?? [], comments: fx.comments ?? [] });
    if (fields === "comments") return out({ comments: fx.comments ?? [] });
    if (fields === "labels") return out({ labels: (fx.labels ?? []).map((name) => ({ name })) });
    if (fields === "changedFiles") return out({ changedFiles: fx.changedFiles ?? (fx.files ?? []).length });
    throw new Error(`unexpected gh ${args.join(" ")}`);
  };
  return { gh, merges, calls, dispatches };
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
const gates = [
  "Gate (Windows) / Platform: (Windows)",
  "Gate (main thread) / main-thread regression",
  "Gate (upgrade) / upgrade test",
].map((n) => scan(n));
function fakeRepo(files: Record<string, string> = {}) {
  return {
    exists: (f: string) => f in files,
    read: (f: string) => files[f] ?? "",
    grep: (word: string) => Object.keys(files).filter((f) => files[f].includes(word)),
    files: () => Object.keys(files),
  };
}

/** A macOS or Windows job of a run: it passed, unless `over` says otherwise. */
const osJob = (prefix: string, os: string, over: object = {}) => ({
  name: `${prefix}Platform: (${os}) server (1/3)`, status: "completed", conclusion: "success",
  run_attempt: 1, runner_id: 7, labels: [os], steps: [{}], ...over,
});
const lost = { conclusion: "cancelled", runner_id: 0, steps: [] };
const queued = { status: "queued", conclusion: null, runner_id: null, steps: [] };

async function run(
  fx: Fixture,
  opts: {
    dryRun?: boolean; heads?: string[]; base?: string; afterSleep?: (fx: Fixture) => void; waitTimeout?: number;
    env?: Record<string, string>;
    mergeExtra?: () => unknown;
    platformMatch?: () => unknown;
    landingTree?: (sha: string) => unknown;
    patchCheck?: (o: { version: string; head: string }) => string[];
    landsAs?: (o: { tip: string; head: string }) => string;
  } = {},
) {
  const { gh, merges, calls, dispatches } = fakeGh(fx, opts.heads);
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
    landingTree: opts.landingTree ?? (() => ({ list: () => [], read: () => null })),
    patchCheck: opts.patchCheck ?? (() => []),
    landsAs: opts.landsAs ?? (() => TREE),
    ...(opts.platformMatch ? { platformMatch: opts.platformMatch } : {}),
    env: opts.env ?? {},
  });
  return { result, merges, calls, dispatches, sleeps, lines: lines.join("\n") };
}

describe("mergeWhenGreen", () => {
  it("merges an unowned PR pinned to its head", async () => {
    const r = await run({ checks: pass, files: ["README.md"] });
    expect(r.merges).toEqual([["pr", "merge", "7", "--squash", "--admin", "--subject", "fix: x (#7)", "--match-head-commit", HEAD]]);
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
    const comments = [{ author: { login: "kylenesbit" }, body: `Maintainer review (2026-12-20): approved at head ${HEAD}` }];
    const r = await run({ checks: pass, files: [".github/CODEOWNERS"], comments });
    expect(r.result.merged).toEqual([7]);
  });
  it("refuses a comment approval at an old head", async () => {
    const comments = [{ author: { login: "kylenesbit" }, body: `Maintainer review (2026-12-20): approved at head ${OLD}` }];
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
    const comments = [{ author: { login: "kylenesbit" }, body: `Maintainer review (2026-12-20): approved at head ${HEAD}` }];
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
    expect(r.result).toEqual({ merged: [], held: [], timedOut: [7], mismatched: [] });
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
    expect(r.result).toEqual({ merged: [], held: [7], timedOut: [], mismatched: [] });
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
    const comments = [{ author: { login: "kylenesbit" }, body: `Maintainer review (2026-12-20): approved at head ${HEAD}` }];
    const r = await run({ checks: pass, files, comments });
    expect(r.result.merged).toEqual([7]);
  });
  it("holds without it, or with it from another account or at another head", async () => {
    for (const comments of [
      [],
      [{ author: { login: "someone" }, body: `Maintainer review (2026-12-20): approved at head ${HEAD}` }],
      [{ author: { login: "kylenesbit" }, body: `Maintainer review (2026-12-20): approved at head ${OLD}` }],
    ]) {
      const r = await run({ checks: pass, files, comments });
      expect(r.merges).toEqual([]);
      expect(r.lines).toContain(`approved at head ${HEAD}`);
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

const member = (body: string, authorAssociation = "OWNER") => ({
  author: { login: "kylenesbit" }, authorAssociation, body,
});
const ALWAYS_PASS = "drift=pass,typecheck=pass,lint=pass";
const reviewed = member(`Review done.\n<!-- review: pass @${HEAD} tier: medium checks: ${ALWAYS_PASS} -->`);
const reviewedAt = (tier: string, specs: string[] = []) =>
  member(
    `<!-- review: pass @${HEAD} tier: ${tier} checks: ${[ALWAYS_PASS, ...specs.map((x) => `spec:${x}=pass`)].join(",")} -->`,
  );
const secReviewed = member(`<!-- security-review: pass @${HEAD} -->`);
const approval = { author: { login: "kylenesbit" }, body: `Maintainer review (2026-12-23): approved at head ${HEAD}` };

describe("markerAtHead", () => {
  it("takes a member's pass naming the head", () => {
    expect(markerAtHead({ kind: "review", head: HEAD, comments: [reviewed] })).toBe(true);
  });
  it("refuses an old head, a short sha, a non-member, or another kind", () => {
    for (const c of [
      member(`<!-- review: pass @${OLD} -->`),
      member(`<!-- review: pass @${HEAD.slice(0, 7)} -->`),
      member(`<!-- review: pass @${HEAD.slice(0, 10)} -->`),
      member(`<!-- review: pass @${HEAD} -->`, "NONE"),
      member(`<!-- review: pass @${HEAD} -->`, "CONTRIBUTOR"),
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
      comments: [member(`<!-- review: pass @${HEAD} checks: drift=pass, lint=fail,\n spec:a/b.spec.ts=pass -->`)],
    });
    expect(checksDiff(partial, [...LOCAL_CHECKS, "spec:c/d.spec.ts"])).toEqual({
      missing: ["typecheck", "spec:c/d.spec.ts"], extra: ["spec:a/b.spec.ts"], failed: ["lint"],
    });
    const bare = newestMarker({ kind: "review", head: HEAD, comments: [member(`<!-- review: pass @${HEAD} -->`)] });
    expect(bare).toEqual({ verdict: "pass", checks: [], results: {} });
    expect(checksDiff(bare).missing).toEqual(LOCAL_CHECKS);
  });
  it("lets a later fail at the head void an earlier pass", () => {
    const fail = member(`<!-- security-review: fail @${HEAD} -->`);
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
  it("needs every check on a landing's tip, the scans and the release gates' roll-ups among them", () => {
    expect(tipVerdict([...pass, ...scansPass, ...gates]).state).toBe("pass");
    expect(tipVerdict([...pass, ...gates]).state).toBe("pending");
    expect(tipVerdict([...pass, ...scansPass, ...gates.slice(1)]).state).toBe("pending");
    expect(tipVerdict([...pass, ...scansPass, ...gates.slice(1), scan(gates[0].name, "skipping")]).state).toBe("pending");
    expect(tipVerdict([...pass, ...scansPass, ...gates, scan("CodeRabbit", "fail")]).state).toBe("pass");
  });
  it("needs each platform's image scan, whatever a run skipped as a whole is called", () => {
    const [amd, arm] = scansPass.filter((c) => c.name.startsWith("Trivy image"));
    const others = scansPass.filter((c) => !c.name.startsWith("Trivy image"));
    // A draft's run, skipped before its matrix was read: GitHub reports the name as written.
    const whole = scan("Trivy image scan (built from source, ${{ matrix.platform }})", "skipping");
    const at = (...c: object[]) => securityChecksVerdict([...others, whole, ...c]);
    expect(at(amd, arm).state).toBe("pass");
    expect(at()).toMatchObject({ state: "pending", names: [`${amd.name} (not reported)`, `${arm.name} (not reported)`] });
    expect(at(amd)).toMatchObject({ state: "pending", names: [`${arm.name} (not reported)`] });
    expect(at(amd, { ...arm, bucket: "skipping" })).toMatchObject({ state: "pending", names: [`${arm.name} (skipped)`] });
    expect(at(amd, { ...arm, bucket: "pending" }).state).toBe("pending");
    expect(at(amd, { ...arm, bucket: "fail" }).state).toBe("fail");
    // The scans asked for are the ones the workflow runs.
    const workflow = readFileSync(new URL("../../.github/workflows/image-scan.yml", import.meta.url), "utf8");
    const job = (Bun.YAML.parse(workflow) as { jobs: { image: { name: string; strategy: { matrix: { include: { platform: string }[] } } } } }).jobs.image;
    expect(job.name).toBe(whole.name);
    expect(job.strategy.matrix.include.map((m) => job.name.replace("${{ matrix.platform }}", m.platform)).sort()).toEqual([amd.name, arm.name].sort());
  });
  it("logs an exception only in the PR's own exceptions file", () => {
    const entry = (pr: string) =>
      `---\ndate: 2026-12-21\npr: ${pr}\nexception: e\nwhy: no other engineer\nevidence: the review on the PR\n---\n`;
    expect(exceptionPath(2950)).toBe("docs/process-decisions/exceptions/2950.md");
    expect(exceptionLogged(entry("2950"), 2950)).toBe(true);
    expect(exceptionLogged(entry("#2950"), 2950)).toBe(true);
    expect(exceptionLogged(entry("2950"), 295)).toBe(false);
    expect(exceptionLogged(entry("29501"), 2950)).toBe(false);
    expect(exceptionLogged("## Exceptions log\n| 2026-12-21 | #2950 | no other engineer |\n", 2950)).toBe(false);
    expect(exceptionLogged("", 2950)).toBe(false);
  });
});

describe("mergeWhenGreen into a release branch", () => {
  // No CI on the PR: `checks` (required) is empty, and DCO is the one check.
  const into = { base: "release/0.29", required: ["DCO"], checks: [dco] };
  it("squash-merges with the review marker and no human approval", async () => {
    const r = await run({ ...into, files: ["packages/server/src/service/query/q.ts"], comments: [reviewed] });
    expect(r.merges).toEqual([["pr", "merge", "7", "--squash", "--admin", "--subject", "fix: x (#7)", "--match-head-commit", HEAD]]);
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
    expect(r.lines).toContain(`<!-- review: pass @${HEAD} tier: low checks: ${ALWAYS_PASS} -->`);
    expect(r.lines).toContain("no agent review");
  });
  it("holds a marker naming a short sha, and says to post the full sha", async () => {
    const short = await run({
      ...into, files: ["README.md"], comments: [member(`<!-- review: pass @${HEAD.slice(0, 10)} tier: low checks: ${ALWAYS_PASS} -->`)],
    });
    expect(short.merges).toEqual([]);
    expect(short.lines).toContain("marker names a short sha; post the full sha");
    const files = ["packages/server/src/service/governance/given.ts"];
    const sec = await run({
      ...into, files, comments: [reviewedAt("high"), member(`<!-- security-review: pass @${HEAD.slice(0, 10)} -->`)],
    });
    expect(sec.merges).toEqual([]);
    expect(sec.lines).toContain(`security-review: pass @${HEAD}`);
    expect(sec.lines).toContain("marker names a short sha; post the full sha");
  });
  it("holds a review marker that does not record the reviewer's clean local run", async () => {
    const bare = await run({ ...into, files: ["README.md"], comments: [member(`<!-- review: pass @${HEAD} tier: low -->`)] });
    expect(bare.merges).toEqual([]);
    expect(bare.lines).toContain("lacks drift, typecheck, lint");
    const partial = await run({
      ...into, files: ["README.md"], comments: [member(`<!-- review: pass @${HEAD} tier: low checks: drift=pass,typecheck=pass -->`)],
    });
    expect(partial.merges).toEqual([]);
    expect(partial.lines).toContain("lacks lint");
    const failed = await run({
      ...into, files: ["README.md"], comments: [reviewed, member(`<!-- review: fail @${HEAD} checks: ${ALWAYS_PASS} -->`)],
    });
    expect(failed.merges).toEqual([]);
  });
  it("merges with a spec that ran no test, and names it; any other skipped check holds", async () => {
    const files = ["packages/server/src/live.spec.ts"];
    const live = { "packages/server/src/live.spec.ts": 'describe.skipIf(!URL)("a", () => { it("b", () => {}); });' };
    const marker = (checks: string) => member(`<!-- review: pass @${HEAD} tier: low checks: ${checks} -->`);
    const spec = "spec:packages/server/src/live.spec.ts";
    const shown = await run({ ...into, files, repo: live, comments: [marker(`${ALWAYS_PASS},${spec}=skipped`)] });
    expect(shown.result.merged).toEqual([7]);
    expect(shown.lines).toContain("ran no test: packages/server/src/live.spec.ts");
    const held = await run({ ...into, files, comments: [marker(`drift=skipped,typecheck=pass,lint=pass,${spec}=pass`)] });
    expect(held.merges).toEqual([]);
    expect(held.lines).toContain("records drift as not passed");
    const repo = { "packages/server/src/live.spec.ts": 'it("a", () => {});' };
    const claimed = await run({ ...into, files, repo, comments: [marker(`${ALWAYS_PASS},${spec}=skipped`)] });
    expect(claimed.merges).toEqual([]);
    expect(claimed.lines).toContain("nothing in it can skip");
  });
  it("needs no listed check on the PR but DCO, and waits for or refuses DCO", async () => {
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
      branchState: () => states[0], repoAt: () => fakeRepo(), landsAs: () => TREE,
    });
    expect(result.merged).toEqual([7]);
    expect(merges).toHaveLength(1);
    expect(lines.filter((l) => l.includes("waiting"))).toHaveLength(2);
  });
  it("holds merges while a path-filtered suite's red is out of the watcher's reach", async () => {
    const branch = { state: "pending", tip: "c9", held: ["store-migrations.yml: no verdict within reach"] };
    const held = await run({ ...into, files: ["README.md"], comments: [reviewed], branch }, { dryRun: true });
    expect(held.merges).toEqual([]);
    expect(held.lines).toContain("store-migrations.yml: no verdict within reach");
    expect(held.lines).toContain("merges held");
    // A plain pending (no finished run yet) holds nothing.
    const plain = await run({ ...into, files: ["README.md"], comments: [reviewed], branch: { state: "pending", tip: "c9" } });
    expect(plain.result.merged).toEqual([7]);
  });
  it("reads the branch's state once a round, not once per PR", async () => {
    const red = { state: "red", redAt: "2026-12-20T10:00:00Z", culprit: { sha: OLD, pr: 41 } };
    const fx = { ...into, files: ["README.md"], comments: [reviewed] };
    const { gh } = fakeGh(fx);
    const reads: number[] = [];
    let round = 0;
    await mergeWhenGreen({
      prs: [7, 8, 9], gh, rules, base: "release/0.29", log: () => {}, interval: 0,
      sleep: async () => { round++; },
      branchState: () => { reads.push(round); return round ? { state: "green" } : red; },
      repoAt: () => fakeRepo(), landsAs: () => TREE,
    });
    expect(reads.filter((r) => r === 0)).toHaveLength(1);
  });
  it("reads the branch again after a merge into it", async () => {
    const red = { state: "red", redAt: "2026-12-20T10:00:00Z", culprit: { sha: OLD, pr: 41 } };
    const fx = { ...into, files: ["README.md"], comments: [reviewed] };
    const { gh } = fakeGh(fx);
    // Green for #7; red by the time #8 is decided, after #7 merged.
    const states: object[] = [{ state: "green" }, red];
    const lines: string[] = [];
    await mergeWhenGreen({
      prs: [7, 8], gh, rules, base: "release/0.29", log: (l: string) => lines.push(l), interval: 0,
      sleep: async () => {},
      branchState: () => states.shift() ?? { state: "green" },
      repoAt: () => fakeRepo(), landsAs: () => TREE,
    });
    expect(lines.findIndex((l) => l.startsWith("7 MERGED"))).toBeLessThan(
      lines.findIndex((l) => l.startsWith("8 waiting")),
    );
    expect(lines.findIndex((l) => l.startsWith("7 MERGED"))).toBeGreaterThanOrEqual(0);
  });
  it("does not wait for a Mac on the branch, and waits for Windows", async () => {
    // The watcher's own reading of a tip with these checks, over a green commit.
    const branch = (...checks: [string, string][]) => {
      const row = (sha: string, checks: [string, string][]) => ({
        sha, title: "x (#1)", date: "2026-12-20T09:00:00Z", parents: [],
        checks: checks.map(([name, state]) => ({ name: `Cross Platform Tests / Platform: ${name}`, state, done: "2026-12-20T10:00:00Z" })),
      });
      const rows = [row(HEAD, [["(macOS, Windows)", "pass"], ...checks]), row(OLD, [["(windows-latest) server (1/4)", "pass"]])];
      return readBranchState({
        branch: "release/0.29", now: T0,
        api: { firstParents: () => rows, checks: (sha: string) => rows.find((x) => x.sha === sha)!.checks } as never,
      });
    };
    const merge = (b: object) => run({ ...into, files: ["README.md"], comments: [reviewed], branch: b }, { dryRun: true });
    for (const state of ["fail", "pending"]) {
      const r = await merge(branch(["(macos-latest) server (1/3)", state], ["(windows-latest) server (1/4)", "pass"]));
      expect(r.lines).toContain("would merge (--squash)");
    }
    const held = await merge(branch(["(macos-latest) server (1/3)", "pass"], ["(windows-latest) server (1/4)", "fail"]));
    expect(held.lines).toContain("merges held until it is green");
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
      `<!-- review: fail @${HEAD} majors: 2 -->`,
      `<!-- review: fail @${HEAD} checks: drift (typecheck failed) -->`,
      `<!-- review: FAIL @${HEAD} -->`,
      `<!-- review: fail @${HEAD.toUpperCase()} -->`,
      `<!-- review: pass @${HEAD} checks: drift=pass, typecheck=pass; lint=pass -->`,
      `<!-- review: pass @${HEAD} local-checks: drift,typecheck,lint,targeted -->`,
      `<!-- review: pass @${HEAD} checks: lint=fail,lint=pass -->`,
      `<!-- review: pass @${HEAD} checks: lint=pass,lint=pass -->`,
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
      comments: [member(`<!-- review: pass @${HEAD} tier: medium checks: ${ALWAYS_PASS},spec:${specs[0]}=pass,spec:${specs[1]}=fail -->`)],
    });
    expect(failing.lines).toContain("as not passed");
    const ok = await run({ ...fx, comments: [reviewedAt("medium", specs)] });
    expect(ok.result.merged).toEqual([7]);
  });
  it("derives the same checks as review-tier.mjs for a Playwright-only change: drift, typecheck and lint", async () => {
    const spec = "packages/app/tests/playwright/a.spec.ts";
    const fx = { ...into, files: [spec], repo: { [spec]: 'import { h } from "./helpers";' } };
    const ok = await run({ ...fx, comments: [reviewedAt("low")] });
    expect(ok.result.merged).toEqual([7]);
    const listed = await run({ ...fx, comments: [reviewedAt("low", [spec])] });
    expect(listed.merges).toEqual([]);
    expect(listed.lines).toContain("which the diff does not derive");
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
    const ok = await run({ ...into, files, comments: [reviewedAt("high"), secReviewed, approval] });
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
    const r = await run({ ...into, ...pureSync(), cross: true, files: ["README.md"], comments: [reviewed, approval] });
    expect(r.merges[0][3]).toBe("--squash");
  });
  it("merges a sync merge with a merge commit", async () => {
    const r = await run({ ...into, ...pureSync(), files: ["README.md"], comments: [reviewed] });
    expect(r.merges[0][3]).toBe("--merge");
  });
});

describe("the full runs a PR into a release branch needs", () => {
  const into = { base: "release/0.29", required: ["DCO"], checks: [dco], files: ["packages/server/src/service/query/q.ts"], comments: [reviewed] };
  const BUILD = "build.yml";
  const CONNECTIONS = "connection-integration-tests.yml";
  /** The same PR at every look: the harness otherwise turns its checks green after a sleep. */
  const same = { afterSleep: () => {} };
  it("merges when both passed on the head", async () => {
    const r = await run(into);
    expect(r.result.merged).toEqual([7]);
    expect(r.calls.filter((c) => c[1]?.includes("event=workflow_dispatch&head_sha=")).map((c) => c[1].split("/").at(-2))).toEqual([BUILD, CONNECTIONS]);
  });
  it("refuses a missing one, one of another commit, and one a pull request started, and names the commands", async () => {
    // As on #3638: DCO and the title check are green, and no test ran.
    for (const fullRuns of [{ [BUILD]: [] }, { [BUILD]: [{ sha: OLD }] }, { [BUILD]: [{ event: "pull_request" }] }]) {
      const r = await run({ ...into, fullRuns }, same);
      expect([r.merges, r.result.held]).toEqual([[], [7]]);
      expect(r.lines).toContain(`no dispatched run on the head ${HEAD.slice(0, 10)} of ${BUILD}; a run of another commit does not count`);
      expect(r.lines).toContain(`gh workflow run ${BUILD} --ref fix/x && gh workflow run ${CONNECTIONS} --ref fix/x`);
    }
    const none = await run({ ...into, fullRuns: { [BUILD]: [], [CONNECTIONS]: [] } }, same);
    expect(none.lines).toContain(`of ${BUILD} and ${CONNECTIONS}`);
  });
  it("refuses one that failed or was cancelled, and reads the newest", async () => {
    for (const conclusion of ["failure", "cancelled", "skipped", "timed_out"]) {
      const r = await run({ ...into, fullRuns: { [CONNECTIONS]: [{ conclusion }] } });
      expect(r.merges).toEqual([]);
      expect(r.lines).toContain(`${CONNECTIONS}: ${conclusion}`);
    }
    const older = await run({ ...into, fullRuns: { [BUILD]: [{ id: 1, conclusion: "failure" }, { id: 2 }] } });
    expect(older.result.merged).toEqual([7]);
    const newer = await run({ ...into, fullRuns: { [BUILD]: [{ id: 2, conclusion: "failure" }, { id: 1 }] } });
    expect(newer.merges).toEqual([]);
  });
  it("waits for one that is not finished, then reads how it ended", async () => {
    const going = { [BUILD]: [{ status: "in_progress", conclusion: null }] };
    const dry = await run({ ...into, fullRuns: going }, { dryRun: true });
    expect(dry.lines).toContain("7 would wait: into release/0.29: the full Linux build and connection tests: not finished");
    const passed = await run({ ...into, fullRuns: going }, { afterSleep: (fx) => { fx.fullRuns = {}; } });
    expect([passed.result.merged, passed.sleeps.length]).toEqual([[7], 1]);
    const failed = await run({ ...into, fullRuns: going }, { afterSleep: (fx) => { fx.fullRuns = { [BUILD]: [{ conclusion: "failure" }] }; } });
    expect(failed.merges).toEqual([]);
  });
  it("gives a run dispatched a moment ago time to be listed", async () => {
    const none = { [BUILD]: [] };
    const late = await run({ ...into, fullRuns: none }, { afterSleep: (fx) => { fx.fullRuns = {}; } });
    expect([late.result.merged, late.sleeps.length]).toEqual([[7], 1]);
    const never = await run({ ...into, fullRuns: none }, same);
    expect([never.result.held, never.sleeps.length]).toEqual([[7], 2]);
    // One that failed is refused at once, and a dry run looks once.
    const failed = await run({ ...into, fullRuns: { ...none, [CONNECTIONS]: [{ conclusion: "failure" }] } }, same);
    expect([failed.result.held, failed.sleeps.length]).toEqual([[7], 0]);
    const dry = await run({ ...into, fullRuns: none }, { dryRun: true });
    expect([dry.result.held, dry.sleeps.length]).toEqual([[7], 0]);
  });
  it("needs none for a documentation-only PR, and both for a sync and for documentation a test reads", async () => {
    const none = { [BUILD]: [], [CONNECTIONS]: [] };
    const docs = await run({ ...into, files: ["docs/x.md"], comments: [reviewedAt("low")], fullRuns: none }, same);
    expect(docs.result.merged).toEqual([7]);
    const removed = await run({ ...into, files: ["docs/x.md"], removed: ["docs/x.md"], comments: [reviewed], fullRuns: none }, same);
    expect(removed.merges).toEqual([]);
    const readByATest = await run({ ...into, files: ["docs/configuration.md"], comments: [reviewed], fullRuns: none }, same);
    expect(readByATest.merges).toEqual([]);
    const docsSync = await run({ ...into, ...pureSync(), files: ["docs/x.md"], fullRuns: none }, same);
    expect(docsSync.merges).toEqual([]);
    expect(docsSync.lines).toContain("no dispatched run");
    const sync = await run({ ...into, ...pureSync(), fullRuns: none }, same);
    expect(sync.merges).toEqual([]);
    expect(sync.lines).toContain("no dispatched run");
  });
  it("needs them of a branch fix too", async () => {
    const red = { state: "red", redAt: "2026-12-20T10:00:00Z", culprit: { sha: OLD, pr: 41 } };
    const r = await run({ ...into, branch: red, labels: ["branch-fix"], fullRuns: { [BUILD]: [] } }, same);
    expect(r.merges).toEqual([]);
  });
});

describe("defaultGit", () => {
  const says = (text: string) => () => defaultGit(["-c", `alias.x=!echo '${text}' >&2; exit 128`, "x"]);
  it("throws a network failure as an outage, and any other as an error", () => {
    expect(says("fatal: unable to access: Could not resolve host: github.com")).toThrow(TransientError);
    expect(says("fatal: not our ref")).toThrow("not our ref");
    expect(says("fatal: not our ref")).not.toThrow(TransientError);
  });
});

describe("what landed on a release branch", () => {
  const into = { base: "release/0.29", required: ["DCO"], checks: [dco], files: ["README.md"], comments: [reviewed] };
  it("is the tested merge: the head on the tip that was read", async () => {
    const asked: object[] = [];
    const r = await run(into, { landsAs: (o) => { asked.push(o); return TREE; } });
    expect(asked).toEqual([{ tip: TIP, head: HEAD }]);
    expect(r.result).toEqual({ merged: [7], held: [], timedOut: [], mismatched: [] });
    const sync = await run({ ...into, ...pureSync() });
    expect(sync.result.merged).toEqual([7]);
  });
  it("stops the run, and says how it differs, when it is not", async () => {
    for (const [landed, why] of [
      [{ tree: OLD }, `with the tree ${OLD.slice(0, 10)}, not the tested ${TREE.slice(0, 10)}`],
      [{ parents: [OLD] }, `on ${OLD.slice(0, 10)}, not straight after ${TIP.slice(0, 10)}`],
      [{ head: OLD }, `at head ${OLD.slice(0, 10)}, not the tested ${HEAD.slice(0, 10)}`],
      [{ base: "main" }, "into main"],
    ] as [Fixture["landed"], string][]) {
      const { gh, merges } = fakeGh({ ...into, landed });
      const lines: string[] = [];
      const result = await mergeWhenGreen({
        prs: [7, 8], gh, rules, base: "release/0.29", log: (l: string) => lines.push(l), sleep: async () => {}, interval: 1,
        branchState: () => ({ state: "green" }), repoAt: () => fakeRepo(), landsAs: () => TREE,
      });
      expect(result).toEqual({ merged: [], held: [8], timedOut: [], mismatched: [7] });
      expect(merges).toHaveLength(1);
      expect(lines.join("\n")).toContain(why);
    }
  });
  it("is checked after a merge whose answer was lost", async () => {
    const r = await run({ ...into, mergeLost: true, landed: { tree: OLD } });
    expect(r.result.mismatched).toEqual([7]);
  });
  it("sends no merge that git cannot make", async () => {
    const r = await run(into, { landsAs: () => { throw new Error("it conflicts with the branch in a.ts"); } });
    expect(r.merges).toEqual([]);
    expect(r.lines).toContain("it conflicts with the branch in a.ts");
  });
});

describe("mergeWhenGreen landing a release branch on main", () => {
  const tipGreen = [...pass, ...scansPass, ...gates];
  const landing = { base: "main", headRef: "release/0.29", checks: pass, allChecks: tipGreen, files: ["api-doc.yaml"] };
  const approve = (who: string, authorAssociation = "MEMBER") => ({
    author: { login: who }, state: "APPROVED", commit: { oid: HEAD }, authorAssociation,
  });
  const maintainerOk = member(`Maintainer review (2026-12-21): approved at head ${HEAD}`);
  it("lands with a merge commit when a non-author approves the head", async () => {
    const r = await run({ ...landing, commits: ["kylenesbit\tweb-flow"], reviews: [approve("ada")] });
    expect(LANDING_METHOD).toBe("merge");
    expect(r.merges).toEqual([["pr", "merge", "7", "--merge", "--admin", "--match-head-commit", HEAD]]);
  });
  it("needs the branch green at its tip, the release gates included", async () => {
    const commits = ["kylenesbit\tweb-flow"];
    const noGates = await run(
      { ...landing, commits, reviews: [approve("ada")], allChecks: [...pass, ...scansPass], gateRuns: [] }, { dryRun: true },
    );
    expect(noGates.lines).toContain("Gate (Windows) / Platform: (Windows) (not reported)");
    expect(noGates.lines).toContain("gh workflow run release-gates.yml --ref release/0.29");
    const red = await run({ ...landing, commits, reviews: [approve("ada")], allChecks: [...tipGreen, scan("npx test", "fail")] });
    expect(red.merges).toEqual([]);
    expect(red.lines).toContain("is not green");
    const quarantine = scan("Cross Platform Tests / Linux: quarantined tests (not required)", "fail");
    const ok = await run({ ...landing, commits, reviews: [approve("ada")], allChecks: [...tipGreen, quarantine] });
    expect(ok.result.merged).toEqual([7]);
  });
  describe("reads the release gates from the runs of release-gates.yml", () => {
    const ok = gates.map(jobOf);
    const jobs = (over: Record<number, string>) => gates.map((g, i) => jobOf({ ...g, bucket: over[i] ?? "pass" }));
    const early = "2026-12-20T09:00:00Z";
    const late = "2026-12-20T11:00:00Z";
    const land = async (gateRuns: GateRun[], more: Fixture = {}) =>
      (await run({ ...landing, commits: ["kylenesbit\tweb-flow"], reviews: [approve("ada")], gateRuns, ...more }, { dryRun: true })).lines;
    const MERGES = "would merge (--merge)";
    const waitsOn = (lines: string, ...names: string[]) => {
      expect(lines).toContain("would wait");
      for (const n of names) expect(lines).toContain(n);
    };
    it("though gh pr checks never lists them", async () => {
      expect(await land([{ id: 9, jobs: ok }])).toContain(MERGES);
    });
    it("on exactly the pinned head", async () => {
      waitsOn(await land([{ id: 9, sha: OLD, jobs: ok }]), ...gates.map((g) => g.name));
      // Not even at the same tree, unless a run at the head reused it.
      waitsOn(await land([{ id: 9, sha: OLD, jobs: ok }], { trees: { [OLD]: P1, [HEAD]: P1 } }), gates[0].name);
      waitsOn(await land([{ id: 9, title: `Release gates on ${OLD}`, jobs: ok }]), gates[0].name);
    });
    it("and counts no check of that name from anywhere else, good or bad", async () => {
      waitsOn(await land([], { forged: gates }), ...gates.map((g) => g.name));
      expect(await land([{ id: 9, jobs: jobs({ 2: "fail" }) }], { forged: [{ ...gates[2], startedAt: "2099-01-01T00:00:00Z" }] })).toContain("is not green");
      expect(await land([{ id: 9, jobs: ok }], { forged: [scan(gates[1].name, "fail")] })).toContain(MERGES);
    });
    it("and lets each gate's own newest job decide, whichever run was touched last", async () => {
      const [mid, later] = ["2026-12-20T10:00:00Z", "2026-12-20T12:00:00Z"];
      // Run 8 passed, run 9 failed a gate, then one job of run 8 ran again: that moves
      // run 8's start, and its other jobs keep their old times.
      const again = (n: number, bucket = "pass") =>
        ({ id: 8, at: later, jobs: jobs({ [n]: bucket }).map((j, i) => ({ ...j, startedAt: i === n ? later : early })) });
      const failed = { id: 9, at: mid, jobs: jobs({ 1: "fail" }) };
      expect(await land([again(2), failed])).toContain("is not green");
      expect(await land([again(1), failed])).toContain(MERGES);
      expect(await land([again(1, "fail"), { id: 9, at: mid, jobs: ok }])).toContain("is not green");
      // The same inside a gate: another job's re-run brings a new roll-up, and not a new Windows result.
      const G = "Gate (Windows) / ";
      const [win, mac] = ["windows-latest", "macos-latest"].map((os) => `${G}Platform: (${os}) server (1/3)`);
      const job = (name: string, bucket: string, startedAt: string) => ({ ...jobOf({ name, bucket }), startedAt });
      const a = { id: 8, at: later, jobs: [...again(0).jobs, job(win, "pass", early), job(mac, "pass", later)] };
      const b = { id: 9, at: mid, jobs: [...jobs({ 0: "fail" }), job(win, "fail", mid), job(mac, "pass", mid)] };
      expect(await land([a, b])).toContain(win);
      expect(await land([a, b])).toContain("is not green");
      // Two of one name that started together: the worse one. One with no start time yet is the newest.
      expect(await land([{ id: 8, at: mid, jobs: ok }, failed])).toContain("is not green");
      waitsOn(await land([{ id: 8, at: early, jobs: jobs({ 1: "pending" }).map((j, i) => (i === 1 ? { ...j, startedAt: "" } : j)) }, { id: 9, at: later, jobs: ok }]), gates[1].name);
      // While its roll-up is to come, an older one does not stand.
      waitsOn(await land([{ id: 8, at: early, jobs: ok }, { id: 9, at: later, jobs: [...ok.slice(1), job(win, "pass", later)] }]), gates[0].name);
    });
    it("and waits for a run dispatched while an older one still ran", async () => {
      // Run 8's jobs start after run 9 is dispatched, which is queued behind it.
      const ran = { id: 8, at: early, jobs: ok.map((j) => ({ ...j, startedAt: "2026-12-20T12:00:00Z" })) };
      const next = (status: string) => land([ran, { id: 9, at: late, status, jobs: [] }]);
      for (const status of ["queued", "in_progress"]) waitsOn(await next(status), ...gates.map((g) => g.name));
      // Cancelled before it began, it decides nothing.
      expect(await next("completed")).toContain(MERGES);
    });
    it("and lets the run that started last decide, a re-run included", async () => {
      expect(await land([{ id: 8, at: early, jobs: ok }, { id: 9, at: late, jobs: jobs({ 1: "fail" }) }])).toContain("is not green");
      expect(await land([{ id: 8, at: late, jobs: jobs({ 1: "fail" }) }, { id: 9, at: early, jobs: ok }])).toContain("is not green");
      expect(await land([{ id: 8, at: early, jobs: jobs({ 1: "fail" }) }, { id: 9, at: late, jobs: ok }])).toContain(MERGES);
      // Newer runs with a gate still going, not begun, or skipped.
      expect(await land([{ id: 8, at: early, jobs: ok }, { id: 9, at: late, jobs: jobs({ 1: "pending" }) }])).toContain(`waits on ${gates[1].name}`);
      waitsOn(await land([{ id: 8, at: early, jobs: ok }, { id: 9, at: late, jobs: [] }]), ...gates.map((g) => g.name));
      waitsOn(await land([{ id: 8, at: early, jobs: ok }, { id: 9, at: late, jobs: jobs({ 1: "skipping" }) }]), gates[1].name);
    });
    it("and waits when they cannot be read", async () => {
      for (const gatesDown of ["runs", "jobs"] as const) {
        const lines = await land([{ id: 9, jobs: ok }], { gatesDown, forged: gates });
        expect(lines).toContain("would wait");
        expect(lines).toContain("the release gates could not be read");
      }
    });
    it("and reads a reused gate from the run its posted roll-up names", async () => {
      const [, , upgrade] = gates.map((g) => g.name);
      const now = (over: Record<number, string> = {}) => ({
        id: 9, at: late,
        jobs: [...jobs(over).slice(0, 2), jobOf({ name: "Gate (upgrade)", bucket: "skipping" }), jobOf({ name: "Mark the gates", bucket: "pass" })],
      });
      const ran = (over: object = {}) => ({ id: 8, at: early, sha: OLD, jobs: ok, ...over });
      const at = (gateRuns: GateRun[], more: Fixture = {}) =>
        land(gateRuns, { trees: { [OLD]: P1, [HEAD]: P1 }, reusedFrom: { [upgrade]: 8 }, ...more });
      expect(await at([now(), ran()])).toContain(MERGES);
      expect(await at([now(), ran({ sha: HEAD })])).toContain(MERGES);
      expect(await at([now(), ran({ jobs: jobs({ 2: "fail" }) })])).toContain("is not green");
      // Only that gate, and the named run's other results say nothing of this run's.
      expect(await at([now(), ran({ jobs: jobs({ 0: "fail" }) })])).toContain(MERGES);
      expect(await at([now({ 0: "fail" }), ran()])).toContain("is not green");
      // A newer failure on the head is not hidden by reusing an older pass.
      expect(await at([now(), ran(), { id: 7, at: "2026-12-20T10:00:00Z", jobs: jobs({ 2: "fail" }) }])).toContain("is not green");
      // Not a run with this tree, nor one of release-gates.yml.
      waitsOn(await at([now(), ran()], { trees: {} }), upgrade);
      waitsOn(await at([now(), ran()], { reusedFrom: { [upgrade]: 5 } }), upgrade);
      // Trees that cannot be read are not the same tree.
      expect(await at([now(), ran()], { trees: { [OLD]: "", [HEAD]: "" } })).toContain("the release gates could not be read");
    });
    it("and finds the reused run where release-gates.yml writes it", () => {
      const workflow = readFileSync(new URL("../../.github/workflows/release-gates.yml", import.meta.url), "utf8");
      expect(workflow).toContain('-f "output[title]=Reused: same tree"');
      expect(workflow).toContain('-f "output[summary]=Passed in $url, a run of a commit with this tree');
      expect(workflow).toContain("RUN_URL: ${{ github.server_url }}/${{ github.repository }}/actions/runs/${{ github.run_id }}");
    });
    it("and takes no gate as reused from a run cancelled before it began, though its mark job passed", async () => {
      // Every caller is skipped and `Mark the gates` is green, as after a reuse, and nothing was reused.
      const cancelled = {
        id: 9, at: late,
        jobs: [...gates.map((g) => jobOf({ name: g.name.split(" / ")[0], bucket: "skipping" })), jobOf({ name: "Mark the gates", bucket: "pass" })],
      };
      for (const sha of [HEAD, OLD]) {
        waitsOn(await land([cancelled, { id: 8, at: early, sha, jobs: ok }], { trees: { [OLD]: P1, [HEAD]: P1 } }), ...gates.map((g) => g.name));
      }
      // A run dispatched after it settles the gates.
      expect(await land([cancelled, { id: 10, at: "2026-12-20T12:00:00Z", jobs: ok }])).toContain(MERGES);
    });
  });
  describe("waits for no Mac", () => {
    const OLD_GATE = "Gate (macOS, Windows) / ";
    const PUSH = "Cross Platform Tests / ";
    const suites = [...[1, 2, 3, 4].map((n) => `server (${n}/4)`), "SDK, Console, skills, examples, scripts, CLI"];
    const named = (prefix: string, os: string, suite: string, over: object = {}) => ({ ...osJob(prefix, os, over), name: `${prefix}Platform: (${os}) ${suite}` });
    /** The Windows jobs, all passed but the first, which is `first`. */
    const windows = (prefix: string, first: object = {}) => suites.map((n, i) => named(prefix, "windows-latest", n, i ? {} : first));
    /** The Linux jobs a gate run lists too, skipped. */
    const linux = (prefix: string) => ["Linux: server integration", "Linux: quarantined tests (not required)"].map((n) => ({ ...osJob(prefix, "ubuntu-latest", { conclusion: "skipped" }), name: prefix + n }));
    const failed = { conclusion: "failure" };
    const running = { status: "in_progress", conclusion: null };
    const macs = (prefix: string, ...over: object[]) => over.map((o, i) => named(prefix, "macos-latest", `server (${i + 1}/3)`, o));
    const said = "Macs not passed: server (1/3) failed, server (2/3) running, server (3/3) cancelled";
    const land = async (fx: Fixture) =>
      (await run({ ...landing, commits: ["kylenesbit\tweb-flow"], reviews: [approve("ada")], ...fx }, { dryRun: true })).lines;
    const MERGES = "would merge (--merge)";
    const newGate = [...windows("Gate (Windows) / "), ...linux("Gate (Windows) / "), ...gates.map(jobOf)];
    const others = gates.slice(1).map(jobOf);
    const macRun = (jobs: object[], sha = HEAD) => [{ id: 70, title: `Release Mac tests on ${sha}`, jobs }];

    it("lands with the Mac tests running, missing or failed, and names each", async () => {
      const at = (macRuns?: Fixture["macRuns"]) => land({ gateRuns: [{ id: 9, jobs: newGate }], macRuns });
      const some = await at(macRun(macs("Release Mac tests / ", failed, running, lost)));
      expect(some).toContain(MERGES);
      expect(some).toContain(said);
      // None started, or only on another commit: no pass is claimed.
      for (const runs of [undefined, macRun(macs("Release Mac tests / ", {}, {}, {}), OLD)]) {
        const none = await at(runs);
        expect(none).toContain(MERGES);
        expect(none).toContain("Macs not passed: server (1/3) missing, server (2/3) missing, server (3/3) missing");
      }
      const all = await at(macRun(macs("Release Mac tests / ", {}, {}, {})));
      expect(all).toContain(MERGES);
      expect(all).not.toContain("Macs");
    });
    it("reads the Mac tests of the commit a reused gate was run on", async () => {
      const reused = [...gates.map((g) => ({ ...jobOf(g), name: g.name.split(" / ")[0], conclusion: "skipped" })), jobOf(scan("Mark the gates"))];
      const lines = await land({
        gateRuns: [{ id: 9, jobs: reused, at: "2026-12-20T12:00:00Z" }, { id: 8, sha: OLD, jobs: newGate }],
        trees: { [OLD]: P1, [HEAD]: P1 }, reusedFrom: Object.fromEntries(gates.map((g) => [g.name, 8])),
        macRuns: macRun(macs("Release Mac tests / ", failed, running, lost), OLD),
      });
      expect(lines).toContain(MERGES);
      expect(lines).toContain(said);
    });
    it("says so when the Mac tests cannot be read, and lands", async () => {
      const lines = await land({ gateRuns: [{ id: 9, jobs: newGate }], macRuns: "down" });
      expect(lines).toContain(MERGES);
      expect(lines).toContain("Macs not read (");
    });
    it("reads a platform gate that still runs the Macs by its Windows jobs, every one of them", async () => {
      const at = (jobs: object[], status = "in_progress") => land({ gateRuns: [{ id: 9, status, jobs: [...jobs, ...linux(OLD_GATE), ...others] as GateRun["jobs"] }] });
      const mac = macs(OLD_GATE, failed, running, lost);
      const going = await at([...windows(OLD_GATE), ...mac]);
      expect(going).toContain(MERGES);
      expect(going).toContain(said);
      const rollup = jobOf(scan(`${OLD_GATE}Platform: (macOS, Windows)`, "fail"));
      expect(await at([...windows(OLD_GATE), ...macs(OLD_GATE, failed, {}, {}), rollup], "completed")).toContain(MERGES);
      for (const missing of suites) {
        const part = await at([...windows(OLD_GATE).filter((j) => !j.name.endsWith(missing)), ...mac]);
        expect(part).toContain("would wait");
        expect(part).toContain(gates[0].name);
      }
      expect(await at([...windows(OLD_GATE, running), ...mac])).toContain("would wait");
      for (const bad of [failed, lost]) expect(await at([...windows(OLD_GATE, bad), ...mac, rollup], "completed")).toContain("is not green");
    });
    it("counts the Windows jobs of the tip's own push run, never its Macs or the roll-up over them", async () => {
      const bucket = (j: { name: string }, b: string) => scan(j.name, b);
      const at = (win: string, mac: string) => land({
        gateRuns: [{ id: 9, jobs: newGate }],
        allChecks: [
          ...pass, ...scansPass, ...windows(PUSH).map((j, i) => bucket(j, i ? "pass" : win)),
          ...macs(PUSH, {}, {}, {}).map((j) => bucket(j, mac)), scan(`${PUSH}${"Platform: (macOS, Windows)"}`, mac === "pending" ? "pending" : "fail"),
        ],
      });
      for (const mac of ["fail", "pending", "cancel"]) expect(await at("pass", mac)).toContain(MERGES);
      expect(await at("fail", "fail")).toContain("is not green");
      expect(await at("pending", "fail")).toContain("would wait");
    });
    it("waits for the gates when the tip's own push run passed", async () => {
      const lines = await land({ gateRuns: [{ id: 9, jobs: others }], allChecks: [...pass, ...scansPass, ...windows(PUSH).map((j) => scan(j.name)), scan(`${PUSH}Platform: (Windows)`)] });
      expect(lines).toContain("would wait");
      expect(lines).toContain(gates[0].name);
    });
    it("still stops on any other gate", async () => {
      const lines = await land({ gateRuns: [{ id: 9, jobs: newGate.map((j) => (j.name === gates[2].name ? { ...j, ...failed } : j)) }] });
      expect(lines).toContain("is not green");
      expect(lines).toContain(gates[2].name);
    });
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
    const entry = "---\ndate: 2026-12-21\npr: 7\nexception: e\nwhy: no other engineer could review\nevidence: the review on #7\n---\n";
    const logged = { [exceptionPath(7)]: entry };
    const noLog = await run({ ...landing, commits, comments: [maintainerOk, reviewed] });
    // Another PR's exception does not count.
    const other = await run({ ...landing, commits, comments: [maintainerOk, reviewed], onMain: { [exceptionPath(8)]: entry.replace("pr: 7", "pr: 8") } });
    expect(other.merges).toEqual([]);
    expect(noLog.merges).toEqual([]);
    expect(noLog.lines).toContain("logged: no");
    const noMarker = await run({ ...landing, commits, comments: [maintainerOk], onMain: logged });
    expect(noMarker.merges).toEqual([]);
    const ok = await run({ ...landing, commits, comments: [maintainerOk, reviewed], onMain: logged });
    expect(ok.merges[0][3]).toBe("--merge");
  });
  it("lands a patch line on the maintainer's approval and the review marker at the head, with no exception file", async () => {
    const patch = { ...landing, headRef: "release/0.28.9", commits: ["kylenesbit\tweb-flow"] };
    const ok = await run({ ...patch, comments: [maintainerOk, reviewed] });
    expect(ok.merges).toEqual([["pr", "merge", "7", "--merge", "--admin", "--match-head-commit", HEAD]]);
    // Either one missing, or naming another head, still refuses.
    const old = HEAD.replace(/^./, (c) => (c === "0" ? "1" : "0"));
    const at = (c: typeof maintainerOk, head: string) => ({ ...c, body: c.body.replaceAll(HEAD, head) });
    for (const comments of [
      [reviewed],
      [maintainerOk],
      [at(maintainerOk, old), reviewed],
      [maintainerOk, at(reviewed, old)],
      [maintainerOk, reviewed, member(`<!-- review: fail @${HEAD} -->`)],
    ]) {
      const r = await run({ ...patch, comments });
      expect(r.merges).toEqual([]);
      expect(r.lines).not.toContain("exceptions/7.md");
    }
    // The tip's checks and gates are still needed.
    const noGates = await run({ ...patch, comments: [maintainerOk, reviewed], allChecks: [...pass, ...scansPass] }, { dryRun: true });
    expect(noGates.merges).toEqual([]);
  });
  it("refuses a patch that goes past a patch's limits, whoever approves, and asks nothing of a minor", async () => {
    const asked: object[] = [];
    const patchCheck = ({ version, head }: { version: string; head: string }) => {
      asked.push({ version, head });
      return ["the patch gate fails against v0.28.8: codes:x", "6 user-visible fixes"];
    };
    const patch = { ...landing, headRef: "release/0.28.9", commits: ["kylenesbit\tweb-flow"], comments: [maintainerOk, reviewed] };
    for (const fx of [patch, { ...patch, reviews: [approve("ada")] }]) {
      const r = await run(fx, { patchCheck });
      expect(r.merges).toEqual([]);
      expect(r.lines).toContain("landing release/0.28.9: the patch gate fails against v0.28.8: codes:x; 6 user-visible fixes; not merged");
    }
    expect(asked[0]).toEqual({ version: "0.28.9", head: HEAD });
    const minor = await run({ ...landing, reviews: [approve("ada")] }, { patchCheck });
    expect([minor.result.merged, asked.length]).toEqual([[7], 2]);
  });
  it("counts no edited or hidden approval comment, with the Apps on or off", async () => {
    const patch = { ...landing, headRef: "release/0.28.9", commits: ["kylenesbit\tweb-flow"] };
    for (const change of [{ includesCreatedEdit: true }, { isMinimized: true }]) {
      const r = await run({ ...patch, comments: [{ ...maintainerOk, ...change }, reviewed] });
      expect(r.merges).toEqual([]);
      expect(r.lines).toContain("maintainer approval: no");
      // A new comment is how an edited approval is given again.
      const again = await run({ ...patch, comments: [{ ...maintainerOk, ...change }, maintainerOk, reviewed] });
      expect(again.result.merged).toEqual([7]);
    }
    // The same comment does not approve a code-owned path either.
    const owned = await run({
      checks: pass, files: [".github/CODEOWNERS"], comments: [{ ...maintainerOk, includesCreatedEdit: true }],
    });
    expect(owned.merges).toEqual([]);
  });
  it("refuses a patch line that carries a breaking title or a changeset above patch, whoever approves", async () => {
    const at = ".changeset/x.md";
    const changeset = (level: string) => `---\n"@malloy-publisher/server": ${level}\n---\n\nA note\n`;
    const land = (fx: Fixture, text: string | null = null, headRef = "release/0.28.9") =>
      run(
        { ...landing, headRef, commits: ["kylenesbit\tweb-flow"], comments: [maintainerOk, reviewed], ...fx },
        { landingTree: () => ({ list: () => [], read: (f: string) => (f === at ? text : null) }) },
      );
    const breaking = { commits: ["kylenesbit\tweb-flow\tfix: a (#8)", "kylenesbit\tweb-flow\tfeat(server)!: drop x (#9)\n\nbody"] };
    for (const fx of [breaking, { ...breaking, reviews: [approve("ada")] }]) {
      const r = await land(fx);
      expect(r.merges).toEqual([]);
      expect(r.lines).toContain("feat(server)!: drop x (#9)");
      expect(r.lines).toContain("not a patch");
    }
    for (const level of ["minor", "major"]) {
      const r = await land({ files: ["README.md", at] }, changeset(level));
      expect(r.merges).toEqual([]);
      expect(r.lines).toContain(`${at} (${level})`);
    }
    // One that cannot be read is refused, never taken as a patch.
    for (const text of [null, "no front matter"]) {
      const r = await land({ files: [at] }, text);
      expect(r.merges).toEqual([]);
      expect(r.lines).toContain(`${at} (unreadable)`);
    }
    // A patch changeset, a removed one, the directory's README and "!" in a body are no reason to refuse.
    expect((await land({ files: [at] }, changeset("patch"))).result.merged).toEqual([7]);
    expect((await land({ files: [at], removed: [at] })).result.merged).toEqual([7]);
    expect((await land({ files: [".changeset/README.md"] })).result.merged).toEqual([7]);
    expect((await land({ commits: ["kylenesbit\tweb-flow\tfix: a (#8)\n\nfeat!: not the subject"] })).result.merged).toEqual([7]);
    // A minor's landing may carry both, by its own rules.
    const minor = await land({ ...breaking, files: [at], reviews: [approve("ada")] }, changeset("minor"), "release/0.29");
    expect(minor.result.merged).toEqual([7]);
  });
  it("still needs the exception file for a minor, however its branch is named", async () => {
    for (const headRef of ["release/0.29", "release/0.29.0"]) {
      const r = await run({ ...landing, headRef, commits: ["kylenesbit\tweb-flow"], comments: [maintainerOk, reviewed] });
      expect(r.merges).toEqual([]);
      expect(r.lines).toContain("logged: no");
    }
  });
  it("refuses a landing whose upgrade guide is missing or stale, though a newer push run passed", async () => {
    const root = mkdtempSync(path.join(tmpdir(), "landing-guide-"));
    try {
      const dir = path.join(root, "docs/upgrading/0.30");
      const entry = (n: number) =>
        writeFileSync(
          path.join(dir, `${n}.md`),
          `---\nsection: clients\nbreaking: yes\nsituation: s${n}\nbefore: b\nafter: a\naction: x\n---\n`,
        );
      mkdirSync(dir, { recursive: true });
      const markers = ["entries: authors", "entries: clients", "entries: operators", "rollback", "checks"];
      writeFileSync(path.join(dir, "GUIDE.md"), markers.map((m) => `<!-- ${m} -->\n`).join("\n"));
      entry(1);
      // The pull request's run failed on the missing guide; the push run at the
      // same commit started later and passed, so it alone counts.
      const docs = (bucket: string, startedAt: string) => ({ name: "Docs checks", workflow: "build", bucket, startedAt });
      const allChecks = [...tipGreen, docs("fail", "2026-12-20T10:00:00Z"), docs("pass", "2026-12-20T11:00:00Z")];
      expect(tipVerdict(allChecks).state).toBe("pass");
      const pins: string[] = [];
      const land = () =>
        run(
          { ...landing, headRef: "release/0.30", commits: ["kylenesbit\tweb-flow"], reviews: [approve("ada")], allChecks },
          { landingTree: (sha) => (pins.push(sha), fsTree(root)) },
        );
      const missing = await land();
      expect(missing.merges).toEqual([]);
      expect(missing.lines).toContain("docs/upgrading-to-0.30.md: not assembled");
      const write = () => expect(upgradeGuide(["0.30", "--write", "--root", root]).code).toBe(0);
      write();
      expect((await land()).result.merged).toEqual([7]);
      entry(2);
      const stale = await land();
      expect(stale.merges).toEqual([]);
      expect(stale.lines).toContain("docs/upgrading-to-0.30.md: differs from docs/upgrading/0.30/");
      expect(new Set(pins)).toEqual(new Set([HEAD]));
    } finally {
      rmSync(root, { recursive: true, force: true });
    }
  });
  it("refuses a landing whose tree cannot be read", async () => {
    const r = await run(
      { ...landing, commits: ["kylenesbit\tweb-flow"], reviews: [approve("ada")] },
      { landingTree: () => { throw new Error("git fetch failed; refused"); } },
    );
    expect(r.merges).toEqual([]);
    expect(r.lines).toContain("git fetch failed; refused");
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

describe("what the maintainer is asked about, on a PR of ours", () => {
  const ours = { author: { login: "kylenesbit", is_bot: false } };
  const main = { ...ours, checks: pass, comments: [reviewed] };
  const into = { ...ours, base: "release/0.29", required: ["DCO"], checks: [dco], comments: [reviewed] };
  const plain = ["packages/server/src/service/query/q.ts"];
  const OWNED = ["packages/server/src/mcp/tools/a.ts"];
  const ACCESS = ["packages/server/src/listener_auth.ts"];
  const kyle = { __typename: "User", login: "kylenesbit", databaseId: 148360916 };
  const LINK = "Design approved: https://github.com/malloydata/publisher/issues/50#issuecomment-900";
  const design = {
    body: "Maintainer design approval (2026-12-23): package lists return a short entry", isMinimized: false,
    lastEditedAt: null, editor: null, author: kyle, issue: { number: 50 }, pullRequest: null,
  };
  const breaking = { title: "feat(server)!: x", files: plain };
  /** The review marker, naming the design comments the reviewer compared the PR with. */
  const accepts = (ids: string) => member(`<!-- review: pass @${HEAD} tier: medium checks: ${ALWAYS_PASS} design: ${ids} -->`);
  const merged = async (fx: Fixture) => (await run(fx)).result.merged.length === 1;

  it("merges a code-owned change into main on the independent review alone", async () => {
    expect(await merged({ ...main, files: OWNED })).toBe(true);
    const r = await run({ ...main, files: OWNED, comments: [] });
    expect(r.merges).toEqual([]);
    expect(r.lines).toContain("the independent review's marker");
  });
  it("needs the review marker at this head, and the security one on a security path", async () => {
    expect(await merged({ ...main, files: OWNED, comments: [member(`<!-- review: pass @${OLD} -->`)] })).toBe(false);
    const files = ["packages/server/src/errors.ts"];
    const r = await run({ ...main, files });
    expect(r.merges).toEqual([]);
    expect(r.lines).toContain(`security-review: pass @${HEAD}`);
    expect(await merged({ ...main, files, comments: [reviewed, secReviewed] })).toBe(true);
    expect(await merged({ ...main, files, comments: [reviewed, approval] })).toBe(true);
    expect(await merged({ ...main, files, comments: [approval] })).toBe(false);
  });
  it("asks about an access, secret, plan or gate path, into main and into a release branch", async () => {
    for (const files of [ACCESS, ["docs/plans/0.99.0-plan.md"], ["x.ts<-packages/server/src/storage/secrets.ts"], [".github/CODEOWNERS"]]) {
      const r = await run({ ...main, files, comments: [reviewed, secReviewed] });
      expect(r.merges).toEqual([]);
      expect(r.lines).toContain("asks the maintainer about changed paths");
      expect(await merged({ ...main, files, comments: [reviewed, secReviewed, approval] })).toBe(true);
    }
    const comments = [reviewedAt("high"), secReviewed];
    expect((await run({ ...into, files: ACCESS, comments })).lines).toContain("into release/0.29: asks the maintainer");
    expect(await merged({ ...into, files: ACCESS, comments: [...comments, approval] })).toBe(true);
  });
  it("takes a plan edit the reviewer marks records-only, into main and into a release branch", async () => {
    const files = ["docs/plans/0.99.0-plan.md"];
    const marked = (plan: string) => [member(`<!-- review: pass @${HEAD} tier: high checks: ${ALWAYS_PASS}${plan} -->`), secReviewed];
    for (const base of [main, into]) {
      expect(await merged({ ...base, files, comments: marked(" plan: records-only") })).toBe(true);
      for (const other of ["", " plan: changes-scope", " plan: records-only-mostly", " plan:", " plan: records only"]) {
        expect(await merged({ ...base, files, comments: marked(other) })).toBe(false);
      }
      expect((await run({ ...base, files, comments: marked("") })).lines).toContain('says "plan: records-only"');
    }
    // It covers the plan only, and never a plan that is renamed or removed.
    const comments = marked(" plan: records-only");
    expect(await merged({ ...main, files: [...files, ...ACCESS], comments })).toBe(false);
    expect(await merged({ ...main, files, removed: files, comments })).toBe(false);
    expect(await merged({ ...main, files: [`docs/plans/0.98.0-plan.md<-${files[0]}`], comments })).toBe(false);
    expect(await merged({ ...main, title: breaking.title, files, comments })).toBe(false);
    const old = member(`<!-- review: pass @${OLD} plan: records-only -->`);
    expect(await merged({ ...main, files, comments: [old, ...marked("")] })).toBe(false);
  });
  it("asks about a breaking title, a title it cannot read, and a changeset above patch or unreadable", async () => {
    const changeset = ".changeset/a.md";
    for (const fx of [
      breaking,
      { title: "Make lists shorter", files: plain },
      { files: [...plain, changeset], repo: { [changeset]: '---\n"@malloy-publisher/server": minor\n---\n\nx\n' } },
      { files: [...plain, changeset], repo: { [changeset]: "not a changeset" } },
    ]) {
      const r = await run({ ...main, ...fx });
      expect(r.merges).toEqual([]);
      expect(r.lines).toContain("asks the maintainer about a breaking change");
      expect(await merged({ ...main, ...fx, comments: [reviewed, approval] })).toBe(true);
    }
    expect((await run({ ...into, ...breaking })).lines).toContain("asks the maintainer about a breaking change");
    const patch = { files: [...plain, changeset], repo: { [changeset]: '---\n"@malloy-publisher/server": patch\n---\n\nx\n' } };
    expect(await merged({ ...main, ...patch })).toBe(true);
  });
  it("takes the maintainer's design approval on an issue for a breaking change", async () => {
    for (const base of [main, into]) {
      expect(await merged({ ...base, ...breaking, comments: [accepts("900")], body: `Text.\n\n${LINK}\n`, linked: { 900: design } })).toBe(true);
    }
  });
  it("asks when the review marker does not name exactly the design comments linked", async () => {
    const fx = { ...main, ...breaking, body: LINK, linked: { 900: design, 901: design } };
    for (const marker of [reviewed, accepts("901"), accepts("900,901"), accepts("900, x"), accepts("")]) {
      expect(await merged({ ...fx, comments: [marker] })).toBe(false);
    }
    const two = { ...fx, body: `${LINK}\n${LINK.replace("900", "901")}` };
    expect(await merged({ ...two, comments: [accepts("900")] })).toBe(false);
    expect(await merged({ ...two, comments: [accepts("901,900")] })).toBe(true);
  });
  it("counts a marker for our PR into main, and plan: and design: anywhere, only unedited from the maintainer's account", async () => {
    const colleague = (c: object) => ({ ...c, author: { login: "colleague" } });
    const edited = (c: object) => ({ ...c, includesCreatedEdit: true });
    const plan = member(`<!-- review: pass @${HEAD} tier: high checks: ${ALWAYS_PASS} plan: records-only -->`);
    const designed = { ...breaking, body: LINK, linked: { 900: design } };
    for (const other of [colleague, edited]) {
      expect(await merged({ ...main, files: OWNED, comments: [other(reviewed)] })).toBe(false);
      expect(await merged({ ...main, files: ["packages/server/src/errors.ts"], comments: [reviewed, other(secReviewed)] })).toBe(false);
      for (const base of [main, into]) {
        expect(await merged({ ...base, files: ["docs/plans/0.99.0-plan.md"], comments: [other(plan), secReviewed] })).toBe(false);
        expect(await merged({ ...base, ...designed, comments: [other(accepts("900"))] })).toBe(false);
      }
      expect(await merged({ ...into, files: plain, comments: [other(reviewed)] })).toBe(true);
    }
    // A colleague's fail still voids a pass.
    const fail = colleague(member(`<!-- review: fail @${HEAD} -->`));
    expect(await merged({ ...main, files: OWNED, comments: [reviewed, fail] })).toBe(false);
  });
  it("asks about every PR into a release branch that is not ours, except a clean sync", async () => {
    const colleague = { author: { login: "colleague", is_bot: false } };
    expect(await merged({ ...into, ...pureSync(), files: plain, ...colleague })).toBe(true);
    for (const who of [colleague, { cross: true }, { author: { login: "app/dependabot", is_bot: true } }]) {
      const r = await run({ ...into, files: plain, ...who });
      expect(r.merges).toEqual([]);
      expect(r.lines).toContain("a PR that is not ours");
      expect(await merged({ ...into, files: plain, comments: [reviewed, approval], ...who })).toBe(true);
      expect(await merged({ ...into, ...breaking, comments: [accepts("900")], body: LINK, linked: { 900: design }, ...who })).toBe(false);
    }
  });
  it("takes one on a plan's merged PR, or the approval that plan merged on", async () => {
    const plan = { number: 50, merged: true, baseRefName: "main", headRefOid: OLD, files: { nodes: [{ path: "docs/plans/0.99.0-plan.md" }] } };
    const on = (body: string, pullRequest: unknown) => ({
      ...main, ...breaking, comments: [accepts("900")], body: LINK, linked: { 900: { ...design, body, issue: { number: 50 }, pullRequest } },
    });
    const line = `Maintainer review (2026-12-22): approved at head ${OLD}`;
    expect(await merged(on(design.body, plan))).toBe(true);
    expect(await merged(on(line, plan))).toBe(true);
    for (const other of [
      { ...plan, merged: false }, { ...plan, baseRefName: "release/0.30" }, { ...plan, headRefOid: HEAD },
      { ...plan, files: { nodes: [{ path: "docs/other.md" }] } },
    ]) expect(await merged(on(line, other))).toBe(false);
  });
  it("refuses a design approval by another account, edited, hidden, reworded, on another issue or missing", async () => {
    for (const change of [
      { author: { ...kyle, databaseId: 1 } }, { author: null }, { isMinimized: true }, { lastEditedAt: "2026-12-23T00:00:00Z" },
      { editor: { login: "x" } }, { body: "Looks good" }, { issue: { number: 51 } },
    ]) {
      expect(await merged({ ...main, ...breaking, comments: [accepts("900")], body: LINK, linked: { 900: { ...design, ...change } } })).toBe(false);
    }
    const fx = { ...main, ...breaking, comments: [accepts("900")] };
    expect(await merged({ ...fx, body: LINK })).toBe(false);
    // Every line must hold, one that is no link, or links another repository, included.
    for (const body of [`${LINK}\nDesign approved: yes`, LINK.replace("malloydata/publisher", "other/repo"), `<!--\n${LINK}\n-->`]) {
      expect(await merged({ ...fx, body, linked: { 900: design } })).toBe(false);
    }
  });
  it("never takes a design approval for a changed access path", async () => {
    const fx = { ...main, title: breaking.title, files: ACCESS, comments: [accepts("900"), secReviewed], body: LINK, linked: { 900: design } };
    expect(await merged(fx)).toBe(false);
  });
  it("asks about a sync merge's own difference only", async () => {
    const sync = { ...into, ...pureSync(), files: ACCESS, comments: [reviewedAt("high"), secReviewed] };
    expect(await merged(sync)).toBe(true);
    const extra = [{ file: ACCESS[0], status: "modified", patch: "@@ -1 +1 @@\n-a\n+b" }];
    expect((await run({ ...sync, mergeExtra: extra })).lines).toContain("asks the maintainer about changed paths");
  });
  it("keeps the code owner's rule for a colleague, a fork and another bot", async () => {
    for (const who of [{}, { cross: true, ...ours }, { author: { login: "app/dependabot", is_bot: true } }]) {
      const held = await run({ checks: pass, files: OWNED, comments: [reviewed], ...who });
      expect(held.merges).toEqual([]);
      expect(held.lines).toContain("touches code-owned paths");
      expect(await merged({ checks: pass, files: OWNED, comments: [approval], ...who })).toBe(true);
    }
    expect(await merged({ ...main, files: OWNED, author: { login: "app/publisher-agent-author", is_bot: true } })).toBe(true);
  });
  it("names both kinds of reason", () => {
    expect(askReasons({ title: "feat!: x", changes: [{ file: ACCESS[0], status: "modified" }], tree: null }))
      .toEqual({ breaking: ["feat!: x"], paths: ACCESS });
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
  const conflictsOnly = member(`<!-- review: pass @${HEAD} checks: ${ALWAYS_PASS} -->`);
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
      expect(held.lines).toContain("a tier in the review marker");
      const tiered = await run({ ...into, ...pureSync(), comments: [reviewed], ...shape });
      expect(tiered.merges[0][3]).toBe("--squash");
    }
  });
  it("tiers a sync/ branch of another minor", async () => {
    const r = await run({ ...into, base: "release/0.30", ...pureSync("release/0.30"), comments: [conflictsOnly] });
    expect(r.merges).toEqual([]);
    expect(r.lines).toContain("a tier in the review marker");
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
  const body = `<!-- review: pass @${HEAD} tier: medium checks: ${ALWAYS_PASS} -->`;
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
      base: "main", headRef: "release/0.29", checks: pass, allChecks: [...pass, ...scansPass, ...gates],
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
  const conflictsOnly = member(`<!-- review: pass @${HEAD} checks: ${ALWAYS_PASS} -->`);
  const evil = [{ file: "packages/server/src/service/query/q.ts", status: "modified", patch: "@@ -1 +1 @@\n-a\n+b" }];
  it("tiers an evil merge (right name and parents, a change of its own in the tree), and still merges it as a merge", async () => {
    const untiered = await run({ ...into, ...pureSync(), mergeExtra: evil, comments: [conflictsOnly] });
    expect(untiered.merges).toEqual([]);
    expect(untiered.lines).toContain("a tier in the review marker");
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
    const ok = await run({ ...into, ...pureSync(), mergeExtra: undone, comments: [reviewedAt("high"), secReviewed, approval] });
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
  it("merges behind when what it lacks touches other files of its package, or its scripts/, .github/ or docs/", async () => {
    for (const [mine, theirs] of [
      ["packages/sdk/src/a.ts", "packages/sdk/src/other.ts"],
      ["scripts/a.mjs", "scripts/b.mjs"],
      [".github/a.yml", ".github/b.yml"],
      ["docs/a.md", "docs/b.md"],
    ]) {
      const r = await run({ ...into, files: [mine], lackedFiles: [theirs] });
      expect(r.result.merged).toEqual([7]);
    }
  });
  it("refuses when those commits touch a lockfile", async () => {
    for (const lock of ["bun.lock", "package-lock.json", "packages/server/package.json"]) {
      await held({ lackedFiles: [lock] }, `touch a lockfile (${lock})`);
    }
  });
  it("refuses when those commits touch a security path", async () => {
    await held({ lackedFiles: ["Dockerfile"] }, "touch a security path (Dockerfile)");
  });
  it("merges a high-tier PR behind its branch when what it lacks touches only other files", async () => {
    const high = { comments: [reviewedAt("high"), secReviewed], noPatch: files };
    const r = await run({ ...into, ...high, lackedFiles: ["README.md", "packages/sdk/src/other.ts"] });
    expect(r.result.merged).toEqual([7]);
    await held({ ...high, lackedFiles: ["packages/sdk/src/a.ts"] }, "touch files it touches (packages/sdk/src/a.ts)");
  });
  it("merges behind when the only shared files are docs and GitHub reports the PR mergeable", async () => {
    const docs = ["docs/upgrading-to-9.9.md"];
    const r = await run({ ...into, files: [...files, ...docs], lackedFiles: [...docs, "packages/server/src/x.ts"] });
    expect(r.result.merged).toEqual([7]);
    expect(r.calls.some((c) => c.includes("state,headRefOid,baseRefName,headRefName,isCrossRepository,mergeable"))).toBe(true);
  });
  it("refuses a shared docs file when GitHub reports the PR conflicting or unknown", async () => {
    const docs = ["docs/upgrading-to-9.9.md"];
    for (const mergeable of ["CONFLICTING", "UNKNOWN"]) {
      await held(
        { files: docs, lackedFiles: docs, mergeable },
        `touch docs it touches (docs/upgrading-to-9.9.md) and GitHub reports the PR ${mergeable}, not MERGEABLE`,
      );
    }
  });
  it("refuses a shared docs file beside a shared code file, naming the code file", async () => {
    const docs = ["docs/upgrading-to-9.9.md"];
    const r = await held({ files: [...files, ...docs], lackedFiles: [...docs, ...files] }, "touch files it touches (packages/sdk/src/a.ts)");
    expect(r.lines).not.toContain("touch docs it touches");
  });
  it("refuses a shared docs file that is a security path, though GitHub reports the PR mergeable", async () => {
    const docs = ["docs/security-posture.md"];
    await held({ files: docs, lackedFiles: docs }, "touch a security path (docs/security-posture.md)");
  });
  it("refuses a shared docs file that a commit it lacks renames, though GitHub reports the PR mergeable", async () => {
    await held({ files: ["docs/x.md"], lackedFiles: ["skills/x/SKILL.md<-docs/x.md"] }, "touch files it touches (docs/x.md)");
  });
  it("refuses a shared docs file that the PR renames, though GitHub reports the PR mergeable", async () => {
    await held({ files: ["skills/x/SKILL.md<-docs/x.md"], lackedFiles: ["docs/x.md"] }, "touch files it touches (docs/x.md)");
  });
  it("refuses a shared docs file when either side's rename information is missing", async () => {
    const docs = ["docs/x.md"];
    // No status, on either side's listing alone.
    await held({ files: [...docs, "docs/mine.md"], lackedFiles: docs, noStatus: ["docs/mine.md"] }, "touch files it touches (docs/x.md)");
    await held({ files: docs, lackedFiles: [...docs, "docs/theirs.md"], noStatus: ["docs/theirs.md"] }, "touch files it touches (docs/x.md)");
    // A removal may be a rename GitHub did not pair.
    await held({ files: docs, lackedFiles: docs, removed: docs }, "touch files it touches (docs/x.md)");
  });
  it("refuses a shared file that is not Markdown under docs/, though GitHub reports the PR mergeable", async () => {
    for (const file of ["README.md", "docs/a.json"]) {
      await held({ files: [file], lackedFiles: [file] }, `touch files it touches (${file})`);
    }
  });
  it("refuses when the compare lists GitHub's maximum of 300 files", async () => {
    await held({ lackedFiles: Array.from({ length: 300 }, (_, i) => `README${i}.md`) }, "the files it lacks could not all be read");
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

describe("a PR into main labelled cross-platform", () => {
  const labelled = { checks: pass, files: ["scripts/a.mjs"], labels: ["cross-platform"], headRef: "fix/x" };
  const passed: [string, string, string] = ["2", "completed", "success"];

  it("merges once the platform suite passed at the pinned head", async () => {
    const r = await run({ ...labelled, platform: { [HEAD]: [passed] } });
    expect(r.dispatches).toEqual([]);
    expect(r.merges).toEqual([["pr", "merge", "7", "--squash", "--admin", "--subject", "fix: x (#7)", "--match-head-commit", HEAD]]);
    expect(r.calls.some((c) => c[1]?.includes(`commits/${HEAD}/check-runs?check_name=`))).toBe(true);
  });

  it("dispatches the suite once on the PR's branch when there is no run, waits, then merges on its pass", async () => {
    let rounds = 0;
    const r = await run({ ...labelled }, {
      afterSleep: (fx) => {
        rounds++;
        if (rounds === 1) fx.platform = { [HEAD]: [["5", "in_progress", ""]] };
        if (rounds === 3) fx.platform = { [HEAD]: [["5", "completed", "success"]] };
      },
    });
    expect(r.dispatches).toEqual([["workflow", "run", "cross-platform-nightly.yml", "--ref", "fix/x"]]);
    expect(r.result.merged).toEqual([7]);
  });

  it("refuses the merge when the suite failed at the pinned head", async () => {
    const r = await run({ ...labelled, platform: { [HEAD]: [passed, ["3", "completed", "failure"]] } });
    expect(r.merges).toEqual([]);
    expect(r.dispatches).toEqual([]);
    expect(r.lines).toContain(`failed at ${HEAD.slice(0, 10)}`);
  });

  it("merges without a Mac that never ran, naming it, but not without Windows or past a Mac failure", async () => {
    const P = "Cross Platform Tests / ";
    const at = (mac: object, win: object, platform: Fixture["platform"], more: Fixture = {}) =>
      run({
        ...labelled, ...more, platform, platformRuns: { ...more.platformRuns, 9: [osJob(P, "windows-latest", win), osJob(P, "macos-latest", mac)] },
      }, { dryRun: true });
    const failed: Fixture["platform"] = { [HEAD]: [["3", "completed", "failure"]] };
    // Given up by GitHub; still queued, with no roll-up yet.
    for (const r of [await at(lost, {}, failed), await at(queued, {}, {})]) {
      expect(r.lines).toContain("would merge");
      expect(r.lines).toContain("Windows passed at");
      expect(r.lines).toContain("Macs unavailable, so not run: server (1/3)");
    }
    expect((await at(lost, lost, failed)).lines).toContain(`failed at ${HEAD.slice(0, 10)}`);
    expect((await at({ conclusion: "failure" }, {}, failed)).lines).toContain(`failed at ${HEAD.slice(0, 10)}`);
    // The Mac failed at an earlier head of the PR's branch, and got no machine since.
    const earlier = await at(lost, {}, failed, {
      earlierRuns: [{ id: 8, sha: OLD, branch: "fix/x" }], platformRuns: { 8: [osJob(P, "macos-latest", { conclusion: "failure" })] },
    });
    expect(earlier.lines).toContain(`failed at ${HEAD.slice(0, 10)}`);
  });

  it("does not count a pass at an older head", async () => {
    const r = await run({ ...labelled, platform: { [OLD]: [passed] } }, { dryRun: true });
    expect(r.merges).toEqual([]);
    expect(r.lines).toContain(`no Cross Platform Tests / Platform: (macOS, Windows) at ${HEAD.slice(0, 10)}`);
  });

  it("does not count a skipped or cancelled run as a pass", async () => {
    for (const conclusion of ["skipped", "cancelled", "neutral"]) {
      const r = await run({ ...labelled, platform: { [HEAD]: [["4", "completed", conclusion]] } }, { dryRun: true });
      expect(r.merges).toEqual([]);
    }
  });

  it("dispatches nothing on a dry run", async () => {
    const r = await run({ ...labelled }, { dryRun: true });
    expect(r.dispatches).toEqual([]);
    expect(r.lines).toContain("would wait");
  });

  it("refuses a fork's PR it cannot dispatch on", async () => {
    const r = await run({ ...labelled, cross: true });
    expect(r.dispatches).toEqual([]);
    expect(r.merges).toEqual([]);
    expect(r.lines).toContain("a fork's branch cannot be dispatched");
  });

  it("times out when no pass arrives", async () => {
    const r = await run({ ...labelled }, { afterSleep: () => {}, waitTimeout: 60 });
    expect(r.dispatches).toHaveLength(1);
    expect(r.result.timedOut).toEqual([7]);
  });

  it("times out when every dispatch fails, counted from the first try", async () => {
    const r = await run({ ...labelled, dispatchDown: true }, { afterSleep: () => {}, waitTimeout: 60 });
    expect(r.dispatches.length).toBeGreaterThan(0);
    expect(r.result.timedOut).toEqual([7]);
  });

  it("leaves an unlabelled PR alone", async () => {
    const r = await run({ checks: pass, files: ["scripts/a.mjs"] });
    expect(r.dispatches).toEqual([]);
    expect(r.result.merged).toEqual([7]);
  });

  it("dispatches at the pin, beside the head's Linux CI, not after it, once the head is reviewed", async () => {
    let rounds = 0;
    const comments = [member(`<!-- review: pass @${HEAD} tier: medium checks: drift=pass -->`)];
    const r = await run({ ...labelled, comments, checks: [{ name: "ci", bucket: "pending" }] }, {
      afterSleep: (fx) => {
        rounds++;
        if (rounds === 2) fx.platform = { [HEAD]: [["5", "in_progress", ""]] };
        if (rounds === 4) fx.checks = pass;
        if (rounds === 6) fx.platform = { [HEAD]: [passed] };
      },
    });
    expect(r.dispatches).toEqual([["workflow", "run", "cross-platform-nightly.yml", "--ref", "fix/x"]]);
    expect(r.lines).toContain("7: dispatched cross-platform-nightly.yml on fix/x at the pin");
    expect(r.lines.indexOf("at the pin")).toBeLessThan(r.lines.indexOf("required checks pending"));
    expect(r.result.merged).toEqual([7]);
  });

  it("dispatches nothing at the pin without a passing review marker naming the full head", async () => {
    for (const comments of [
      [],
      [member(`<!-- review: pass @${HEAD.slice(0, 10)} -->`)],
      [member(`<!-- review: pass @${OLD} -->`)],
      [member(`<!-- review: pass @${HEAD} -->`), member(`<!-- review: fail @${HEAD} -->`)],
    ]) {
      let rounds = 0;
      const r = await run({ ...labelled, comments, checks: [{ name: "ci", bucket: "pending" }] }, {
        afterSleep: (fx) => {
          rounds++;
          if (rounds === 2) fx.checks = pass;
          if (rounds === 4) fx.platform = { [HEAD]: [passed] };
        },
      });
      expect(r.lines).not.toContain("at the pin");
      // The merge still needs the run: dispatched once Linux passed.
      expect(r.dispatches).toHaveLength(1);
      expect(r.lines.indexOf("dispatched")).toBeGreaterThan(r.lines.indexOf("required checks pending"));
      expect(r.result.merged).toEqual([7]);
    }
  });

  it("dispatches nothing at the pin when a run is already at the head, or the diff is unflagged", async () => {
    const running = await run({ ...labelled, platform: { [HEAD]: [passed] } });
    expect(running.dispatches).toEqual([]);
    const plain = await run({ checks: pass, files: ["README.md"] });
    expect(plain.dispatches).toEqual([]);
  });

  it("times out a platform run queued past the limit, counted from the dispatch", async () => {
    let rounds = 0;
    const r = await run({ ...labelled }, {
      waitTimeout: 60,
      afterSleep: (fx) => {
        rounds++;
        // Queued a minute before the dispatch: the later of the two counts.
        if (rounds === 2) fx.platform = { [HEAD]: [["5", "queued", "", new Date(T0 - 60_000).toISOString()]] };
      },
    });
    expect(r.dispatches).toHaveLength(1);
    expect(r.result.timedOut).toEqual([7]);
    expect(r.lines).toContain(`queued at ${HEAD.slice(0, 10)}, 1 minutes after it was queued`);
    // Not before the limit, from the dispatch at T0.
    expect(r.sleeps.reduce((a, b) => a + b, 0)).toBeGreaterThan(60_000);
  });

  it("times out a queued run it did not dispatch, counted from its queueing", async () => {
    const r = await run(
      { ...labelled, platform: { [HEAD]: [["5", "queued", "", new Date(T0).toISOString()]] } },
      { waitTimeout: 60, afterSleep: () => {} },
    );
    expect(r.dispatches).toEqual([]);
    expect(r.result.timedOut).toEqual([7]);
  });

  it("does not time out a platform run in progress", async () => {
    let rounds = 0;
    const r = await run({ ...labelled }, {
      waitTimeout: 60,
      afterSleep: (fx) => {
        rounds++;
        if (rounds === 5) fx.platform = { [HEAD]: [["5", "in_progress", ""]] };
        if (rounds === 150) fx.platform = { [HEAD]: [passed] };
      },
    });
    expect(r.result.timedOut).toEqual([]);
    expect(r.result.merged).toEqual([7]);
  });
});

describe("a PR into main whose diff the cross-platform rule matches", () => {
  // A shell script matches a path rule (scripts/ci/cross-platform-rules.json).
  const matching = { checks: pass, files: ["scripts/dev/x.sh"], headRef: "fix/x" };
  const passed: [string, string, string] = ["2", "completed", "success"];

  it("refuses the merge when the matcher cannot run", async () => {
    const r = await run({ ...matching, labels: ["cross-platform"] }, {
      platformMatch: () => { throw new Error("rules file unreadable"); },
    });
    expect(r.merges).toEqual([]);
    expect(r.result.held).toEqual([7]);
    expect(r.lines).toContain("could not run the cross-platform matcher on the PR's diff (rules file unreadable); refused");
  });

  it("counts a file list GitHub cut short as a match", async () => {
    const r = await run({ checks: pass, files: ["README.md"], changedFiles: 3500 }, { dryRun: true });
    expect(r.merges).toEqual([]);
    expect(r.lines).toContain("file list cut short in 1 of 3500 files listed");
    expect(r.lines).toContain(`no Cross Platform Tests / Platform: (macOS, Windows) at ${HEAD.slice(0, 10)}`);
  });

  it("refuses the merge when the diff cannot be read", async () => {
    const r = await run({ checks: pass, files: ["README.md"], matchStatus: 1 });
    expect(r.merges).toEqual([]);
    expect(r.lines).toContain("could not run the cross-platform matcher");
  });

  it("requires the platform run with no label", async () => {
    const r = await run({ ...matching }, { dryRun: true });
    expect(r.merges).toEqual([]);
    expect(r.lines).toContain("the diff is platform-sensitive (**/*.{sh,ps1,cmd,bat} in scripts/dev/x.sh)");
    expect(r.lines).toContain(`no Cross Platform Tests / Platform: (macOS, Windows) at ${HEAD.slice(0, 10)}`);
  });

  it("still requires the platform run after a person removes the label", async () => {
    let rounds = 0;
    const r = await run({ ...matching, labels: ["cross-platform"] }, {
      afterSleep: (fx) => {
        rounds++;
        if (rounds === 1) fx.labels = [];
        if (rounds === 3) fx.platform = { [HEAD]: [passed] };
      },
    });
    expect(r.dispatches).toEqual([["workflow", "run", "cross-platform-nightly.yml", "--ref", "fix/x"]]);
    expect(r.lines).toContain("the diff is platform-sensitive");
    // Not merged until the platform pass, three rounds in.
    expect(r.sleeps).toHaveLength(3);
    expect(r.result.merged).toEqual([7]);
  });

  it("matches a code file whose diff GitHub left out", async () => {
    const r = await run({ checks: pass, files: ["packages/server/src/huge.ts"], noPatch: ["packages/server/src/huge.ts"] }, { dryRun: true });
    expect(r.merges).toEqual([]);
    expect(r.lines).toContain("(diff not shown) in packages/server/src/huge.ts");
  });

  it("merges an unmatched, unlabelled diff without the platform run", async () => {
    const r = await run({ checks: pass, files: ["scripts/a.mjs"], patches: { "scripts/a.mjs": "@@ -1 +1 @@\n-a\n+b" } });
    expect(r.calls.some((c) => c[1]?.includes("/check-runs?check_name="))).toBe(false);
    expect(r.result.merged).toEqual([7]);
  });
});
