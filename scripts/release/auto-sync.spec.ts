// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Specs for scripts/release/auto-sync.mjs: a fake `gh` answers from fixtures,
// and the local merge runs on a real scratch repository.

import { describe, expect, it } from "bun:test";
import { spawnSync } from "node:child_process";
import { mkdtempSync, readFileSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import {
  attest,
  check,
  checked,
  checkJobName,
  jobsAcrossAttempts,
  releaseVersion,
  verdict,
  EVIDENCE_BOT,
  issueBody,
  issueMarker,
  mergeLocally,
  parseArgs,
  plan,
  publish,
  SYNC_CHECKS,
  SYNC_CONTEXT,
} from "./auto-sync.mjs";
import { syncMergeExtra } from "./merge-when-green.mjs";

const MAIN = "2222222222bbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
const REL = "1111111111aaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const TREE = "3333333333cccccccccccccccccccccccccccccc";
const MERGED = "4444444444dddddddddddddddddddddddddddddd";

type Call = string[];
/** A fake gh: `answers` maps a predicate over the args to an answer; every call is recorded. */
function fakeGh(answers: [(a: string[]) => boolean, { status?: number; stdout?: string; stderr?: string }][]) {
  const calls: Call[] = [];
  const gh = (args: string[]) => {
    calls.push(args);
    for (const [when, r] of answers) if (when(args)) return { status: 0, stdout: "", stderr: "", ...r };
    throw new Error(`unexpected gh ${args.join(" ")}`);
  };
  return { gh, calls };
}
const has = (...parts: string[]) => (a: string[]) => parts.every((p) => a.some((x) => x.includes(p)));

describe("mergeLocally, on a real repository", () => {
  const dir = mkdtempSync(join(tmpdir(), "auto-sync-"));
  const git = (args: string[]) =>
    spawnSync("git", ["-C", dir, ...args], {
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
  const release = sh(["rev-parse", "rel"]);
  const main = sh(["rev-parse", "main"]);

  it("makes the clean merge, with the release tip and main as its parents, which merge-when-green reads as clean", () => {
    const r = mergeLocally({ git, release, main, message: "m" });
    expect(r.outcome).toBe("clean");
    expect(sh(["rev-parse", `${r.head}^1`])).toBe(release);
    expect(sh(["rev-parse", `${r.head}^2`])).toBe(main);
    expect(sh(["rev-parse", `${r.head}^{tree}`])).toBe(r.tree);
    expect(syncMergeExtra({ first: release, second: main, head: r.head, git })).toEqual([]);
  });
  it("names the conflicted files and makes no commit", () => {
    sh(["checkout", "-q", "main"]);
    put("a.txt", "a on main\n");
    sh(["commit", "-qam", "main again"]);
    const r = mergeLocally({ git, release, main: sh(["rev-parse", "main"]), message: "m" });
    expect(r).toEqual({ outcome: "conflict", files: ["a.txt"] });
  });
});

describe("plan", () => {
  it("syncs each open release branch that lacks main, minors and patch lines alike, at its tip", () => {
    const { gh } = fakeGh([
      [has("/branches?"), { stdout: "main\nrelease/0.29\nrelease/0.28.6\nrelease/notes\nsync/0.29-abc\n" }],
      [has("/branches/"), { stdout: `${REL}\n` }],
      [has("pr", "list"), { stdout: "[]" }],
      [has("/git/ref/tags/"), { status: 1 }],
      [has("/contents/ledger.json"), { status: 1 }],
      [has("/compare/"), { stdout: "3\n" }],
    ]);
    expect(plan({ gh, main: MAIN })).toEqual([
      { branch: "release/0.28.6", minor: "0.28.6", main: MAIN, release: REL },
      { branch: "release/0.29", minor: "0.29", main: MAIN, release: REL },
    ]);
  });
  it("skips a branch that has landed, and one main is already in", () => {
    const ledger = (statuses: string[]) => ({ stdout: Buffer.from(JSON.stringify({ steps: statuses.map((status) => ({ status })) })).toString("base64") });
    const { gh, calls } = fakeGh([
      [has("/branches?"), { stdout: "release/0.29\nrelease/0.30\nrelease/0.31\nrelease/0.32\nrelease/0.33\nrelease/0.28.6\n" }],
      [(a) => a.includes("pr") && a.includes("release/0.29"), { stdout: '[{"number":3000,"state":"OPEN"}]' }],
      [(a) => a.includes("pr") && a.includes("release/0.30"), { stdout: '[{"number":2990,"state":"CLOSED"},{"number":2999,"state":"MERGED"}]' }],
      [has("pr", "list"), { stdout: "[]" }],
      [has("/git/ref/tags/v0.31.0"), { stdout: "refs/tags/v0.31.0\n" }],
      [has("/git/ref/tags/"), { status: 1 }],
      [has("release-state/0320"), ledger(["done", "done"])],
      [has("release-state/0330"), ledger(["done", "pending"])],
      [has("/contents/ledger.json"), { status: 1 }],
      [has("/compare/"), { stdout: "0\n" }],
    ]);
    expect(plan({ gh, main: MAIN }).map((e) => [e.branch, e.skip])).toEqual([
      ["release/0.28.6", `main at ${MAIN.slice(0, 10)} is already in it`],
      ["release/0.29", "its landing PR #3000 is open"],
      ["release/0.30", "its landing PR #2999 has merged"],
      ["release/0.31", "v0.31.0 is released"],
      ["release/0.32", "its ledger (release-state/0320) is closed: every step is done"],
      ["release/0.33", `main at ${MAIN.slice(0, 10)} is already in it`],
    ]);
    expect(calls.find((c) => c[0] === "pr")).toEqual(["pr", "list", "--base", "main", "--head", "release/0.28.6", "--state", "all", "--json", "number,state"]);
    expect(calls.some((c) => c.some((x) => x.includes("git/ref/tags/v0.28.6")))).toBe(true);
    expect(calls.some((c) => c.some((x) => x.includes("ref=release-state/0286")))).toBe(true);
    expect(releaseVersion("0.29")).toBe("0.29.0");
  });
});

describe("check", () => {
  const git = (args: string[]) => {
    if (args[0] === "merge-tree") {
      return args.includes("conflicting")
        ? { status: 1, stdout: `${TREE}\na.ts\na.ts\n\nAuto-merging a.ts\n`, stderr: "" }
        : { status: 0, stdout: `${TREE}\n`, stderr: "" };
    }
    if (args[0] === "commit-tree") return { status: 0, stdout: `${MERGED}\n`, stderr: "" };
    return { status: 0, stdout: "", stderr: "" };
  };
  it("merges each tip locally, and runs the install, builds, drift, typecheck and lint on a clean one, stopping at the first failure", () => {
    const ran: string[] = [];
    const entries = [
      { branch: "release/0.29", minor: "0.29", main: MAIN, release: REL },
      { branch: "release/0.30", minor: "0.30", main: MAIN, release: REL },
      { branch: "release/0.31", minor: "0.31", main: MAIN, release: "conflicting" },
      { branch: "release/0.32", skip: "x" },
    ];
    const out = check({
      entries, git,
      run: (cmd: string, args: string[]) => {
        ran.push([cmd, ...args].join(" "));
        return ran.length > SYNC_CHECKS.length && args.includes("typecheck") ? 1 : 0;
      },
    });
    expect(SYNC_CHECKS.map(([name]) => name)).toEqual(["install", "generate", "build:sdk", "drift", "typecheck", "lint"]);
    expect(out[0]).toMatchObject({ outcome: "clean", tree: TREE, head: MERGED });
    expect(checked(out[0])).toBe(true);
    expect(out[1].checks).toEqual({ install: "pass", generate: "pass", "build:sdk": "pass", drift: "pass", typecheck: "fail" });
    expect(checked(out[1])).toBe(false);
    expect(out[2]).toMatchObject({ outcome: "conflict", files: ["a.ts"] });
    expect(out[2].checks).toBeUndefined();
    expect(out[3].outcome).toBeUndefined();
    expect(ran.filter((r) => r.includes("lint"))).toHaveLength(1);
  });
});

describe("verdict", () => {
  const git = (args: string[]) => {
    if (args[0] === "merge-tree") {
      return args.includes("conflicting")
        ? { status: 1, stdout: `${TREE}\na.ts\n\nAuto-merging a.ts\n`, stderr: "" }
        : { status: 0, stdout: `${TREE}\n`, stderr: "" };
    }
    if (args[0] === "commit-tree") return { status: 0, stdout: `${MERGED}\n`, stderr: "" };
    return { status: 0, stdout: "", stderr: "" };
  };
  it("makes each merge again and takes a clean one's checks from its check job's conclusion, never from what that job wrote", () => {
    const entries = [
      { branch: "release/0.29", minor: "0.29", main: MAIN, release: REL },
      { branch: "release/0.30", minor: "0.30", main: MAIN, release: REL },
      { branch: "release/0.31", minor: "0.31", main: MAIN, release: "conflicting" },
      { branch: "release/0.32", minor: "0.32", main: MAIN, release: REL },
      { branch: "release/0.33", skip: "x" },
    ];
    const jobs = [
      { name: checkJobName("release/0.29"), conclusion: "success", url: "u1" },
      { name: checkJobName("release/0.30"), conclusion: "failure", url: "u2" },
      { name: checkJobName("release/0.31"), conclusion: "failure", url: "u3" },
    ];
    const out = verdict({ entries, git, jobs });
    expect(checkJobName("release/0.29")).toBe("Check release/0.29");
    expect(out[0]).toMatchObject({ outcome: "clean", tree: TREE });
    expect(checked(out[0])).toBe(true);
    expect(checked(out[1])).toBe(false);
    expect(out[1].checkJob).toEqual({ conclusion: "failure", url: "u2" });
    expect(out[2]).toMatchObject({ outcome: "conflict", files: ["a.ts"] });
    expect(checked(out[3])).toBe(false);
    expect(out[3].checkJob.conclusion).toBe("missing");
    expect(out[4].outcome).toBeUndefined();
  });
});

describe("jobsAcrossAttempts", () => {
  it("reads each job from the newest attempt that ran it, and leaves out one no attempt ran", () => {
    const attempts: Record<number, { name: string; conclusion: string; url: string }[]> = {
      1: [{ name: "Check release/0.29", conclusion: "success", url: "a1" }, { name: "Check release/0.30", conclusion: "failure", url: "a1b" }],
      2: [{ name: "Check release/0.30", conclusion: "success", url: "a2" }],
      3: [{ name: "Each merge's verdict", conclusion: "", url: "a3" }],
    };
    const asked: number[] = [];
    const jobs = jobsAcrossAttempts({ attempt: 3, listJobs: (n: number) => (asked.push(n), attempts[n] ?? []) });
    expect(asked).toEqual([3, 2, 1]);
    expect(jobs.find((j) => j.name === "Check release/0.29")?.url).toBe("a1");
    expect(jobs.find((j) => j.name === "Check release/0.30")?.url).toBe("a2");
    const out = verdict({
      entries: [{ branch: "release/0.31", minor: "0.31", main: MAIN, release: REL }],
      git: (args: string[]) => (args[0] === "merge-tree" ? { status: 0, stdout: `${TREE}\n`, stderr: "" } : { status: 0, stdout: `${MERGED}\n`, stderr: "" }),
      jobs,
    });
    expect(checked(out[0])).toBe(false);
    expect(out[0].checkJob.conclusion).toBe("missing");
  });
});

const passed = Object.fromEntries(SYNC_CHECKS.map(([n]) => [n, "pass"]));
const clean = { branch: "release/0.29", minor: "0.29", main: MAIN, release: REL, outcome: "clean", tree: TREE, head: MERGED, checks: passed };
const NAME = `sync/0.29-${MAIN.slice(0, 10)}`;

describe("publish", () => {
  it("cuts the sync branch at the checked tip, merges main on GitHub, opens the PR and supersedes an older sync", () => {
    let listed = 0;
    const { gh, calls } = fakeGh([
      [has("pr", "list", "--base"), {}],
      [has("git/refs"), {}],
      [has("/merges"), { stdout: `${MERGED}\n` }],
      [has(`git/commits/${MERGED}`), { stdout: `${TREE}\n` }],
      [has("pr", "create"), { stdout: "https://github.com/o/r/pull/3001\n" }],
      [has("pr", "close"), {}],
      [has("issue", "list"), { stdout: "[]" }],
    ]);
    const answering = (args: string[]) => {
      if (args[0] === "pr" && args[1] === "list") {
        listed++;
        return {
          status: 0, stderr: "",
          stdout: JSON.stringify([
            { number: 2990, headRefName: "sync/0.29-0123456789", isCrossRepository: false },
            { number: 2991, headRefName: "sync/0.28.6-0123456789", isCrossRepository: false },
            { number: 2992, headRefName: "fix/x", isCrossRepository: false },
            ...(listed > 1 ? [{ number: 3001, headRefName: NAME, isCrossRepository: false }] : []),
          ]),
        };
      }
      return gh(args);
    };
    const out = publish({ entries: [clean], gh: answering });
    expect(out).toEqual([{ branch: "release/0.29", pr: 3001, head: MERGED, tree: TREE }]);
    expect(calls.find((c) => c.includes("git/refs") || c.some((x) => x.endsWith("git/refs")))).toContain(`sha=${REL}`);
    expect(calls.find((c) => c.some((x) => x.endsWith("/merges")))).toEqual(expect.arrayContaining([`base=${NAME}`, `head=${MAIN}`]));
    const closed = calls.filter((c) => c[0] === "pr" && c[1] === "close").map((c) => c[2]);
    expect(closed).toEqual(["2990"]);
  });
  it("refuses a head whose tree is not the one checked, and deletes the branch it made", () => {
    const { gh, calls } = fakeGh([
      [has("pr", "list", "--base"), { stdout: "[]" }],
      [(a) => a.includes("DELETE"), {}],
      [has("git/refs"), {}],
      [has("/merges"), { stdout: `${MERGED}\n` }],
      [has(`git/commits/${MERGED}`), { stdout: "5555555555eeeeeeeeeeeeeeeeeeeeeeeeeeeeee\n" }],
      [has("issue", "list"), { stdout: "[]" }],
      [has("issue", "create"), { stdout: "https://github.com/o/r/issues/77\n" }],
    ]);
    const lines: string[] = [];
    expect(publish({ entries: [clean], gh, log: (l: string) => lines.push(l) })).toEqual([]);
    expect(calls.some((c) => c.includes("DELETE") && c.some((x) => x.endsWith(`heads/${NAME}`)))).toBe(true);
    expect(calls.some((c) => c[0] === "pr" && c[1] === "create")).toBe(false);
    expect(lines.join("\n")).toContain("not the checked");
  });
  it("pushes nothing for a conflict or a failed check: one issue per branch, updated while open", () => {
    const conflict = { ...clean, outcome: "conflict", files: ["packages/server/src/a.ts"], tree: undefined, head: undefined, checks: undefined };
    const first = fakeGh([[has("issue", "list"), { stdout: "[]" }], [has("issue", "create"), { stdout: "https://github.com/o/r/issues/77\n" }]]);
    publish({ entries: [conflict], gh: first.gh });
    expect(first.calls.some((c) => c.includes("git/refs") || c[0] === "pr")).toBe(false);
    const body = first.calls.find((c) => c[1] === "create")!;
    expect(body.join(" ")).toContain("packages/server/src/a.ts");
    expect(body.join(" ")).toContain(issueMarker("release/0.29"));
    const again = fakeGh([
      [has("issue", "list"), { stdout: JSON.stringify([{ number: 77, body: `x\n${issueMarker("release/0.29")}` }]) }],
      [has("issue", "edit"), {}],
    ]);
    publish({ entries: [{ ...clean, checks: { ...passed, typecheck: "fail", lint: undefined } }], gh: again.gh });
    expect(again.calls.find((c) => c[1] === "edit")?.slice(0, 3)).toEqual(["issue", "edit", "77"]);
    const failed = issueBody({ ...clean, checks: {}, checkJob: { conclusion: "failure", url: "https://github.com/o/r/actions/runs/1/job/2" } });
    expect(failed).toContain("its check job ended failure (https://github.com/o/r/actions/runs/1/job/2)");
  });
  it("closes a branch's open sync issue once a sync of it is clean, through the issues token", () => {
    const { gh } = fakeGh([
      [has("pr", "list", "--base"), { stdout: "[]" }],
      [has("git/refs"), {}],
      [has("/merges"), { stdout: `${MERGED}\n` }],
      [has(`git/commits/${MERGED}`), { stdout: `${TREE}\n` }],
      [has("pr", "create"), { stdout: "https://github.com/o/r/pull/3001\n" }],
    ]);
    const issues = fakeGh([
      [has("issue", "list"), { stdout: JSON.stringify([{ number: 77, body: issueMarker("release/0.29") }]) }],
      [has("issue", "close"), {}],
    ]);
    publish({ entries: [clean], gh, issues: issues.gh });
    expect(issues.calls.find((c) => c[1] === "close")?.slice(0, 3)).toEqual(["issue", "close", "77"]);
  });
  it("skips a skipped branch without a call", () => {
    const { gh, calls } = fakeGh([]);
    expect(publish({ entries: [{ branch: "release/0.29", skip: "its landing PR #3000 is open" }], gh })).toEqual([]);
    expect(calls).toEqual([]);
  });
});

describe("attest", () => {
  it("posts publisher/sync-checks on a published head whose tree is the one checked, and on no other", () => {
    const { gh, calls } = fakeGh([
      [has(`git/commits/${MERGED}`), { stdout: `${TREE}\n` }],
      [has("git/commits/"), { stdout: "other\n" }],
      [has("/statuses/"), {}],
    ]);
    attest({
      published: [
        { branch: "release/0.29", pr: 1, head: MERGED, tree: TREE },
        { branch: "release/0.30", pr: 2, head: REL, tree: TREE },
      ],
      gh,
    });
    const posted = calls.filter((c) => c.some((x) => x.includes("/statuses/")));
    expect(posted).toHaveLength(1);
    expect(posted[0]).toEqual(expect.arrayContaining([`repos/{owner}/{repo}/statuses/${MERGED}`, `context=${SYNC_CONTEXT}`, "state=success"]));
    expect(EVIDENCE_BOT).toBe("malloy-publisher-ci-evidence[bot]");
  });
});

describe("parseArgs", () => {
  it("needs each command's files and a full main sha", () => {
    expect(parseArgs(["plan", "--main", MAIN, "--out", "p.json"])).toEqual({ command: "plan", main: MAIN, out: "p.json" });
    expect(() => parseArgs(["plan", "--out", "p.json"])).toThrow("plan needs --main");
    expect(() => parseArgs(["plan", "--main", "abc", "--out", "p"])).toThrow("full sha");
    expect(() => parseArgs(["push"])).toThrow("usage");
    expect(parseArgs(["check", "--in", "p.json", "--branch", "release/0.29"])).toEqual({ command: "check", in: "p.json", branch: "release/0.29" });
    expect(() => parseArgs(["check", "--in", "p.json"])).toThrow("check needs --branch");
    expect(parseArgs(["verdict", "--in", "p.json", "--out", "c.json"]).command).toBe("verdict");
  });
});

describe("sync-release-branches.yml", () => {
  const text = readFileSync(join(import.meta.dir, "../../.github/workflows/sync-release-branches.yml"), "utf8");
  const wf = Bun.YAML.parse(text) as {
    on: Record<string, unknown>;
    permissions: Record<string, string>;
    concurrency: { "cancel-in-progress": boolean };
    jobs: Record<string, { name?: string; if?: string; needs?: string | string[]; permissions?: Record<string, string>; environment?: string; steps: { run?: string; uses?: string; with?: Record<string, unknown> }[] }>;
  };
  it("runs on each push to main, one run at a time, never cancelling one", () => {
    expect(wf.on.push).toEqual({ branches: ["main"] });
    expect(wf.concurrency["cancel-in-progress"]).toBe(false);
    expect(wf.permissions).toEqual({});
  });
  it("runs the merged tree's code only in a job that can write nothing", () => {
    const writes = (j: { permissions?: Record<string, string> }) => Object.values(j.permissions ?? {}).includes("write");
    expect(wf.jobs.check.permissions).toEqual({ contents: "read" });
    expect(wf.jobs.check.environment).toBeUndefined();
    expect(wf.jobs.check.steps.some((s) => /auto-sync\.mjs"? check/.test(s.run ?? ""))).toBe(true);
    for (const [id, job] of Object.entries(wf.jobs)) {
      if (id === "check") continue;
      expect(`${id}: ${job.steps.some((s) => /\bbun (install|run)\b/.test(s.run ?? ""))}`).toBe(`${id}: false`);
      for (const s of job.steps.filter((x) => x.uses?.startsWith("actions/checkout"))) {
        expect(s.with?.["persist-credentials"]).toBe(false);
      }
    }
    expect(writes(wf.jobs.check)).toBe(false);
  });
  it("reads the verdict in a job that installs nothing, from each check job's conclusion, by the name the script looks up", () => {
    expect(wf.jobs.check.name).toBe("Check ${{ matrix.branch }}");
    expect(checkJobName("${{ matrix.branch }}")).toBe(wf.jobs.check.name);
    expect(wf.jobs.verdict.needs).toEqual(["plan", "check"]);
    expect(wf.jobs.verdict.permissions).toEqual({ contents: "read", actions: "read" });
    expect(wf.jobs.verdict.steps.some((s) => /auto-sync\.mjs verdict/.test(s.run ?? ""))).toBe(true);
    expect(wf.jobs.check.steps.some((s) => s.uses?.startsWith("actions/upload-artifact"))).toBe(false);
    expect(wf.jobs.publish.needs).toBe("verdict");
  });
  it("is off until both Apps are configured, and pins every action by sha", () => {
    expect(wf.jobs.plan.if).toContain("vars.RELEASE_APP_CLIENT_ID != ''");
    expect(wf.jobs.plan.if).toContain("vars.CI_EVIDENCE_CLIENT_ID != ''");
    expect(wf.jobs.publish.if).toContain("vars.RELEASE_APP_CLIENT_ID != ''");
    expect(wf.jobs.attest.if).toContain("vars.CI_EVIDENCE_CLIENT_ID != ''");
    expect(wf.jobs.merge.if).toContain("vars.RELEASE_APP_CLIENT_ID != ''");
    for (const [id, job] of Object.entries(wf.jobs)) {
      for (const s of job.steps.filter((x) => x.uses)) expect(`${id}: ${s.uses}`).toMatch(/@[0-9a-f]{40}$/);
    }
  });
  it("posts the evidence status only from the ci-evidence environment's job, which holds nothing else", () => {
    expect(wf.jobs.attest.environment).toBe("ci-evidence");
    expect(text).toContain("CI_EVIDENCE_PRIVATE_KEY");
    expect(wf.jobs.attest.steps.filter((s) => s.run).map((s) => s.run!.trim())).toEqual([
      expect.stringContaining("auto-sync.mjs attest"),
    ]);
  });
});
