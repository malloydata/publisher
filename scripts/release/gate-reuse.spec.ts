// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { mkdirSync, mkdtempSync, readFileSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import {
  baselineOf,
  calledWorkflows,
  ancestorOf,
  candidateRuns,
  decide,
  downgradePassed,
  hashOfCommit,
  local,
  namedSha,
  RECORD_CODE,
  TRUSTED_BRANCH,
  findReusable,
  recordOf,
  WORKFLOW,
  workflowsHash,
} from "./gate-reuse.mjs";
import { GATES } from "./statuses.mjs";

const TREE = "t".repeat(40);
const HASH = "h".repeat(64);
const NOW = Date.parse("2026-12-19T12:00:00Z");
const REPO = "malloydata/publisher";

const run = (over: Record<string, unknown> = {}) => ({
  id: 1,
  status: "completed",
  event: "workflow_dispatch",
  path: WORKFLOW,
  head_branch: "main",
  head_sha: "f".repeat(40),
  head_repository: { full_name: REPO },
  head_commit: { tree_id: TREE },
  created_at: "2026-12-19T10:00:00Z",
  ...over,
});

const mark = (context: string, state = "success", description = state) => ({
  context,
  state,
  description,
  url: `https://example.test/runs/${context}`,
});

describe("candidateRuns", () => {
  const opts = { tree: TREE, now: NOW, days: 14, repoName: REPO, runId: 9 };

  it("keeps completed push and dispatch runs of the same tree, newest first", () => {
    const older = run({
      id: 2,
      event: "push",
      created_at: "2026-12-18T00:00:00Z",
    });
    const newer = run({ id: 3 });
    expect(candidateRuns([older, newer], opts).map((r) => r.id)).toEqual([
      3, 2,
    ]);
  });

  it("drops another tree, this run, a running run, another event or repository, or an old run", () => {
    const runs = [
      run({ head_commit: { tree_id: "x".repeat(40) } }),
      run({ id: 9 }),
      run({ status: "in_progress" }),
      run({ event: "pull_request" }),
      run({ head_repository: { full_name: "fork/publisher" } }),
      run({ path: ".github/workflows/other.yml" }),
      run({ created_at: "2026-12-01T00:00:00Z" }),
      run({ head_commit: null }),
    ];
    expect(candidateRuns(runs, opts)).toEqual([]);
  });
});

describe("a run dispatched on a commit", () => {
  const opts = { tree: TREE, now: NOW, days: 14, repoName: REPO, runId: 9 };
  const HEAD = "a".repeat(40);
  const COMMIT = "c".repeat(40);
  const OTHER_TREE = "x".repeat(40);
  // Dispatched with --ref main -f commit=COMMIT: its head commit is main's
  // head, of another tree; it tested COMMIT.
  const dispatched = run({
    id: 4,
    head_sha: HEAD,
    head_commit: { tree_id: OTHER_TREE },
    display_title: `Release gates on ${COMMIT}`,
  });

  it("reads the tested commit from the run's name", () => {
    expect(namedSha(dispatched)).toBe(COMMIT);
    expect(
      namedSha(run({ display_title: "fix(server): a push's title" })),
    ).toBe(null);
    expect(
      namedSha(run({ display_title: `Release gates on ${COMMIT} ` })),
    ).toBe(null);
  });

  it("matches the tree of the commit it tested, not of its head commit", () => {
    const treeOf = (sha: string) => (sha === COMMIT ? TREE : null);
    expect(candidateRuns([dispatched], { ...opts, treeOf })).toEqual([
      dispatched,
    ]);
    expect(
      candidateRuns([dispatched], { ...opts, tree: OTHER_TREE, treeOf }),
    ).toEqual([]);
    // A commit the clone does not know is no candidate.
    expect(candidateRuns([dispatched], opts)).toEqual([]);
  });

  it("reads a run that tested its own head from the run", () => {
    const own = run({
      id: 5,
      head_sha: HEAD,
      display_title: `Release gates on ${HEAD}`,
    });
    expect(candidateRuns([own], opts)).toEqual([own]);
  });

  // A minor's landing: the release branch's tip was gated by a dispatch on the
  // branch; the landing merge commit on main has the tip's tree, and its own
  // dispatch (--ref main -f commit=<merge>) marks it from the tip's run.
  it("carries the tip's marks to a landing merge commit with the same tree", async () => {
    const TIP = "b".repeat(40);
    const tipRun = run({
      id: 6,
      head_sha: TIP,
      head_branch: "release/0.29",
      display_title: `Release gates on ${TIP}`,
    });
    const marks = [
      mark("publisher/cross-platform"),
      mark("publisher/main-thread"),
      mark(
        "publisher/upgrade",
        "success",
        "success from 0.28.6; downgrade passed",
      ),
    ];
    const reused = await findReusable({
      tree: TREE,
      hash: HASH,
      runId: 9,
      repoName: REPO,
      now: NOW,
      listRuns: async () => [tipRun],
      readRecord: async () => ({ tree: TREE, workflowsHash: HASH, marks }),
      latestOf: async () => "0.28.6",
      treeOf: () => null,
      hashAt: async () => HASH,
      // The tip is the landing merge's second parent.
      isAncestor: async (sha: string) => sha === TIP,
    });
    expect(Object.keys(reused).sort()).toEqual([...GATES].sort());
    // Not when the landing's tree differs from the tip's.
    expect(
      await findReusable({
        tree: OTHER_TREE,
        hash: HASH,
        runId: 9,
        repoName: REPO,
        now: NOW,
        listRuns: async () => [tipRun],
        readRecord: async () => ({ tree: TREE, workflowsHash: HASH, marks }),
        latestOf: async () => "0.28.6",
        hashAt: async () => HASH,
        isAncestor: async () => true,
      }),
    ).toEqual({});
  });
});

describe("decide", () => {
  const record = (marks: unknown[], over = {}) => ({
    tree: TREE,
    workflowsHash: HASH,
    marks,
    ...over,
  });

  it("reuses each passing gate, across records", () => {
    const newest = record([mark("publisher/main-thread")]);
    const older = record([mark("publisher/cross-platform")]);
    const reused = decide([newest, older], { tree: TREE, hash: HASH });
    expect(Object.keys(reused).sort()).toEqual([
      "publisher/cross-platform",
      "publisher/main-thread",
    ]);
  });

  it("lets the newest verdict settle a gate: an older success never outranks a newer failure", () => {
    const newest = record([mark("publisher/main-thread", "failure")]);
    const older = record([
      mark("publisher/cross-platform"),
      mark("publisher/main-thread"),
    ]);
    const reused = decide([newest, older], { tree: TREE, hash: HASH });
    expect(Object.keys(reused)).toEqual(["publisher/cross-platform"]);
  });

  it("reuses nothing from another tree or other gate workflows", () => {
    const marks = [mark("publisher/cross-platform")];
    expect(
      decide(
        [record(marks, { tree: "x" }), record(marks, { workflowsHash: "y" })],
        {
          tree: TREE,
          hash: HASH,
        },
      ),
    ).toEqual({});
  });

  it("never reuses a failure, or a mark with no link", () => {
    const bare = { ...mark("publisher/main-thread"), url: "" };
    expect(
      decide([record([mark("publisher/cross-platform", "failure"), bare])], {
        tree: TREE,
        hash: HASH,
      }),
    ).toEqual({});
  });

  it("reuses the upgrade gate only from npm's latest of now", () => {
    const up = (d: string) => record([mark("publisher/upgrade", "success", d)]);
    const opts = {
      tree: TREE,
      hash: HASH,
      baselines: { "publisher/upgrade": "0.27.3" },
    };
    const ok = "success from 0.27.3; downgrade passed";
    expect(decide([up(ok)], opts)["publisher/upgrade"]).toEqual({
      url: "https://example.test/runs/publisher/upgrade",
      description: ok,
    });
    expect(decide([up("success from 0.27.2; downgrade passed")], opts)).toEqual(
      {},
    );
    expect(decide([up("success")], opts)).toEqual({});
    expect(decide([up(ok)], { tree: TREE, hash: HASH })).toEqual({});
  });

  it("never reuses an upgrade run whose downgrade did not run and pass", () => {
    const up = (d: string) => record([mark("publisher/upgrade", "success", d)]);
    const opts = {
      tree: TREE,
      hash: HASH,
      baselines: { "publisher/upgrade": "0.27.3" },
    };
    // A release branch's run under a rollback floor (--target) skips it.
    for (const d of [
      "success from 0.27.3",
      "success from 0.27.3; downgrade skipped: rollback floor v0.29.0 declared in docs/plans/0.30.0-plan.md",
      "success from 0.27.3; downgrade not run: no report",
      "success from 0.27.3; downgrade passed (edited)",
    ]) {
      expect(decide([up(d)], opts)).toEqual({});
    }
    expect(downgradePassed("success from 0.27.3; downgrade passed")).toBe(true);
  });
});

describe("baselineOf", () => {
  it("reads the version a description names", () => {
    expect(baselineOf("success from 0.27.3")).toBe("0.27.3");
    expect(baselineOf("success from v0.28.0-rc.1")).toBe("0.28.0-rc.1");
    expect(baselineOf("success")).toBeNull();
    expect(baselineOf("failure from 0.27.3")).toBeNull();
    expect(baselineOf(undefined)).toBeNull();
  });
});

describe("findReusable", () => {
  const base = {
    tree: TREE,
    hash: HASH,
    runId: 9,
    repoName: REPO,
    now: NOW,
    listRuns: async () => [run()],
    readRecord: async () => ({
      tree: TREE,
      workflowsHash: HASH,
      marks: [
        mark("publisher/cross-platform"),
        mark(
          "publisher/upgrade",
          "success",
          "success from 0.27.3; downgrade passed",
        ),
      ],
    }),
    latestOf: async () => "0.27.3",
    hashAt: async () => HASH,
    isAncestor: async () => true,
  };

  it("finds the gates to reuse", async () => {
    expect(Object.keys(await findReusable(base)).sort()).toEqual([
      "publisher/cross-platform",
      "publisher/upgrade",
    ]);
  });

  it("fails closed when the run list cannot be read", async () => {
    const listRuns = async () => {
      throw new Error("502");
    };
    expect(await findReusable({ ...base, listRuns })).toEqual({});
  });

  it("skips a run whose record cannot be read", async () => {
    const readRecord = async () => {
      throw new Error("no artifact");
    };
    expect(await findReusable({ ...base, readRecord })).toEqual({});
  });

  it("does not reuse the upgrade gate when npm cannot be read", async () => {
    const latestOf = async () => {
      throw new Error("offline");
    };
    expect(Object.keys(await findReusable({ ...base, latestOf }))).toEqual([
      "publisher/cross-platform",
    ]);
  });

  it("never reuses a run of a branch other than main or a release branch", async () => {
    for (const head_branch of [
      "ci/edited-gates",
      "train/0.28.0",
      "release/sdk-0.0.191",
      "",
      undefined,
    ]) {
      expect(
        await findReusable({
          ...base,
          listRuns: async () => [run({ head_branch })],
        }),
      ).toEqual({});
    }
    expect(TRUSTED_BRANCH.test("release/0.30")).toBe(true);
    expect(TRUSTED_BRANCH.test("main")).toBe(true);
  });

  it("hashes the gate code at the run's head itself, rejecting a record that says otherwise", async () => {
    const seen: string[] = [];
    // The code at the run's head is not this run's: not reused, whatever the record says.
    const other = async (sha: string) => {
      seen.push(sha);
      return "o".repeat(64);
    };
    expect(await findReusable({ ...base, hashAt: other })).toEqual({});
    expect(seen).toEqual(["f".repeat(40)]);
    // The record's own hash disagrees with the code that ran.
    const lying = async () => ({
      tree: TREE,
      workflowsHash: "o".repeat(64),
      marks: [mark("publisher/cross-platform")],
    });
    expect(await findReusable({ ...base, readRecord: lying })).toEqual({});
  });

  it("never reuses a run whose head is not in the tested commit's history", async () => {
    // Dispatched on a tag named like a release branch, at a commit of its own.
    const tagged = run({
      head_branch: "release/9.9",
      head_sha: "9".repeat(40),
    });
    // A new release/* branch pushed with edited gate code.
    const fresh = run({
      head_branch: "release/0.31",
      head_sha: "8".repeat(40),
    });
    const isAncestor = async (sha: string) => sha === "f".repeat(40);
    for (const r of [tagged, fresh]) {
      let hashed = false;
      const hashAt = async () => {
        hashed = true;
        return HASH;
      };
      expect(
        await findReusable({
          ...base,
          listRuns: async () => [r],
          isAncestor,
          hashAt,
        }),
      ).toEqual({});
      expect(hashed).toBe(false);
    }
    // No ancestry check at all fails closed too.
    expect(await findReusable({ ...base, isAncestor: undefined })).toEqual({});
  });

  it("rejects a record from a run whose record-writing code was edited", async () => {
    // The run's head holds an edited gate-reuse.mjs: its hash, taken here
    // from git, is not this run's.
    const edited = async () => "e".repeat(64);
    expect(await findReusable({ ...base, hashAt: edited })).toEqual({});
  });

  it("fails closed when the run's head commit cannot be read", async () => {
    const missing = async () => {
      throw new Error("fatal: bad object");
    };
    expect(await findReusable({ ...base, hashAt: missing })).toEqual({});
  });

  it("reads at most `candidates` records", async () => {
    let reads = 0;
    const listRuns = async () =>
      Array.from({ length: 10 }, (_, i) => run({ id: 100 + i }));
    const readRecord = async () => {
      reads++;
      return null;
    };
    await findReusable({
      ...base,
      listRuns,
      readRecord,
      limits: { days: 14, runs: 100, candidates: 3 },
    });
    expect(reads).toBe(3);
  });
});

describe("workflowsHash", () => {
  it("covers called workflows at any depth, and changes with any of them", () => {
    const files: Record<string, string> = {
      [WORKFLOW]: "jobs:\n  a:\n    uses: ./.github/workflows/a.yml\n",
      ".github/workflows/a.yml":
        "jobs:\n  b:\n    uses: './.github/workflows/b.yml' # nested\n",
      ".github/workflows/b.yml": "one",
    };
    const before = workflowsHash((f: string) => files[f]);
    files[".github/workflows/b.yml"] = "two";
    expect(workflowsHash((f: string) => files[f])).not.toBe(before);
  });

  it("finds the workflows release-gates.yml calls", () => {
    const text = readFileSync(
      path.resolve(import.meta.dir, "../..", WORKFLOW),
      "utf8",
    );
    expect(calledWorkflows(text)).toContain(
      ".github/workflows/cross-platform-tests.yml",
    );
  });
});

describe("recordOf", () => {
  it("reads mark's tab-separated lines", () => {
    expect(
      recordOf(
        "publisher/upgrade\tsuccess\tsuccess from 0.27.3\thttps://r/1\n",
        {
          tree: TREE,
          hash: HASH,
        },
      ),
    ).toEqual({
      tree: TREE,
      workflowsHash: HASH,
      marks: [
        {
          context: "publisher/upgrade",
          state: "success",
          description: "success from 0.27.3",
          url: "https://r/1",
        },
      ],
    });
  });
});

// A gate job that does not test its context in `if` runs even when reused; one
// that tests another context is skipped for the wrong reason.
describe("release-gates.yml", () => {
  const doc = Bun.YAML.parse(
    readFileSync(path.resolve(import.meta.dir, "../..", WORKFLOW), "utf8"),
  ) as {
    jobs: Record<
      string,
      { name?: string; needs?: string | string[]; if?: string }
    >;
  };

  it("gives every gate context one gate job that needs reuse and skips on it", () => {
    const gates = Object.values(doc.jobs).filter((j) =>
      j.name?.startsWith("Gate ("),
    );
    for (const context of GATES) {
      const jobs = gates.filter((j) => j.if?.includes(`['${context}']`));
      expect(jobs.length).toBe(1);
      expect([jobs[0].needs].flat()).toContain("reuse");
    }
    expect(gates.length).toBe(GATES.length);
  });
});

// The CLI's own reads, against a scratch repository: the tested commit is older
// than the checkout's head, whose gate workflows are the ones that run.
describe("local and hashOfCommit", () => {
  // A native temp dir: mktemp on Windows answers an MSYS /tmp path that
  // node:fs cannot open.
  const dir = mkdtempSync(path.join(tmpdir(), "gate-reuse-"));
  const git = (...args: string[]) =>
    Bun.spawnSync(["git", "-C", dir, ...args], {
      env: {
        ...process.env,
        GIT_AUTHOR_NAME: "t",
        GIT_AUTHOR_EMAIL: "t@t",
        GIT_COMMITTER_NAME: "t",
        GIT_COMMITTER_EMAIL: "t@t",
      },
    })
      .stdout.toString()
      .trim();
  const write = (text: string, code = "record code\n") => {
    mkdirSync(path.join(dir, ".github", "workflows"), { recursive: true });
    mkdirSync(path.join(dir, "scripts", "release"), { recursive: true });
    for (const file of RECORD_CODE) writeFileSync(`${dir}/${file}`, code);
    writeFileSync(`${dir}/${WORKFLOW}`, text);
    git("add", "-A");
    git("commit", "-q", "-m", text);
    return git("rev-parse", "HEAD");
  };
  const at = (gates: string) => (file: string) =>
    file === WORKFLOW ? gates : "record code";
  git("init", "-q");
  const old = write("old gate code\n");
  const head = write("new gate code\n");

  it("takes the tree of the tested commit and the hash of the checkout's head", () => {
    const key = local(old, { cwd: dir });
    expect(key.tree).toBe(git("rev-parse", `${old}^{tree}`));
    expect(key.hash).toBe(workflowsHash(at("new gate code")));
    expect(key.hash).not.toBe(workflowsHash(at("old gate code")));
    expect(hashOfCommit(old, { cwd: dir })).toBe(
      workflowsHash(at("old gate code")),
    );
    expect(hashOfCommit(head, { cwd: dir })).toBe(key.hash);
  });

  it("changes the hash when the record-writing code changes", () => {
    const edited = write("new gate code\n", "edited record code\n");
    expect(hashOfCommit(edited, { cwd: dir })).not.toBe(
      hashOfCommit(head, { cwd: dir }),
    );
    expect(RECORD_CODE).toContain("scripts/release/gate-reuse.mjs");
    expect(RECORD_CODE).toContain("scripts/release/statuses.mjs");
    git("reset", "-q", "--hard", head);
  });

  it("tells a commit in the history from one beside it or unknown", () => {
    git("checkout", "-q", "-b", "side", old);
    const side = write("side gate code\n");
    git("checkout", "-q", "-");
    expect(ancestorOf(old, head, { cwd: dir })).toBe(true);
    expect(ancestorOf(head, head, { cwd: dir })).toBe(true);
    expect(ancestorOf(side, head, { cwd: dir })).toBe(false);
    expect(ancestorOf("e".repeat(40), head, { cwd: dir })).toBe(false);
    expect(ancestorOf("main", head, { cwd: dir })).toBe(false);
    expect(ancestorOf(old, undefined as unknown as string)).toBe(false);
  });

  it("throws for a commit the clone cannot read, or no sha at all", () => {
    expect(() => hashOfCommit("e".repeat(40), { cwd: dir })).toThrow();
    expect(() => hashOfCommit("main", { cwd: dir })).toThrow();
    expect(() => hashOfCommit(undefined as unknown as string)).toThrow();
  });
});
