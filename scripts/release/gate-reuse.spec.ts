// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { readFileSync } from "node:fs";
import path from "node:path";
import {
  baselineOf,
  calledWorkflows,
  candidateRuns,
  decide,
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
    expect(
      decide([up("success from 0.27.3")], opts)["publisher/upgrade"],
    ).toEqual({
      url: "https://example.test/runs/publisher/upgrade",
      description: "success from 0.27.3",
    });
    expect(decide([up("success from 0.27.2")], opts)).toEqual({});
    expect(decide([up("success")], opts)).toEqual({});
    expect(
      decide([up("success from 0.27.3")], { tree: TREE, hash: HASH }),
    ).toEqual({});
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
        mark("publisher/upgrade", "success", "success from 0.27.3"),
      ],
    }),
    latestOf: async () => "0.27.3",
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
