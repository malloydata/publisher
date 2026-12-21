// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Specs for scripts/release/branch-watch.mjs: a fake API answers from
// fixtures, so nothing touches the network.

import { describe, expect, it } from "bun:test";
import { mkdtempSync, readFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import {
  actStep,
  assess,
  BISECT_TIMEOUT_MINUTES,
  branchApi,
  branchState,
  annotationsOf,
  classifyRed,
  defaultGh,
  defaultGit,
  FIX_WINDOW_MINUTES,
  newMemo,
  nextBisect,
  openRevert,
  parseArgs,
  prOf,
  RED_PAUSE_HOURS,
  report,
  watchBranch,
  withFirstFailure,
} from "./branch-watch.mjs";
import { TransientError } from "./required-checks.mjs";

const NOW = Date.parse("2026-12-20T20:00:00Z");
type Check = {
  name: string;
  state: string;
  at?: string;
  done?: string;
  url?: string;
  firstFailed?: string;
};
const ok = (name = "npx test"): Check => ({
  name,
  state: "pass",
  done: "2026-12-20T10:00:00Z",
});
const bad = (done: string, name = "npx test"): Check => ({
  name,
  state: "fail",
  done,
  url: `https://x/${name}`,
});
const running = (name = "npx test"): Check => ({ name, state: "pending" });

/** A fake API over `[sha, title, checks]` rows, newest first, on one first-parent line. */
function api(rows: [string, string, Check[]][]) {
  const read: string[] = [];
  return {
    read,
    firstParents: (_b: string, depth: number) =>
      rows.slice(0, depth).map(([sha, title], i) => ({
        sha,
        title,
        date: `2026-12-20T0${i}:00:00Z`,
        parents: rows[i + 1] ? [rows[i + 1][0]] : [],
      })),
    checks: (sha: string) => {
      read.push(sha);
      return rows.find((r) => r[0] === sha)![2];
    },
  };
}

describe("branchState", () => {
  it("is green when the newest finished commit passed, and reads no further", () => {
    const a = api([
      ["c3", "feat: c (#3)", [running()]],
      ["c2", "feat: b (#2)", [ok()]],
      ["c1", "feat: a (#1)", [bad("2026-12-20T01:00:00Z")]],
    ]);
    expect(
      branchState({ branch: "release/0.29", api: a, now: NOW }),
    ).toMatchObject({ state: "green", tip: "c3", at: "c2" });
    expect(a.read).toEqual(["c3", "c2"]);
  });
  it("names the oldest failing commit after the newest pass, once both results are in", () => {
    const a = api([
      ["c4", "fix: d (#4)", [bad("2026-12-20T19:00:00Z")]],
      ["c3", "feat: c (#3)", [running()]],
      [
        "c2",
        "feat: b (#2)",
        [bad("2026-12-20T15:30:00Z"), bad("2026-12-20T15:00:00Z", "Typecheck")],
      ],
      ["c1", "feat: a (#1)", [ok()]],
    ]);
    const s = branchState({ branch: "release/0.29", api: a, now: NOW });
    expect(s).toMatchObject({
      state: "red",
      tip: "c4",
      failingAt: "c4",
      checks: ["npx test"],
      bounded: true,
      // The backstop counts from the merge, the fix window from the naming.
      redSince: "2026-12-20T02:00:00Z",
      redAt: "2026-12-20T15:30:00Z",
      paused: true,
      fixPending: true,
      culprit: { sha: "c2", pr: 2, merge: false },
      suspects: [],
    });
    expect(s.redHours).toBe(18);
    expect(s.redMinutes).toBe(270);
    expect(report("release/0.29", s)).toContain("revert c2");
  });
  it("bisects the merges one coalesced run covers, oldest first", () => {
    const a = api([
      ["c3", "feat: c (#3)", [bad("2026-12-20T19:00:00Z")]],
      ["c2", "feat: b (#2)", []],
      ["c1", "feat: a (#1)", []],
      ["c0", "feat: z (#0)", [ok()]],
    ]);
    const s = branchState({ branch: "release/0.29", api: a, now: NOW });
    expect(s).toMatchObject({ state: "red", culprit: null, bounded: true });
    expect(s.suspects.map((x: { sha: string }) => x.sha)).toEqual(["c1", "c2"]);
    expect(report("release/0.29", s)).toContain("bisecting the 2 merge(s)");
    // A bisect run on c1 that passed narrows it; one still going is running.
    const b = api([
      ["c3", "feat: c (#3)", [bad("2026-12-20T19:00:00Z")]],
      ["c2", "feat: b (#2)", [running()]],
      ["c1", "feat: a (#1)", [ok()]],
    ]);
    expect(
      branchState({ branch: "release/0.29", api: b, now: NOW }),
    ).toMatchObject({ culprit: null, suspects: [], running: ["c2"] });
  });
  it("never blames the tip for a platform failure the earlier merges never ran", () => {
    const P = "Cross Platform Tests / Platform: (macOS, Windows)";
    const a = api([
      ["c2", "feat: b (#2)", [ok(), bad("2026-12-20T19:00:00Z", P)]],
      ["c1", "feat: a (#1)", [ok()]],
      ["c0", "feat: z (#0)", [ok()]],
    ]);
    const s = branchState({ branch: "release/0.29", api: a, now: NOW });
    expect(s).toMatchObject({ state: "red", bounded: false, culprit: null });
    expect(report("release/0.29", s)).toContain("nothing is reverted");
    // With a platform pass within reach, the merges after it are bisected.
    const b = api([
      ["c2", "feat: b (#2)", [ok(), bad("2026-12-20T19:00:00Z", P)]],
      ["c1", "feat: a (#1)", [ok()]],
      ["c0", "feat: z (#0)", [ok(), ok(P)]],
    ]);
    expect(
      branchState({ branch: "release/0.29", api: b, now: NOW }),
    ).toMatchObject({
      bounded: true,
      culprit: null,
      suspects: [{ sha: "c1" }],
    });
  });
  it("counts a workflow run queued behind a coalesced run as a pending fix", () => {
    const rows: [string, string, Check[]][] = [
      ["c2", "fix: b (#2)", []],
      ["c1", "feat: a (#1)", [bad("2026-12-20T19:00:00Z")]],
      ["c0", "feat: z (#0)", [ok()]],
    ];
    const queued = {
      ...api(rows),
      activeRuns: (sha: string) => (sha === "c2" ? 1 : 0),
    };
    expect(
      branchState({ branch: "release/0.29", api: queued, now: NOW }),
    ).toMatchObject({ culprit: { sha: "c1" }, fixPending: true });
    const idle = { ...api(rows), activeRuns: () => 0 };
    expect(
      branchState({ branch: "release/0.29", api: idle, now: NOW }),
    ).toMatchObject({ culprit: { sha: "c1" }, fixPending: false });
    const calls: string[] = [];
    branchApi((args: string[]) => {
      calls.push(args[1]);
      return "0";
    }).activeRuns("abc");
    expect(calls).toEqual(
      ["queued", "in_progress", "waiting", "requested", "pending"].map(
        (st) =>
          `repos/{owner}/{repo}/actions/runs?head_sha=abc&status=${st}&per_page=1`,
      ),
    );
  });
  it("treats a failed check being re-run as failed, not green", () => {
    const a = api([
      [
        "c1",
        "x (#1)",
        [
          {
            name: "npx test",
            state: "pending",
            firstFailed: "2026-12-20T19:00:00Z",
          },
        ],
      ],
      ["c0", "x (#0)", [ok()]],
    ]);
    expect(
      branchState({ branch: "release/0.29", api: a, now: NOW }),
    ).toMatchObject({ state: "red", culprit: { sha: "c1" } });
  });
  it("pauses only past the limit", () => {
    const at = new Date(NOW - (RED_PAUSE_HOURS - 0.5) * 3.6e6).toISOString();
    const young = assess(
      [{ sha: "c1", title: "x (#1)", date: at, checks: [bad(at)] }],
      NOW,
    );
    expect(young).toMatchObject({
      state: "red",
      paused: false,
      bounded: false,
    });
  });
  it("ignores CodeRabbit and quarantined checks", () => {
    const a = api([
      [
        "c1",
        "x (#1)",
        [
          ok(),
          bad(
            "2026-12-20T01:00:00Z",
            "Linux: quarantined tests (not required)",
          ),
          bad("2026-12-20T01:00:00Z", "CodeRabbit"),
        ],
      ],
    ]);
    expect(
      branchState({ branch: "release/0.29", api: a, now: NOW }).state,
    ).toBe("green");
  });
  it("is pending with no finished run in reach", () => {
    expect(
      branchState({
        branch: "release/0.29",
        api: api([["c1", "x", [running()]]]),
        now: NOW,
      }).state,
    ).toBe("pending");
  });
});

describe("withFirstFailure", () => {
  it("keeps the first failure's time across a re-run", () => {
    const runs = [
      { name: "a", state: "fail", at: "1", done: "2026-12-20T10:00:00Z" },
      { name: "a", state: "fail", at: "2", done: "2026-12-20T11:00:00Z" },
    ];
    expect(withFirstFailure(runs)).toMatchObject([
      { at: "2", firstFailed: "2026-12-20T10:00:00Z" },
    ]);
  });
});

describe("branchApi", () => {
  it("reads a cancelled or skipped check as no verdict", () => {
    const gh = (args: string[]) =>
      args[2].includes("check-runs")
        ? [
            { name: "a", status: "completed", conclusion: "cancelled" },
            { name: "b", status: "completed", conclusion: "skipped" },
            { name: "c", status: "completed", conclusion: "success" },
          ]
            .map((r) => JSON.stringify(r))
            .join("\n")
        : "";
    expect(
      branchApi(gh)
        .checks("s")
        .map((c: { name: string }) => c.name),
    ).toEqual(["c"]);
  });
  it("follows first parents only", () => {
    const rows = [
      { sha: "m", parents: ["s2", "main1"], title: "Merge main", date: "d" },
      { sha: "main1", parents: ["main0"], title: "on main", date: "d" },
      { sha: "s2", parents: ["s1"], title: "feat (#2)", date: "d" },
      { sha: "s1", parents: [], title: "feat (#1)", date: "d" },
    ];
    const gh = (args: string[]) =>
      args[1].includes("page=1")
        ? rows.map((r) => JSON.stringify(r)).join("\n")
        : "";
    expect(
      branchApi(gh)
        .firstParents("release/0.29", 10)
        .map((c) => c.sha),
    ).toEqual(["m", "s2", "s1"]);
  });
});

describe("watchBranch", () => {
  it("watches until red, or until green with --until-green", async () => {
    const states = [[ok()], [running()], [bad("2026-12-20T19:00:00Z")]];
    let n = 0;
    const a = {
      firstParents: () => [
        { sha: `c${n}`, title: "x (#9)", date: "d", parents: [] },
      ],
      checks: () => states[Math.min(n, states.length - 1)],
    };
    const s = await watchBranch({
      branch: "release/0.29",
      api: a,
      clock: () => NOW,
      log: () => {},
      sleep: async () => {
        n++;
      },
    });
    expect(s.state).toBe("red");
    n = 0;
    const flip = {
      ...a,
      checks: () => (n ? [ok()] : [bad("2026-12-20T19:00:00Z")]),
    };
    expect(
      (
        await watchBranch({
          branch: "release/0.29",
          untilGreen: true,
          api: flip,
          clock: () => NOW,
          log: () => {},
          sleep: async () => {
            n++;
          },
        })
      ).state,
    ).toBe("green");
  });
});

describe("helpers", () => {
  it("reads a squash's PR number", () => {
    expect(prOf("feat: x (#2912)")).toBe(2912);
    expect(prOf("Merge branch 'main'")).toBeNull();
  });
  it("parses arguments", () => {
    expect(parseArgs(["release/0.29", "--once"])).toMatchObject({
      branch: "release/0.29",
      once: true,
    });
    expect(() => parseArgs(["main"])).toThrow();
    expect(() =>
      parseArgs(["release/0.29", "--once", "--until-green"]),
    ).toThrow();
  });
});

// ---- Acting: a mocked gh and git -----------------------------------------------

const RED_AT = Date.parse("2026-12-20T12:00:00Z");
const FAILED = [
  {
    name: "npx test",
    url: "https://github.com/o/r/actions/runs/555/job/9",
    id: 9,
  },
];
const CULPRIT = {
  sha: "c0ffee1234567890",
  title: "feat: x (#41)",
  pr: 41,
  merge: false,
  failed: FAILED,
};
const redState = (minutes: number, o: Record<string, unknown> = {}) => ({
  state: "red",
  tip: "t",
  failingAt: "t",
  checks: ["npx test"],
  failed: FAILED,
  bounded: true,
  suspects: [],
  running: [],
  fixPending: false,
  redMinutes: minutes,
  redHours: 1,
  paused: false,
  culprit: CULPRIT,
  ...o,
});

/** A fake gh and git: revert PRs by head, the original PR, branches, flake issues, annotations. */
function world(
  o: {
    revert?: string;
    original?: Record<string, unknown>;
    branches?: string[];
    flakes?: { number: number; title: string; body: string }[];
    annotations?: string;
    comments?: string;
    pushed?: boolean;
    conflict?: boolean;
    files?: Record<string, string[]>;
  } = {},
) {
  const calls: string[][] = [];
  const state = { revert: o.revert ?? (null as string | null) };
  const gh = (args: string[]) => {
    calls.push(args);
    const [a, b] = args;
    if (a === "pr" && b === "list") {
      if (args.includes("--base")) return "[]";
      return JSON.stringify(
        state.revert ? [{ number: 90, state: state.revert, url: "u90" }] : [],
      );
    }
    if (a === "pr" && b === "create") {
      if (args.includes("revert/c0ffee1234")) state.revert = "OPEN";
      return "https://github.com/o/r/pull/91\n";
    }
    if (a === "pr" && b === "view")
      return JSON.stringify({
        number: 41,
        title: "feat: x",
        headRefName: "feat/x",
        headRefOid: "abc",
        state: "MERGED",
        isCrossRepository: false,
        ...o.original,
      });
    if (a === "issue" && b === "list")
      return JSON.stringify(args.includes(FLAKE) ? (o.flakes ?? []) : []);
    if (a === "issue" && b === "create")
      return "https://github.com/o/r/issues/99\n";
    if (a === "api" && b.includes("/branches/")) {
      const name = decodeURIComponent(b.split("/branches/")[1]);
      if ((o.branches ?? ["feat/x"]).includes(name)) return `${name}\n`;
      throw new Error("404");
    }
    if (a === "api" && b.includes("/annotations")) return o.annotations ?? "";
    if (a === "api" && b.includes("/comments")) return o.comments ?? "";
    if (a === "api" && b.includes("/actions/runs/"))
      return ".github/workflows/build.yml\n";
    return "";
  };
  const gits: string[][] = [];
  const git = (args: string[]) => {
    gits.push(args);
    if (args[0] === "ls-remote") return o.pushed ? "abc\trefs/heads/x\n" : "";
    if (args[0] === "revert" && args[1] === "--no-edit" && o.conflict)
      throw new Error("CONFLICT");
    return "";
  };
  const api = { files: (sha: string) => o.files?.[sha] ?? [] };
  return { gh, git, api, calls, gits, state };
}
const FLAKE = "ci:flake";

function stepper(w: ReturnType<typeof world>, memo = newMemo()) {
  return (s: unknown, now = RED_AT) =>
    actStep({
      s,
      branch: "release/0.29",
      gh: w.gh,
      git: w.git,
      api: w.api,
      memo,
      now,
    });
}
const creates = (w: ReturnType<typeof world>) =>
  w.calls.filter((c) => c[1] === "create");

describe("acting on a red branch", () => {
  it("holds within the fix window, and does nothing once a fix turned it green", () => {
    const w = world();
    const step = stepper(w);
    expect(step(redState(FIX_WINDOW_MINUTES - 1))).toBe("hold");
    expect(step({ state: "green", tip: "fix" })).toBe("none");
    expect(w.gits).toEqual([]);
    expect(creates(w)).toEqual([]);
  });
  it("reverts a squash with a plain revert after the window, once", () => {
    const w = world();
    const step = stepper(w);
    expect(step(redState(FIX_WINDOW_MINUTES + 1))).toBe("revert");
    expect(w.gits).toContainEqual([
      "revert",
      "--no-edit",
      "-s",
      "c0ffee1234567890",
    ]);
    expect(w.gits).toContainEqual([
      "push",
      "origin",
      "revert/c0ffee1234:refs/heads/revert/c0ffee1234",
    ]);
    const create = creates(w)[0];
    expect(create).toContain("branch-fix");
    expect(create).toContain("release/0.29");
    expect(create.join(" ")).toContain(FAILED[0].url);
    // A second poll finds the open revert and opens no other.
    expect(step(redState(FIX_WINDOW_MINUTES + 6))).toBe("await-revert");
    expect(creates(w)).toHaveLength(1);
  });
  it("reverts a merge commit with -m 1", () => {
    const w = world();
    stepper(w)(
      redState(FIX_WINDOW_MINUTES, { culprit: { ...CULPRIT, merge: true } }),
    );
    expect(w.gits).toContainEqual([
      "revert",
      "--no-edit",
      "-s",
      "-m",
      "1",
      "c0ffee1234567890",
    ]);
  });
  it("defers the revert while a later push run is still going", () => {
    const w = world();
    expect(
      stepper(w)(redState(FIX_WINDOW_MINUTES + 1, { fixPending: true })),
    ).toBe("await-fix-run");
    expect(w.gits).toEqual([]);
  });
  it("closes an open revert once the branch is green again", () => {
    const w = world();
    const step = stepper(w);
    step(redState(FIX_WINDOW_MINUTES + 1));
    expect(step({ state: "green", tip: "fix" })).toBe("close-revert");
    const close = w.calls.find((c) => c[0] === "pr" && c[1] === "close")!;
    expect(close).toContain("90");
    expect(close.join(" ")).toContain("a fix landed");
    expect(step({ state: "green", tip: "fix" })).toBe("none");
  });
  it("reopens the reverted PR from its branch once the revert merged and the branch is green", () => {
    const w = world();
    const step = stepper(w);
    step(redState(FIX_WINDOW_MINUTES + 1));
    w.state.revert = "MERGED";
    expect(step({ state: "green" })).toBe("reopen");
    expect(creates(w)[1]).toEqual(
      expect.arrayContaining(["--head", "feat/x", "--base", "release/0.29"]),
    );
    const comment = w.calls.find((c) => c[1] === "comment")!;
    expect(comment).toContain("41");
    expect(comment.join(" ")).toContain(FAILED[0].url);
    expect(step({ state: "green" })).toBe("none");
  });
  it("recreates a deleted branch at the original head before reopening", () => {
    const w = world({ revert: "MERGED", branches: [] });
    const memo = newMemo();
    memo.reverts[CULPRIT.sha] = { culprit: CULPRIT };
    expect(stepper(w, memo)({ state: "green" })).toBe("reopen");
    expect(w.calls).toContainEqual(
      expect.arrayContaining(["ref=refs/heads/feat/x", "sha=abc"]),
    );
  });
  it("reuses a revert branch a failed attempt already pushed", () => {
    const w = world({ pushed: true });
    expect(stepper(w)(redState(FIX_WINDOW_MINUTES + 1))).toBe("revert");
    expect(w.gits.map((g) => g[0])).toEqual(["ls-remote"]);
    expect(creates(w)).toHaveLength(1);
  });
  it("cleans the worktree and asks a person when the revert conflicts", () => {
    const w = world({ conflict: true });
    expect(stepper(w)(redState(FIX_WINDOW_MINUTES + 1))).toBe("needs-person");
    expect(w.gits).toContainEqual(["revert", "--abort"]);
    expect(w.gits).toContainEqual(["reset", "--hard"]);
    expect(w.gits.some((g) => g[0] === "push")).toBe(false);
    expect(creates(w)[0]).toContain("issue");
  });
  it("never reverts when no passing run bounds the red, and posts once", () => {
    const w = world();
    const memo = newMemo();
    const step = stepper(w, memo);
    const s = redState(FIX_WINDOW_MINUTES + 1, {
      bounded: false,
      culprit: null,
    });
    expect(step(s)).toBe("needs-person");
    expect(step(s)).toBe("needs-person");
    expect(w.gits).toEqual([]);
    expect(
      w.calls.filter((c) => c[0] === "issue" && c[1] === "create"),
    ).toHaveLength(1);
  });
  it("stops at the backstop", () => {
    const w = world();
    expect(
      stepper(w)(
        redState(200, { redHours: RED_PAUSE_HOURS + 1, paused: true }),
      ),
    ).toBe("backstop");
    expect(w.gits).toEqual([]);
  });
  it("needs a worktree to act", () => {
    expect(() => parseArgs(["release/0.29", "--act"])).toThrow("--worktree");
    expect(
      parseArgs(["release/0.29", "--act", "--worktree", "/w", "--state", "/s"]),
    ).toMatchObject({ act: true, worktree: "/w", stateFile: "/s" });
  });
});

describe("bisecting the merges a red run covers", () => {
  const suspects = [
    { sha: "aaaaaaaaaa11", title: "feat: a (#1)" },
    { sha: "bbbbbbbbbb22", title: "feat: b (#2)" },
  ];
  const s = redState(5, { culprit: null, suspects });
  it("starts with the merge that touched the failing spec, then the oldest", () => {
    expect(
      nextBisect({
        suspects,
        specs: ["src/x.spec.ts"],
        filesOf: (sha: string) =>
          sha.startsWith("b") ? ["packages/server/src/x.spec.ts"] : [],
      }).sha,
    ).toBe("bbbbbbbbbb22");
    expect(nextBisect({ suspects, specs: [], filesOf: () => [] }).sha).toBe(
      "aaaaaaaaaa11",
    );
  });
  it("dispatches the failed workflow on a bisect ref, one at a time, and gives up after the timeout", () => {
    const w = world({
      annotations: "src/x.spec.ts:3 boom\n",
      files: { bbbbbbbbbb22: ["packages/server/src/x.spec.ts"] },
    });
    const memo = newMemo();
    const step = stepper(w, memo);
    expect(step(s)).toBe("bisect");
    expect(w.calls).toContainEqual(
      expect.arrayContaining([
        "ref=refs/heads/bisect/bbbbbbbbbb",
        "sha=bbbbbbbbbb22",
      ]),
    );
    expect(w.calls).toContainEqual([
      "workflow",
      "run",
      "build.yml",
      "--ref",
      "bisect/bbbbbbbbbb",
    ]);
    expect(step(s, RED_AT + 6e4)).toBe("bisecting");
    expect(step(s, RED_AT + (BISECT_TIMEOUT_MINUTES + 1) * 6e4)).toBe(
      "needs-person",
    );
    expect(w.calls.filter((c) => c[0] === "workflow")).toHaveLength(1);
    expect(w.gits).toEqual([]);
  });
  it("waits while a bisect run is going, and starts the window only when the culprit is named", () => {
    const w = world();
    expect(stepper(w)(redState(5, { culprit: null, running: ["x"] }))).toBe(
      "bisecting",
    );
    expect(stepper(w)(redState(FIX_WINDOW_MINUTES - 1))).toBe("hold");
  });
});

describe("a known flake before a break", () => {
  const twoJobs = [
    FAILED[0],
    {
      name: "npx test (2)",
      url: "https://github.com/o/r/actions/runs/555/job/10",
      id: 10,
    },
  ];
  const s = (minutes: number) => redState(minutes, { failed: twoJobs });
  const ann = "src/service/x/load_race.spec.ts:12 expected 1\n";

  it("reruns a run once, records one sighting, and restarts the window", () => {
    const w = world({
      annotations: ann,
      flakes: [
        { number: 77, title: "flake", body: "src/service/x/load_race.spec.ts" },
      ],
    });
    const step = stepper(w);
    expect(step(s(FIX_WINDOW_MINUTES + 5))).toBe("flake-rerun");
    // Two failed jobs of one run: one rerun.
    expect(w.calls.filter((c) => c[1] === "rerun")).toEqual([
      ["run", "rerun", "555", "--failed"],
    ]);
    const comment = w.calls.find(
      (c) => c[0] === "issue" && c[1] === "comment",
    )!;
    expect(comment[2]).toBe("77");
    expect(comment.join(" ")).toContain("branch-watch sighting t");
    expect(step(s(FIX_WINDOW_MINUTES + 15), RED_AT + 10 * 6e4)).toBe("hold");
    expect(
      step(s(FIX_WINDOW_MINUTES + 36), RED_AT + (FIX_WINDOW_MINUTES + 1) * 6e4),
    ).toBe("revert");
    expect(w.calls.filter((c) => c[1] === "rerun")).toHaveLength(1);
  });
  it("posts no second sighting for one already on the issue", () => {
    const w = world({
      annotations: ann,
      comments: "Sighting\n<!-- branch-watch sighting t -->\n",
      flakes: [
        { number: 77, title: "flake", body: "src/service/x/load_race.spec.ts" },
      ],
    });
    expect(stepper(w)(s(FIX_WINDOW_MINUTES + 5))).toBe("flake-rerun");
    expect(w.calls.some((c) => c[0] === "issue" && c[1] === "comment")).toBe(
      false,
    );
  });
  it("matches the full spec path, not the file name", () => {
    const w = world({
      annotations: ann,
      flakes: [{ number: 78, title: "flake: load_race.spec.ts", body: "" }],
    });
    expect(stepper(w)(s(FIX_WINDOW_MINUTES + 1))).toBe("revert");
    expect(w.calls.filter((c) => c[1] === "rerun")).toEqual([]);
  });
});

describe("the memo survives a restart", () => {
  it("keeps what was posted, so a restarted watcher posts nothing again", async () => {
    const file = path.join(
      mkdtempSync(path.join(tmpdir(), "branch-watch-")),
      "m.json",
    );
    const a = {
      firstParents: () => [
        {
          sha: "c1",
          title: "x (#1)",
          date: "2026-12-20T19:00:00Z",
          parents: [],
        },
      ],
      checks: () => [bad("2026-12-20T19:00:00Z")],
      files: () => [],
    };
    const w = world();
    const run = () =>
      watchBranch({
        branch: "release/0.29",
        act: true,
        stateFile: file,
        api: a,
        gh: w.gh,
        git: w.git,
        clock: () => NOW,
        log: () => {},
        sleep: async () => {},
      });
    expect((await run()).state).toBe("red");
    expect(JSON.parse(readFileSync(file, "utf8")).posted).toHaveProperty(
      "unbounded-c1",
    );
    await run();
    expect(
      w.calls.filter((c) => c[0] === "issue" && c[1] === "create"),
    ).toHaveLength(1);
    expect(JSON.parse(readFileSync(file, "utf8")).flakes.c1.checked).toBe(true);
  });
});

describe("a rate limit or a git transport failure is an outage", () => {
  const limited = [
    "gh: You have exceeded a secondary rate limit. Please wait a few minutes before you try again. (HTTP 403)",
    "HTTP 429: Too Many Requests",
    "gh: API rate limit exceeded for installation ID 1. (HTTP 403)",
    "HTTP 403: retry-after: 60",
  ];
  it("reads a rate-limited annotations call as an outage, never as no notes", () => {
    for (const stderr of limited) {
      const w = world({ annotations: "src/service/x/load_race.spec.ts:12 expected 1\n", flakes: [{ number: 77, title: "flake", body: "src/service/x/load_race.spec.ts" }] });
      const memo = newMemo();
      const gh = (args: string[]) =>
        args[1]?.includes("/annotations") ? defaultGh(args, () => ({ status: 1, stdout: "", stderr })) : w.gh(args);
      expect(() => actStep({ s: redState(FIX_WINDOW_MINUTES + 5), branch: "release/0.29", gh, git: w.git, api: w.api, memo, now: RED_AT }))
        .toThrow(TransientError);
      expect(memo.flakes.t?.checked).toBeUndefined();
      expect(w.gits).toEqual([]);
    }
  });
  it("still fails a plain 403", () => {
    const run = () => ({ status: 1, stdout: "", stderr: "HTTP 403: Resource not accessible by integration" });
    expect(() => defaultGh(["api", "x"], run)).toThrow(Error);
    expect(() => defaultGh(["api", "x"], run)).not.toThrow(TransientError);
  });
  const culprit = { sha: "c0ffee1234567890", title: "x (#41)", pr: 41, failed: [] };
  const gitFailing = (verb: string, stderr: string) =>
    defaultGit("/nowhere", ((_: string, args: string[]) =>
      args[2] === verb ? { status: 128, stdout: "", stderr } : { status: 0, stdout: "", stderr: "" }) as never);
  it("waits when the revert's ls-remote, fetch or push cannot reach the remote", () => {
    for (const verb of ["ls-remote", "fetch", "push"]) {
      const git = gitFailing(verb, "fatal: unable to access 'https://github.com/x/y/': Could not resolve host: github.com");
      expect(() => openRevert({ gh: () => "", git, branch: "release/0.29", culprit })).toThrow(TransientError);
    }
  });
  it("fails a push the remote refused on its merits", () => {
    const git = gitFailing("push", "! [rejected] revert/c0ffee1234 -> revert/c0ffee1234 (non-fast-forward)");
    let err: unknown;
    try {
      openRevert({ gh: () => "", git, branch: "release/0.29", culprit });
    } catch (e) {
      err = e;
    }
    expect(err).toBeInstanceOf(Error);
    expect(err).not.toBeInstanceOf(TransientError);
  });
});

describe("a GitHub outage waits, never acts", () => {
  /** w's gh, failing as an outage on the calls `down` matches until `up()`. */
  const outage = (w: ReturnType<typeof world>, down: (args: string[]) => boolean) => {
    let out = true;
    const gh = (args: string[]) => {
      if (out && down(args)) throw new TransientError("gh api: ENOTFOUND api.github.com");
      return w.gh(args);
    };
    return { gh, up: () => (out = false) };
  };
  const act = (w: ReturnType<typeof world>, gh: (a: string[]) => string, memo: ReturnType<typeof newMemo>, s: unknown, now = RED_AT) =>
    actStep({ s, branch: "release/0.29", gh, git: w.git, api: w.api, memo, now });
  const issues = (w: ReturnType<typeof world>) => w.calls.filter((c) => c[0] === "issue" && c[1] === "create");
  const flake = { number: 77, title: "flake", body: "src/service/x/load_race.spec.ts" };

  it("looks for a known flake again after an outage, and never reverts it meanwhile", () => {
    const w = world({ annotations: "src/service/x/load_race.spec.ts:12 expected 1\n", flakes: [flake] });
    const memo = newMemo();
    for (const down of [(a: string[]) => a[1]?.includes("/annotations"), (a: string[]) => a[0] === "issue" && a[1] === "list"]) {
      const o = outage(w, down);
      expect(() => act(w, o.gh, memo, redState(FIX_WINDOW_MINUTES + 5))).toThrow(TransientError);
      expect(memo.flakes.t?.checked).toBeUndefined();
    }
    expect(w.gits).toEqual([]);
    expect(issues(w)).toEqual([]);
    expect(act(w, w.gh, memo, redState(FIX_WINDOW_MINUTES + 5))).toBe("flake-rerun");
  });
  it("does not post for a person when the revert PR cannot be opened during an outage", () => {
    const w = world();
    const memo = newMemo();
    const o = outage(w, (a) => a[0] === "pr" && a[1] === "create");
    expect(() => act(w, o.gh, memo, redState(FIX_WINDOW_MINUTES + 1))).toThrow(TransientError);
    expect(issues(w)).toEqual([]);
    expect(memo.posted).toEqual({});
    o.up();
    expect(act(w, o.gh, memo, redState(FIX_WINDOW_MINUTES + 1))).toBe("revert");
  });
  it("does not post for a person when a bisect cannot be dispatched during an outage", () => {
    const w = world();
    const memo = newMemo();
    const s = redState(5, { culprit: null, suspects: [{ sha: "bbbbbbbbbb22", title: "b (#2)" }] });
    const o = outage(w, (a) => a[0] === "workflow");
    expect(() => act(w, o.gh, memo, s)).toThrow(TransientError);
    expect(issues(w)).toEqual([]);
    expect(memo.bisects).toEqual({});
    o.up();
    expect(act(w, o.gh, memo, s)).toBe("bisect");
  });
  it("reopens the original PR after an outage, instead of reading the branch as deleted", () => {
    const w = world({ revert: "MERGED" });
    const memo = newMemo();
    memo.reverts[CULPRIT.sha] = { culprit: CULPRIT };
    const o = outage(w, (a) => a[0] === "api" && a[1]?.includes("/branches/"));
    expect(() => act(w, o.gh, memo, { state: "green" })).toThrow(TransientError);
    expect(memo.reverts[CULPRIT.sha].done).toBeUndefined();
    expect(w.calls.some((c) => c.includes("ref=refs/heads/feat/x"))).toBe(false);
    o.up();
    expect(act(w, o.gh, memo, { state: "green" })).toBe("reopen");
  });
  it("watchBranch waits out any number of outages without counting them as errors", async () => {
    let n = 0;
    const lines: string[] = [];
    const s = await watchBranch({
      branch: "release/0.29",
      api: {
        firstParents: () => [{ sha: "c1", title: "x (#9)", date: "d", parents: [] }],
        checks: () => {
          if (n < 5) throw new TransientError("gh api: HTTP 502");
          return [bad("2026-12-20T19:00:00Z")];
        },
      },
      clock: () => NOW,
      log: (l: string) => lines.push(l),
      sleep: async () => {
        n++;
      },
    });
    expect(s.state).toBe("red");
    expect(lines.filter((l) => l.includes("GitHub unreachable"))).toHaveLength(5);
  });
});

describe("classifyRed: what a red run's failure is", () => {
  const spec = (layer: string, file: string, message = "boom") => ({ title: `${layer}: failed spec`, message, path: file });
  const job = (name: string, id = 1) => ({ name, id, url: "" });
  const win = "Cross Platform Tests / Platform: (windows-latest) SDK, Console, skills, examples, scripts, CLI";
  const mac = "Cross Platform Tests / Platform: (macos-latest) server (1/3)";
  const rollup = "Cross Platform Tests / Platform: (macOS, Windows)";
  const linux = "Cross Platform Tests / Linux: server unit (1/2)";

  it("names every failed spec, and reads a macOS or Windows red as OS-only, its roll-up ignored", () => {
    const notes: Record<number, unknown[]> = {
      1: [spec("scripts", "scripts/release/review-cases.spec.ts"), { title: "", message: "Process completed with exit code 1.", path: ".github" }],
      2: [spec("unit", "src/service/a.spec.ts")],
    };
    const r = classifyRed({ failed: [job(win, 1), job(mac, 2), job(rollup, 3)], notesOf: (f: { id: number }) => notes[f.id] ?? [] });
    expect(r).toEqual({
      classified: true,
      specs: ["scripts/release/review-cases.spec.ts", "src/service/a.spec.ts"],
      osOnly: true,
      checks: [win, mac],
    });
  });
  it("names seven failed specs of one job, under the cap", () => {
    const r = classifyRed({ failed: [job(linux)], notesOf: () => Array.from({ length: 7 }, (_, i) => spec("unit", `src/s${i}.spec.ts`)) });
    expect(r.classified).toBe(true);
  });
  it("is not OS-only once a Linux job failed too", () => {
    const r = classifyRed({ failed: [job(win, 1), job(linux, 2)], notesOf: () => [spec("unit", "src/a.spec.ts")] });
    expect(r.classified && r.osOnly).toBe(false);
  });
  it("reads the spec from the message when the annotation has no file", () => {
    const r = classifyRed({ failed: [job(linux)], notesOf: () => [spec("unit", "", "tests/unit/b.spec.ts:3 expected 1")] });
    expect(r.specs).toEqual(["tests/unit/b.spec.ts"]);
  });
  it("cannot classify anything that does not name every failed spec", () => {
    const cases: [unknown[], (f: unknown) => unknown[], string][] = [
      [[], () => [], "no failed check is named"],
      [[job(rollup)], () => [], "only roll-up checks failed"],
      [[{ name: linux }], () => [], "has no check run"],
      [[job("Typecheck")], () => [{ title: "", message: "Process completed with exit code 2.", path: ".github" }], "names no failed spec"],
      [[job(linux)], () => [spec("unit", "src/a.spec.ts"), { title: "more failed specs", message: "and 4 more", path: "" }], "does not name every failure"],
      [[job(linux)], () => [spec("unit", "src/a.spec.ts"), { title: "no JUnit report", message: "component: ...", path: "" }], "does not name every failure"],
      [[job(linux)], () => [spec("unit", "", "hang: TimeoutError")], "has a failure with no spec file"],
      [[job(linux)], () => Array.from({ length: 8 }, (_, i) => spec("unit", `src/s${i}.spec.ts`)), "may not name every failure"],
      [[job(linux)], () => [spec("unit", "src/a.spec.ts"), ...Array.from({ length: 9 }, () => ({ title: "", message: "x", path: ".github", level: "failure" }))], "may not name every failure"],
      [[job("Lint and check formatting")], () => [{ title: "", message: "Process completed with exit code 1.", path: ".github", level: "failure" }], "names no failed spec"],
    ];
    for (const [failed, notesOf, why] of cases) {
      const r = classifyRed({ failed, notesOf });
      expect(r.classified).toBe(false);
      expect(r.why).toContain(why);
    }
  });
  it("reads each annotation's title, message and path", () => {
    const seen: string[][] = [];
    const gh = (args: string[]) => {
      seen.push(args);
      return `${JSON.stringify({ title: "unit: failed spec", message: "m", path: "src/a.spec.ts", level: "failure" })}\n`;
    };
    expect(annotationsOf({ gh, id: 42 })).toEqual([{ title: "unit: failed spec", message: "m", path: "src/a.spec.ts", level: "failure" }]);
    expect(seen[0][1]).toBe("repos/{owner}/{repo}/check-runs/42/annotations?per_page=100");
  });
});
