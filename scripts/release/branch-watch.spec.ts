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
  defaultGh,
  defaultGit,
  FIX_WINDOW_MINUTES,
  HELD_POST_MINUTES,
  LANDING_DRY_RUN,
  newMemo,
  nextBisect,
  openRevert,
  parseArgs,
  prOf,
  RED_PAUSE_HOURS,
  report,
  stickyFailures,
  SUITE_RUNS_READ,
  watchBranch,
  WINDOWS_ROLLUP,
  windowsPassed,
  withFirstFailure,
} from "./branch-watch.mjs";
import { TransientError } from "./required-checks.mjs";
import { FULL_RUNS } from "./merge-when-green.mjs";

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
      calls.push(args[2]);
      return "";
    }).activeRuns("abc");
    expect(calls).toEqual(
      ["queued", "in_progress", "waiting", "requested", "pending"].map(
        (st) =>
          `repos/{owner}/{repo}/actions/runs?head_sha=abc&status=${st}&per_page=100`,
      ),
    );
  });
  it("does not count a landing dry run or the release's Mac tests still going as a pending fix", () => {
    const dry = JSON.stringify({ name: LANDING_DRY_RUN, event: "push" });
    const macs = JSON.stringify({
      name: "Release Mac tests",
      event: "workflow_dispatch",
    });
    const ci = JSON.stringify({ name: "CI", event: "push" });
    const runs = (args: string[]) =>
      args[2].includes("status=queued")
        ? `${dry}\n${macs}\n`
        : args[2].includes("status=in_progress")
          ? `${dry}\n${ci}\n`
          : "";
    expect(branchApi(runs).activeRuns("abc")).toBe(1);
    expect(
      branchApi((args: string[]) =>
        args[2].includes("status=queued") ? dry : "",
      ).activeRuns("abc"),
    ).toBe(0);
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
  it("holds a path-filtered suite's red against the newer merges that never ran it", () => {
    const C = "Connection Integration Tests";
    const conn = (done: string): Check => ({
      ...bad(done, C),
      url: "https://github.com/o/r/actions/runs/77/job/1",
    });
    const rows: [string, string, Check[]][] = [
      ["c3", "feat: c (#3)", [ok()]],
      ["c2", "feat: b (#2)", [ok()]],
      ["c1", "feat: a (#1)", [ok(), conn("2026-12-20T19:00:00Z")]],
      ["c0", "feat: z (#0)", [ok(), ok(C)]],
    ];
    // Without the runs, the newest commit decides: green, read no further.
    const plain = api(rows);
    expect(
      branchState({ branch: "release/0.29", api: plain, now: NOW }),
    ).toMatchObject({ state: "green", at: "c3" });
    expect(plain.read).toEqual(["c3"]);
    // Its workflow's newest run on the branch failed at c1: red, culprit c1.
    const held = {
      ...api(rows),
      failedRuns: () => [{ sha: "c1", run: "77" }],
    };
    const s = branchState({ branch: "release/0.29", api: held, now: NOW });
    expect(s).toMatchObject({
      state: "red",
      failingAt: "c3",
      checks: [C],
      bounded: true,
      culprit: { sha: "c1" },
    });
    expect(held.read).toEqual(["c3", "c2", "c1", "c0"]);
    // A run of it that passed on a newer merge ends the hold.
    const cleared = api([["c4", "fix: d (#4)", [ok(), ok(C)]], ...rows]);
    expect(
      branchState({
        branch: "release/0.29",
        api: { ...cleared, failedRuns: () => [] },
        now: NOW,
      }).state,
    ).toBe("green");
    // A commit with no checks of its own carries nothing; a check of the
    // failing run's own name on a newer commit replaces the carry.
    expect(
      stickyFailures(
        [
          { sha: "c3", checks: [] },
          { sha: "c2", checks: [ok(C)] },
          { sha: "c1", checks: [conn("2026-12-20T19:00:00Z")] },
        ],
        [{ sha: "c1", run: "77" }],
      ).map((e: { checks: Check[] }) => e.checks.map((c) => c.state)),
    ).toEqual([[], ["pass"], ["fail"]]);
    // A pending check of the name does not end the carry: the merge after it
    // still carries the red until a finished report replaces it.
    expect(
      stickyFailures(
        [
          { sha: "c3", checks: [ok()] },
          { sha: "c2", checks: [running(C)] },
          { sha: "c1", checks: [conn("2026-12-20T19:00:00Z")] },
        ],
        [{ sha: "c1", run: "77" }],
      ).map((e: { checks: Check[] }) => e.checks.map((c) => c.state)),
    ).toEqual([["pass", "fail"], ["pending"], ["fail"]]);
  });
  it("reads each watched workflow's verdict from its own runs, page by page", () => {
    type Run = {
      sha: string;
      run: number;
      attempt?: number;
      event?: string;
      status?: string;
      conclusion?: string | null;
    };
    const done = (sha: string, run: number, conclusion: string): Run => ({
      sha,
      run,
      conclusion,
    });
    const filler = (n: number, conclusion = "cancelled") =>
      Array.from({ length: n }, (_, k) => done("cx", 1000 + k, conclusion));
    const read = (
      byWorkflow: Record<string, Run[]>,
      attempts: Record<string, string> = {},
      jobs: Record<string, [string, string][]> = {},
    ) => {
      const calls: string[] = [];
      const gh = (args: string[]) => {
        const url = args.find((x) => x.startsWith("repos/"))!;
        calls.push(url);
        const job = url.match(/runs\/(\d+)\/jobs/);
        if (job)
          return (jobs[job[1]] ?? [])
            .map(([name, conclusion]) =>
              JSON.stringify({
                name: "Cross Platform Tests" + name,
                conclusion,
                run_attempt: 1,
                html_url: "https://github.com/o/r/actions/runs/" + job[1],
              }),
            )
            .join("\n");
        const att = url.match(/runs\/(\d+)\/attempts\/(\d+)/);
        if (att) return attempts[`${att[1]}/${att[2]}`] ?? "";
        const m = url.match(/workflows\/([^/]+)\/runs\?.*&page=(\d+)/)!;
        const page = Number(m[2]);
        return (byWorkflow[m[1]] ?? [])
          .slice((page - 1) * 100, page * 100)
          .map((r) =>
            JSON.stringify({
              attempt: 1,
              event: "push",
              status: "completed",
              ...r,
            }),
          )
          .join("\n");
      };
      return {
        calls,
        failed: branchApi(gh).failedRuns(
          "release/0.29",
          Object.keys(byWorkflow),
          3,
        ),
      };
    };
    // Newest verdict per workflow: a cancelled run and a PR run are no verdict,
    // a dispatch is; a timed-out run is red; a green one holds nothing.
    const a = read({
      "a.yml": [done("c3", 9, "cancelled"), done("c1", 7, "failure")],
      "b.yml": [
        { ...done("c3", 6, "failure"), event: "pull_request" },
        { ...done("c2", 5, "success"), event: "workflow_dispatch" },
        done("c1", 4, "failure"),
      ],
      "c.yml": [done("c0", 3, "timed_out")],
    });
    expect(a.failed).toEqual([
      { workflow: "a.yml", sha: "c1", run: "7" },
      { workflow: "c.yml", sha: "c0", run: "3" },
    ]);
    expect(a.calls).toEqual(
      ["a.yml", "b.yml", "c.yml"].map(
        (w) =>
          `repos/{owner}/{repo}/actions/workflows/${w}/runs?branch=release%2F0.29&per_page=100&page=1`,
      ),
    );
    // A verdict past the first page is read from the next one.
    const paged = read({ "a.yml": [...filler(100), done("c1", 7, "failure")] });
    expect(paged.failed).toEqual([{ workflow: "a.yml", sha: "c1", run: "7" }]);
    expect(paged.calls.length).toBe(2);
    // None within the pages read, with more pages left: out of reach.
    expect(read({ "a.yml": filler(300) }).failed).toEqual([
      { workflow: "a.yml", unreachable: true },
    ]);
    // A workflow that never ran on the branch holds nothing.
    expect(read({ "a.yml": filler(5) }).failed).toEqual([]);
    // A re-run in progress stands for its run: a red one stays red; a green or
    // cancelled one is no verdict until it finishes, never an older red, and
    // never read as red.
    const rerun = (prev: string) =>
      read(
        {
          "a.yml": [
            {
              sha: "c1",
              run: 7,
              attempt: 2,
              status: "in_progress",
              conclusion: null,
            },
            done("c0", 6, "failure"),
          ],
        },
        { "7/1": prev },
      ).failed;
    expect(rerun("failure")).toEqual([
      { workflow: "a.yml", sha: "c1", run: "7" },
    ]);
    for (const prev of ["success", "cancelled"]) {
      expect(rerun(prev)).toEqual([
        { workflow: "a.yml", sha: "c1", run: "7", rerunning: true },
      ]);
    }
    // A cross-platform run that passed with its suite skipped (a merge that is
    // not sensitive) is no verdict: the older red stands. One whose suite ran
    // is the verdict.
    const X = "cross-platform-nightly.yml";
    const platform = (newest: [string, string][]) =>
      read(
        { [X]: [done("c2", 8, "success"), done("c1", 7, "failure")] },
        {},
        { "8": newest, "7": [[" / a", "failure"]] },
      ).failed;
    expect(platform([["", "skipped"]])).toMatchObject([
      {
        workflow: X,
        sha: "c1",
        run: "7",
        failed: [{ name: "Cross Platform Tests / a", state: "fail" }],
      },
    ]);
    expect(platform([[" / a", "success"]])).toEqual([]);
    // A fresh run in progress says nothing: the verdict before it stands.
    expect(
      read({
        "a.yml": [
          { sha: "c2", run: 8, status: "in_progress", conclusion: null },
          done("c1", 7, "cancelled"),
          done("c0", 6, "success"),
        ],
      }).failed,
    ).toEqual([]);
  });
  it("holds when a suite's verdict or its red commit is out of reach", () => {
    const C = "Connection Integration Tests";
    const rows: [string, string, Check[]][] = Array.from(
      { length: 120 },
      (_, k): [string, string, Check[]] => [
        `c${120 - k}`,
        `x (#${120 - k})`,
        [ok()],
      ],
    );
    rows[105][2] = [
      ok(),
      {
        ...bad("2026-12-20T01:00:00Z", C),
        url: "https://github.com/o/r/actions/runs/77/job/1",
      },
    ];
    // A red 105 merges back, past HELD_REACH: held, not dropped.
    const far = api(rows);
    const s = branchState({
      branch: "release/0.29",
      api: {
        ...far,
        failedRuns: () => [{ workflow: "c.yml", sha: rows[105][0], run: "77" }],
      },
      now: NOW,
    });
    expect(s).toMatchObject({
      state: "pending",
      held: [
        `c.yml: red at ${rows[105][0]}, past 100 commits; clear it with: gh workflow run c.yml --ref release/0.29`,
      ],
    });
    expect(report("release/0.29", s)).toContain("merges held");
    expect(report("release/0.29", s)).toContain(
      "gh workflow run c.yml --ref release/0.29",
    );
    // Within reach, though past the default depth of 20: red (no older pass of
    // the suite in reach, so nothing is reverted).
    const near = rows.slice(60);
    const t = branchState({
      branch: "release/0.29",
      api: {
        ...api(near),
        failedRuns: () => [{ sha: rows[105][0], run: "77" }],
      },
      now: NOW,
    });
    expect(t).toMatchObject({
      state: "red",
      checks: [C],
      failingAt: near[0][0],
      bounded: false,
    });
    // A suite with no verdict within reach holds too.
    expect(
      branchState({
        branch: "release/0.29",
        api: {
          ...api(rows.slice(0, 3)),
          failedRuns: () => [{ workflow: "a.yml", unreachable: true }],
        },
        now: NOW,
      }),
    ).toMatchObject({
      state: "pending",
      held: [
        "a.yml: no verdict within reach; clear it with: gh workflow run a.yml --ref release/0.29",
      ],
    });
    // A re-run in progress holds, naming the run it waits for.
    expect(
      branchState({
        branch: "release/0.29",
        api: {
          ...api(rows.slice(0, 3)),
          failedRuns: () => [
            { workflow: "a.yml", sha: "c9", run: "5", rerunning: true },
          ],
        },
        now: NOW,
      }),
    ).toMatchObject({
      state: "pending",
      held: ["a.yml: waiting for the re-run of run 5 at c9 to finish"],
    });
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

describe("a pull request's runs on the branch's commits", () => {
  // The open landing PR's head is the branch's tip, so its runs land there too.
  const DOCS = "Docs checks";
  const PLATFORM =
    "Cross Platform Tests / Platform: (windows-latest) server (1/4)";
  const NIGHTLY = "cross-platform-nightly.yml";
  type Run = {
    id: number;
    event: string;
    branch?: string;
    status?: string;
  };
  const PUSH: Run = { id: 1, event: "push" };
  const LANDING: Run = { id: 2, event: "pull_request" };
  /** A check run of workflow run `suite` (its suite has the same id here), or of an App with none. */
  const check = (
    name: string,
    conclusion: string,
    suite: number,
    at = "2026-12-20T10:00:00Z",
  ) => ({
    name,
    status: "completed",
    conclusion,
    started_at: at,
    completed_at: at,
    check_suite: { id: suite },
    html_url: `https://github.com/o/r/actions/runs/${suite}/job/1`,
  });
  type Commit = {
    sha: string;
    title?: string;
    parents?: string[];
    checks: ReturnType<typeof check>[];
    runs: Run[];
  };
  /** A fake `gh` over commits, newest first, and the nightly's failed push runs. */
  const gh =
    (commits: Commit[], failed: { sha: string; id: number }[] = []) =>
    (args: string[]) => {
      const url = args.find((a) => a.startsWith("repos/"))!;
      const of = commits.find((c) => url.includes(c.sha));
      const out = (rows: unknown[]) =>
        rows.map((r) => JSON.stringify(r)).join("\n");
      const jobs = /\/actions\/runs\/(\d+)\/jobs/.exec(url);
      if (jobs)
        return out(
          commits
            .flatMap((c) => c.checks)
            .filter((c) => c.check_suite.id === Number(jobs[1]))
            .map((c) => ({ ...c, run_attempt: 1 })),
        );
      // Without filter=all GitHub answers the newest attempt of each check.
      if (url.includes("/check-runs"))
        return out(
          url.includes("filter=all")
            ? of!.checks
            : of!.checks.filter(
                (c, i, all) =>
                  !all
                    .slice(i + 1)
                    .some(
                      (x) =>
                        x.name === c.name &&
                        x.check_suite.id === c.check_suite.id,
                    ),
              ),
        );
      if (url.includes("/statuses")) return "";
      if (url.includes("/actions/runs?head_sha=")) {
        const status = /status=(\w+)/.exec(url)?.[1];
        return out(
          of!.runs
            .filter((r) => !status || r.status === status)
            .map((r) => ({
              name: "build",
              suite: r.id,
              event: r.event,
              branch: r.branch ?? "release/0.30",
            })),
        );
      }
      if (url.includes(`/workflows/${NIGHTLY}/runs`))
        return out(
          failed.map((f) => ({
            sha: f.sha,
            run: f.id,
            attempt: 1,
            event: "push",
            status: "completed",
            conclusion: "failure",
          })),
        );
      if (url.includes("/workflows/")) return "";
      return out(
        commits.map((c, i) => ({
          sha: c.sha,
          title: c.title ?? `feat: x (#${i + 1})`,
          date: "2026-12-20T09:00:00Z",
          parents: c.parents ?? (commits[i + 1] ? [commits[i + 1].sha] : []),
        })),
      );
    };
  const stateOf = (commits: Commit[], failed?: { sha: string; id: number }[]) =>
    branchState({
      branch: "release/0.30",
      api: branchApi(gh(commits, failed)),
      now: NOW,
    });

  it("does not read a landing PR's failure as the branch's", () => {
    expect(
      stateOf([
        {
          sha: "tip",
          checks: [
            check(DOCS, "success", 1),
            check(DOCS, "failure", 2, "2026-12-20T11:00:00Z"),
            check("only on the PR", "failure", 2),
          ],
          runs: [PUSH, LANDING],
        },
      ]),
    ).toMatchObject({ state: "green", at: "tip" });
  });
  it("keeps a push run's failure red when the PR's later run of that check passed", () => {
    expect(
      stateOf([
        {
          sha: "tip",
          checks: [
            check(DOCS, "failure", 1),
            check(DOCS, "success", 2, "2026-12-20T11:00:00Z"),
          ],
          runs: [PUSH, LANDING],
        },
      ]),
    ).toMatchObject({ state: "red", checks: [DOCS] });
  });
  it("counts every other check on a squash or a sync merge: a dispatch, the merge queue, CodeQL on the branch, an App", () => {
    const failing: [string, Run[]][] = [
      ["a dispatch", [PUSH, { id: 3, event: "workflow_dispatch" }]],
      ["the merge queue", [PUSH, { id: 3, event: "merge_group" }]],
      ["CodeQL on the branch", [PUSH, { id: 3, event: "dynamic" }]],
      ["an App, with no workflow run", [PUSH]],
    ];
    for (const parents of [["old"], ["old", "main1"]])
      for (const [name, runs] of failing)
        expect(
          stateOf([
            {
              sha: "tip",
              parents,
              checks: [check(DOCS, "success", 1), check(name, "failure", 3)],
              runs: [...runs, LANDING],
            },
          ]),
        ).toMatchObject({ state: "red", checks: [name] });
  });
  it("leaves out CodeQL's run on a PR, whose event is `dynamic`", () => {
    expect(
      stateOf([
        {
          sha: "tip",
          checks: [check(DOCS, "success", 1), check("Analyze", "failure", 4)],
          runs: [PUSH, { id: 4, event: "dynamic", branch: "refs/pull/7/head" }],
        },
      ]).state,
    ).toBe("green");
  });
  it("still carries a platform failure onto a tip whose push run skipped the suite, whatever the PR's run says", () => {
    const s = stateOf(
      [
        {
          sha: "tip",
          checks: [
            check(DOCS, "success", 1),
            check(DOCS, "failure", 2),
            check(PLATFORM, "success", 2, "2026-12-20T12:00:00Z"),
          ],
          runs: [PUSH, LANDING],
        },
        {
          sha: "old",
          checks: [check(DOCS, "success", 5), check(PLATFORM, "failure", 6)],
          runs: [
            { id: 5, event: "push" },
            { id: 6, event: "push" },
          ],
        },
      ],
      [{ sha: "old", id: 6 }],
    );
    expect(s).toMatchObject({
      state: "red",
      failingAt: "tip",
      checks: [PLATFORM],
    });
  });
  it("keeps a red tip red while all its jobs are re-run", () => {
    const failed = check(DOCS, "failure", 1);
    const again = {
      ...check(DOCS, "", 1, "2026-12-20T12:00:00Z"),
      status: "in_progress",
      conclusion: null,
      completed_at: null,
    };
    const old = { sha: "old", checks: [check(DOCS, "success", 5)], runs: [] };
    const tip = (...checks: unknown[]) =>
      stateOf([{ sha: "tip", checks: checks as never, runs: [PUSH] }, old]);
    expect(tip(failed, again)).toMatchObject({
      state: "red",
      failingAt: "tip",
      checks: [DOCS],
    });
    expect(
      tip(failed, check(DOCS, "success", 1, "2026-12-20T12:00:00Z")).state,
    ).toBe("green");
  });
  it("does not count a PR's run still going as a pending fix", () => {
    const active = (r: Run) =>
      branchApi(gh([{ sha: "tip", checks: [], runs: [r] }])).activeRuns("tip");
    expect(active({ ...LANDING, status: "in_progress" })).toBe(0);
    expect(active({ ...PUSH, status: "in_progress" })).toBe(1);
  });
});

describe("a platform run is judged by its Windows jobs", () => {
  const P = "Cross Platform Tests / Platform: ";
  const ROLLUP = `${P}(macOS, Windows)`;
  const mac = (n: number) =>
    `${P}(macos-latest) server (${n}/3)${n === 3 ? ", SDK, Console, skills, examples, scripts, CLI" : ""}`;
  const win = (n: number) => `${P}(windows-latest) server (${n}/4)`;
  const WIN_CLIENTS = `${P}(windows-latest) SDK, Console, skills, examples, scripts, CLI`;
  type Job = {
    name: string;
    status?: string;
    conclusion: string | null;
    run_attempt: number;
    runner_id: number | null;
    labels: string[];
    steps: unknown[] | null;
  };
  const labels = (name: string) => [
    /macos-latest|windows-latest/.exec(name)?.[0] ?? "ubuntu-latest",
  ];
  const ran = (name: string, conclusion: string, run_attempt = 1): Job => ({
    name,
    conclusion,
    run_attempt,
    runner_id: 1000223680,
    labels: labels(name),
    steps: [{}, {}],
  });
  /** As GitHub reports a job no machine took: runner 0, or null in a re-run. */
  const lost = (
    name: string,
    run_attempt = 1,
    runner_id: number | null = 0,
  ): Job => ({
    ...ran(name, "cancelled", run_attempt),
    runner_id,
    steps: [],
  });
  const windows = (attempt = 1, first = "success") => [
    ran(win(1), first, attempt),
    ...[win(2), win(3), win(4), WIN_CLIENTS].map((n) =>
      ran(n, "success", attempt),
    ),
  ];
  // Real runs, as the jobs API answered on 2026-12-23.
  const RUN_51227044613 = [
    ...windows(),
    lost(mac(1)),
    lost(mac(2)),
    ran(mac(3), "success"),
    ran(ROLLUP, "failure"),
  ];
  const RUN_51153703575 = [
    ...windows(1, "failure"),
    lost(mac(1)),
    ran(mac(2), "success"),
    lost(mac(3)),
    ran(ROLLUP, "failure"),
    ...windows(2, "failure"),
    lost(mac(1), 2, null),
    ran(mac(2), "success", 2),
    lost(mac(3), 2),
    ran(ROLLUP, "failure", 2),
  ];

  /** A job on its machine now, or still waiting for one. */
  const going = (name: string, run_attempt = 1): Job => ({
    ...ran(name, "", run_attempt),
    status: "in_progress",
    conclusion: null,
  });
  const queued = (name: string, run_attempt = 1): Job => ({
    ...going(name, run_attempt),
    status: "queued",
    runner_id: 0,
    steps: [],
  });

  it("passes on its Windows jobs alone, whatever its Macs did", () => {
    expect(windowsPassed(RUN_51227044613)).toBe(true);
    expect(windowsPassed(RUN_51153703575)).toBe(false); // its Windows job failed
    const but = (...js: Job[]) => [
      ...RUN_51227044613.filter((j) => !js.some((x) => x.name === j.name)),
      ...js,
    ];
    for (const jobs of [
      windows(), // no Mac in the run
      but(ran(mac(1), "failure")),
      but(ran(mac(1), "timed_out")),
      but(ran(mac(1), "cancelled")),
      but(going(mac(1))),
      but(queued(mac(1))),
      but(ran(win(1), "failure"), ran(win(1), "success", 2)),
    ])
      expect(windowsPassed(jobs)).toBe(true);
    for (const jobs of [
      but(ran(win(1), "failure")),
      but(ran(win(1), "timed_out")),
      but(ran(win(1), "skipped")),
      but(lost(win(1))), // no Windows machine
      but(going(win(1))),
      but(queued(win(1))),
      but(ran(win(1), "success"), lost(win(1), 2, null)),
      but(ran("Platform-sensitive merge?", "failure")),
      [ran(mac(1), "success"), ran(ROLLUP, "success")], // no Windows job at all
      [],
    ])
      expect(windowsPassed(jobs)).toBe(false);
  });

  // The branch: the platform workflow's runs, newest first; two may share a commit.
  type Tip = {
    sha: string;
    workflow?: string;
    run: number;
    jobs: Job[] | Error;
    conclusion?: string;
    status?: string;
    attempt?: number;
    /** Every annotation on its cancelled jobs that ran. */
    notes?: string[];
  };
  const apiOf = (commits: Tip[]) => {
    const out = (rows: unknown[]) =>
      rows.map((r) => JSON.stringify(r)).join("\n");
    const jobsOf = (c: Tip) => {
      if (c.jobs instanceof Error) throw c.jobs;
      const html_url = `https://github.com/o/r/actions/runs/${c.run}/job/1`;
      return c.jobs.map((j) => ({ ...j, id: c.run, html_url }));
    };
    const gh = (args: string[]) => {
      const url = args.find((a) => a.startsWith("repos/"))!;
      const of = commits.filter((c) => url.includes(c.sha));
      const run = commits.find((c) => url.includes(`/actions/runs/${c.run}/`));
      // As GitHub answers: one page (5 jobs here) without --paginate, and the
      // newest attempt alone without filter=all.
      if (run) {
        const jobs = jobsOf(run);
        const newest = Math.max(...jobs.map((j) => j.run_attempt));
        return out(
          jobs
            .filter(
              (j) => url.includes("filter=all") || j.run_attempt === newest,
            )
            .slice(0, args.includes("--paginate") ? undefined : 5),
        );
      }
      const noted = /\/check-runs\/(\d+)\/annotations/.exec(url);
      if (noted)
        return out(
          commits.find((c) => c.run === Number(noted[1]))!.notes ?? [],
        );
      if (url.includes("/check-runs")) {
        return out(
          of.flatMap((c) => {
            // A run's checks start in the order of the runs.
            const at = new Date(NOW - 3.6e7 + c.run * 1000).toISOString();
            const jobs = Array.isArray(c.jobs) ? c.jobs : RUN_51227044613;
            const last = Math.max(...jobs.map((j) => j.run_attempt));
            return [
              ran("npx test", "success", last),
              ...jobs.filter((j) => j.run_attempt === last),
            ].map((j) => ({
              name: j.name,
              status: j.status ?? "completed",
              conclusion: j.conclusion,
              started_at: at,
              completed_at: j.conclusion && at,
              check_suite: { id: c.run },
              html_url: `https://github.com/o/r/actions/runs/${c.run}/job/1`,
            }));
          }),
        );
      }
      if (url.includes("/statuses")) return "";
      if (url.includes("/actions/runs?head_sha="))
        return out(
          of.map((c) => ({
            suite: c.run,
            event: "push",
            branch: "release/0.30",
          })),
        );
      const workflow = /\/workflows\/([^/]+)\/runs/.exec(url)?.[1];
      if (workflow)
        return out(
          commits
            .filter((c) => (c.workflow ?? NIGHTLY) === workflow)
            .map((c) => ({
              sha: c.sha,
              run: c.run,
              attempt: c.attempt ?? 1,
              event: "push",
              status: c.status ?? "completed",
              conclusion: c.status ? null : (c.conclusion ?? "failure"),
            })),
        );
      const shas = [...new Set(commits.map((c) => c.sha))];
      return out(
        shas.map((sha, i) => ({
          sha,
          title: `feat: x (#${i + 1})`,
          date: "2026-12-20T09:00:00Z",
          parents: shas[i + 1] ? [shas[i + 1]] : [],
        })),
      );
    };
    return branchApi(gh);
  };
  const NIGHTLY = "cross-platform-nightly.yml";
  const stateOf = (commits: Tip[]) =>
    branchState({ branch: "release/0.30", api: apiOf(commits), now: NOW });
  /** What `branch-watch.mjs --once` prints. */
  const reportOf = async (commits: Tip[]) =>
    report(
      "release/0.30",
      await watchBranch({
        branch: "release/0.30",
        once: true,
        api: apiOf(commits) as never,
        clock: () => NOW,
        log: () => {},
      }),
    );
  const TIP = { sha: "tip", run: 11, jobs: RUN_51227044613 };

  it("reads the branch green on such a run, and red on a failed Windows job", () => {
    expect(stateOf([TIP]).state).toBe("green");
    expect(stateOf([{ ...TIP, jobs: RUN_51153703575 }])).toMatchObject({
      state: "red",
      checks: [win(1), ROLLUP],
    });
  });
  it("lets such a run clear an older Windows failure it passed, roll-up included", () => {
    expect(
      stateOf([TIP, { sha: "old", run: 12, jobs: RUN_51153703575 }]).state,
    ).toBe("green");
  });
  /** A platform run whose jobs all passed but those given; its roll-up reported once every job ended. */
  const suite = (...js: Job[]) => [
    ...[...windows(), ...[1, 2, 3].map((n) => ran(mac(n), "success"))].filter(
      (j) => !js.some((x) => x.name === j.name),
    ),
    ...js,
    ...(js.some((j) => !j.conclusion)
      ? []
      : [ran(ROLLUP, js.length ? "failure" : "success")]),
  ];
  const at = (sha: string, run: number, jobs: Job[], conclusion?: string) => ({
    sha,
    run,
    jobs,
    conclusion,
  });
  const GOING = { status: "in_progress" };
  // As job 157122164730 was annotated.
  const TIMED_OUT = [
    "The operation was canceled.",
    "The job has exceeded the maximum execution time of 45m0s",
  ];
  const macRuns: [string, Partial<Tip>][] = [
    ["running", { jobs: suite(going(mac(1))), ...GOING }],
    ["queued", { jobs: suite(queued(mac(1))), ...GOING }],
    ["failed", { jobs: suite(ran(mac(1), "failure")) }],
    ["timed out", { jobs: suite(ran(mac(1), "cancelled")), notes: TIMED_OUT }],
    ["cancelled while running", { jobs: suite(ran(mac(1), "cancelled")) }],
    ["given no machine", { jobs: suite(lost(mac(1))) }],
    [
      "all failed",
      { jobs: suite(...[1, 2, 3].map((n) => ran(mac(n), "failure"))) },
    ],
    [
      "failed, then given no machine",
      {
        jobs: [
          ran(mac(1), "failure"),
          ...suite(lost(mac(1), 2, null)).map((j) => ({
            ...j,
            run_attempt: 2,
          })),
        ],
      },
    ],
  ];
  it.each(macRuns)(
    "a Mac %s holds nothing, at the tip or before it",
    (_, run) => {
      const old = at("old", 1, suite(), "success");
      const tip = { sha: "tip", run: 11, ...run } as Tip;
      expect(stateOf([tip, old])).toMatchObject({ state: "green", at: "tip" });
      // Nor with no passing run before it, nor carried onto a newer merge.
      expect(stateOf([tip])).toMatchObject({ state: "green", at: "tip" });
      const newer = at("newer", 12, [
        ran("Platform-sensitive merge?", "success"),
      ]);
      expect(stateOf([{ ...newer, conclusion: "success" }, tip])).toMatchObject(
        {
          state: "green",
          at: "newer",
        },
      );
    },
  );
  it.each(macRuns)("a Windows failure beside a Mac %s holds", (_, run) => {
    for (const bad of [ran(win(1), "failure"), lost(win(1))]) {
      const jobs = (run.jobs as Job[]).map((j) =>
        j.name === win(1) ? bad : j,
      );
      const tip = { sha: "tip", run: 11, ...run, jobs } as Tip;
      const s = stateOf([tip, at("old", 1, suite(), "success")]);
      expect(s).toMatchObject({ state: "red", failingAt: "tip" });
      expect(s.checks).toContain(ROLLUP);
      expect(s.checks!.some((n) => n.includes("macos-latest"))).toBe(false);
    }
  });
  it("does not read a commit green while a Windows job on it runs or waits", () => {
    const old = at("old", 1, suite(ran(win(2), "failure")));
    for (const j of [going(win(1)), queued(win(1))]) {
      const tip = { ...at("tip", 11, suite(j)), ...GOING };
      expect(stateOf([tip])).toMatchObject({ state: "pending" });
      expect(stateOf([tip, old])).toMatchObject({ state: "red" });
    }
  });
  it("takes no pass from a run that lists only some of its Windows jobs", () => {
    const old = at("old", 1, suite(), "success");
    for (const missing of [win(4), WIN_CLIENTS]) {
      const but = (jobs: Job[]) => jobs.filter((j) => j.name !== missing);
      const failed = at("tip", 11, but(suite(ran(mac(1), "failure"))));
      expect(stateOf([failed, old])).toMatchObject({
        state: "red",
        checks: [ROLLUP],
      });
      const queuedMac = {
        ...at("tip", 11, but(suite(queued(mac(1))))),
        ...GOING,
      };
      expect(stateOf([queuedMac]).state).toBe("pending");
    }
    expect(windowsPassed([ran(win(1), "success")])).toBe(false);
  });
  it.each(["Cross Platform Tests / ", "Gate (Windows) / "])(
    "is pending while %s lists only some of its Windows jobs, all passed",
    (caller) => {
      const run = (jobs: Job[]) => ({
        ...at(
          "tip",
          11,
          jobs.map((j) => ({
            ...j,
            name: j.name.replace("Cross Platform Tests / ", caller),
          })),
        ),
        ...GOING,
      });
      const old = at("old", 1, suite(), "success");
      for (const some of [windows().slice(0, 3), windows().slice(1)]) {
        expect(stateOf([run(some)]).state).toBe("pending");
        expect(stateOf([run(some), old])).toMatchObject({ at: "old" });
      }
      // All five listed and passed, the roll-up still to come: nothing is open.
      expect(stateOf([run(windows()), old])).toMatchObject({
        state: "green",
        at: "tip",
      });
    },
  );
  it("leaves out as a Mac's only a job of the platform suite", () => {
    const other = "Other / Platform: (macos-x) linux tests";
    const s = stateOf([at("tip", 11, suite(ran(other, "failure")))]);
    expect(s.checks).toContain(other);
  });
  it("reads a run without Macs by its own roll-up, which replaces the other's", () => {
    const only = (over: Job[], result: string) => [
      ...windows().filter((j) => !over.some((x) => x.name === j.name)),
      ...over,
      ran(P.replace("Platform: ", "") + WINDOWS_ROLLUP, result),
    ];
    const failed = at("old", 1, suite(ran(win(1), "failure")));
    const green = at("tip", 11, only([], "success"), "success");
    expect(stateOf([green, failed])).toMatchObject({
      state: "green",
      at: "tip",
    });
    const red = at("tip", 11, only([ran(win(1), "failure")], "failure"));
    expect(stateOf([red, at("old", 1, suite(), "success")])).toMatchObject({
      state: "red",
      failingAt: "tip",
      checks: [win(1), ROLLUP],
    });
  });
  it("reads run 52248461187 green while its re-run had one Mac queued out and one running", () => {
    // Attempt 1: Windows passed, two Macs got no machine. Attempt 2 repeats the
    // jobs that passed and runs the two Macs again.
    const again = (j: Job): Job => ({ ...j, run_attempt: 2 });
    const first = [...windows(), ran(mac(3), "success")];
    const jobs = [
      ...first,
      lost(mac(1)),
      lost(mac(2)),
      ran(ROLLUP, "failure"),
      ...first.map(again),
      lost(mac(1), 2),
      going(mac(2), 2),
    ];
    const run = {
      sha: "da2fb7e5aa",
      run: 52248461187,
      jobs,
      attempt: 2,
      ...GOING,
    };
    expect(stateOf([run])).toMatchObject({ state: "green", at: "da2fb7e5aa" });
    const failed = jobs.map((j) =>
      j.name === win(3) ? { ...j, conclusion: "failure" } : j,
    );
    expect(stateOf([{ ...run, jobs: failed }]).state).toBe("red");
  });
  it("judges the release gates' platform jobs on the tip the same way", () => {
    const gate = (jobs: Job[]) =>
      jobs.map((j) => ({
        ...j,
        name: j.name.replace("Cross Platform Tests", "Gate (macOS, Windows)"),
      }));
    const run = (jobs: Job[]) => ({
      ...at("tip", 11, gate(jobs)),
      workflow: "release-gates.yml",
    });
    const old = at("old", 1, suite(), "success");
    expect(stateOf([run(suite(ran(mac(1), "failure"))), old])).toMatchObject({
      state: "green",
      at: "tip",
    });
    expect(stateOf([run(suite(ran(win(1), "failure"))), old]).state).toBe(
      "red",
    );
  });

  // Merge A fails Windows 1; at the newest merge, C, that job got no machine.
  const A = at("mergeA", 1, suite(ran(win(1), "failure")));
  const C = at("mergeC", 3, suite(lost(win(1))));
  it("keeps a failed Windows job's own result past runs that gave it no machine, until it passes", () => {
    const s = stateOf([C, at("mergeB", 2, suite(ran(win(1), "cancelled"))), A]);
    expect(s).toMatchObject({ state: "red", failingAt: "mergeC" });
    expect(s.failed).toContainEqual(
      expect.objectContaining({
        name: win(1),
        url: "https://github.com/o/r/actions/runs/1/job/1",
      }),
    );
    const passed = at("mergeD", 4, suite(ran(mac(1), "failure")));
    expect(stateOf([passed, C, A]).state).toBe("green");
  });
  it("counts a Windows job stopped at its time limit as failed", () => {
    const hung = {
      ...at("tip", 2, suite(ran(win(1), "cancelled"))),
      notes: TIMED_OUT,
    };
    expect(stateOf([hung]).checks).toEqual([ROLLUP, win(1)]);
  });
  it("holds merges while a Windows result is out of reach, and not for a Mac's", () => {
    const held = {
      state: "pending",
      held: [expect.stringContaining(NIGHTLY)],
    };
    const rerun = { attempt: 2, ...GOING };
    const older = at("mergeA", 1, suite(going(win(1))));
    expect(stateOf([C, { ...older, ...rerun }])).toMatchObject(held);
    const macs = at("mergeA", 1, suite(going(mac(1))));
    expect(stateOf([{ ...macs, ...rerun }]).state).toBe("green");
    expect(
      stateOf([C, { ...older, jobs: new Error("HTTP 404") }]),
    ).toMatchObject(held);
    // More runs without a machine than are read.
    const starved = Array.from({ length: SUITE_RUNS_READ }, (_, i) =>
      at("starved" + i + "-", 1000 - i, suite(lost(win(1)))),
    );
    expect(stateOf([C, ...starved, A])).toMatchObject(held);
  });

  it("names each Mac job whose last result is a failure, as information", async () => {
    const failed = at("mergeA", 1, suite(ran(mac(1), "failure")));
    const noMachine = at("mergeB", 2, suite(lost(mac(1))));
    const text = await reportOf([noMachine, failed]);
    expect(text).toContain("release/0.30 mergeB: green");
    expect(text).toContain(
      `for information, holds no merge: ${mac(1)} failed at mergeA https://github.com/o/r/actions/runs/1/job/1`,
    );
    // Passed since, or never failed: nothing to say.
    expect(
      await reportOf([at("mergeC", 3, suite(), "success"), failed]),
    ).not.toContain("macos");
    expect(await reportOf([noMachine])).not.toContain("macos");
    // A gate run's Mac failure is named too, and an unread one said.
    const gate = failed.jobs.map((j) => ({
      ...j,
      name: j.name.replace("Cross Platform Tests", "Gate (macOS, Windows)"),
    }));
    expect(
      await reportOf([
        noMachine,
        { ...failed, jobs: gate, workflow: "release-gates.yml" },
      ]),
    ).toContain(
      `Gate (macOS, Windows) / Platform: (macos-latest) server (1/3) failed at mergeA`,
    );
    expect(
      await reportOf([
        noMachine,
        {
          ...failed,
          jobs: new Error("HTTP 404"),
          workflow: "release-gates.yml",
        },
      ]),
    ).toContain("the Mac jobs' results could not be read: HTTP 404");
  });
  it("takes no verdict from the release's own Mac tests, and names their failure", async () => {
    const T = "Release Mac tests / Platform: ";
    const jobs = [
      ran(`${T}(macos-latest) server (1/3)`, "failure"),
      going(`${T}(macos-latest) server (2/3)`),
      ran(`${T}(macOS)`, "failure"),
    ];
    const macs = { ...at("tip", 12, jobs), workflow: "release-macs.yml" };
    const suitePassed = at("tip", 11, suite(), "success");
    expect(stateOf([macs, suitePassed])).toMatchObject({
      state: "green",
      at: "tip",
    });
    expect(await reportOf([macs, suitePassed])).toContain(
      `for information, holds no merge: ${T}(macos-latest) server (1/3) failed at tip`,
    );
  });
  it("takes no verdict from the job that starts the Mac tests, or from their refusal of a commit", () => {
    const suitePassed = at("tip", 11, suite(), "success");
    const gate = {
      ...at("tip", 12, [ran("Start the Mac tests", "failure")]),
      workflow: "release-gates.yml",
    };
    const refused = {
      ...at("tip", 13, [
        ran("Release Mac tests / The commit to test", "failure"),
      ]),
      workflow: "release-macs.yml",
    };
    expect(stateOf([gate, refused, suitePassed])).toMatchObject({
      state: "green",
      at: "tip",
    });
  });
  it("starts nothing on a Mac failure: no bisect, revert or issue", () => {
    const s = stateOf([
      at("tip", 11, suite(ran(mac(1), "failure"))),
      at("old", 1, suite(), "success"),
    ]);
    const calls: unknown[] = [];
    const never = (a: string[]) => {
      calls.push(a);
      return "";
    };
    expect(
      actStep({
        s,
        branch: "release/0.30",
        gh: never,
        git: never,
        memo: newMemo(),
        now: NOW,
      }),
    ).toBe("none");
    expect(calls).toEqual([]);
  });
  it("counts a roll-up whose jobs cannot be read, and waits out an outage", () => {
    expect(stateOf([{ ...TIP, jobs: new Error("HTTP 404") }])).toMatchObject({
      state: "red",
      checks: [ROLLUP],
    });
    expect(() =>
      stateOf([{ ...TIP, jobs: new TransientError("HTTP 502") }]),
    ).toThrow(TransientError);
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
    // It merges only after the full runs on its own head, so the body starts with them.
    for (const w of FULL_RUNS) {
      expect(create.join(" ")).toContain(
        `gh workflow run ${w} --ref revert/c0ffee1234`,
      );
    }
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

describe("merges held on an out-of-reach verdict", () => {
  it("waits, then opens the branch's issue once, and comments when the hold changes", () => {
    const calls: string[][] = [];
    const gh = (args: string[]) => {
      calls.push(args);
      if (args[0] === "issue" && args[1] === "list") return "[]";
      if (args[0] === "issue" && args[1] === "create")
        return "https://x/issues/5";
      return "";
    };
    const memo = newMemo() as ReturnType<typeof newMemo> & { held?: unknown };
    const held = (line: string) => ({
      state: "pending",
      tip: "c9",
      held: [line],
    });
    const step = (line: string, minutes: number) =>
      actStep({
        s: held(line),
        branch: "release/0.29",
        gh,
        git: null as never,
        memo,
        now: NOW + minutes * 6e4,
      });
    const a =
      "a.yml: no verdict within reach; clear it with: gh workflow run a.yml --ref release/0.29";
    expect(step(a, 0)).toBe("held");
    expect(step(a, HELD_POST_MINUTES - 1)).toBe("held");
    expect(calls).toEqual([]);
    expect(step(a, HELD_POST_MINUTES)).toBe("held");
    const created = calls.filter((c) => c[1] === "create");
    expect(created).toHaveLength(1);
    expect(created[0].join(" ")).toContain(
      "gh workflow run a.yml --ref release/0.29",
    );
    step(a, HELD_POST_MINUTES + 5);
    expect(
      calls.filter((c) => c[1] === "create" || c[1] === "comment"),
    ).toHaveLength(1);
    step(
      "b.yml: waiting for the re-run of run 5 at c9 to finish",
      HELD_POST_MINUTES + 10,
    );
    const comments = calls.filter((c) => c[1] === "comment");
    expect(comments).toHaveLength(1);
    expect(comments[0][2]).toBe("https://x/issues/5");
    // Cleared once the branch is no longer held.
    actStep({
      s: { state: "green", tip: "c9" },
      branch: "release/0.29",
      gh,
      git: null as never,
      memo,
      now: NOW,
    });
    expect(memo.held).toBeUndefined();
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
      const w = world({
        annotations: "src/service/x/load_race.spec.ts:12 expected 1\n",
        flakes: [
          {
            number: 77,
            title: "flake",
            body: "src/service/x/load_race.spec.ts",
          },
        ],
      });
      const memo = newMemo();
      const gh = (args: string[]) =>
        args[1]?.includes("/annotations")
          ? defaultGh(args, () => ({ status: 1, stdout: "", stderr }))
          : w.gh(args);
      expect(() =>
        actStep({
          s: redState(FIX_WINDOW_MINUTES + 5),
          branch: "release/0.29",
          gh,
          git: w.git,
          api: w.api,
          memo,
          now: RED_AT,
        }),
      ).toThrow(TransientError);
      expect(memo.flakes.t?.checked).toBeUndefined();
      expect(w.gits).toEqual([]);
    }
  });
  it("still fails a plain 403", () => {
    const run = () => ({
      status: 1,
      stdout: "",
      stderr: "HTTP 403: Resource not accessible by integration",
    });
    expect(() => defaultGh(["api", "x"], run)).toThrow(Error);
    expect(() => defaultGh(["api", "x"], run)).not.toThrow(TransientError);
  });
  const culprit = {
    sha: "c0ffee1234567890",
    title: "x (#41)",
    pr: 41,
    failed: [],
  };
  const gitFailing = (verb: string, stderr: string) =>
    defaultGit("/nowhere", ((_: string, args: string[]) =>
      args[2] === verb
        ? { status: 128, stdout: "", stderr }
        : { status: 0, stdout: "", stderr: "" }) as never);
  it("waits when the revert's ls-remote, fetch or push cannot reach the remote", () => {
    for (const verb of ["ls-remote", "fetch", "push"]) {
      const git = gitFailing(
        verb,
        "fatal: unable to access 'https://github.com/x/y/': Could not resolve host: github.com",
      );
      expect(() =>
        openRevert({ gh: () => "", git, branch: "release/0.29", culprit }),
      ).toThrow(TransientError);
    }
  });
  it("fails a push the remote refused on its merits", () => {
    const git = gitFailing(
      "push",
      "! [rejected] revert/c0ffee1234 -> revert/c0ffee1234 (non-fast-forward)",
    );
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
  const outage = (
    w: ReturnType<typeof world>,
    down: (args: string[]) => boolean,
  ) => {
    let out = true;
    const gh = (args: string[]) => {
      if (out && down(args))
        throw new TransientError("gh api: ENOTFOUND api.github.com");
      return w.gh(args);
    };
    return { gh, up: () => (out = false) };
  };
  const act = (
    w: ReturnType<typeof world>,
    gh: (a: string[]) => string,
    memo: ReturnType<typeof newMemo>,
    s: unknown,
    now = RED_AT,
  ) =>
    actStep({
      s,
      branch: "release/0.29",
      gh,
      git: w.git,
      api: w.api,
      memo,
      now,
    });
  const issues = (w: ReturnType<typeof world>) =>
    w.calls.filter((c) => c[0] === "issue" && c[1] === "create");
  const flake = {
    number: 77,
    title: "flake",
    body: "src/service/x/load_race.spec.ts",
  };

  it("looks for a known flake again after an outage, and never reverts it meanwhile", () => {
    const w = world({
      annotations: "src/service/x/load_race.spec.ts:12 expected 1\n",
      flakes: [flake],
    });
    const memo = newMemo();
    for (const down of [
      (a: string[]) => a[1]?.includes("/annotations"),
      (a: string[]) => a[0] === "issue" && a[1] === "list",
    ]) {
      const o = outage(w, down);
      expect(() =>
        act(w, o.gh, memo, redState(FIX_WINDOW_MINUTES + 5)),
      ).toThrow(TransientError);
      expect(memo.flakes.t?.checked).toBeUndefined();
    }
    expect(w.gits).toEqual([]);
    expect(issues(w)).toEqual([]);
    expect(act(w, w.gh, memo, redState(FIX_WINDOW_MINUTES + 5))).toBe(
      "flake-rerun",
    );
  });
  it("does not post for a person when the revert PR cannot be opened during an outage", () => {
    const w = world();
    const memo = newMemo();
    const o = outage(w, (a) => a[0] === "pr" && a[1] === "create");
    expect(() => act(w, o.gh, memo, redState(FIX_WINDOW_MINUTES + 1))).toThrow(
      TransientError,
    );
    expect(issues(w)).toEqual([]);
    expect(memo.posted).toEqual({});
    o.up();
    expect(act(w, o.gh, memo, redState(FIX_WINDOW_MINUTES + 1))).toBe("revert");
  });
  it("does not post for a person when a bisect cannot be dispatched during an outage", () => {
    const w = world();
    const memo = newMemo();
    const s = redState(5, {
      culprit: null,
      suspects: [{ sha: "bbbbbbbbbb22", title: "b (#2)" }],
    });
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
    expect(() => act(w, o.gh, memo, { state: "green" })).toThrow(
      TransientError,
    );
    expect(memo.reverts[CULPRIT.sha].done).toBeUndefined();
    expect(w.calls.some((c) => c.includes("ref=refs/heads/feat/x"))).toBe(
      false,
    );
    o.up();
    expect(act(w, o.gh, memo, { state: "green" })).toBe("reopen");
  });
  it("watchBranch waits out any number of outages without counting them as errors", async () => {
    let n = 0;
    const lines: string[] = [];
    const s = await watchBranch({
      branch: "release/0.29",
      api: {
        firstParents: () => [
          { sha: "c1", title: "x (#9)", date: "d", parents: [] },
        ],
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
    expect(lines.filter((l) => l.includes("GitHub unreachable"))).toHaveLength(
      5,
    );
  });
});
