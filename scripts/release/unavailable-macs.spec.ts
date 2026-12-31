// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import {
  GATE_PREFIX as P,
  macNames,
  macsNotPassed,
  macTests,
  macTestsOfGate,
  macsToSkip,
  ROLLUP,
  unavailableMacs,
} from "./unavailable-macs.mjs";

const job = (name: string, over: object = {}) => ({
  name: P + name,
  status: "completed",
  conclusion: "success" as string | null,
  run_attempt: 1,
  runner_id: 7 as number | null,
  labels: [/(macos|windows)-latest/.exec(name)?.[0] ?? "ubuntu-latest"],
  steps: [{}] as unknown[] | null,
  ...over,
});
const MAC = "Platform: (macos-latest) server (1/3)";
const MAC2 = "Platform: (macos-latest) server (3/3), SDK, Console";
const WIN = "Platform: (windows-latest) server (1/4)";
const lost = { conclusion: "cancelled", runner_id: 0, steps: [] };
const queued = {
  status: "queued",
  conclusion: null,
  runner_id: null,
  steps: [],
};
const running = { status: "in_progress", conclusion: null };
const failed = { conclusion: "failure" };
const macs = (...jobs: object[]) =>
  unavailableMacs(jobs, P).map((n: string) => n.slice(P.length));

describe("unavailableMacs", () => {
  it("names a Mac cancelled before a runner took it", () => {
    expect(macs(job(WIN), job(MAC, lost), job(MAC2))).toEqual([MAC]);
    expect(macs(job(WIN), job(MAC, { ...lost, runner_id: null }))).toEqual([
      MAC,
    ]);
    // The roll-up fails for it, and decides nothing.
    expect(macs(job(WIN), job(MAC, lost), job(ROLLUP, failed))).toEqual([MAC]);
  });
  it("names a Mac still queued once every other job is done, and not before", () => {
    expect(macs(job(WIN), job(MAC, queued), job(MAC2, lost))).toEqual([
      MAC,
      MAC2,
    ]);
    expect(macs(job(WIN, running), job(MAC, queued))).toEqual([]);
    expect(macs(job(WIN), job(MAC, queued), job(MAC2, running))).toEqual([]);
  });
  it("names none when every Mac ran and passed", () => {
    expect(macs(job(WIN), job(MAC), job(MAC2))).toEqual([]);
  });
  it("names none when a Mac ran and did not pass, in any attempt", () => {
    for (const over of [
      failed,
      { conclusion: "timed_out" },
      { conclusion: "cancelled" },
    ])
      expect(macs(job(WIN), job(MAC, over), job(MAC2, lost))).toEqual([]);
    expect(
      macs(job(WIN), job(MAC, failed), job(MAC, { ...lost, run_attempt: 2 })),
    ).toEqual([]);
  });
  it("names a Mac that got no machine after it last passed, whatever came before the pass", () => {
    const tries = (...overs: object[]) =>
      macs(
        job(WIN),
        ...overs.map((o, i) => job(MAC, { ...o, run_attempt: i + 1 })),
      );
    expect(tries(failed, {}, lost)).toEqual([MAC]);
    expect(tries(failed, {}, queued)).toEqual([MAC]);
    expect(tries(failed, lost, {}, lost)).toEqual([MAC]);
    expect(tries({}, failed, lost)).toEqual([]);
    expect(tries(failed, lost, lost)).toEqual([]);
    expect(tries({}, { conclusion: "cancelled" }, lost)).toEqual([]);
    expect(tries(lost, {}, failed)).toEqual([]);
  });
  it("names none when a Windows job never started, failed, or is not there", () => {
    for (const over of [lost, queued, failed, { conclusion: "skipped" }])
      expect(macs(job(WIN, over), job(MAC, lost))).toEqual([]);
    expect(macs(job(MAC, lost))).toEqual([]);
    expect(macs()).toEqual([]);
  });
  it("reads only the jobs under the prefix", () => {
    const other = {
      ...job("x", failed),
      name: "Gate (upgrade) / upgrade test",
    };
    expect(macs(job(WIN), job(MAC, lost), other)).toEqual([MAC]);
  });
  it("shortens the names", () => {
    expect(macNames([P + MAC, P + MAC2])).toBe("server (1/3), server (3/3)");
  });
});

describe("the Mac tests of the final code", () => {
  const T = "Release Mac tests / Platform: (macos-latest) server ";
  const three = (...over: (object | null)[]) =>
    over.flatMap((o, i) =>
      o
        ? [
            {
              ...job("x", o),
              name: `${T}(${i + 1}/3)${i === 2 ? ", SDK" : ""}`,
            },
          ]
        : [],
    );
  it("names each job that is running, waiting, missing, cancelled or failed", () => {
    expect(macsNotPassed(three({}, {}, {}))).toBe("");
    expect(macsNotPassed(three(running, failed, queued))).toBe(
      "Macs not passed: server (1/3) running, server (2/3) failed, server (3/3) waiting",
    );
    expect(macsNotPassed(three({ conclusion: "timed_out" }, lost, null))).toBe(
      "Macs not passed: server (1/3) failed, server (2/3) cancelled, server (3/3) missing",
    );
    // A pass of another platform's job is none of theirs.
    expect(macsNotPassed([job(WIN), job(ROLLUP)])).toBe(
      "Macs not passed: server (1/3) missing, server (2/3) missing, server (3/3) missing",
    );
  });
  it("fits a commit status, the reuse note included", () => {
    const worst = `success; ${macsNotPassed(three(lost, lost, lost))} (reused: same tree)`;
    expect(worst.length).toBeLessThanOrEqual(140);
  });
  const sha = "a".repeat(40);
  const gh =
    (title = `Release gates on ${sha}`) =>
    (args: string[]) => {
      const at = args.find((a) => a.startsWith("repos/"))!;
      const rows = (all: object[]) =>
        all.map((r) => JSON.stringify(r)).join("\n");
      if (at.endsWith("/actions/runs/5")) return `${title}\n`;
      if (at.includes("release-macs.yml/runs"))
        return rows([
          { id: 8, title: `Release Mac tests on ${"b".repeat(40)}`, url: "u8" },
          { id: 6, title: `Release Mac tests on ${sha}`, url: "u6" },
          { id: 7, title: `Release Mac tests on ${sha}`, url: "u7" },
        ]);
      return rows(
        at.includes("/runs/7/") ? three({}, failed, {}) : three({}, {}, {}),
      );
    };
  it("reads the newest run of that commit, by the gate run that names it", () => {
    const said = { note: "Macs not passed: server (2/3) failed", url: "u7" };
    expect(macTests({ gh: gh(), sha })).toEqual(said);
    expect(macTestsOfGate({ gh: gh(), run: "5" })).toEqual(said);
    expect(macTests({ gh: gh(), sha: "c".repeat(40) }).note).toContain(
      "server (1/3) missing",
    );
    expect(() => macTestsOfGate({ gh: gh("fix: x"), run: "5" })).toThrow(
      "names no commit",
    );
  });
});

describe("macsToSkip", () => {
  const sha = "a".repeat(40);
  const older = "b".repeat(40);
  const onMain = "c".repeat(40);
  const edited = "e".repeat(40);
  const CROSS = "Cross Platform Tests / ";
  type Run = {
    id: number;
    sha: string;
    branch?: string;
    jobs: object[];
    file?: string;
    title?: string;
    /** The commit whose workflow files it ran; default: the one it tested. */
    ran?: string;
    /** The hour its last attempt ended; default: its id. */
    ended?: number;
    status?: string;
  };
  const hour = (n: number) => new Date(Date.UTC(2026, 11, 1, n)).toISOString();
  /** `history`: the commits before `sha`; `notes`: the annotations of a job by id. */
  const gh =
    (runs: Run[], history: string[] = [older], notes: string[] = []) =>
    (args: string[]) => {
      const at = args.find((a) => a.startsWith("repos/"))!;
      const rows = (all: unknown[]) =>
        all.map((r) => JSON.stringify(r)).join("\n");
      if (at.includes("/annotations")) return rows(notes);
      if (at.includes("/compare/")) {
        const [base, head] = at.split("/compare/")[1].split("...");
        expect([sha, "main", ...history]).toContain(head);
        // `history` is oldest first.
        const line =
          head === "main"
            ? [...history, onMain]
            : head === sha
              ? history
              : history.slice(0, history.indexOf(head) + 1);
        return line.includes(base) ? "ahead\n" : "diverged\n";
      }
      const file = /workflows\/([^/]+)\/runs\?event=(\w+)/.exec(at);
      if (file) {
        return rows(
          runs
            .filter((r) => (r.file ?? "release-gates.yml") === file[1])
            .filter(() => file[2] === "workflow_dispatch")
            .map((r) => ({
              id: r.id,
              title: r.title ?? `Release gates on ${r.sha}`,
              sha: r.ran ?? r.sha,
              branch: r.branch ?? "main",
              status: r.status ?? "completed",
              updated_at: hour(r.ended ?? r.id),
            })),
        );
      }
      const id = Number(/runs\/(\d+)\/jobs/.exec(at)![1]);
      const r = runs.find((r) => r.id === id)!;
      return rows(
        r.jobs.map((j) => ({ completed_at: hour(r.ended ?? r.id), ...j })),
      );
    };
  const now: Run = { id: 9, sha, jobs: [job(WIN), job(MAC, lost)] };
  const skip = (runs: Run[], over: object = {}, ...rest: string[][]) =>
    macsToSkip({
      run: 9,
      sha,
      prefix: P,
      gh: gh([now, ...runs], ...rest),
      ...over,
    });
  const before = (id: number, over: object, more: Partial<Run> = {}): Run => ({
    id,
    sha: older,
    jobs: [job(WIN), job(MAC, over)],
    ...more,
  });

  it("goes without a Mac that no earlier run failed", () => {
    expect(skip([])).toEqual([P + MAC]);
    expect(skip([before(8, {})])).toEqual([P + MAC]);
  });
  it("keeps a failure on the commit, or on one before it, until that job passes", () => {
    expect(skip([before(8, failed, { sha })])).toEqual([]);
    expect(skip([before(8, failed)])).toEqual([]);
    // A run in between that got no machine says nothing.
    expect(skip([before(8, lost), before(7, failed)])).toEqual([]);
    expect(skip([before(8, {}), before(7, failed)])).toEqual([P + MAC]);
  });
  it("never reads a run without Macs as their pass", () => {
    const windowsOnly = {
      ...before(8, {}),
      jobs: [job(WIN), job("Platform: (Windows)")],
    };
    expect(skip([windowsOnly, before(7, failed)])).toEqual([]);
    // And the gates' own run, had it none, has no Mac to go without.
    expect(macs(...windowsOnly.jobs)).toEqual([]);
  });
  it("lets the run's own earlier attempt clear a failure before it, never one after it", () => {
    const own = (more: Partial<Run> = {}, first: object = {}): Run => ({
      ...now,
      jobs: [job(WIN), job(MAC, first), job(MAC, { ...lost, run_attempt: 2 })],
      ...more,
    });
    const read = (mine: Run, ...runs: Run[]) =>
      skip([], { gh: gh([mine, ...runs]) });
    expect(read(own(), before(8, failed))).toEqual([P + MAC]);
    expect(read(own({}, lost), before(8, failed))).toEqual([]);
    expect(read(own(), before(10, failed), before(8, {}))).toEqual([]);
    // Its pass counts only when its workflow files were reviewed.
    expect(read(own({ ran: edited }), before(8, failed))).toEqual([]);
  });
  it("goes by when each job ran, not by the run's number: an old run can be rerun", () => {
    const at = (n: number) => ({ completed_at: hour(n) });
    const own: Run = {
      ...now,
      ended: 20,
      jobs: [
        job(WIN),
        job(MAC, at(10)),
        job(MAC, { ...lost, run_attempt: 2, ...at(20) }),
      ],
    };
    const read = (...runs: Run[]) => skip([], { gh: gh(runs) });
    const rerun = (over: object, n: number, more: Partial<Run> = {}) =>
      before(8, { ...over, ...at(n) }, { ended: n, ...more });
    // Its failure came after this run's own pass, or before it.
    expect(read(own, rerun(failed, 12))).toEqual([]);
    expect(read(own, rerun(failed, 9))).toEqual([P + MAC]);
    // Still going, whatever its last update says.
    expect(
      read(own, rerun(failed, 12, { ended: 5, status: "in_progress" })),
    ).toEqual([]);
    // The same between two earlier runs of one commit, both ways.
    const seven = (over: object, n: number) =>
      before(7, { ...over, ...at(n) }, { ended: n });
    expect(read(now, rerun({}, 8), seven(failed, 12))).toEqual([]);
    expect(read(now, rerun(failed, 8), seven({}, 12))).toEqual([P + MAC]);
    // A result with no time never clears, and always holds.
    const none = { completed_at: null };
    expect(read(now, before(8, none), before(7, failed))).toEqual([]);
    expect(
      read(now, before(8, {}), before(7, { ...failed, ...none }, { ended: 8 })),
    ).toEqual([]);
  });
  it("lets a pass clear only failures of its own commit or one before it", () => {
    const first = "d".repeat(40);
    const line = [first, older];
    const on = (id: number, commit: string, over: object, n: number) =>
      before(id, { ...over, completed_at: hour(n) }, { sha: commit, ended: n });
    const read = (...runs: Run[]) => skip(runs, {}, line);
    // The older commit rerun, to see whether the failure is new.
    expect(read(on(8, older, failed, 8), on(7, first, {}, 12))).toEqual([]);
    // The older commit in a new run.
    expect(read(on(7, older, failed, 7), on(8, first, {}, 8))).toEqual([]);
    // Also when that pass is read first and an earlier one covers the commit.
    expect(
      read(on(8, older, failed, 8), on(7, first, {}, 12), on(6, older, {}, 6)),
    ).toEqual([]);
    expect(read(on(8, first, failed, 8), on(7, older, {}, 12))).toEqual([
      P + MAC,
    ]);
    expect(
      read(on(8, older, failed, 8), on(7, first, {}, 12), on(6, older, {}, 10)),
    ).toEqual([P + MAC]);
  });
  it("reads the branch's own runs of the suite too", () => {
    const jobs = [{ ...job(MAC, failed), name: CROSS + MAC }];
    const own = { jobs, file: "cross-platform-nightly.yml", title: "x" };
    expect(skip([before(8, {}, { ...own, branch: "release/0.30" })])).toEqual(
      [],
    );
  });
  it("counts a time-out as a failure, and a run a person stopped as no result", () => {
    const stopped = before(8, { conclusion: "cancelled", id: 4 });
    const hung = "The job has exceeded the maximum execution time of 45m0s";
    expect(skip([stopped], {}, [older], [hung])).toEqual([]);
    expect(skip([stopped])).toEqual([P + MAC]);
  });
  it("reads only the commit's own line, or the pull request's branch", () => {
    const failure = before(8, failed, { branch: "fix/x" });
    expect(skip([before(8, failed)], {}, [])).toEqual([P + MAC]);
    expect(skip([failure])).toEqual([P + MAC]);
    // A pull request's earlier head, which a force push took out of its history.
    expect(skip([failure], { branch: "fix/x" }, [])).toEqual([]);
    expect(skip([before(8, failed)], { branch: "fix/x" })).toEqual([P + MAC]);
  });
  it("lets a pass clear a failure only when the run's own workflow files were reviewed", () => {
    const failure = before(7, failed);
    // A dispatch runs its branch's files, whatever commit its name gives.
    for (const tested of [sha, older])
      for (const branch of ["fix/x", "release/9.9"])
        expect(
          skip([before(8, {}, { sha: tested, branch, ran: edited }), failure]),
        ).toEqual([]);
    // main's head is reviewed, and can be newer than the commit it gates.
    expect(skip([before(8, {}, { ran: onMain }), failure])).toEqual([P + MAC]);
    // Nor does its own rerun clear a failure in such a run.
    const attempts = [
      job(WIN),
      job(MAC, { ...failed, completed_at: "2026-12-01T01:00:00Z" }),
      job(MAC, { run_attempt: 2 }),
    ];
    const twice = (ran: string) => before(8, {}, { ran, jobs: attempts });
    expect(skip([twice(edited)])).toEqual([]);
    expect(skip([twice(older)])).toEqual([P + MAC]);
    // A failure needs no such proof.
    expect(skip([before(8, failed, { sha, ran: edited })])).toEqual([]);
    // For a pull request, only its reviewed head.
    const pr = { branch: "fix/x" };
    const bad = before(7, failed, pr);
    expect(skip([before(8, {}, pr), bad], pr)).toEqual([]);
    expect(skip([before(8, {}, { ...pr, sha }), bad], pr)).toEqual([P + MAC]);
  });
  it("throws when a run cannot be read", () => {
    expect(() =>
      skip([], {
        gh: () => {
          throw new Error("HTTP 404");
        },
      }),
    ).toThrow("HTTP 404");
  });
});
