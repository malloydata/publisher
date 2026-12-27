// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Specs for scripts/release/platform-base.mjs, over a fake `gh`.

import { describe, expect, it } from "bun:test";
import { readPlatformBase } from "./platform-base.mjs";

const P = "Cross Platform Tests / Platform: ";
const MAC = `${P}(macos-latest) server (1/3)`;
const MAC2 = `${P}(macos-latest) server (2/3)`;
const WIN = `${P}(windows-latest) server (1/4)`;

const job = (name: string, conclusion: string, started = true) => ({
  id: 7,
  name,
  conclusion,
  run_attempt: 1,
  runner_id: started ? 1000 : 0,
  labels: [name.includes("macos") ? "macos-latest" : "windows-latest"],
  steps: started ? [{}] : [],
});
/** A run's jobs, all passed but those given; null is a machine never given. */
const suite = (over: Record<string, string | null> = {}) => [
  ...[MAC, MAC2, WIN].map((n) =>
    over[n] === null
      ? job(n, "cancelled", false)
      : job(n, over[n] ?? "success"),
  ),
  job(`${P}(macOS, Windows)`, Object.keys(over).length ? "failure" : "success"),
];
const noMac = suite({ [MAC]: null });

type Run = {
  sha: string;
  jobs: ReturnType<typeof suite>;
  conclusion?: string;
  status?: string;
  notes?: string[];
};
/** The base for a push whose own run is newest; `runs` are newest first. */
const base = (...runs: Run[]) =>
  readPlatformBase("release/0.30", "99", (args: string[]) => {
    const url = args.find((a) => a.startsWith("repos/"))!;
    const out = (rows: unknown[]) =>
      rows.map((r) => JSON.stringify(r)).join("\n");
    const at = /\/actions\/runs\/(\d+)\/jobs/.exec(url);
    if (at) return out(runs[Number(at[1])].jobs);
    if (url.includes("/annotations"))
      return out(runs.flatMap((r) => r.notes ?? []));
    expect(url).toContain("event=push");
    return out([
      { sha: "self", run: 99, status: "in_progress", conclusion: null },
      ...runs.map((r, run) => ({
        sha: r.sha,
        run,
        status: r.status ?? "completed",
        conclusion: r.status ? null : (r.conclusion ?? "failure"),
      })),
    ]);
  });
const passed = { sha: "passed", jobs: suite(), conclusion: "success" };

describe("the commit a release-branch push compares with", () => {
  it("is the last push run that passed, or none", () => {
    const failed = { sha: "failed", jobs: suite({ [WIN]: "failure" }) };
    const dropped = { sha: "dropped", jobs: [], conclusion: "cancelled" };
    expect(base(passed)).toBe("passed");
    expect(base(dropped, failed, passed)).toBe("passed");
    expect(base(failed)).toBe("");
    expect(base()).toBe("");
  });

  it("counts a run that missed only Macs that never started as passed", () => {
    const short = { sha: "short", jobs: noMac };
    expect(base(short, passed)).toBe("short");
    expect(base(short)).toBe("short");
    // The job it missed passed in an older red run, so nothing older matters.
    expect(base(short, { sha: "w", jobs: suite({ [WIN]: "failure" }) })).toBe(
      "short",
    );
    // A Windows or a Mac failure beside the missing Mac is a failure.
    for (const jobs of [
      suite({ [MAC]: null, [WIN]: "failure" }),
      suite({ [MAC]: null, [MAC2]: "failure" }),
    ])
      expect(base({ sha: "red", jobs }, passed)).toBe("passed");
  });

  it("does not let a missing Mac hide that job's older failure", () => {
    const short = { sha: "short", jobs: noMac };
    const macFailed = { sha: "red", jobs: suite({ [MAC]: "failure" }) };
    expect(base(short, macFailed, passed)).toBe("passed");
    expect(base(short, short, macFailed)).toBe("");
    // Stopped at its time limit, or failed in a run then cancelled or re-run.
    const hung = {
      sha: "hung",
      jobs: suite({ [MAC]: "cancelled" }),
      notes: ["The job has exceeded the maximum execution time of 45m0s"],
    };
    expect(base(short, hung, passed)).toBe("passed");
    for (const over of [{ conclusion: "cancelled" }, { status: "in_progress" }])
      expect(base(short, { ...macFailed, ...over }, passed)).toBe("passed");
    // A short run older than the failure is a base again.
    expect(base(short, macFailed, { sha: "older", jobs: noMac }, passed)).toBe(
      "older",
    );
  });
});
