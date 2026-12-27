// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import {
  EXIT,
  failureNotes,
  fromCheckRun,
  fromStatus,
  github,
  newestByName,
  parseArgs,
  report,
  verdict,
  watch,
} from "./watch-ci.mjs";

const run = (name: string, status: string, conclusion: string | null = null) =>
  fromCheckRun({ name, status, conclusion, html_url: `https://x/${name}` });

describe("verdict", () => {
  it("reads check runs and statuses", () => {
    expect(run("a", "in_progress").state).toBe("pending");
    expect(run("a", "queued").state).toBe("pending");
    for (const c of ["success", "neutral", "skipped"]) {
      expect(run("a", "completed", c).state).toBe("pass");
    }
    for (const c of [
      "failure",
      "cancelled",
      "timed_out",
      "action_required",
      "startup_failure",
    ]) {
      expect(run("a", "completed", c).state).toBe("fail");
    }
    expect(fromStatus({ context: "s", state: "pending" }).state).toBe(
      "pending",
    );
    expect(fromStatus({ context: "s", state: "success" }).state).toBe("pass");
    expect(fromStatus({ context: "s", state: "error" }).state).toBe("fail");
  });

  it("is pending while any runs, then fail or pass; none with no check", () => {
    expect(verdict([]).state).toBe("none");
    expect(
      verdict([run("a", "completed", "failure"), run("b", "queued")]).state,
    ).toBe("pending");
    expect(
      verdict([
        run("a", "completed", "failure"),
        run("b", "completed", "success"),
      ]).state,
    ).toBe("fail");
    expect(verdict([run("a", "completed", "success")]).state).toBe("pass");
    // an ignored check counts for nothing
    expect(
      verdict(
        [
          run("a", "completed", "success"),
          fromStatus({ context: "CodeRabbit", state: "pending" }),
        ],
        [/coderabbit/i],
      ),
    ).toMatchObject({ state: "pass", total: 1 });
  });
});

describe("github", () => {
  it("keeps each status context's newest update", () => {
    const gh = (args: string[]) => {
      if (args[2].includes("check-runs")) {
        return `${JSON.stringify({ name: "build", status: "completed", conclusion: "success" })}\n`;
      }
      return [
        { context: "publisher/upgrade", state: "success" },
        { context: "publisher/upgrade", state: "pending" },
      ]
        .map((x) => JSON.stringify(x))
        .join("\n");
    };
    expect(
      github(gh)
        .checks("abc")
        .map((c: { state: string }) => c.state),
    ).toEqual(["pass", "pass"]);
  });
});

describe("failed specs in a failed check", () => {
  it("keeps only failure annotations and cuts a long list", () => {
    const raw = [
      {
        annotation_level: "failure",
        path: "a.spec.ts",
        start_line: 3,
        message: "it breaks: AssertionError",
      },
      { annotation_level: "notice", path: "x", message: "ignored" },
      { annotation_level: "failure", path: ".github", message: "no file" },
    ];
    expect(failureNotes(raw)).toEqual([
      "a.spec.ts:3 it breaks: AssertionError",
      "no file",
    ]);
    const many = Array.from({ length: 25 }, (_, i) => ({
      annotation_level: "failure",
      message: `m${i}`,
    }));
    const cut = failureNotes(many);
    expect(cut).toHaveLength(21);
    expect(cut.at(-1)).toBe("… and 5 more");
  });

  it("reads them from the check run's annotations", () => {
    const seen: string[][] = [];
    const gh = (args: string[]) => {
      seen.push(args);
      return `${JSON.stringify({ annotation_level: "failure", path: "b.spec.ts", start_line: 1, message: "boom" })}\n`;
    };
    expect(github(gh).annotations(42)).toEqual(["b.spec.ts:1 boom"]);
    expect(seen[0][2]).toContain("check-runs/42/annotations");
  });

  it("prints them under the failed check", () => {
    const r = {
      result: "fail",
      target: "#1",
      sha: "c".repeat(40),
      total: 1,
      pending: [],
      failed: [
        {
          name: "unit",
          detail: "failure",
          url: "https://x/unit",
          notes: ["a.spec.ts:3 boom"],
        },
      ],
    };
    expect(report(r as never)).toContain(
      "  unit: failure https://x/unit\n    a.spec.ts:3 boom",
    );
  });
});

/** A fake GitHub whose checks follow a script, one entry per poll. */
function fake(polls: ReturnType<typeof run>[][], heads: string[] = []) {
  let i = 0;
  let h = 0;
  return {
    api: {
      prHead: () => heads[Math.min(h++, heads.length - 1)] ?? "a".repeat(40),
      branchHead: () => "b".repeat(40),
      checks: () => polls[Math.min(i++, polls.length - 1)],
    },
    sleep: async () => {},
  };
}

describe("watch", () => {
  let t = 0;
  const clock = () => (t += 60_000);
  const quiet = () => {};

  it("waits for every check, confirms the pass, and exits 0", async () => {
    const f = fake([
      [run("a", "queued")],
      [run("a", "completed", "success"), run("b", "in_progress")],
      [run("a", "completed", "success"), run("b", "completed", "success")],
    ]);
    const r = await watch({ branch: "train/0290", ...f, clock, log: quiet });
    expect(r.result).toBe("pass");
    expect(EXIT[r.result as keyof typeof EXIT]).toBe(0);
    expect(report(r)).toBe(
      `CI train/0290 ${"b".repeat(12)}: passed (2 checks)`,
    );
  });

  it("does not pass when a later workflow appears on the confirming poll", async () => {
    const f = fake([
      [run("a", "completed", "success")],
      [run("a", "completed", "success"), run("late", "queued")],
      [run("a", "completed", "success"), run("late", "completed", "failure")],
    ]);
    const r = await watch({ sha: "c".repeat(40), ...f, clock, log: quiet });
    expect(r.result).toBe("fail");
    expect(report(r)).toContain("late: failure https://x/late");
  });

  it("waits for the rest after a failure unless --fail-fast", async () => {
    const polls = [
      [run("a", "completed", "failure"), run("b", "in_progress")],
      [run("a", "completed", "failure"), run("b", "completed", "success")],
    ];
    const lines: string[] = [];
    const slow = await watch({
      pr: 7,
      ...fake(polls),
      clock,
      log: (l: string) => lines.push(l),
    });
    expect(slow).toMatchObject({ result: "fail", total: 2 });
    expect(lines).toHaveLength(2);
    const fast = await watch({
      pr: 7,
      ...fake(polls),
      failFast: true,
      clock,
      log: quiet,
    });
    expect(fast).toMatchObject({ result: "fail" });
    expect(report(fast)).toContain("(1 still running)");
  });

  it("times out, gives up on no checks, and notices a moved head", async () => {
    const running = fake([[run("a", "in_progress")]]);
    expect(
      (
        await watch({
          sha: "d".repeat(40),
          ...running,
          timeout: 5,
          clock,
          log: quiet,
        })
      ).result,
    ).toBe("timeout");
    const empty = fake([[]]);
    expect(
      (
        await watch({
          sha: "d".repeat(40),
          ...empty,
          settle: 120,
          clock,
          log: quiet,
        })
      ).result,
    ).toBe("none");
    const moved = fake(
      [[run("a", "in_progress")]],
      ["1".repeat(40), "1".repeat(40), "2".repeat(40)],
    );
    const r = await watch({ pr: 9, ...moved, clock, log: quiet });
    expect(r).toMatchObject({ result: "moved", moved: "2".repeat(40) });
    expect(EXIT.moved).toBe(4);
  });

  it("retries a GitHub blip, and gives up after three", async () => {
    let n = 0;
    const flaky = {
      api: {
        prHead: () => "a",
        branchHead: () => "a",
        checks: () => {
          if (n++ < 2) throw new Error("502");
          return [run("a", "completed", "success")];
        },
      },
      sleep: async () => {},
    };
    expect(
      (await watch({ sha: "a".repeat(40), ...flaky, clock, log: quiet }))
        .result,
    ).toBe("pass");
    const down = {
      api: {
        ...flaky.api,
        checks: () => {
          throw new Error("502");
        },
      },
      sleep: async () => {},
    };
    expect(
      (await watch({ sha: "a".repeat(40), ...down, clock, log: quiet })).result,
    ).toBe("none");
  });
});

describe("arguments", () => {
  it("takes exactly one target", () => {
    expect(parseArgs(["--pr", "#12", "--interval", "30"])).toMatchObject({
      pr: 12,
      interval: 30,
    });
    expect(() => parseArgs([])).toThrow("name one of");
    expect(() => parseArgs(["--pr", "1", "--branch", "x"])).toThrow(
      "name one of",
    );
    expect(() => parseArgs(["--pr", "x"])).toThrow("PR number");
    expect(() => parseArgs(["--sha", "a", "--timeout", "0"])).toThrow(
      "positive",
    );
    expect(
      parseArgs(["--sha", "a", "--ignore", "codecov"]).ignore[0].test(
        "Codecov",
      ),
    ).toBe(true);
  });
});

describe("the review's cases", () => {
  let t = 0;
  const clock = () => (t += 60_000);
  const quiet = () => {};

  it("confirms a failure: a preempted job's re-run turns it back to pending", async () => {
    const f = fake([
      [run("a", "completed", "failure"), run("b", "completed", "success")],
      [run("a", "queued"), run("b", "completed", "success")],
      [run("a", "completed", "success"), run("b", "completed", "success")],
    ]);
    expect(
      (await watch({ sha: "e".repeat(40), ...f, clock, log: quiet })).result,
    ).toBe("pass");
  });

  it("notices a branch moving, as a PR's head", async () => {
    let n = 0;
    const api = {
      prHead: () => "",
      branchHead: () => (n++ < 2 ? "1".repeat(40) : "2".repeat(40)),
      checks: () => [run("a", "in_progress")],
    };
    const r = await watch({
      branch: "train/0290",
      api,
      sleep: async () => {},
      clock,
      log: quiet,
    });
    expect(r).toMatchObject({ result: "moved", moved: "2".repeat(40) });
  });

  it("treats stale as pending and keeps each name's newest run", () => {
    expect(run("a", "completed", "stale").state).toBe("pending");
    const old = fromCheckRun({
      name: "a",
      status: "completed",
      conclusion: "failure",
      started_at: "2026-12-19T01:00:00Z",
    });
    const now = fromCheckRun({
      name: "a",
      status: "completed",
      conclusion: "success",
      started_at: "2026-12-19T02:00:00Z",
    });
    expect(newestByName([old, now])).toEqual([now]);
    expect(newestByName([now, old])).toEqual([now]);
  });
});
