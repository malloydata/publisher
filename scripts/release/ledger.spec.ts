// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { spawnSync } from "node:child_process";
import { cpSync, mkdtempSync, readFileSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import {
  findCycle,
  isPatch,
  LEASE_MS,
  patchGatePassed,
  summary,
  validate,
} from "./ledger.mjs";

// The two live patch ledgers, as release-state/0281 and release-state/0282
// held them when the schema was fixed: both must validate, and the summary
// generated from each must be the SUMMARY.md written beside it.
const FIXTURES = path.join(import.meta.dir, "fixtures", "ledger");
const live = ["0281", "0282"].map((v) => ({
  v,
  ledger: JSON.parse(
    readFileSync(path.join(FIXTURES, v, "ledger.json"), "utf8"),
  ),
  text: readFileSync(path.join(FIXTURES, v, "SUMMARY.md"), "utf8"),
}));
const now = new Date("2026-12-19T12:00:00Z");
const copy = <T>(x: T): T => JSON.parse(JSON.stringify(x));

describe("the live ledgers", () => {
  for (const { v, ledger, text } of live) {
    it(`release-state/${v} validates`, () => {
      expect(validate(ledger, { now }).problems).toEqual([]);
    });
    it(`release-state/${v}'s summary is generated from its ledger`, () => {
      expect(summary(ledger)).toBe(text);
    });
  }
});

describe("validate", () => {
  const base = live[0].ledger;
  const problems = (mutate: (l: any) => void, at = now) => {
    const l = copy(base);
    mutate(l);
    return validate(l, { now: at }).problems.join("\n");
  };

  it("fails on a missing or unknown key, at either level", () => {
    expect(problems((l) => delete l.steps)).toContain('missing "steps"');
    expect(problems((l) => (l.relase = "x"))).toContain('unknown key "relase"');
    expect(problems((l) => delete l.steps[0].doneCheck)).toContain(
      'step fix-2787: missing "doneCheck"',
    );
    expect(problems((l) => (l.steps[0].stauts = "done"))).toContain(
      'unknown key "stauts"',
    );
  });

  it("fails on a bad status, a duplicate id, or an unknown dependency", () => {
    expect(problems((l) => (l.steps[0].status = "finished"))).toContain(
      'status "finished"',
    );
    expect(problems((l) => (l.steps[1].id = "fix-2787"))).toContain(
      "listed twice",
    );
    expect(problems((l) => l.steps[5].dependsOn.push("nope"))).toContain(
      'depends on "nope"',
    );
    // another ledger's step is named with its version
    expect(problems((l) => l.steps[0].dependsOn.push("0.28.0/release"))).toBe(
      "",
    );
  });

  it("fails on a dependency cycle", () => {
    expect(problems((l) => l.steps[0].dependsOn.push("merge-2787"))).toContain(
      "cycle",
    );
    expect(
      findCycle(
        new Map([
          ["a", ["b"]],
          ["b", ["c"]],
          ["c", ["a"]],
        ]),
      ),
    ).toEqual(["a", "b", "c", "a"]);
    expect(findCycle(new Map([["a", []]]))).toBeNull();
  });

  it("holds the claim and the two-hour lease", () => {
    expect(LEASE_MS).toBe(2 * 60 * 60 * 1000);
    expect(problems((l) => (l.steps[0].claimedBy = null))).toContain(
      "names no claimedBy",
    );
    const lease = (iso: string) =>
      problems((l) => (l.steps[0].leaseUntil = iso));
    expect(lease("2026-12-19T14:00:00Z")).toBe("");
    expect(lease("2026-12-19T14:30:00Z")).toContain("more than two hours");
    expect(lease("tomorrow")).toContain("ISO 8601");
    expect(lease("2026-12-19T13:00:00")).toContain("ISO 8601");
    expect(
      problems((l) => {
        l.steps[5].claimedBy = "someone";
      }),
    ).toContain("pending but carries a claim");
    // a step is claimed or done only once what it depends on is done
    expect(problems((l) => (l.steps[5].status = "done"))).toContain(
      "fix-2787 is not done",
    );
  });

  it("asks a patch for its gates and its fixes' checks", () => {
    expect(isPatch("0.28.1")).toBe(true);
    expect(isPatch("0.29.0")).toBe(false);
    expect(problems((l) => delete l.patchGates)).toContain(
      'needs "patchGates"',
    );
    expect(problems((l) => delete l.steps[0].regressionTest)).toContain(
      'fix step needs "regressionTest"',
    );
    expect(problems((l) => (l.steps[0].rolloutCheck = ""))).toContain(
      "rolloutCheck must be text",
    );
  });

  it("needs caps.fixes on a patch", () => {
    expect(problems((l) => delete l.caps.fixes)).toContain(
      'needs "caps.fixes"',
    );
  });

  it("counts only user-visible fixes against the fixes cap", () => {
    const sixth = (l: any, extra: object = {}) => {
      const step = copy(l.steps[0]);
      Object.assign(step, {
        id: "fix-9999",
        status: "pending",
        claimedBy: null,
        leaseUntil: null,
        evidence: [],
        ...extra,
      });
      l.steps.push(step);
    };
    expect(problems((l) => sixth(l))).toContain("exceed caps.fixes 5");
    expect(problems((l) => sixth(l, { userVisible: true }))).toContain(
      "exceed caps.fixes 5",
    );
    expect(problems((l) => sixth(l, { userVisible: false }))).toBe("");
  });

  it("accepts a done behaviour-preserving step only with a patch-gate pass recorded", () => {
    const done = (evidence: unknown[]) => (l: any) => {
      Object.assign(l.steps[0], {
        userVisible: false,
        status: "done",
        claimedBy: null,
        leaseUntil: null,
        evidence,
      });
    };
    expect(problems(done([]))).toContain("records a patch-gate pass");
    expect(problems(done(["https://example.test/run"]))).toContain(
      "records a patch-gate pass",
    );
    expect(problems(done([{ patchGate: "fail" }]))).toContain(
      "records a patch-gate pass",
    );
    expect(problems(done([{ patchGate: "pass", run: "https://x.test" }]))).toBe(
      "",
    );
    expect(problems(done([{ patchGate: "pass" }]))).toContain(
      "records a patch-gate pass",
    );
    expect(problems(done(["patch gates: pass (run 123)"]))).toContain(
      "records a patch-gate pass",
    );
    // not yet done: the flag is a plan-time declaration
    expect(problems((l) => (l.steps[0].userVisible = false))).toBe("");
  });

  it("refuses userVisible off a patch's fix steps, or not a boolean", () => {
    expect(problems((l) => (l.steps[0].userVisible = "no"))).toContain(
      "userVisible must be true or false",
    );
    expect(problems((l) => (l.steps[5].userVisible = false))).toContain(
      "only for a patch's fix- steps",
    );
  });

  it("reads a patch-gate pass from text or an object", () => {
    expect(patchGatePassed({ patchGate: "pass", run: "https://x.test" })).toBe(
      true,
    );
    expect(patchGatePassed({ patchGate: "pass" })).toBe(false);
    expect(patchGatePassed("Patch gates: pass")).toBe(false);
    expect(patchGatePassed(null)).toBe(false);
  });

  it("checks named exceptions and routed-out issues", () => {
    const l = copy(live[1].ledger);
    expect(validate(l, { now }).problems).toEqual([]);
    l.namedExceptions[0].issue = "2783";
    l.namedExceptions[1].consumerRow = "";
    l.namedExceptions[1].extra = 1;
    const p = validate(l, { now }).problems.join("\n");
    expect(p).toContain("namedExceptions[0].issue");
    expect(p).toContain("namedExceptions[1].consumerRow");
    expect(p).toContain('namedExceptions[1]: unknown key "extra"');
    expect(problems((x) => (x.routedOut[0].to = "next"))).toContain(
      "routedOut[0].to must be a version",
    );
  });

  it("takes a minor's train, caps and spending", () => {
    const minor = {
      release: "0.29.0",
      // Not a path the docs check should treat as read: the plan only names it.
      plan: ["docs", "releases", "0.29.0-plan.md"].join("/"),
      caps: {
        linuxMinutes: 2000,
        crossPlatformMinutes: 600,
        concurrentAgents: 4,
      },
      spent: { linuxMinutes: 135, crossPlatformMinutes: 0, toolCalls: 40 },
      train: { branch: "train/0290", boarded: [2801] },
      namedExceptions: [],
      routedOut: [],
      steps: [
        {
          id: "board-2801",
          dependsOn: [],
          inputs: { pr: 2801 },
          doneCheck: "train tip contains the PR head; train CI green",
          status: "claimed",
          claimedBy: "coordinator run 1",
          leaseUntil: "2026-12-19T13:00:00Z",
          outputs: {},
          evidence: ["https://github.com/malloydata/publisher/actions/runs/1"],
        },
      ],
    };
    expect(validate(minor, { now })).toEqual({ problems: [], warnings: [] });
    expect(summary(minor)).toContain("# 0.29.0 release ledger");
    expect(summary(minor)).toContain(
      "Caps: 2000 Linux minutes, 600 macOS and Windows minutes, 4 concurrent agents.",
    );
    expect(summary(minor)).toContain(
      "Spent: 135 Linux minutes, 40 tool calls.",
    );
    expect(summary(minor)).toContain("Train: `train/0290`, boarded #2801.");
    const bad = copy(minor);
    bad.train.branch = "release/0290";
    bad.spent.linuxMinutes = -1;
    const p = validate(bad, { now }).problems.join("\n");
    expect(p).toContain("must name a train/ branch");
    expect(p).toContain("spent.linuxMinutes");
  });
});

describe("the CLI", () => {
  const cli = (...args: string[]) =>
    spawnSync("node", [path.join(import.meta.dir, "ledger.mjs"), ...args], {
      encoding: "utf8",
    });

  it("validates, writes and checks the summary", () => {
    const dir = mkdtempSync(path.join(tmpdir(), "ledger-spec-"));
    cpSync(path.join(FIXTURES, "0282"), dir, { recursive: true });
    expect(cli("validate", dir, "--now", now.toISOString()).status).toBe(0);
    expect(cli("summary", dir, "--check").status).toBe(0);

    const file = path.join(dir, "ledger.json");
    const l = JSON.parse(readFileSync(file, "utf8"));
    l.steps[0].status = "pending ";
    writeFileSync(file, JSON.stringify(l));
    const r = cli("validate", file);
    expect(r.status).toBe(1);
    expect(r.stderr).toContain('status "pending "');

    l.steps[0].status = "done";
    writeFileSync(file, JSON.stringify(l));
    expect(cli("summary", dir, "--check").status).toBe(1);
    expect(cli("summary", dir).status).toBe(0);
    expect(readFileSync(path.join(dir, "SUMMARY.md"), "utf8")).toContain(
      "| plan-review | — | done |",
    );
    expect(cli("summary", dir, "--check").status).toBe(0);
    expect(cli("nonsense").status).toBe(1);
  });
});
