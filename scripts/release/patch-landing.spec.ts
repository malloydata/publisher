// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Specs for scripts/release/patch-landing.mjs: the two limits on a ledger and a
// patch-gate report, then checkPatch on a small repository with a fake `gh`.
// Nothing touches the network.

import { afterAll, describe, expect, it } from "bun:test";
import { execFileSync } from "node:child_process";
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { checkPatch, patchProblems, previousTag } from "./patch-landing.mjs";
import { TransientError } from "./required-checks.mjs";

const VERSION = "1.4.9";
const step = (id: string, over: object = {}) => ({
  id,
  dependsOn: [],
  inputs: {},
  doneCheck: "merged",
  status: "pending",
  claimedBy: null,
  leaseUntil: null,
  outputs: {},
  evidence: [],
  ...(id.startsWith("fix-") ? { regressionTest: "t", rolloutCheck: "r" } : {}),
  ...over,
});
/** A ledger that holds, with one fix. */
const valid = (over: object = {}) => ({
  release: VERSION,
  plan: "p",
  patchGates: "g",
  caps: { fixes: 9 },
  steps: fixes(1),
  ...over,
});
const exception = (adds: unknown, over: object = {}) => ({
  issue: 1,
  pr: 2,
  what: "w",
  approvedBy: "the maintainer",
  consumerRow: "c",
  adds,
  ...over,
});
const fixes = (n: number, over: object = {}) =>
  Array.from({ length: n }, (_, i) => step(`fix-${i + 1}`, over));
const report = (over: object = {}) => ({
  surfaces: [{ name: "codes", added: [], removed: [], changed: [], ...over }],
});
const waiver = (rule: string, items: string[], over: object = {}) => ({
  rule,
  items,
  why: "w",
  approvedBy: "the maintainer",
  date: "2027-01-02",
  quote: "yes",
  ...over,
});
const problems = (ledger: object, gate = report()) =>
  patchProblems({
    version: VERSION,
    prev: "v1.4.8",
    ledger: valid(ledger),
    report: gate,
  }).join("\n");

describe("a patch's limits", () => {
  it("takes five user-visible fixes, and others that are not", () => {
    expect(
      problems({
        steps: [
          ...fixes(5),
          step("fix-tests", { userVisible: false }),
          step("release"),
        ],
      }),
    ).toBe("");
  });
  it("refuses a sixth, whatever cap the ledger sets itself", () => {
    expect(problems({ steps: fixes(6), caps: { fixes: 6 } })).toContain(
      "6 user-visible fixes, over the limit of 5",
    );
  });
  it("refuses an addition no exception allows, a removal and a change", () => {
    for (const gate of [
      report({ added: [{ id: "a" }] }),
      report({ removed: [{ id: "a" }] }),
      report({ changed: [{ id: "a" }] }),
    ]) {
      expect(problems({}, gate)).toContain(
        "the patch gate fails against v1.4.8: codes:a",
      );
    }
    expect(
      problems(
        {},
        report({ added: [{ id: "a", allowedBy: "ledger.json (issue 1)" }] }),
      ),
    ).toBe("");
  });
  it("lets through only what a waiver names, with the maintainer's words", () => {
    const six = fixes(6);
    expect(
      problems({ steps: six, waivers: [waiver("five fixes", ["fix-6"])] }),
    ).toBe("");
    expect(
      problems({ steps: fixes(7), waivers: [waiver("five fixes", ["fix-6"])] }),
    ).toContain("7 user-visible fixes");
    const gate = report({ removed: [{ id: "a" }, { id: "b" }] });
    expect(
      problems(
        { waivers: [waiver("patch gate", ["codes:a", "codes:b"])] },
        gate,
      ),
    ).toBe("");
    const left = problems(
      { waivers: [waiver("patch gate", ["codes:a"])] },
      gate,
    );
    expect(left).toContain("codes:b");
    expect(left).not.toContain("codes:a");
    // No quote, or another rule's waiver.
    expect(
      problems({
        steps: six,
        waivers: [waiver("five fixes", ["fix-6"], { quote: undefined })],
      }),
    ).toContain("quote must be the maintainer's words");
    expect(
      problems({
        steps: six,
        waivers: [
          waiver("at most five user-visible fixes in a patch", ["fix-6"]),
        ],
      }),
    ).toContain("6 user-visible fixes");
  });
  it("refuses a ledger with any problem of its own", () => {
    for (const [ledger, why] of [
      [{ steps: undefined }, "steps must be a list"],
      [{ steps: { "fix-1": {} } }, "steps must be a list"],
      [{ steps: [{ id: "fix-1" }] }, 'missing "dependsOn"'],
      [{ caps: {} }, 'it needs "caps.fixes"'],
      [
        { namedExceptions: [{ issue: 1, adds: ["codes:a"] }] },
        "consumerRow must be text",
      ],
    ] as [object, string][]) {
      const found = problems(ledger);
      expect(found).toContain("the ledger does not hold: ");
      expect(found).toContain(why);
    }
  });
  it("refuses a ledger that lists no fix", () => {
    for (const steps of [[], [step("repair-1"), step("release")]]) {
      expect(problems({ steps })).toContain("the ledger has no `fix-` step");
    }
  });
  it("refuses a wildcard in a named exception", () => {
    for (const adds of ["*:*", "codes:*"]) {
      expect(problems({ namedExceptions: [exception([adds])] })).toContain(
        `a named exception names its items, and "${adds}" is a pattern`,
      );
    }
    expect(problems({ namedExceptions: [exception(["codes:a"])] })).toBe("");
  });
  it("refuses a fix merged into the branch that no fix step names", () => {
    const named = fixes(1, { outputs: { pr: 11 } });
    const on = (subjects: string[], steps: object[] = named) =>
      patchProblems({
        version: VERSION,
        prev: "v1.4.8",
        ledger: valid({ steps }),
        report: report(),
        subjects,
      }).join("\n");
    expect(on(["fix(server): a (#11)", "docs: b (#12)", "feat: c (#13)"])).toBe(
      "",
    );
    const found = on(["fix(server): a (#11)", "fix: d (#14)", "fix!: e (#15)"]);
    expect(found).toContain("no `fix-` step names in outputs.pr: #14, #15");
    // The Release check only warns about these titles, so they can reach a branch.
    expect(
      on(["Fix: f (#16)", "fix (server): g (#17)", "fix:h (#18)", "fix(): i"]),
    ).toContain('outputs.pr: #16, #17, #18, "fix(): i"');
    expect(on(["fix: j"])).toContain('outputs.pr: "fix: j"');
    // A step with another name does not count toward the five.
    expect(
      on(
        ["fix: a (#11)", "fix: d (#14)"],
        [...named, step("repair", { outputs: { pr: 14 } })],
      ),
    ).toContain("outputs.pr: #14");
  });
  it("refuses another release's ledger", () => {
    expect(problems({ release: "1.4.8" })).toContain("the ledger is for 1.4.8");
  });
  it("compares with the line's newest release below it", () => {
    const tags = [
      "v1.4.0",
      "v1.4.8",
      "v1.4.10",
      "v1.5.0",
      "v1.4.7",
      "v1.4.8-rc.1",
      "sdk-v1.4.8",
    ];
    expect(previousTag(VERSION, tags)).toBe("v1.4.8");
    expect(previousTag("1.4.11", tags)).toBe("v1.4.10");
    expect(() => previousTag("1.3.1", tags)).toThrow("no release tag");
  });
});

describe("checkPatch", () => {
  const root = mkdtempSync(path.join(tmpdir(), "patch-landing-spec-"));
  afterAll(() => rmSync(root, { recursive: true, force: true }));
  const origin = path.join(root, "origin");
  const clone = path.join(root, "clone");
  const git = (cwd: string, ...args: string[]) =>
    execFileSync("git", args, { cwd, encoding: "utf8" }).trim();
  mkdirSync(origin);
  git(origin, "init", "-q", "-b", "main");
  for (const [k, v] of [
    ["user.email", "t@example.test"],
    ["user.name", "T"],
    ["commit.gpgsign", "false"],
    ["uploadpack.allowAnySHA1InWant", "true"],
  ]) {
    git(origin, "config", k, v);
  }
  const commit = (version: string, code = "") => {
    mkdirSync(path.join(origin, "packages/server/src"), { recursive: true });
    writeFileSync(
      path.join(origin, "api-doc.yaml"),
      `openapi: 3.1.0\ninfo: { title: T, version: "1" }\npaths:\n  /a:\n    get: { operationId: get-a }\n${code}`,
    );
    git(origin, "add", "-A");
    git(origin, "commit", "-q", "--allow-empty", "-m", version);
    return git(origin, "rev-parse", "HEAD");
  };
  const base = commit("1.4.8");
  git(origin, "tag", "v1.4.8");
  git(root, "clone", "-q", "--no-tags", origin, clone);
  git(origin, "checkout", "-q", "-b", "release/1.4.9", base);
  const same = commit("fix: same (#11)");
  const added = commit("added", "  /b:\n    get: { operationId: get-b }\n");
  const check = (
    head: string,
    ledger: object | null,
    stderr = "HTTP 404: Not Found",
  ) => {
    const asked: string[] = [];
    const gh = (args: string[]) => {
      asked.push(args.at(-1)!);
      return ledger
        ? { status: 0, stdout: JSON.stringify(ledger), stderr: "" }
        : { status: 1, stdout: "", stderr };
    };
    return {
      found: checkPatch({ version: VERSION, head, gh, cwd: clone }).join("\n"),
      asked,
    };
  };
  const ledger = valid({ steps: fixes(1, { outputs: { pr: 11 } }) });

  it("reads the patch's own ledger and fetches the tag and the head", () => {
    const r = check(same, ledger);
    expect(r.found).toBe("");
    expect(r.asked).toEqual([
      "repos/{owner}/{repo}/contents/ledger.json?ref=release-state/149",
    ]);
  });
  it("runs the patch gate with the ledger's named exceptions", () => {
    const failed = check(added, ledger).found;
    expect(failed).toContain("the patch gate fails against v1.4.8: api:");
    const id = /: (api:[^;(]+?) \(/.exec(failed)![1];
    expect(
      check(added, { ...ledger, namedExceptions: [exception([id])] }).found,
    ).toBe("");
  });
  it("compares the ledger with the fixes on the branch", () => {
    expect(check(same, valid()).found).toContain("outputs.pr: #11");
    expect(check(commit("fix: more (#12)"), ledger).found).toContain(
      "outputs.pr: #12",
    );
  });
  it("waits out a git outage, and not git's own refusal", () => {
    git(
      clone,
      "config",
      "core.sshCommand",
      "echo 'Could not resolve host: x' >&2; exit 128; :",
    );
    git(clone, "remote", "set-url", "origin", "ssh://x.invalid/r");
    try {
      expect(() => check(same, ledger)).toThrow(TransientError);
    } finally {
      git(clone, "remote", "set-url", "origin", origin);
    }
  });
  it("refuses with no ledger or nothing to compare, and waits out an outage", () => {
    expect(check(same, null).found).toContain(
      "no ledger to read on release-state/149",
    );
    expect(check("f".repeat(40), ledger).found).toContain(
      "could not be checked",
    );
    expect(() =>
      check(same, null, "error connecting to api.github.com"),
    ).toThrow("the ledger on release-state/149");
  });
});
