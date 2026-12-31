// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { spawnSync } from "node:child_process";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import {
  ALWAYS,
  areaOf,
  below,
  cannotSkip,
  commandOf,
  computeTier,
  deriveChecks,
  containsBase,
  filesFromGit,
  imports,
  importsOf,
  isDoc,
  missingBuild,
  noTestLine,
  parseRange,
  NEXT_PART,
  resultBlock,
  runChecks,
  sizeWarning,
} from "./review-tier.mjs";

const mod = (file: string, patch = "") => ({ file, status: "modified", patch });
const tierOf = (
  files: { file: string; status: string; patch?: string; previous?: string }[],
) => computeTier(files).tier;

describe("review tiers", () => {
  it("low: docs and tests only", () => {
    expect(
      tierOf([
        mod("docs/a.md"),
        mod("packages/sdk/src/a.spec.ts", '+  it("x", () => {});'),
      ]),
    ).toBe("low");
    expect(computeTier([mod("README.md")]).reasons).toEqual([
      "docs and tests only",
    ]);
  });
  it("medium: code in one area, or in several", () => {
    expect(tierOf([mod("packages/server/src/service/query/q.ts")])).toBe(
      "medium",
    );
    const two = computeTier([
      mod("packages/server/src/service/query/q.ts"),
      mod("packages/sdk/src/a.ts"),
    ]);
    expect(two.tier).toBe("medium");
    expect(two.reasons.join(" ")).toContain("2 areas");
  });
  it("high: a security path, a code-owned surface, a contract surface, a migration, a workflow", () => {
    for (const f of [
      "packages/server/src/service/governance/given.ts",
      "packages/server/src/service/core/annotations/x.ts",
      "api-doc.yaml",
      "packages/server/src/mcp/testdata/tools_list.golden.json",
      "packages/server/src/storage/migrations/0040_x.ts",
      ".github/workflows/build.yml",
    ]) {
      expect([f, tierOf([mod(f)])]).toEqual([f, "high"]);
    }
  });
  it("high: a guide, a skill, a cache or an index that left CODEOWNERS keeps its tier", () => {
    for (const f of [
      "packages/server/src/service/model/render_tag_findings_cache.ts",
      "packages/server/src/service/model/render_tag_findings_cache.spec.ts",
      "packages/server/src/mcp/tools/docs_search/malloy_docs_index.json",
      "packages/server/src/mcp/tools/docs_search/build_docs_index.ts",
      "docs/materialization.md",
      "docs/discovery-and-access.md",
      "skills/malloy-materialization/SKILL.md",
      "skills/malloy-modeling/SKILL.md",
    ]) {
      expect(computeTier([mod(f)])).toEqual({
        tier: "high",
        reasons: expect.arrayContaining([
          `${f}: a guide, a skill, a cache or an index beside the annotation and API surfaces`,
        ]),
      });
    }
    // Still code-owned: the spec beside a listed reader.
    expect(
      tierOf([
        mod("packages/server/src/service/model/render_tag_targets.spec.ts"),
      ]),
    ).toBe("high");
    // The engines left the list too, onto the security paths.
    for (const f of [
      "packages/server/src/service/extracts/extract_binding.ts",
      "packages/server/src/service/extracts/extract_scan.ts",
      "packages/server/src/service/materialization/plan/materialize_plan.ts",
      "packages/server/src/service/materialization/plan/rollup_plan.ts",
    ]) {
      const { tier, reasons } = computeTier([mod(f)]);
      expect([f, tier]).toEqual([f, "high"]);
      expect(reasons).toContain(`${f}: a security path`);
    }
    // A sibling engine that was never listed stays medium.
    expect(
      tierOf([mod("packages/server/src/service/extracts/extract_columns.ts")]),
    ).toBe("medium");
  });
  it("the gate's own files are high: REVIEW.md, the briefs, a SECURITY_PATHS deletion", () => {
    expect(tierOf([mod("REVIEW.md", "+a line")])).toBe("high");
    expect(tierOf([mod(".claude/skills/pr-review/SKILL.md")])).toBe("high");
    expect(tierOf([mod("docs/release-process.md")])).toBe("high");
    expect(
      tierOf([
        mod(
          "scripts/release/security-paths.mjs",
          '-  "/packages/server/src/redaction.ts", // secret and location redaction',
        ),
      ]),
    ).toBe("high");
    expect(isDoc("REVIEW.md")).toBe(false);
    expect(isDoc("docs/a.md")).toBe(true);
  });
  it("reads a file GitHub shows no diff for as high", () => {
    expect(
      tierOf([
        { file: "docs/big.md", status: "modified", noPatch: true } as never,
      ]),
    ).toBe("high");
  });
  it("a rename out of a high path is still high", () => {
    expect(
      tierOf([
        {
          file: "notes/x.ts",
          status: "renamed",
          previous: "packages/server/src/service/governance/given.ts",
          patch: "",
        },
      ]),
    ).toBe("high");
  });
  describe("upgrades", () => {
    it("a test deletion in a tests-only diff moves it to medium", () => {
      expect(
        tierOf([
          {
            file: "packages/sdk/src/a.spec.ts",
            status: "removed",
            patch: '-it("x")',
          },
        ]),
      ).toBe("medium");
      expect(
        tierOf([
          mod(
            "packages/sdk/src/a.spec.ts",
            '-  it("x", () => {});\n-  it("y", () => {});\n+  it("z", () => {});',
          ),
        ]),
      ).toBe("medium");
    });
    it("a new skip, todo or x-test moves it up", () => {
      for (const p of [
        '+  it.skip("x", f);',
        '+  test.todo("x");',
        '+  xit("x", f);',
        '+describe.skip("x", f);',
      ]) {
        expect(tierOf([mod("packages/sdk/src/a.spec.ts", p)])).toBe("medium");
      }
    });
    it("a new suppression moves code to high", () => {
      expect(
        tierOf([
          mod(
            "packages/sdk/src/a.ts",
            "+  // eslint-disable-next-line no-console",
          ),
        ]),
      ).toBe("high");
      expect(
        tierOf([
          mod("packages/sdk/src/a.ts", "+  // @ts-expect-error old types"),
        ]),
      ).toBe("high");
    });
    it("only once, and never past high", () => {
      const r = computeTier([
        mod("packages/sdk/src/a.spec.ts", '+it.skip("a");\n+// @ts-ignore'),
      ]);
      expect(r.tier).toBe("medium");
      expect(
        tierOf([mod(".github/workflows/build.yml", "+# eslint-disable")]),
      ).toBe("high");
    });
    it("a removed suppression or skip does not", () => {
      expect(
        tierOf([
          mod(
            "packages/sdk/src/a.spec.ts",
            '-  it.skip("x", f);\n+  it("x", f);',
          ),
        ]),
      ).toBe("low");
    });
  });
  it("names areas and orders tiers", () => {
    expect(areaOf("packages/server/src/service/query/q.ts")).toBe(
      "server/service/query",
    );
    expect(areaOf("packages/server/src/boot/x.ts")).toBe("server/boot");
    expect(areaOf("packages/sdk/src/a.ts")).toBe("sdk");
    expect(areaOf("scripts/release/x.mjs")).toBe("scripts");
    expect(below("low", "medium")).toBe(true);
    expect(below("high", "medium")).toBe(false);
  });
  it("reads a range with git", () => {
    const git = (args: string[]) =>
      args.includes("--name-status")
        ? "M\tpackages/sdk/src/a.ts\nD\tpackages/sdk/src/b.spec.ts\nR100\told.ts\tnew.ts\n"
        : `+${args.at(-1)}\n`;
    const files = filesFromGit("a..b", git);
    expect(files.map((f) => [f.file, f.status, f.previous])).toEqual([
      ["packages/sdk/src/a.ts", "modified", undefined],
      ["packages/sdk/src/b.spec.ts", "removed", undefined],
      ["new.ts", "renamed", "old.ts"],
    ]);
  });
  it("reads a range from the merge base, so commits the base gained are not the PR's", () => {
    const { mkdtempSync, writeFileSync } = require("node:fs") as typeof import("node:fs");
    const { join } = require("node:path") as typeof import("node:path");
    const { tmpdir } = require("node:os") as typeof import("node:os");
    const { spawnSync } = require("node:child_process") as typeof import("node:child_process");
    const dir = mkdtempSync(join(tmpdir(), "tier-range-"));
    const env = { ...process.env, GIT_AUTHOR_NAME: "t", GIT_AUTHOR_EMAIL: "t@t", GIT_COMMITTER_NAME: "t", GIT_COMMITTER_EMAIL: "t@t" };
    const raw = (args: string[]) => spawnSync("git", ["-C", dir, ...args], { encoding: "utf8", env });
    const git = (args: string[]) => {
      const r = raw(args);
      if (r.status !== 0) throw new Error(r.stderr);
      return r.stdout;
    };
    git(["init", "-q", "-b", "release"]);
    writeFileSync(join(dir, "README.md"), "x\n");
    git(["add", "."]);
    git(["commit", "-qm", "base"]);
    git(["checkout", "-qb", "pr"]);
    writeFileSync(join(dir, "README.md"), "pr\n");
    git(["commit", "-qam", "pr"]);
    git(["checkout", "-q", "release"]);
    writeFileSync(join(dir, ".github-workflow.yml"), "on: push\n");
    git(["add", "."]);
    git(["commit", "-qm", "the base moves on"]);
    for (const range of ["release..pr", "release...pr"]) {
      expect(filesFromGit(range, git).map((f) => f.file)).toEqual(["README.md"]);
    }
    expect(parseRange("release..pr")).toEqual({ base: "release", head: "pr" });
    expect(parseRange("release..")).toEqual({ base: "release", head: "HEAD" });
    expect(containsBase({ base: "release", head: "pr" }, raw)).toBe(false);
    git(["checkout", "-q", "pr"]);
    git(["rebase", "-q", "release"]);
    expect(containsBase({ base: "release", head: "pr" }, raw)).toBe(true);
  });
});

describe("the local checks a diff derives", () => {
  const repo = (files: Record<string, string>) => ({
    exists: (f: string) => f in files,
    read: (f: string) => files[f] ?? "",
    grep: (w: string) => Object.keys(files).filter((f) => files[f].includes(w)),
    files: () => Object.keys(files),
  });
  it("a docs-only diff runs only drift, typecheck and lint", () => {
    expect(
      deriveChecks([mod("docs/a.md"), mod("README.md")], repo({})),
    ).toEqual(ALWAYS);
  });
  it("adds touched specs, a module's own spec, and its importers one hop out", () => {
    const files = {
      "packages/server/src/service/query/q.spec.ts": 'import { q } from "./q";',
      "packages/server/src/service/run.spec.ts":
        'import { q } from "./query/q.js";',
      "packages/server/src/lazy.spec.ts":
        'const m = await import("./service/query/q");',
      // Two hops out: imports run.ts, which imports q; not run.
      "packages/server/src/far.spec.ts": 'import { run } from "./service/run";',
      // Names q, imports a different module.
      "packages/server/src/service/query/qq.spec.ts":
        'import { q } from "./qq";',
      "packages/sdk/src/z.spec.ts": "",
    };
    expect(
      deriveChecks(
        [
          mod("packages/server/src/service/query/q.ts"),
          mod("packages/sdk/src/z.spec.ts"),
          {
            file: "packages/sdk/src/gone.spec.ts",
            status: "removed",
            patch: "",
          },
        ],
        repo(files),
      ),
    ).toEqual([
      ...ALWAYS,
      "spec:packages/sdk/src/z.spec.ts",
      "spec:packages/server/src/lazy.spec.ts",
      "spec:packages/server/src/service/query/q.spec.ts",
      "spec:packages/server/src/service/run.spec.ts",
    ]);
  });
  it("leaves Playwright specs to the playwright gate (app-playwright.yml), not bun test", () => {
    const files = {
      "packages/app/tests/playwright/a.spec.ts": 'import { h } from "./helpers";',
      "packages/app/src/x.spec.ts": 'import { h } from "../tests/playwright/helpers";',
    };
    expect(
      deriveChecks(
        [
          mod("packages/app/tests/playwright/a.spec.ts"),
          mod("packages/app/tests/playwright/helpers.ts"),
        ],
        repo(files),
      ),
    ).toEqual([...ALWAYS, "spec:packages/app/src/x.spec.ts"]);
    // A Playwright-only change still runs drift, typecheck and lint.
    expect(
      deriveChecks([mod("packages/app/tests/playwright/a.spec.ts")], repo(files)),
    ).toEqual(ALWAYS);
  });
  it("leaves out any *.playwright.spec.*, such as e2e/tests/, which Playwright runs by hand", () => {
    const files = {
      "e2e/tests/givens.playwright.spec.ts": 'import { h } from "./helpers";',
      "e2e/tests/helpers.spec.ts": 'import { h } from "./helpers";',
    };
    expect(
      deriveChecks(
        [
          mod("e2e/tests/givens.playwright.spec.ts"),
          mod("packages/sdk/src/w.playwright.spec.tsx"),
          mod("e2e/tests/helpers.ts"),
        ],
        repo(files),
      ),
    ).toEqual([...ALWAYS, "spec:e2e/tests/helpers.spec.ts"]);
  });
  it("reads static and dynamic relative imports", () => {
    expect(
      importsOf(
        'import a from "./a";\nexport { b } from "../b.js";\nimport "./side";\nconst c = require("./c");\nimport x from "node:fs";',
      ),
    ).toEqual(["./a", "../b.js", "./side", "./c"]);
    expect(imports("p/s/x.spec.ts", 'import "../m/index.ts"', "p/m")).toBe(
      true,
    );
  });
  it("runs each check and writes the result block", () => {
    const ran: string[][] = [];
    const junit = report('tests="1" skipped="0"');
    const results = runChecks(
      [
        ...ALWAYS,
        "spec:packages/server/src/a.spec.ts",
        "spec:scripts/x.spec.ts",
      ],
      (cwd: string, cmd: string, args: string[]) => {
        ran.push([cwd, cmd, ...args.filter((a) => !a.startsWith("--reporter"))]);
        junit(args);
        return args.includes("lint") ? 1 : 0;
      },
    );
    expect(ran).toContainEqual([
      "packages/server",
      "bun",
      "test",
      "--timeout",
      "100000",
      "./src/a.spec.ts",
    ]);
    expect(ran).toContainEqual([
      ".",
      "bun",
      "test",
      "--timeout",
      "100000",
      "./scripts/x.spec.ts",
    ]);
    expect(resultBlock({ sha: "abc", tier: "low", results })).toBe(
      "<!-- review: fail @abc tier: low checks: drift=pass,typecheck=pass,lint=fail,spec:packages/server/src/a.spec.ts=pass,spec:scripts/x.spec.ts=pass -->",
    );
  });
});

/** A run that writes bun's JUnit report, with these totals, where its arguments ask for it. */
const report = (totals: string) => (args: string[]) => {
  const out = args.find((a) => a.startsWith("--reporter-outfile="))?.split("=")[1];
  if (out) writeFileSync(out, `<?xml version="1.0"?>\n<testsuites name="bun test" ${totals} time="0.1">`);
  return 0;
};

describe("a spec file that ran no test", () => {
  const SPEC = "spec:scripts/x.spec.ts";
  const resultOf = (run: (args: string[]) => number) =>
    runChecks([SPEC], (_cwd: string, _cmd: string, args: string[]) => run(args))[0].result;

  it("is skipped, by name, when all its tests were skipped or it has none", () => {
    expect(resultOf(report('tests="3" failures="0" skipped="3"'))).toBe("skipped");
    expect(resultOf(report('tests="0" failures="0" skipped="0"'))).toBe("skipped");
    expect(resultOf(() => 0)).toBe("skipped"); // bun 1.4 writes no report for a file with no test
    expect(resultOf(report('tests="3" failures="0" skipped="2"'))).toBe("pass");
  });
  it("fails on a failed run, and on a report it cannot read", () => {
    expect(resultOf((args) => { report('tests="3" skipped="3"')(args); return 1; })).toBe("fail");
    expect(resultOf(report(""))).toBe("fail");
  });
  it("leaves the block a pass that says so; no other check may be skipped", () => {
    const block = (check: string) => resultBlock({ sha: "abc", tier: "low", results: [{ check, result: "skipped" }] });
    expect(block(SPEC)).toBe(`<!-- review: pass @abc tier: low checks: ${SPEC}=skipped -->`);
    expect(block("drift")).toContain("review: fail");
  });
  it("prints a block too long for one comment in parts", () => {
    const results = Array.from({ length: 1500 }, (_, i) => ({ check: `spec:packages/server/src/service/module_${i}.spec.ts`, result: "pass" }));
    const parts = resultBlock({ sha: "abc", tier: "high", results }).split(NEXT_PART);
    expect(parts.length).toBe(2);
    parts.forEach((p, i) => expect(p).toStartWith(`<!-- review: pass @abc tier: high part: ${i + 1}/2 checks: spec:`));
  });
  it("cannot be claimed of a file that holds a test and has nothing that skips", () => {
    const repo = (files: Record<string, string>) => ({ exists: (f: string) => f in files, read: (f: string) => files[f] });
    const claims = (text: string) => cannotSkip({ [SPEC]: "skipped", drift: "skipped" }, repo({ "scripts/x.spec.ts": text }));
    for (const text of [
      'it("a", () => {});', 'test.each([1])("a", () => {});', '// describe.skipIf(!URL)\nit("a", () => {});',
      '/* it.skip */ test("a", () => {});', 'it("a", () => { page.skip(); });',
    ]) expect([text, claims(text)]).toEqual([text, ["scripts/x.spec.ts"]]);
    for (const text of [
      'describe.skipIf(!URL)("a", () => { it("b", () => {}); });', 'const d = URL ? describe : describe.skip; it("a", () => {});',
      'test.todo("a");', 'it.if(URL)("a", () => {});', 'describe.concurrent.skipIf(!URL)("a", () => { it("b", () => {}); });', "export {};",
      'const g = "data/*.csv"; const u = "https://x";\ndescribe.skipIf(!URL)("a", () => { it("b", () => {}); });\n/* end */',
      'for (const t of process.env.PUBLISHER_TEST_POSTGRES_URL ? [1] : []) it("a", () => {});',
    ]) expect([text, claims(text)]).toEqual([text, []]);
    expect(cannotSkip({ [SPEC]: "skipped" }, repo({}))).toEqual(["scripts/x.spec.ts"]);
    expect(cannotSkip({ [SPEC]: "pass" }, repo({ "scripts/x.spec.ts": 'it("a", () => {});' }))).toEqual([]);
  });
  it("is named above the marker", () => {
    expect(noTestLine([{ check: SPEC, result: "skipped" }, { check: "lint", result: "pass" }])).toBe("Ran no test: `scripts/x.spec.ts`");
    expect(noTestLine([{ check: SPEC, result: "pass" }])).toBeNull();
  });
  it("reads the report the installed bun writes", () => {
    const dir = mkdtempSync(path.join(tmpdir(), "review-tier-spec-"));
    try {
      const body = {
        skipped: 'import { describe, it } from "bun:test";\ndescribe.skipIf(true)("a", () => { it("b", () => {}); });\n',
        none: "export {};\n",
        ran: 'import { it } from "bun:test";\nit("a", () => {});\nit.skip("b", () => {});\n',
      };
      for (const [name, text] of Object.entries(body)) writeFileSync(path.join(dir, `${name}.spec.ts`), text);
      const results = runChecks(
        Object.keys(body).map((n) => `spec:${n}.spec.ts`),
        (_cwd: string, _cmd: string, args: string[]) => spawnSync(process.execPath, args, { cwd: dir }).status ?? 1,
      );
      expect(results.map((r: { result: string }) => r.result)).toEqual(["skipped", "skipped", "pass"]);
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });
});

describe("a spec runs with the timeout CI gives its suite", () => {
  const timeoutOf = (check: string, scripts?: (dir: string) => Record<string, string> | null) => {
    const [, , args] = commandOf(check, scripts);
    return args[args.indexOf("--timeout") + 1];
  };
  it("reads it from the package's scripts, as CI runs them", () => {
    // The real package.json files: component, conformance and integration at 200000, unit at 100000.
    expect(timeoutOf("spec:packages/server/tests/component/a.spec.ts")).toBe("200000");
    expect(timeoutOf("spec:packages/server/tests/conformance/a.spec.ts")).toBe("200000");
    expect(timeoutOf("spec:packages/server/tests/integration/a.spec.ts")).toBe("200000");
    expect(timeoutOf("spec:packages/server/src/service/a.spec.ts")).toBe("100000");
    expect(timeoutOf("spec:packages/cli/tests/integration/a.spec.ts")).toBe("200000");
    expect(timeoutOf("spec:packages/create-malloy-package/tests/e2e/a.spec.ts")).toBe("180000");
  });
  it("takes the most specific script path, and falls back by directory", () => {
    const scripts = () => ({
      a: "bun test --timeout 300000 ./tests",
      b: "bun test --timeout 7000 ./tests/component/a.spec.ts && bun test ./src",
    });
    expect(timeoutOf("spec:packages/p/tests/component/a.spec.ts", scripts)).toBe("7000");
    expect(timeoutOf("spec:packages/p/tests/component/b.spec.ts", scripts)).toBe("300000");
    // `bun test ./src` names no timeout: the fallback.
    expect(timeoutOf("spec:packages/p/src/a.spec.ts", scripts)).toBe("100000");
    const none = () => null;
    expect(timeoutOf("spec:packages/p/tests/integration/a.spec.ts", none)).toBe("200000");
    expect(timeoutOf("spec:packages/p/tests/component/a.spec.ts", none)).toBe("200000");
    expect(timeoutOf("spec:packages/p/tests/conformance/a.spec.ts", none)).toBe("200000");
    expect(timeoutOf("spec:packages/p/src/a.spec.ts", none)).toBe("100000");
    expect(timeoutOf("spec:scripts/release/a.spec.ts", none)).toBe("100000");
  });
});

describe("--run needs a built SDK", () => {
  it("refuses up front, naming the bootstrap, when the SDK's build is missing", () => {
    const msg = missingBuild(() => false);
    expect(msg).toContain("scripts/dev/worktree-bootstrap.sh --build");
    expect(msg).toContain("@malloy-publisher/sdk");
    expect(missingBuild((f: string) => f.includes("sdk"))).toContain("the server is not built here");
    expect(missingBuild(() => true)).toBeNull();
  });
});

describe("the size warning", () => {
  it("warns over CodeRabbit's file limit and is silent at or under it", () => {
    expect(sizeWarning(100)).toBeNull();
    expect(sizeWarning(101)).toContain("101 changed files");
    expect(sizeWarning(101)).toContain("Changing the structure");
    expect(sizeWarning(3, 2)).toContain("limit of 2");
  });
});
