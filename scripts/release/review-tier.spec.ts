// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { existsSync } from "node:fs";
import path from "node:path";
import { parseArgs } from "node:util";
import {
  ALWAYS,
  areaOf,
  below,
  commandOf,
  computeTier,
  deriveChecks,
  containsBase,
  filesFromGit,
  gitRepo,
  imports,
  importsOf,
  isDoc,
  missingBuild,
  parseRange,
  relatedSpec,
  resultBlock,
  runChecks,
  sightingCommand,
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
    const results = runChecks(
      [
        ...ALWAYS,
        "spec:packages/server/src/a.spec.ts",
        "spec:scripts/x.spec.ts",
      ],
      (cwd: string, cmd: string, args: string[]) => {
        ran.push([cwd, cmd, ...args]);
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

describe("a failing spec unrelated to the change is retried", () => {
  const change = [mod("packages/server/src/service/query/q.ts")];
  const tree: Record<string, string> = {
    "packages/server/src/service/query/q.ts": "export const q = 1;",
    "packages/server/src/service/query/q.spec.ts": 'import { q } from "./q";',
    "packages/server/src/mcp/tool.spec.ts": 'import { q } from "../service/query/q";',
    "packages/server/tests/integration/a.integration.spec.ts": "export {};",
    "packages/server/src/service/governance/givens.ts": "export const g = 1;",
    "packages/server/src/errors.ts": "export const e = 1;",
    "packages/sdk/src/b.ts": 'import { e } from "../../server/src/errors";',
    "packages/sdk/src/a.spec.ts": 'import { b } from "./b";',
    "packages/sdk/src/m.ts": 'import { q } from "../../server/src/service/query/q.js";',
    "packages/sdk/src/c.spec.ts": 'import { m } from "./m";',
    "packages/sdk/src/d.spec.ts": 'import { g } from "../../server/src/service/governance/givens";',
    "packages/sdk/src/e.spec.ts": 'import { x } from "./missing";',
  };
  const repo = {
    exists: (f: string) => f in tree,
    read: (f: string) => tree[f] ?? "",
    grep: () => [] as string[],
  };
  const far = "spec:packages/sdk/src/a.spec.ts"; // another package, importing nothing changed
  const own = "spec:packages/server/src/service/query/q.spec.ts";
  // `outcomes[check]` are the exit codes of its runs, in order.
  const runner = (outcomes: Record<string, number[]>) => {
    const ran: string[] = [];
    const fn = (cwd: string, _cmd: string, args: string[]) => {
      const key = args[0] === "test" ? `spec:${cwd}/${args[args.length - 1].slice(2)}` : args[1];
      ran.push(key);
      return (outcomes[key] ?? []).shift() ?? 0;
    };
    return { ran, fn };
  };
  const clean = () => "";
  const opts = { files: change, repo, tier: "medium", treeState: clean };
  it("reads which specs are related, and treats any doubt as related", () => {
    const related = (spec: string, files = change) => relatedSpec(spec, files, repo);
    expect(related(own.slice(5))).toBe(true); // beside the change
    expect(related("packages/server/src/mcp/tool.spec.ts")).toBe(true); // same package, imports it
    expect(related("packages/server/tests/integration/a.integration.spec.ts")).toBe(true); // same package
    expect(related("packages/sdk/src/c.spec.ts")).toBe(true); // imports it transitively, across packages
    expect(related("packages/sdk/src/d.spec.ts")).toBe(true); // imports a security-path module
    expect(related("packages/sdk/src/e.spec.ts")).toBe(true); // an import it cannot read
    expect(related(far.slice(5))).toBe(false); // only a hub import, nothing changed
    expect(relatedSpec(far.slice(5), null, repo)).toBe(true); // no diff known
    expect(relatedSpec(far.slice(5), change, null)).toBe(true); // no tree known
    expect(related(far.slice(5), [mod(far.slice(5))])).toBe(true); // in the diff
    expect(related(far.slice(5), [{ file: "x/new.spec.ts", status: "renamed", previous: far.slice(5) }])).toBe(true);
    expect(related(far.slice(5), [mod("bun.lock")])).toBe(true); // a root file reaches every spec
    expect(related(far.slice(5), [mod("packages/sdk/package.json")])).toBe(true);
    // A security test stays blocking (flake-security.mjs).
    expect(related("packages/sdk/tests/authorize/a.spec.ts")).toBe(true);
  });
  it("calls query_boundary and filter_binding_guard related to a model.ts change", () => {
    const files = [mod("packages/server/src/service/package/model.ts")];
    const head = gitRepo("HEAD");
    for (const spec of [
      "packages/server/tests/component/query_boundary.component.spec.ts",
      "packages/server/tests/component/filter_binding_guard.component.spec.ts",
    ])
      expect(`${spec}: ${relatedSpec(spec, files, head)}`).toBe(`${spec}: true`);
  });
  it("calls every spec the derivation derives related", () => {
    const grepping = { ...repo, grep: (w: string) => Object.keys(tree).filter((f) => tree[f].includes(w)) };
    for (const files of [change, [mod("packages/server/src/service/governance/givens.ts")], [mod("packages/server/src/errors.ts")]]) {
      const derived = deriveChecks(files, grepping).filter((c) => c.startsWith("spec:"));
      expect(derived.filter((c) => !relatedSpec(c.slice(5), files, grepping))).toEqual([]);
    }
  });
  it("does not forgive a related failure: it runs once and records fail", () => {
    const { ran, fn } = runner({ [own]: [1, 0] });
    expect(runChecks([own], fn, opts)).toEqual([{ check: own, result: "fail" }]);
    expect(ran).toEqual([own]);
  });
  it("forgives an unrelated failure that passes a retry as flaky, and the block passes", () => {
    const { ran, fn } = runner({ [far]: [1, 0] });
    const results = runChecks([...ALWAYS, far], fn, opts);
    expect(ran.filter((c) => c === far)).toHaveLength(2);
    expect(results.at(-1)).toEqual({ check: far, result: "flaky" });
    expect(resultBlock({ sha: "abc", tier: "medium", results })).toBe(
      `<!-- review: pass @abc tier: medium checks: drift=pass,typecheck=pass,lint=pass,${far}=flaky -->`,
    );
  });
  it("does not forgive an unrelated failure that fails the retry too", () => {
    const { fn } = runner({ [far]: [1, 1] });
    expect(runChecks([far], fn, opts)).toEqual([{ check: far, result: "fail" }]);
  });
  it("forgives nothing on a high-tier change, or when the failure left files behind", () => {
    const high = runner({ [far]: [1, 0] });
    expect(runChecks([far], high.fn, { ...opts, tier: "high" })).toEqual([{ check: far, result: "fail" }]);
    expect(high.ran).toEqual([far]);
    let n = 0;
    const dirty = runner({ [far]: [1, 0] });
    expect(runChecks([far], dirty.fn, { ...opts, treeState: () => String(n++) })).toEqual([
      { check: far, result: "fail" },
    ]);
    expect(dirty.ran).toEqual([far]);
  });
  it("forgives nothing without the diff, and never drift, typecheck or lint", () => {
    expect(runChecks([far], runner({ [far]: [1, 0] }).fn, { ...opts, files: null })).toEqual([
      { check: far, result: "fail" },
    ]);
    const { ran, fn } = runner({ lint: [1, 0] });
    expect(runChecks(["lint"], fn, opts)).toEqual([{ check: "lint", result: "fail" }]);
    expect(ran).toEqual(["lint"]);
  });
  it("prints a sighting command flake.mjs parses", () => {
    const cmd = sightingCommand(far);
    const words = [...cmd.matchAll(/"([^"]*)"|(\S+)/g)].map((m) => m[1] ?? m[2]);
    expect(words[0]).toBe("bun");
    expect(existsSync(words[1]) && words[1].endsWith(path.join("ci", "flake.mjs"))).toBe(true);
    expect(words[2]).toBe("sighting");
    const { values, positionals } = parseArgs({
      args: words.slice(2),
      allowPositionals: true,
      options: { spec: { type: "string" }, test: { type: "string" }, "error-file": { type: "string" } },
    });
    expect(positionals).toEqual(["sighting", "$RUN_URL"]);
    expect(values).toEqual({ spec: far.slice(5), test: "$TEST_NAME", "error-file": "$ERROR_FILE" });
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
    expect(missingBuild(() => true)).toBeNull();
  });
});
