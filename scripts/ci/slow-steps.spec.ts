// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import {
  chmodSync,
  mkdtempSync,
  readdirSync,
  readFileSync,
  rmSync,
  writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";

// build.yml's test gate scopes two slow steps by the pull request's diff
// (its `slow_steps` step): "Run skills Python tests" in `Lint and check
// formatting` (`skills_python`) and "History model through Publisher" in
// `npx test` (`history`). Both jobs are required checks, so the steps are
// skipped by `if:` rather than a `paths:` filter. A missed trigger lets a
// change that breaks them merge, so these pin what runs each, by running the
// step's own script over a file list.

const ROOT = path.resolve(import.meta.dir, "..", "..");
const BUILD = path.join(ROOT, ".github", "workflows", "build.yml");

type Step = { id?: string; name?: string; if?: string; run?: string };
type Job = { outputs?: Record<string, string>; steps: Step[] };
const jobs = (
  Bun.YAML.parse(readFileSync(BUILD, "utf8")) as { jobs: Record<string, Job> }
).jobs;
const step = (job: string, pick: (s: Step) => boolean) =>
  jobs[job].steps.find(pick)!;
const SCRIPT = step("test_gate", (s) => s.id === "slow_steps").run!;

/** The step's outputs for a diff of `files`, on `event`. */
function scope(
  files: string[],
  event = "pull_request",
  diff = true,
): Record<string, string> {
  const dir = mkdtempSync(path.join(tmpdir(), "slow-steps-"));
  try {
    // A `git` that prints the diff (or fails, as an unreadable diff does).
    writeFileSync(path.join(dir, "files"), files.join("\n") + "\n");
    writeFileSync(
      path.join(dir, "git"),
      diff ? `#!/bin/sh\ncat "${dir}/files"\n` : "#!/bin/sh\nexit 128\n",
    );
    chmodSync(path.join(dir, "git"), 0o755);
    const out = path.join(dir, "out");
    writeFileSync(out, "");
    const run = Bun.spawnSync({
      // The options GitHub runs a `shell: bash` step with.
      cmd: ["bash", "--noprofile", "--norc", "-eo", "pipefail", "-c", SCRIPT],
      env: {
        PATH: `${dir}:${process.env.PATH}`,
        GITHUB_EVENT_NAME: event,
        GITHUB_OUTPUT: out,
      },
    });
    expect(run.exitCode).toBe(0);
    return Object.fromEntries(
      readFileSync(out, "utf8")
        .trim()
        .split("\n")
        .map((l) => l.split("=") as [string, string]),
    );
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
}

/** The quoted strings of a Python path chain, in order. */
const strings = (chain: string) =>
  [...chain.matchAll(/"([^"]+)"|'([^']+)'/g)].map((p) => p[1] ?? p[2]!);

describe("the slow steps' scope", () => {
  it("gates each step on its output, and reports both outputs", () => {
    expect(jobs.test_gate.outputs).toMatchObject({
      skills_python: "${{ steps.slow_steps.outputs.skills_python }}",
      history: "${{ steps.slow_steps.outputs.history }}",
    });
    expect(
      step("lint_format", (s) => s.name === "Run skills Python tests").if,
    ).toBe("needs.test_gate.outputs.skills_python != 'false'");
    expect(
      step("runtime_test", (s) => s.name?.startsWith("History model") ?? false)
        .if,
    ).toBe(
      "matrix.runtime == 'npx' && needs.test_gate.outputs.history != 'false'",
    );
  });

  it("runs both on a push, and on a diff it cannot read", () => {
    expect(scope([], "push")).toEqual({
      skills_python: "true",
      history: "true",
    });
    expect(scope(["packages/sdk/src/a.ts"], "pull_request", false)).toEqual({
      skills_python: "true",
      history: "true",
    });
  });

  it("skips both for a change neither reads", () => {
    for (const f of [
      "packages/sdk/src/a.ts",
      "packages/app/src/b.tsx",
      "packages/server/tests/component/x.component.spec.ts",
      "packages/server/src/service/x.spec.ts",
      "docs/reports.md",
      "scripts/release/branch-watch.mjs",
    ]) {
      expect([f, scope([f])]).toEqual([
        f,
        { skills_python: "false", history: "false" },
      ]);
    }
    for (const event of ["pull_request", "merge_group"]) {
      expect(scope(["packages/sdk/src/a.ts"], event).history).toBe("false");
    }
  });

  it("runs the skills Python tests for every file they read", () => {
    for (const f of [
      "skills/eval-loop/scripts/serve.py",
      "skills/malloy-modeling/SKILL.md",
      "examples/storefront-evals/storefront-tour/set.jsonl",
      "manifests/publisher-local.json",
      "docs/dlt-child-protocol.yaml",
      "package.json",
      "scripts/duckdb-version.js",
      "packages/server/src/constants.ts",
      "packages/server/src/settings/registry/query.ts",
      "packages/server/src/service/package_sources/https_fetch.ts",
      "packages/server/src/service/ingest/child_protocol.ts",
      "packages/server/src/retrieval/index/doc_parts.ts",
      "packages/server/src/logs-package/public/kit/a.js",
      ".github/workflows/build.yml",
      ".github/actions/setup-workspace/action.yml",
      ".github/actions/duckdb-cli/action.yml",
    ]) {
      expect([f, scope(["packages/sdk/src/a.ts", f]).skills_python]).toEqual([
        f,
        "true",
      ]);
    }
  });

  it("runs the history model for the skills, the server it runs on, and its pins", () => {
    for (const f of [
      "skills/eval-loop/scripts/history_model.py",
      "skills/eval-answer/scripts/ledger.py",
      "examples/storefront/storefront.malloy",
      "examples/storefront-evals/storefront-tour/cases.jsonl",
      "packages/server/src/service/query/query_execution.ts",
      "packages/server/package.json",
      "packages/sdk/package.json",
      "bun.lock",
      "package.json",
      "scripts/duckdb-version.js",
      ".github/workflows/build.yml",
      ".github/actions/setup-workspace/action.yml",
      ".github/actions/duckdb-cli/action.yml",
    ]) {
      expect([f, scope(["docs/a.md", f]).history]).toEqual([f, "true"]);
    }
    // A diff larger than a pipe's buffer, matched early: the filter is drained,
    // so a closed pipe under pipefail does not read as no match.
    const many = Array.from(
      { length: 20000 },
      (_, k) => `packages/server/src/service/f${k}.ts`,
    );
    expect(scope(many).history).toBe("true");
  });

  // The Python tests read files outside skills/ by a path from the repository
  // root (`parents[3] / "packages" / ...`, `HERE_REPO / "manifests"`). Each
  // such path must run them, or an edit to it merges unchecked.
  it("covers every repository path a skills Python test names", () => {
    const named = new Set<string>();
    for (const skill of readdirSync(path.join(ROOT, "skills"))) {
      const dir = path.join(ROOT, "skills", skill, "scripts");
      let files: string[] = [];
      try {
        files = readdirSync(dir).filter((f) => f.endsWith("_test.py"));
      } catch {
        continue;
      }
      for (const f of files) {
        const text = readFileSync(path.join(dir, f), "utf8");
        for (const m of text.matchAll(
          /(?:(\w+) = [^\n]*?)?(?:parents\[3\]|HERE_REPO|CLONE|REPO)\s*\)?\s*\/\s*((?:(?:"[^"]+"|'[^']+')\s*\/?\s*)+)/g,
        )) {
          const base = strings(m[2]).join("/");
          // `src = ... / "packages" / "server" / "src"`, then `src / "constants.ts"`:
          // the files read under a directory held in a variable.
          const under = m[1]
            ? [
                ...text.matchAll(
                  new RegExp(
                    `\\b${m[1]}\\s*\\/\\s*((?:(?:"[^"]+"|'[^']+')\\s*\\/?\\s*)+)`,
                    "g",
                  ),
                ),
              ].map((u) => `${base}/${strings(u[1]).join("/")}`)
            : [];
          for (const p of under.length ? under : [base]) named.add(p);
        }
      }
    }
    expect(named.size).toBeGreaterThanOrEqual(5);
    const missed = [...named].filter(
      (p) => scope([p]).skills_python !== "true",
    );
    expect(missed).toEqual([]);
  });
});
