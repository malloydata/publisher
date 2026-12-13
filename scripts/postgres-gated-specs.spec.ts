// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Every server spec that needs a real Postgres runs in CI.
//
// A Postgres-gated spec skips, or quietly runs less, unless its variable is
// set, and only the Postgres jobs in connection-integration-tests.yml set it,
// each on an explicit list of paths. A spec left off every list skips
// everywhere and still reports green. This file fails when one is.
//
// A spec is gated when it, or a server file it imports (followed
// transitively), reads one of GATE_VARIABLES from process.env. It counts as
// listed when a workflow step whose `env` sets one of the variables it reads
// passes it, or a directory holding it, to `bun test`. The workflow runs only
// when a change matches its `paths` filters, so each gated spec must also match
// one under both `push` and `pull_request`, or an edit to it alone runs
// nothing.

import { describe, expect, it } from "bun:test";
import {
  existsSync,
  mkdirSync,
  mkdtempSync,
  readFileSync,
  readdirSync,
  rmSync,
  statSync,
  writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";

const REPO_ROOT = path.resolve(import.meta.dir, "..");
const WORKFLOW = ".github/workflows/connection-integration-tests.yml";
const SERVER = "packages/server";

const GATE_VARIABLES = [
  "PUBLISHER_TEST_POSTGRES_URL",
  "POSTGRES_TEST_HOST",
  "PUBLISHER_TEST_ADMIN_SUPERUSER",
];

const ENV_READ = new RegExp(
  `process\\.env\\.(${GATE_VARIABLES.join("|")})\\b`,
  "g",
);
const RELATIVE_IMPORT = /(?:from|import\()\s*["'](\.{1,2}\/[^"']+)["']/g;

function walk(dir: string, out: string[] = []): string[] {
  if (!existsSync(dir)) return out;
  for (const entry of readdirSync(dir, { withFileTypes: true })) {
    if (entry.name === "node_modules") continue;
    const full = path.join(dir, entry.name);
    if (entry.isDirectory()) walk(full, out);
    else if (entry.name.endsWith(".ts")) out.push(full);
  }
  return out;
}

function resolveImport(from: string, specifier: string): string | undefined {
  const base = path.resolve(path.dirname(from), specifier);
  for (const candidate of [
    base,
    `${base}.ts`,
    base.replace(/\.js$/, ".ts"),
    path.join(base, "index.ts"),
  ]) {
    if (existsSync(candidate) && statSync(candidate).isFile()) return candidate;
  }
  return undefined;
}

/** The gate variables a file reads, itself or through what it imports. */
function gatesOf(
  file: string,
  serverRoot: string,
  memo: Map<string, Set<string>>,
): Set<string> {
  const known = memo.get(file);
  if (known) return known;
  const gates = new Set<string>();
  memo.set(file, gates);
  const text = readFileSync(file, "utf8");
  for (const match of text.matchAll(ENV_READ)) gates.add(match[1]);
  for (const match of text.matchAll(RELATIVE_IMPORT)) {
    const target = resolveImport(file, match[1]);
    if (!target || !target.startsWith(serverRoot + path.sep)) continue;
    for (const gate of gatesOf(target, serverRoot, memo)) gates.add(gate);
  }
  return gates;
}

/** Each server spec that reads a gate variable, repo-relative, with what it reads. */
function gatedSpecs(root: string): Map<string, Set<string>> {
  const serverRoot = path.join(root, SERVER);
  const memo = new Map<string, Set<string>>();
  const found = new Map<string, Set<string>>();
  for (const dir of ["src", "tests"]) {
    for (const file of walk(path.join(serverRoot, dir))) {
      if (!file.endsWith(".spec.ts")) continue;
      const gates = gatesOf(file, serverRoot, memo);
      if (gates.size > 0) {
        found.set(path.relative(root, file).split(path.sep).join("/"), gates);
      }
    }
  }
  return found;
}

interface GatedStep {
  job: string;
  step: string;
  sets: string[];
  /** Repo-relative paths the step's `bun test` commands pass. */
  paths: string[];
}

interface Workflow {
  on: Record<string, { paths?: string[] } | null>;
  jobs: Record<
    string,
    { steps?: { name?: string; run?: string; env?: object }[] }
  >;
}

/** The workflow steps that set a gate variable and run `bun test`. */
function gatedSteps(workflow: Workflow): GatedStep[] {
  const steps: GatedStep[] = [];
  for (const [job, { steps: jobSteps = [] }] of Object.entries(workflow.jobs)) {
    for (const step of jobSteps) {
      const sets = GATE_VARIABLES.filter((v) => v in (step.env ?? {}));
      if (sets.length === 0 || !step.run) continue;
      let cwd = "";
      const paths: string[] = [];
      for (const line of step.run.split("\n")) {
        const cd = line.trim().match(/^cd\s+(\S+)$/);
        if (cd) cwd = path.posix.join(cwd, cd[1]);
        const test = line.match(/\bbun\s+test\s+(.*)$/);
        if (!test) continue;
        for (const token of test[1].split(/\s+/)) {
          if (token.startsWith("./")) {
            paths.push(path.posix.join(cwd, token).replace(/\/+$/, ""));
          }
        }
      }
      steps.push({ job, step: step.name ?? "(unnamed)", sets, paths });
    }
  }
  return steps;
}

function covers(listed: string, spec: string): boolean {
  return spec === listed || spec.startsWith(`${listed}/`);
}

/**
 * Gated specs no step runs with their variable set, gated specs a trigger's
 * `paths` filter does not match, and listed paths that name nothing.
 */
function check(root: string, workflowText: string) {
  const workflow = Bun.YAML.parse(workflowText) as Workflow;
  const steps = gatedSteps(workflow);
  const filters = ["push", "pull_request"].map((event) =>
    (workflow.on[event]?.paths ?? []).map((p) => new Bun.Glob(p)),
  );
  const unlisted: string[] = [];
  const unfiltered: string[] = [];
  for (const [spec, gates] of [...gatedSpecs(root)].sort()) {
    const runs = steps.some(
      (s) =>
        s.sets.some((v) => gates.has(v)) &&
        s.paths.some((p) => covers(p, spec)),
    );
    if (!runs) unlisted.push(spec);
    if (!filters.every((globs) => globs.some((g) => g.match(spec)))) {
      unfiltered.push(spec);
    }
  }
  const missingPaths = steps.flatMap((s) =>
    s.paths.filter((p) => !existsSync(path.join(root, p))),
  );
  return { unlisted, unfiltered, missingPaths, steps };
}

describe("Postgres-gated specs run in CI", () => {
  const result = check(
    REPO_ROOT,
    readFileSync(path.join(REPO_ROOT, WORKFLOW), "utf8"),
  );

  it("finds the Postgres jobs in the workflow", () => {
    expect(result.steps.length).toBeGreaterThan(0);
  });

  it(`lists every gated spec in a step of ${WORKFLOW} that sets its variable`, () => {
    expect(result.unlisted).toEqual([]);
  });

  it(`matches every gated spec in the push and pull_request paths of ${WORKFLOW}`, () => {
    expect(result.unfiltered).toEqual([]);
  });

  it("names only paths that exist in those steps", () => {
    expect(result.missingPaths).toEqual([]);
  });
});

describe("the check itself", () => {
  function tree(files: Record<string, string>): string {
    const root = mkdtempSync(path.join(tmpdir(), "pg-gated-"));
    for (const [rel, text] of Object.entries(files)) {
      const full = path.join(root, rel);
      mkdirSync(path.dirname(full), { recursive: true });
      writeFileSync(full, text);
    }
    return root;
  }

  const workflow = `
on:
  push:
    paths:
      - "packages/server/src/**"
      - "packages/server/tests/dir/**"
  pull_request:
    paths:
      - "packages/server/src/**"
      - "packages/server/tests/**"
jobs:
  pg:
    steps:
      - name: listed
        env:
          PUBLISHER_TEST_POSTGRES_URL: postgres://x
        run: |
          cd packages/server
          bun test --timeout 1 ./src/listed.spec.ts ./tests/dir ./tests/other
      - name: wrong variable
        env:
          POSTGRES_TEST_HOST: localhost
        run: |
          cd packages/server
          bun test ./src/wrong_var.spec.ts ./src/gone.spec.ts
      - name: no variable
        run: |
          cd packages/server
          bun test ./src/unset.spec.ts
`;

  const files = {
    "packages/server/src/listed.spec.ts":
      "const u = process.env.PUBLISHER_TEST_POSTGRES_URL;",
    "packages/server/tests/dir/deep/in_dir.spec.ts":
      "const u = process.env.PUBLISHER_TEST_POSTGRES_URL;",
    "packages/server/tests/other/push_unfiltered.spec.ts":
      "const u = process.env.PUBLISHER_TEST_POSTGRES_URL;",
    "packages/server/src/unlisted.spec.ts":
      "describe.skipIf(!process.env.PUBLISHER_TEST_POSTGRES_URL)('x', () => {});",
    "packages/server/src/through_helper.spec.ts":
      'import { URL } from "../tests/helpers/outer";',
    "packages/server/tests/helpers/outer.ts": 'export { URL } from "./inner";',
    "packages/server/tests/helpers/inner.ts":
      "export const URL = process.env.PUBLISHER_TEST_POSTGRES_URL;",
    "packages/server/src/wrong_var.spec.ts":
      "const u = process.env.PUBLISHER_TEST_POSTGRES_URL;",
    "packages/server/src/unset.spec.ts":
      "const u = process.env.PUBLISHER_TEST_POSTGRES_URL;",
    "packages/server/src/mentions_only.spec.ts":
      "// set PUBLISHER_TEST_POSTGRES_URL to run the other suite",
    "packages/server/src/ungated.spec.ts": "const x = 1;",
  };

  it("reports gated specs that no step runs with their variable set", () => {
    const root = tree(files);
    try {
      expect(check(root, workflow).unlisted).toEqual([
        "packages/server/src/through_helper.spec.ts",
        "packages/server/src/unlisted.spec.ts",
        "packages/server/src/unset.spec.ts",
        "packages/server/src/wrong_var.spec.ts",
      ]);
    } finally {
      rmSync(root, { recursive: true, force: true });
    }
  });

  it("passes once each one is listed, by file or by directory", () => {
    const root = tree(files);
    const fixed = workflow.replace(
      "./tests/dir",
      "./tests/dir ./src/through_helper.spec.ts ./src/unlisted.spec.ts ./src/unset.spec.ts ./src/wrong_var.spec.ts",
    );
    try {
      expect(check(root, fixed).unlisted).toEqual([]);
    } finally {
      rmSync(root, { recursive: true, force: true });
    }
  });

  it("reports a gated spec that a trigger's paths filter does not match", () => {
    const root = tree(files);
    try {
      expect(check(root, workflow).unfiltered).toEqual([
        "packages/server/tests/other/push_unfiltered.spec.ts",
      ]);
    } finally {
      rmSync(root, { recursive: true, force: true });
    }
  });

  it("reports a listed path that names no file", () => {
    const root = tree(files);
    try {
      expect(check(root, workflow).missingPaths).toEqual([
        "packages/server/src/gone.spec.ts",
      ]);
    } finally {
      rmSync(root, { recursive: true, force: true });
    }
  });
});
