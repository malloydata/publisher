// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { readdirSync, readFileSync } from "node:fs";
import path from "node:path";

// The workflow rules that keep runner load down without costing evidence
// (.github/workflows/CONTEXT.md, "Runner load"): a superseded run on main is
// cancelled, but nothing that marks a commit for release or releases one ever
// is; a documentation-only change skips the suites while every required check
// still reports; a draft runs the quick tier only.

const ROOT = path.resolve(import.meta.dir, "..", "..");
const DIR = path.join(ROOT, ".github", "workflows");

type Job = {
  name?: string;
  if?: string;
  uses?: string;
  needs?: string | string[];
  with?: Record<string, unknown>;
  strategy?: { matrix?: Record<string, unknown> };
  concurrency?: { group: string; "cancel-in-progress"?: unknown };
};
type Workflow = {
  name?: string;
  on: Record<string, any>;
  concurrency?: { group: string; "cancel-in-progress"?: unknown };
  jobs: Record<string, Job>;
};

const FILES = readdirSync(DIR).filter((f) => f.endsWith(".yml"));
const load = (file: string) =>
  Bun.YAML.parse(readFileSync(path.join(DIR, file), "utf8")) as Workflow;
const ALL = new Map(FILES.map((f) => [f, load(f)]));
const wf = (file: string) => ALL.get(file)!;

const PR_ONLY = "${{ github.event_name == 'pull_request' }}";
const PR_OR_MAIN =
  "${{ github.event_name == 'pull_request' || (github.event_name == 'push' && github.ref == 'refs/heads/main') }}";
const MAIN_GROUP =
  "(github.event_name == 'push' && github.ref == 'refs/heads/main' && github.ref)";

/** Run on a push to main, and cancel main's superseded run. None marks a commit. */
const CANCEL_SUPERSEDED_MAIN = [
  "build.yml",
  "connection-integration-tests.yml",
  "image-scan.yml",
  "security-scan.yml",
  "skills-npm.yml",
];
/** Mark a commit for release, or release one: never cancelled by a newer run. */
const NEVER_CANCELLED = ["release-gates.yml", "release.yml"];

/** Whether a workflow runs on a push to main. */
function pushesMain(w: Workflow): boolean {
  // `on: push` and `on: [push]` run on every branch.
  if (typeof w.on === "string") return w.on === "push";
  if (Array.isArray(w.on)) return w.on.includes("push");
  const push = w.on?.push;
  if (push === undefined) return false;
  const branches: string[] | undefined = push?.branches;
  return branches === undefined || branches.includes("main");
}

/** The local workflows a workflow calls (`uses: ./.github/workflows/x.yml`). */
function called(w: Workflow): string[] {
  return Object.values(w.jobs)
    .map((job) => job.uses ?? "")
    .filter((uses) => uses.startsWith("./.github/workflows/"))
    .map((uses) => path.basename(uses));
}

/** No job of the file cancels (release.yml's `preview`, which only rewrites an issue, aside). */
function expectNoJobCancels(file: string) {
  for (const [id, job] of Object.entries(wf(file).jobs)) {
    const c = job.concurrency;
    if (!c || (file === "release.yml" && c.group === "release-preview"))
      continue;
    expect(`${file} ${id}: ${c["cancel-in-progress"]}`).toBeOneOf([
      `${file} ${id}: undefined`,
      `${file} ${id}: false`,
    ]);
  }
}

describe("superseded runs on main", () => {
  it("classifies every workflow that runs on a push to main", () => {
    const pushing = FILES.filter((f) => pushesMain(wf(f))).sort();
    // release-gates.yml runs only when dispatched on a release candidate
    const classified = [...CANCEL_SUPERSEDED_MAIN, ...NEVER_CANCELLED].filter(
      (f) => f !== "release-gates.yml",
    );
    expect(pushing).toEqual(classified.sort());
  });

  it.each(CANCEL_SUPERSEDED_MAIN)(
    "%s cancels a pull request's and main's superseded runs, and keys every other event on its run id",
    (file) => {
      const { concurrency } = wf(file);
      expect(concurrency!["cancel-in-progress"]).toBe(PR_OR_MAIN);
      const group = concurrency!.group.replace(/\s+/g, " ");
      expect(group).toContain(MAIN_GROUP);
      expect(group).toMatch(/\|\| github\.run_id \}\}$/);
    },
  );

  it.each(NEVER_CANCELLED)("%s never cancels a run of its own", (file) => {
    expect(wf(file).concurrency!["cancel-in-progress"]).toBe(false);
    expectNoJobCancels(file);
  });

  it("produces no release mark from a workflow it cancels", () => {
    // The marks are posted by release-gates.yml alone (its `mark` job).
    for (const file of CANCEL_SUPERSEDED_MAIN) {
      expect(readFileSync(path.join(DIR, file), "utf8")).not.toMatch(
        /publisher\/(cross-platform|main-thread|upgrade)/,
      );
    }
  });

  it("never lets a workflow the gates call cancel itself outside a pull request", () => {
    const gates = called(wf("release-gates.yml"));
    expect(gates).toEqual(
      expect.arrayContaining([
        "cross-platform-tests.yml",
        "main-thread-regression.yml",
        "upgrade-test.yml",
      ]),
    );
    for (const file of gates) {
      const cancel = wf(file).concurrency?.["cancel-in-progress"];
      expect([undefined, false, PR_ONLY]).toContain(cancel);
      // A job's group is evaluated in the gates' push-to-main context.
      expectNoJobCancels(file);
    }
  });

  it("cancels nothing but a pull request's or main's superseded run, anywhere", () => {
    for (const [file, w] of ALL) {
      const levels = [
        w.concurrency,
        ...Object.values(w.jobs).map((j) => j.concurrency),
      ];
      for (const c of levels) {
        if (
          !c ||
          c["cancel-in-progress"] === undefined ||
          c["cancel-in-progress"] === false
        )
          continue;
        // release.yml's `preview` rewrites the Next release issue: only main's newest state matters.
        if (file === "release.yml" && c.group === "release-preview") continue;
        expect(`${file}: ${c["cancel-in-progress"]}`).toBeOneOf([
          `${file}: ${PR_ONLY}`,
          `${file}: ${PR_OR_MAIN}`,
        ]);
      }
    }
  });

  it("reruns a lost-runner push run only while it is the newest on its branch", () => {
    const rerun = readFileSync(path.join(DIR, "rerun-preempted.yml"), "utf8");
    expect(rerun).toContain(
      'if [ "$EVENT" = "push" ] && [ "$IS_GATE" != "true" ]; then',
    );
    expect(rerun).toContain("runs?branch=$HEAD_BRANCH&event=push&per_page=1");
  });
});

/** The required status checks on main (ruleset `main-2`), but `DCO`, which the DCO App and merge-queue-dco.yml report. */
const REQUIRED = [
  "Lint and check formatting",
  "npx test",
  "Typecheck",
  "Cross Platform Tests / Platform: (ubuntu-latest)",
  "Docker smoke test",
  "Playwright (packages/app)",
];
/** The workflows that report them. */
const REQUIRED_WORKFLOWS = ["build.yml", "app-playwright.yml"];

/** The names a job reports: its name with each matrix value put in. */
function reportedNames(job: Job, id: string): string[] {
  const name = job.name ?? id;
  // A name chosen by an expression (`${{ inputs.linux && 'A' || 'B' }}`) can report either literal.
  const chosen = /^\$\{\{[^}]*\}\}$/.test(name) && !name.includes("matrix.");
  if (chosen) return [...name.matchAll(/'([^']*)'/g)].map((m) => m[1]!);
  const matrix = job.strategy?.matrix ?? {};
  const keys = [...name.matchAll(/\$\{\{ matrix\.(\w+) \}\}/g)].map(
    (m) => m[1]!,
  );
  if (keys.length === 0) return [name];
  // Each matrix row: the cross product of the axes, or the `include` rows alone.
  // One chosen by an expression (the macOS and Windows jobs) gives none, and
  // release-branch-ci.spec.ts reads it.
  const include = Array.isArray(matrix.include)
    ? (matrix.include as Record<string, unknown>[])
    : [];
  const rows: Record<string, unknown>[] =
    include.length > 0
      ? include
      : keys.reduce<Record<string, unknown>[]>(
          (acc, key) =>
            acc.flatMap((row) =>
              ((matrix[key] as unknown[] | undefined) ?? []).map((v) => ({
                ...row,
                [key]: v,
              })),
            ),
          [{}],
        );
  const names = rows.map((row) =>
    keys.reduce(
      (n, key) => n.replace(`\${{ matrix.${key} }}`, String(row[key])),
      name,
    ),
  );
  return names;
}

/** The jobs of the required workflows that report a context, with their ids. */
function reporters(context: string): { file: string; id: string; job: Job }[] {
  const found: { file: string; id: string; job: Job }[] = [];
  for (const file of REQUIRED_WORKFLOWS) {
    for (const [id, job] of Object.entries(wf(file).jobs)) {
      let names = reportedNames(job, id);
      // A called workflow's jobs report as "<caller job name> / <job name>".
      if (job.uses?.startsWith("./.github/workflows/")) {
        const callee = wf(path.basename(job.uses));
        names = Object.entries(callee.jobs).flatMap(([cid, cjob]) =>
          reportedNames(cjob, cid).map((n) => `${job.name} / ${n}`),
        );
      }
      if (names.includes(context)) found.push({ file, id, job });
    }
  }
  return found;
}

const SKIPPED_ON_GATE = "needs.test_gate.outputs.skip != 'true'";

describe("a documentation-only change", () => {
  it("still triggers every required workflow: no path filter, and the merge queue", () => {
    for (const file of REQUIRED_WORKFLOWS) {
      const on = wf(file).on;
      expect(on.merge_group !== undefined).toBe(true);
      for (const event of ["pull_request", "merge_group"]) {
        expect(on[event]?.paths).toBeUndefined();
        expect(on[event]?.["paths-ignore"]).toBeUndefined();
      }
    }
  });

  it.each(REQUIRED)("reports %s on the skip path", (context) => {
    const jobs = reporters(context);
    expect(jobs.length).toBeGreaterThan(0);
    for (const { id, job } of jobs) {
      const cond = String(job.if ?? "");
      // Runs on the skip path: a gate over its groups, which passes there, or a stand-in.
      if (!cond.includes(SKIPPED_ON_GATE)) continue;
      // A job skipped by its `if:` counts as passed, unless it is a matrix job,
      // which then reports its name unexpanded: a sibling job of the same name
      // must run on the skip path instead (build.yml's runtime_test_skipped).
      if (job.strategy?.matrix === undefined) continue;
      const stand = jobs.filter(
        ({ job: other }) =>
          other !== job &&
          String(other.if ?? "").includes(
            "needs.test_gate.outputs.skip == 'true'",
          ),
      );
      expect(`${context}: ${stand.map((s) => s.id).join(",")}`).not.toBe(
        `${context}: `,
      );
    }
  });

  it("runs the suites gated jobs need when the gate fails (an empty `skip`)", () => {
    for (const file of REQUIRED_WORKFLOWS) {
      for (const [id, job] of Object.entries(wf(file).jobs)) {
        const cond = String(job.if ?? "");
        if (!cond.includes("needs.test_gate.outputs.skip")) continue;
        expect(`${file} ${id}: ${cond}`).toContain("!cancelled()");
        // only `skip == 'true'` skips: a failed gate leaves it empty
        expect(cond).not.toMatch(/skip == 'false'|skip != 'false'/);
      }
    }
  });

  it("builds no image for a scan when only documentation changed", () => {
    const on = wf("image-scan.yml").on;
    const docs = [
      "*.md",
      "docs/**/*.md",
      "changelog/**/*.md",
      ".changeset/**/*.md",
      ".github/**/*.md",
    ];
    expect(on.pull_request["paths-ignore"]).toEqual(docs);
    expect(on.push["paths-ignore"]).toEqual(docs);
  });
});

/**
 * Pull-request workflows that run a suite: on a draft each of their jobs is
 * skipped, but those listed, which are the quick tier, a gate over skipped
 * jobs, a stand-in for one, or a job that never runs on a pull request.
 */
const DRAFT_SKIPS: Record<string, string[]> = {
  "build.yml": [
    "test_gate",
    "docs_checks",
    "lint",
    "lint_format",
    "runtime_test_skipped",
    "checkpoint",
    "cross_platform_test",
  ],
  "app-playwright.yml": ["test_gate", "playwright"],
  "connection-integration-tests.yml": ["connection-integration-tests"],
  "image-scan.yml": ["published-image"],
  "main-thread-regression.yml": [],
  "skills-npm.yml": [],
  "store-migrations.yml": [],
};
/**
 * Pull-request workflows that run on a draft as on a ready PR: cheap checks, or
 * a suite a person asks for with a label.
 */
const DRAFT_RUNS = [
  "actionlint.yml", // seconds, on a workflow change
  "pull-request-opened.yml", // a no-op that wakes label-community.yml
  "release-check.yml",
  "security-scan.yml",
  "cross-platform-nightly.yml", // the `cross-platform` label
  "warehouse-conformance.yml", // the `warehouse-conformance` label
];

const DRAFT_GUARD =
  /^(!github\.event\.pull_request\.draft|github\.event\.pull_request\.draft == false)$/;

/**
 * The top-level `&&` conjuncts an `if:` holds on a pull request: its one
 * top-level `||` side that is not `github.event_name != 'pull_request'`, split
 * on `&&`. A condition with any other `||` at the top has none, so a guard
 * inside a disjunction does not count.
 */
function conjuncts(cond: string): string[] {
  const body = cond
    .trim()
    .replace(/^\$\{\{\s*/, "")
    .replace(/\s*\}\}$/, "")
    .replace(/\s+/g, " ");
  const split = (text: string, op: string) => {
    const parts: string[] = [];
    let depth = 0;
    let start = 0;
    for (let i = 0; i < text.length; i++) {
      if (text[i] === "(") depth++;
      else if (text[i] === ")") depth--;
      else if (depth === 0 && text.startsWith(op, i)) {
        parts.push(text.slice(start, i).trim());
        start = i + op.length;
      }
    }
    parts.push(text.slice(start).trim());
    return parts;
  };
  const unwrap = (t: string) =>
    /^\(.*\)$/.test(t) ? t.slice(1, -1).trim() : t;
  const sides = split(body, " || ").filter(
    (side) => side !== "github.event_name != 'pull_request'",
  );
  if (sides.length !== 1) return [];
  return split(unwrap(sides[0]!), " && ").map(unwrap);
}

describe("a draft pull request", () => {
  it("classifies every workflow a pull request triggers", () => {
    const pr = FILES.filter((f) => wf(f).on?.pull_request !== undefined).sort();
    expect(pr).toEqual([...Object.keys(DRAFT_SKIPS), ...DRAFT_RUNS].sort());
  });

  it.each(Object.keys(DRAFT_SKIPS))(
    "%s runs its suites only once the PR is ready for review",
    (file) => {
      const w = wf(file);
      expect(w.on.pull_request.types).toContain("ready_for_review");
      for (const [id, job] of Object.entries(w.jobs)) {
        if (DRAFT_SKIPS[file]!.includes(id)) continue;
        const guarded = conjuncts(String(job.if ?? "")).some((c) =>
          DRAFT_GUARD.test(c),
        );
        expect(`${file} ${id}: ${job.if ?? ""} guarded=${guarded}`).toEndWith(
          "guarded=true",
        );
      }
    },
  );

  it("runs only the server unit shards of the Linux suite", () => {
    expect(wf("build.yml").jobs.cross_platform_test!.with!.unit_only).toBe(
      "${{ github.event.pull_request.draft == true }}",
    );
    for (const [id, job] of Object.entries(
      wf("cross-platform-tests.yml").jobs,
    )) {
      const cond = String(job.if ?? "");
      if (
        !cond.includes("inputs.linux") ||
        !cond.includes("!inputs.skip_tests")
      )
        continue;
      if (id === "linux_server_unit") continue;
      expect(`${id}: ${cond}`).toContain("!inputs.unit_only");
    }
  });
});
