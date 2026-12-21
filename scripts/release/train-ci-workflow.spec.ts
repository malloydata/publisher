// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { readFileSync } from "node:fs";
import path from "node:path";
import { GREEN_WORKFLOWS } from "./train.mjs";

// CI on a release train's tip (docs/release-process.md, "What runs where"):
// the train tier is build.yml on a push to train/**, which GitHub skips for a
// `[skip ci]` boarding; the heavy tier runs only when build.yml is dispatched
// on a train/ branch with `checkpoint`, as runs of release-gates.yml and
// hammer-nightly.yml themselves, so `train.mjs checkpoint` (GREEN_WORKFLOWS)
// and gate reuse on main find them by workflow.

const ROOT = path.resolve(import.meta.dir, "..", "..");
type Step = { run?: string };
type Job = {
  if?: string;
  uses?: string;
  with?: Record<string, unknown>;
  "runs-on"?: string;
  permissions?: Record<string, string>;
  steps?: Step[];
};
type Workflow = {
  on: Record<string, any>;
  concurrency?: { group: string; "cancel-in-progress": string };
  jobs: Record<string, Job>;
};
const workflow = (file: string) =>
  Bun.YAML.parse(
    readFileSync(path.join(ROOT, ".github", "workflows", file), "utf8"),
  ) as Workflow;

const build = workflow("build.yml");

describe("the train tier", () => {
  it("runs build.yml on a push to a train/ branch, as on main", () => {
    expect(build.on.push.branches).toEqual(["main", "release/**", "train/**"]);
    // no paths filter: a train tip runs everything
    expect(build.on.push.paths).toBeUndefined();
    expect(build.on.push["paths-ignore"]).toBeUndefined();
  });

  it("can be dispatched, with a checkpoint input off by default", () => {
    const input = build.on.workflow_dispatch.inputs.checkpoint;
    expect(input).toMatchObject({ type: "boolean", default: false });
  });

  it("debounces a train's runs per branch, never cancelling one", () => {
    const group = build.concurrency!.group;
    expect(group).toContain("startsWith(github.ref, 'refs/heads/train/')");
    expect(group).toContain("!inputs.checkpoint");
    // cancels only a pull request's and main's superseded runs, never a train's
    expect(build.concurrency!["cancel-in-progress"]).toBe(
      "${{ github.event_name == 'pull_request' || (github.event_name == 'push' && github.ref == 'refs/heads/main') }}",
    );
  });

  it("runs no macOS or Windows job outside a checkpoint", () => {
    expect(build.jobs.cross_platform_test.with).toMatchObject({
      linux: true,
      macos_windows: false,
    });
    for (const [id, job] of Object.entries(build.jobs)) {
      const runner = String(job["runs-on"] ?? "");
      expect(`${id}: ${runner}`).not.toMatch(/macos|windows/i);
    }
  });
});

describe("the checkpoint", () => {
  const job = build.jobs.checkpoint;

  it("runs only on a checkpoint dispatch on a train/ branch", () => {
    expect(job.if).toContain("github.event_name == 'workflow_dispatch'");
    expect(job.if).toContain("inputs.checkpoint");
    expect(job.if).toContain("startsWith(github.ref, 'refs/heads/train/')");
    expect(job.permissions).toEqual({ actions: "write", contents: "read" });
    // only after this run's Linux tier passed
    expect(job.if).toContain("success()");
    expect((job as { needs?: string[] }).needs).toEqual([
      "lint",
      "lint_format",
      "runtime_test",
      "docker_smoke_test",
      "cross_platform_test",
    ]);
    const script = (job.steps ?? []).map((s) => s.run ?? "").join("\n");
    expect(script).toContain('"$head" != "$GITHUB_SHA"');
  });

  it("dispatches the release gates and the hammer on the same branch", () => {
    const script = (job.steps ?? []).map((s) => s.run ?? "").join("\n");
    for (const w of ["release-gates.yml", "hammer-nightly.yml"]) {
      expect(script).toContain(
        `gh workflow run ${w} --repo "$GITHUB_REPOSITORY" --ref "$GITHUB_REF_NAME"`,
      );
      expect(workflow(w).on).toHaveProperty("workflow_dispatch");
    }
    // the runs train.mjs checkpoint requires are the ones this starts
    expect(GREEN_WORKFLOWS).toEqual(["build.yml", "release-gates.yml"]);
  });

  it("the release gates hold macOS and Windows; nothing else on a train runs them", () => {
    const gates = workflow("release-gates.yml");
    expect(gates.jobs["cross-platform"].with).toMatchObject({
      macos_windows: true,
    });
    // no push starts a gate run, a train/ branch's included: only a dispatch
    expect(gates.on.push).toBeUndefined();
    const nightly = workflow("cross-platform-nightly.yml");
    // It runs on a push to a release branch (a sensitive merge), never a train's.
    expect(nightly.on.push.branches).toEqual(["release/**"]);
  });
});
