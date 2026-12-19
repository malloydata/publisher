// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The release workflow's plan step, run as the workflow runs it: a hold stops
// a scheduled release quietly, and refuses a dispatch's chosen version.

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { spawnSync } from "node:child_process";
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";

const workflow = Bun.YAML.parse(
  readFileSync(
    path.join(import.meta.dir, "../../.github/workflows/release.yml"),
    "utf8",
  ),
) as {
  jobs: Record<
    string,
    {
      needs?: string | string[];
      if?: string;
      steps: { name?: string; run?: string; env?: Record<string, string> }[];
    }
  >;
};
const planStep = workflow.jobs.plan.steps.find(
  (step) => step.name === "Reconcile, choose and plan",
)!.run!;

let dir: string;
beforeAll(() => {
  dir = mkdtempSync(path.join(tmpdir(), "release-workflow-"));
});
afterAll(() => rmSync(dir, { recursive: true, force: true }));

function runPlan(env: Record<string, string>) {
  const output = path.join(dir, `out-${Math.random()}`);
  writeFileSync(output, "");
  const result = spawnSync("bash", ["-e", "-c", planStep], {
    encoding: "utf8",
    env: { PATH: process.env.PATH ?? "", GITHUB_OUTPUT: output, ...env },
  });
  return { ...result, output: readFileSync(output, "utf8") };
}

describe("the plan step under a hold", () => {
  it("releases nothing, and ends green, when no version is chosen", () => {
    const run = runPlan({ HELD: "true", VERSION: "", SKIP_GATES: "false" });
    expect(run.status).toBe(0);
    expect(run.stdout).toContain("::notice title=Release::");
    expect(run.output).toBe("action=none\n");
  });

  it("fails a dispatch's chosen version, naming the label and the issue", () => {
    const run = runPlan({
      HELD: "true",
      VERSION: "0.19.1",
      SKIP_GATES: "false",
    });
    expect(run.status).toBe(1);
    expect(run.stdout).toContain("::error title=Release::releases are held");
    expect(run.stdout).toContain("hold-release");
    expect(run.stdout).toContain("Next release issue");
    expect(run.stdout).toContain("0.19.1");
    expect(run.output).toBe("");
  });

  it("fails when it cannot tell whether releases are held", () => {
    const run = runPlan({ HELD: "", VERSION: "0.19.1", SKIP_GATES: "false" });
    expect(run.status).toBe(1);
    expect(run.stdout).toContain("could not tell whether releases are held");
  });
});

describe("the deprecation expiry gate", () => {
  const needs = (job: string) => [workflow.jobs[job].needs ?? []].flat();

  it("runs before every stage job, so a past-due entry builds nothing", () => {
    for (const job of ["stage-npm", "stage-docker", "stage-docker-dlt"]) {
      expect(needs(job)).toContain("deprecation-gate");
    }
    expect(needs("deprecation-gate")).toEqual(["plan"]);
  });

  it("runs the expiry spec at the planned Publisher version", () => {
    const step = workflow.jobs["deprecation-gate"].steps.find((s) =>
      s.run?.includes("src/deprecations/expiry.spec.ts"),
    )!;
    expect(step.env?.PUBLISHER_RELEASE_VERSION).toBe(
      "${{ needs.plan.outputs.publisher_version }}",
    );
  });
});

describe("the jobs' needs", () => {
  it("lists every job a job reads from", () => {
    // `needs.<job>` holds only a job's direct dependencies: a read of any other job is always empty.
    const problems: string[] = [];
    for (const [id, job] of Object.entries(workflow.jobs)) {
      const listed = new Set([job.needs ?? []].flat());
      const read = new Set(
        [...JSON.stringify(job).matchAll(/needs\.([A-Za-z0-9_-]+)/g)].map(
          (match) => match[1],
        ),
      );
      for (const name of read) {
        if (!listed.has(name)) problems.push(`${id} reads needs.${name}`);
      }
    }
    expect(problems).toEqual([]);
  });
});

describe("stage-draft's condition", () => {
  // The expression as GitHub reads it, for the operators the condition uses.
  function proceeds(needs: Record<string, unknown>) {
    const expression = workflow.jobs["stage-draft"]
      .if!.replace(/!cancelled\(\)/g, "true")
      .replace(/needs\.([A-Za-z0-9_-]+)/g, 'needs["$1"]');
    return new Function("needs", `return ${expression}`)(needs) as boolean;
  }
  const ran = (result: string, dltImage: string, version = "0.19.5") => ({
    plan: {
      outputs: {
        action: "release",
        publisher_version: version,
        dlt_image: dltImage,
      },
    },
    "stage-npm": { result: "success" },
    "stage-docker": { result: "success" },
    "stage-docker-dlt": { result },
  });

  it("proceeds when the -dlt image was staged", () => {
    expect(proceeds(ran("success", "true"))).toBe(true);
  });

  it("refuses when the commit has the -dlt image and its staging was skipped or failed", () => {
    expect(proceeds(ran("skipped", "true"))).toBe(false);
    expect(proceeds(ran("failure", "true"))).toBe(false);
  });

  it("proceeds without the image for a commit that predates it", () => {
    expect(proceeds(ran("skipped", "false"))).toBe(true);
    expect(proceeds(ran("failure", "false"))).toBe(false);
  });
});
