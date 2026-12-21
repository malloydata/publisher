// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The release workflow's plan step, run as the workflow runs it: a hold stops
// a plain dispatched release quietly, and refuses a dispatch's chosen version
// or commit. And the workflow has no schedule: a release is dispatched.

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { spawnSync } from "node:child_process";
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";

const workflowText = readFileSync(
  path.join(import.meta.dir, "../../.github/workflows/release.yml"),
  "utf8",
);
const workflow = Bun.YAML.parse(workflowText) as {
  on: Record<string, unknown>;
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
    const run = runPlan({
      HELD: "true",
      VERSION: "",
      COMMIT: "",
      SKIP_GATES: "false",
    });
    expect(run.status).toBe(0);
    expect(run.stdout).toContain("::notice title=Release::");
    expect(run.output).toBe("action=none\n");
  });

  it("fails a dispatch's chosen version, naming the label and the issue", () => {
    const run = runPlan({
      HELD: "true",
      VERSION: "0.19.1",
      COMMIT: "",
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
    const run = runPlan({
      HELD: "",
      VERSION: "0.19.1",
      COMMIT: "",
      SKIP_GATES: "false",
    });
    expect(run.status).toBe(1);
    expect(run.stdout).toContain("could not tell whether releases are held");
  });
});

describe("the release's triggers", () => {
  it("has no schedule: a repository admin dispatches each release", () => {
    expect(Object.keys(workflow.on).sort()).toEqual([
      "push",
      "workflow_dispatch",
    ]);
    expect(workflowText).not.toContain("'schedule'");
  });

  it("refuses a dispatch's chosen commit under a hold", () => {
    const run = runPlan({
      HELD: "true",
      VERSION: "",
      COMMIT: "abc1234",
      SKIP_GATES: "false",
    });
    expect(run.status).toBe(1);
    expect(run.stdout).toContain("commit abc1234");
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

  it("proceeds, with no image staged, for a release with no Publisher version", () => {
    expect(proceeds(ran("skipped", "true", ""))).toBe(true);
  });
});

describe("the -dlt image's release path", () => {
  const stage = workflow.jobs["stage-docker-dlt"];
  const step = (job: string, name: string) =>
    workflow.jobs[job].steps.find((s) => s.name === name)!;

  it("stages the dlt target under its own tag, and never copies the Docker Hub description", () => {
    const text = workflowText.slice(
      workflowText.indexOf("  stage-docker-dlt:"),
    );
    const call = text.slice(0, text.indexOf("  stage-draft:"));
    expect(call).toContain(
      "stage_tag: stage-${{ needs.plan.outputs.publisher_version }}-dlt",
    );
    expect(call).toContain("target: dlt");
    expect(call).not.toContain("update_description");
    expect(call).not.toContain("tags:");
    expect(stage.if).toContain("needs.plan.outputs.dlt_image == 'true'");
  });

  it("records both digests when it tags, and passes whether the commit has the image", () => {
    const tags = step("tag", "Tags");
    expect(tags.env?.DLT_DIGEST).toBe(
      "${{ needs.stage-docker-dlt.outputs.digest }}",
    );
    expect(tags.env?.DLT_IMAGE).toBe("${{ needs.plan.outputs.dlt_image }}");
    expect(tags.run).toContain(
      '--dlt-digest "$DLT_DIGEST" --dlt-image "$DLT_IMAGE"',
    );
  });

  it("verifies both digests before any tag moves, and floats only the plain image", () => {
    const run = step(
      "publish-docker",
      "Point the version and floating tags at the signed digest",
    ).run!;
    const verifyDlt = run.indexOf(
      'verify-image.sh "${DOCKER_IMAGE}@${DLT_DIGEST}"',
    );
    const firstTag = run.indexOf("tag-image.sh");
    expect(verifyDlt).toBeGreaterThan(-1);
    expect(verifyDlt).toBeLessThan(firstTag);
    expect(run).toContain(
      'tag-image.sh "$DOCKER_IMAGE" "$DLT_DIGEST" "${VERSION}-dlt"',
    );
    expect(run.match(/tag-image\.sh/g)).toHaveLength(2);
  });

  it("fails publishing when the commit has the image and no digest arrived", () => {
    const publish = step(
      "publish-docker",
      "Point the version and floating tags at the signed digest",
    );
    expect(publish.env?.DLT_DIGEST).toBe(
      "${{ needs.stage-docker-dlt.outputs.digest || needs.plan.outputs.dlt_digest }}",
    );
    expect(publish.run).toMatch(
      /elif \[ "\$DLT_IMAGE" = true \]; then\n\s+echo "::error[^\n]*\n\s+exit 1/,
    );
  });
});

describe("docker-image.yml keeps a target's image apart from the plain one", () => {
  // Both variants are signed by this one workflow, so verify-image.sh cannot tell them apart: only
  // the build and the digests they hand the merge job keep the -dlt image from being the plain one.
  type Step = {
    id?: string;
    name?: string;
    with?: Record<string, string>;
  };
  const image = Bun.YAML.parse(
    readFileSync(
      path.join(import.meta.dir, "../../.github/workflows/docker-image.yml"),
      "utf8",
    ),
  ) as { jobs: Record<string, { steps: Step[] }> };
  const step = (job: string, name: string) =>
    image.jobs[job].steps.find((s) => s.name === name || s.id === name)!.with!;

  it("names a platform's digest artifact for its variant", () => {
    expect(step("build", "Upload digest").name).toContain("${{ env.VARIANT }}");
  });

  it("merges only its own variant's digests", () => {
    expect(step("merge", "Download digests").pattern).toBe(
      "digests-${{ inputs.target || 'final' }}-*",
    );
  });

  it("builds the target it is given", () => {
    expect(step("build", "build").target).toBe("${{ inputs.target }}");
  });

  it("keeps a separate build cache per target", () => {
    const build = step("build", "build");
    for (const ref of [build["cache-from"], build["cache-to"]]) {
      expect(ref).toContain("inputs.target");
    }
  });
});
