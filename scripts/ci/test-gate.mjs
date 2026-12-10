// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Whether a workflow's test jobs can skip their work and still report their
// required checks as passed. The local action .github/actions/test-gate runs
// it; .github/workflows/CONTEXT.md, "CI", says how build.yml and
// app-playwright.yml gate on it. Two reasons skip:
//
// - The change is documentation only (docs-only.mjs), on a pull request or in
//   the merge queue.
// - In the merge queue only: the queue's commit has exactly the content of the
//   queued pull request's head, and this workflow's newest `pull_request` run at
//   that head tested exactly that content. A `pull_request` run tests the head
//   merged with its base as it was then, which is the head's own tree only when
//   the merge added nothing. That run records it: its `Test gate` job runs a
//   step, "Tested the head's own tree", only when the merge's tree is the
//   head's. The queue reuses the run when that step succeeded and every named
//   job did too. A head that never had a base commit X, whose run tested
//   head+X, is not reused even if X was reverted since. The run and its jobs
//   are read through the Actions API, not from check runs by name, which any
//   token with `checks: write` could post.
//
// The action runs this file as the target branch has it (its `gate_rev`: the
// merge's first parent on a pull request, `main` itself in the queue), not as
// the change under review or an entry queued ahead has it, so an edit to it
// takes effect only once it has merged.
//
// Anything it cannot resolve (no pull request number, a head it cannot fetch,
// no run of this workflow at the head, a job that is missing or not green, an
// API error) does not skip: the gate fails closed.
//
//   node scripts/ci/test-gate.mjs
//
// reads EVENT, PR_BASE (pull_request), QUEUE_BASE_SHA, QUEUE_HEAD_REF and
// WORKFLOW_REF (merge_group), CHECKS (newline-separated job names) and
// GITHUB_REPOSITORY from the environment, and writes `skip=` and `reason=` to
// $GITHUB_OUTPUT.

import { execFileSync } from "node:child_process";
import { appendFileSync } from "node:fs";
import { pathToFileURL } from "node:url";
import { isDocsOnly } from "./docs-only.mjs";

/** The pull request a merge-queue ref names: gh-readonly-queue/<base>/pr-<number>-<sha>. */
export function queuePrNumber(headRef) {
  const match = /(?:^|\/)pr-(\d+)-[0-9a-f]+$/.exec(headRef ?? "");
  return match ? Number(match[1]) : null;
}

/** The workflow file a `github.workflow_ref` names: owner/repo/<path>@<ref> -> <path>. */
export function workflowPath(workflowRef) {
  const [path] = (workflowRef ?? "").split("@");
  return path.split("/").slice(2).join("/");
}

/** This workflow's newest `pull_request` run in an Actions runs listing (newest first). */
export function newestRun(runs, path) {
  return runs.find((run) => run.event === "pull_request" && run.path === path) ?? null;
}

/** The job, and its step, by which a `pull_request` run records that it tested the head's own tree. */
export const EVIDENCE_JOB = "Test gate";
export const EVIDENCE_STEP = "Tested the head's own tree";

/**
 * Whether the queue may reuse the pull request's run. `run` is this workflow's
 * newest `pull_request` run at the head (or null), and `jobs` that run's jobs
 * from its latest attempt ({ name, conclusion, steps: [{ name, conclusion }] }).
 */
export function decideReuse({ queueTree, headTree, headSha, run, jobs, checks }) {
  if (!queueTree || !headTree || queueTree !== headTree) {
    return {
      skip: false,
      reason: "the queue's content differs from the pull request's head",
    };
  }
  if (!run) {
    return {
      skip: false,
      reason: `no pull_request run of this workflow at ${headSha.slice(0, 12)}`,
    };
  }
  const byName = new Map(jobs.map((job) => [job.name, job]));
  const evidence = byName
    .get(EVIDENCE_JOB)
    ?.steps?.find((step) => step.name === EVIDENCE_STEP);
  if (evidence?.conclusion !== "success") {
    return {
      skip: false,
      reason: `run ${run.id} did not test the head's own tree (it was merged with a base the head did not contain)`,
    };
  }
  const notGreen = checks.filter((name) => byName.get(name)?.conclusion !== "success");
  if (notGreen.length > 0) {
    return {
      skip: false,
      reason: `not green in run ${run.id} at ${headSha.slice(0, 12)}: ${notGreen.join(", ")}`,
    };
  }
  return {
    skip: true,
    reason: `the queue's content is the pull request's head ${headSha.slice(0, 12)}, tested green by run ${run.id}`,
  };
}

/** One line, so it can be written as a step output. */
export function oneLine(text) {
  return String(text).replace(/\s*[\r\n]+\s*/g, " ").trim();
}

function git(...args) {
  // A large diff's --name-status passes the default 1 MiB buffer; the release
  // check raises it the same way.
  return execFileSync("git", args, { encoding: "utf8", maxBuffer: 64 * 1024 * 1024 }).trim();
}

async function api(path) {
  const response = await fetch(`https://api.github.com${path}`, {
    headers: {
      authorization: `Bearer ${process.env.GH_TOKEN ?? ""}`,
      accept: "application/vnd.github+json",
      "x-github-api-version": "2022-11-28",
    },
  });
  if (!response.ok) throw new Error(`GET ${path}: ${response.status}`);
  return response.json();
}

function docsOnly(base) {
  if (!base) throw new Error("no base to diff from");
  const nameStatus = git("diff", "--name-status", "--no-renames", base, "HEAD");
  console.log(nameStatus || "(no changes)");
  return isDocsOnly(nameStatus);
}

async function queueReuse(env) {
  const number = queuePrNumber(env.QUEUE_HEAD_REF);
  if (!number) return { skip: false, reason: `no pull request in ${env.QUEUE_HEAD_REF}` };
  const repo = env.GITHUB_REPOSITORY;
  const pr = await api(`/repos/${repo}/pulls/${number}`);
  const headSha = pr.head.sha;
  git("fetch", "--no-tags", "--depth=1", "origin", headSha);
  const checks = (env.CHECKS ?? "").split("\n").map((c) => c.trim()).filter(Boolean);
  if (checks.length === 0) return { skip: false, reason: "no checks named to reuse" };
  const { workflow_runs: runs } = await api(
    `/repos/${repo}/actions/runs?event=pull_request&head_sha=${headSha}&per_page=100`,
  );
  const run = newestRun(runs, workflowPath(env.WORKFLOW_REF));
  const jobs = run
    ? (await api(`/repos/${repo}/actions/runs/${run.id}/jobs?filter=latest&per_page=100`)).jobs
    : [];
  return decideReuse({
    queueTree: git("rev-parse", "HEAD^{tree}"),
    headTree: git("rev-parse", `${headSha}^{tree}`),
    headSha,
    run,
    jobs,
    checks,
  });
}

export async function decide(env) {
  if (env.EVENT === "pull_request") {
    return docsOnly(env.PR_BASE)
      ? { skip: true, reason: "documentation only" }
      : { skip: false, reason: "not documentation only" };
  }
  if (env.EVENT === "merge_group") {
    if (docsOnly(env.QUEUE_BASE_SHA)) return { skip: true, reason: "documentation only" };
    return queueReuse(env);
  }
  return { skip: false, reason: `${env.EVENT}: everything runs` };
}

async function main() {
  let result;
  try {
    result = await decide(process.env);
  } catch (error) {
    result = { skip: false, reason: `could not decide (${error.message}); everything runs` };
  }
  result.reason = oneLine(result.reason);
  console.log(`skip=${result.skip} (${result.reason})`);
  if (process.env.GITHUB_OUTPUT) {
    appendFileSync(process.env.GITHUB_OUTPUT, `skip=${result.skip}\nreason=${result.reason}\n`);
  }
  if (process.env.GITHUB_STEP_SUMMARY) {
    appendFileSync(
      process.env.GITHUB_STEP_SUMMARY,
      `**Test gate:** ${result.skip ? "tests skipped" : "tests run"}: ${result.reason}\n`,
    );
  }
}

if (import.meta.url === pathToFileURL(process.argv[1] ?? "").href) {
  await main();
}
