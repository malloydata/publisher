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
//   queued pull request's head, and every named check succeeded on that head.
//   The trees match only when the pull request already had the latest `main`,
//   its head has not moved, and nothing is queued ahead of it, so the pull
//   request's run tested this very content. (The base only moves forward: the
//   base it was tested on is contained in the head, so that run tested the
//   head's tree.)
//
// The action runs this file as the base has it, not as the change under review
// has it, so an edit to it takes effect only once it has merged.
//
// Anything it cannot resolve (no pull request number, a head it cannot fetch,
// a check that is missing or not green, an API error) does not skip: the gate
// fails closed.
//
//   node scripts/ci/test-gate.mjs
//
// reads EVENT, PR_BASE (pull_request), QUEUE_BASE_SHA and QUEUE_HEAD_REF
// (merge_group), CHECKS (newline-separated) and GITHUB_REPOSITORY from the
// environment, and writes `skip=` and `reason=` to $GITHUB_OUTPUT.

import { execFileSync } from "node:child_process";
import { appendFileSync } from "node:fs";
import { pathToFileURL } from "node:url";
import { isDocsOnly } from "./docs-only.mjs";

/** The pull request a merge-queue ref names: gh-readonly-queue/<base>/pr-<number>-<sha>. */
export function queuePrNumber(headRef) {
  const match = /(?:^|\/)pr-(\d+)-[0-9a-f]+$/.exec(headRef ?? "");
  return match ? Number(match[1]) : null;
}

/**
 * Whether the queue may reuse the pull request's run. `runs` is the check runs
 * on the pull request's head ({ name, status, conclusion }); a name that ran
 * more than once counts by its latest run, which the API lists first.
 */
export function decideReuse({ queueTree, headTree, headSha, runs, checks }) {
  if (!queueTree || !headTree || queueTree !== headTree) {
    return {
      skip: false,
      reason: "the queue's content differs from the pull request's head",
    };
  }
  const latest = new Map();
  for (const run of runs) if (!latest.has(run.name)) latest.set(run.name, run);
  const notGreen = checks.filter((name) => latest.get(name)?.conclusion !== "success");
  if (notGreen.length > 0) {
    return {
      skip: false,
      reason: `not green on the pull request's head ${headSha.slice(0, 12)}: ${notGreen.join(", ")}`,
    };
  }
  return {
    skip: true,
    reason: `the queue's content is the pull request's head ${headSha.slice(0, 12)}, where ${checks.join(", ")} passed`,
  };
}

function git(...args) {
  return execFileSync("git", args, { encoding: "utf8" }).trim();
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
  const { check_runs: runs } = await api(
    `/repos/${repo}/commits/${headSha}/check-runs?per_page=100&filter=latest`,
  );
  return decideReuse({
    queueTree: git("rev-parse", "HEAD^{tree}"),
    headTree: git("rev-parse", `${headSha}^{tree}`),
    headSha,
    runs,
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
