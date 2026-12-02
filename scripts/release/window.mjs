#!/usr/bin/env node
// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The scheduled steps of a breaking-release window, driven by each open `v0.N`
// milestone's due date. Run daily, and only while the RELEASE_WINDOWS
// repository variable is "true".
//
//   node scripts/release/window.mjs
//
//  - Seven days before the due date, branch `window/0.N` from main.
//  - Until the due date, keep a PR open merging main into it, with auto-merge
//    (a merge commit, so the next day's PR carries only what is new).
//  - On the due date, open the PR merging `window/0.N` into main, with
//    auto-merge; it lands through the queue like any other once approved.
//
// Each step is skipped when its result already exists, so a re-run, or a day
// on which a maintainer did a step by hand, changes nothing.

import { fileURLToPath } from "node:url";
import { enableAutoMerge, hasToken, repo, request } from "./github.mjs";

const DAY = 24 * 60 * 60 * 1000;

/** What the window for one milestone needs today. */
export function windowStep({ dueOn, today, branchExists }) {
  const days = Math.round(
    (Date.parse(dueOn.slice(0, 10)) - Date.parse(today)) / DAY,
  );
  if (days > 7) return "wait";
  if (!branchExists) return days > 0 ? "branch" : "branch-late";
  return days > 0 ? "sync" : "land";
}

async function branchSha(name) {
  try {
    return (await request("GET", `/repos/${repo()}/git/ref/heads/${name}`))
      .object.sha;
  } catch {
    return null;
  }
}

async function openPr(head, base, title, body, mergeMethod) {
  const owner = repo().split("/")[0];
  const [existing] = await request(
    "GET",
    `/repos/${repo()}/pulls?state=open&base=${base}&head=${owner}:${head}`,
  );
  if (existing) {
    console.log(
      `window: #${existing.number} already merges ${head} into ${base}`,
    );
    return;
  }
  const pr = await request("POST", `/repos/${repo()}/pulls`, {
    head,
    base,
    title,
    body,
  });
  await enableAutoMerge(pr.node_id, mergeMethod);
  console.log(`window: opened #${pr.number}, ${head} into ${base}`);
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  if (process.env.RELEASE_WINDOWS !== "true") {
    console.log(
      "window: RELEASE_WINDOWS is not on; breaking changes go to main",
    );
    process.exit(0);
  }
  if (!hasToken()) {
    console.log("window: no token; nothing to do");
    process.exit(0);
  }
  const today = new Date().toISOString().slice(0, 10);
  const milestones = await request(
    "GET",
    `/repos/${repo()}/milestones?state=open&per_page=100`,
  );
  for (const milestone of milestones) {
    const match = /^v(0\.\d+)$/.exec(milestone.title);
    if (!match || !milestone.due_on) continue;
    const line = match[1];
    const branch = `window/${line}`;
    const sha = await branchSha(branch);
    const step = windowStep({
      dueOn: milestone.due_on,
      today,
      branchExists: Boolean(sha),
    });
    console.log(
      `window: ${milestone.title} due ${milestone.due_on.slice(0, 10)}: ${step}`,
    );

    if (step === "branch" || step === "branch-late") {
      const main = await branchSha("main");
      await request("POST", `/repos/${repo()}/git/refs`, {
        ref: `refs/heads/${branch}`,
        sha: main,
      });
      console.log(`window: branched ${branch} at ${main}`);
    } else if (step === "sync") {
      const compare = await request(
        "GET",
        `/repos/${repo()}/compare/${branch}...main`,
      );
      if (compare.ahead_by > 0) {
        await openPr(
          "main",
          branch,
          `chore(window): merge main into ${branch}`,
          `Keeps ${branch} current with main until the ${line} breaking release is due.`,
          "MERGE",
        );
      }
    } else if (step === "land") {
      await openPr(
        branch,
        "main",
        `feat!: the ${line} breaking release`,
        `Lands ${branch} on main. The next release after it is ${line}.0, with this window's migration notes first.`,
        "SQUASH",
      );
    }
  }
}
