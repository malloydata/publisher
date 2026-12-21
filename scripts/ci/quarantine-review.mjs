// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The flake quarantine's security backstop, run by the `Release` check on
// every pull request and merge-queue entry. A file the PR adds to
// packages/server/tests/quarantine.json that directly imports a security-path
// module (flake-security.mjs, backstopReason) needs a comment or review on the
// PR, from a SECURITY_REVIEWERS account, holding the line
// `Security-review: approved`. Without it the check fails. In the merge queue
// it reads the comments afresh, so an approval posted after the last push
// counts there.
//
//   node scripts/ci/quarantine-review.mjs --base <sha> --pr <number>

import { spawnSync } from "node:child_process";
import { join } from "node:path";
import { parseArgs } from "node:util";
import { repo } from "../release/github.mjs";
import { backstopReason } from "./flake-security.mjs";
import {
  paginate,
  QUARANTINE_REPO_PATH,
  REPO_ROOT,
  SECURITY_REVIEW_LINE,
  SECURITY_REVIEWERS,
} from "./flake.mjs";
import { QUARANTINE_FILE, readQuarantine } from "./quarantine.mjs";

/** The quarantined paths at `base`, or none when the list did not exist there. */
export function basePaths(base, root = REPO_ROOT) {
  const out = spawnSync("git", ["show", `${base}:${QUARANTINE_REPO_PATH}`], {
    cwd: root,
    encoding: "utf8",
  });
  if (out.status !== 0) return new Set();
  return new Set(JSON.parse(out.stdout).files.map((f) => f.path));
}

/** The files this PR adds to the list that need a security review, with why. */
export function needingReview(files, before, root = REPO_ROOT) {
  return files
    .filter((f) => !before.has(f.path))
    .map((f) => ({
      path: f.path,
      reason: backstopReason(`packages/server/${f.path}`, root),
    }))
    .filter((f) => f.reason);
}

/** Whether a comment or review body from a reviewer approves. */
export function approves(items, reviewers = SECURITY_REVIEWERS) {
  return items.some(
    (c) =>
      reviewers.includes(c.user?.login) &&
      (c.body ?? "")
        .split(/\r?\n/)
        .some((line) => line.trim() === SECURITY_REVIEW_LINE),
  );
}

if (import.meta.main) {
  try {
    const { values } = parseArgs({
      options: { base: { type: "string" }, pr: { type: "string" } },
    });
    if (!values.base || !/^\d+$/.test(values.pr ?? "")) {
      throw new Error(
        "usage: quarantine-review.mjs --base <sha> --pr <number>",
      );
    }
    const files = readQuarantine(
      QUARANTINE_FILE,
      join(REPO_ROOT, "packages", "server"),
    );
    const pending = needingReview(files, basePaths(values.base));
    if (pending.length === 0) {
      console.log("quarantine-review: no new entry needs a security review");
    } else {
      const R = repo();
      const items = [
        ...(await paginate(`/repos/${R}/issues/${values.pr}/comments`)),
        ...(await paginate(`/repos/${R}/pulls/${values.pr}/reviews`)),
      ];
      for (const p of pending) {
        console.log(`quarantine-review: ${p.path} ${p.reason}`);
      }
      if (!approves(items)) {
        console.error(
          `::error::A new quarantine entry imports a security-path module. It needs a comment reading "${SECURITY_REVIEW_LINE}" from a security reviewer (${SECURITY_REVIEWERS.join(", ")}) on #${values.pr}.`,
        );
        process.exit(1);
      }
      console.log("quarantine-review: approved by a security reviewer");
    }
  } catch (err) {
    console.error(`quarantine-review: ${err.message}`);
    process.exit(1);
  }
}
