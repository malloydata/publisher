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
import { repo, request } from "../release/github.mjs";
import { approvesQuarantine, quarantineReviewerTrusted } from "../release/markers.mjs";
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

/** Whether a GitHub user is an App or bot identity. */
function isBot(user) {
  return user?.type === "Bot" || /\[bot\]$/.test(user?.login ?? "");
}

/**
 * Whether a comment or review body from a reviewer approves. The PR's
 * author never approves its own PR when the author is an App or bot.
 *
 * TODO(#2933): until identities land, agents and the maintainer share one
 * account, so an agent-authored PR cannot be told apart in code; the interim
 * rule (CONTEXT.md, Flake quarantine) is that only the maintainer's own
 * session posts the approval. Once they land, require the approval from a
 * maintainer id or the reviewer identity, never the author identity.
 */
export function approves(items, author = null, reviewers = SECURITY_REVIEWERS) {
  const excluded = isBot(author) ? author.login : null;
  // The line's grammar, and who may post it (identities.mjs with the agent
  // Apps on), are markers.mjs's.
  return items.some(
    (c) =>
      quarantineReviewerTrusted(c.user, reviewers) &&
      c.user?.login !== excluded &&
      approvesQuarantine(c.body),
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
      const pull = await request("GET", `/repos/${R}/pulls/${values.pr}`);
      const items = [
        ...(await paginate(`/repos/${R}/issues/${values.pr}/comments`)),
        ...(await paginate(`/repos/${R}/pulls/${values.pr}/reviews`)),
      ];
      for (const p of pending) {
        console.log(`quarantine-review: ${p.path} ${p.reason}`);
      }
      if (!approves(items, pull.user)) {
        const rerun = `gh run rerun ${process.env.GITHUB_RUN_ID ?? "<run id>"} --failed`;
        console.error(
          `::error::A new quarantine entry imports a security-path module. It needs a comment reading "${SECURITY_REVIEW_LINE}" from a security reviewer (${SECURITY_REVIEWERS.join(", ")}) on #${values.pr}. A comment does not rerun this check: after approving, run \`${rerun}\`.`,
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
