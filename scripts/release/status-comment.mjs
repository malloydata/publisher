#!/usr/bin/env node
// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The release-status comment: one comment per merged PR, kept up to date with
// the release that includes it, and its canary when a maintainer builds one.
//
//   status-comment.mjs queued       --prs <n,n,...>
//   status-comment.mjs published    --prs <n,n,...> --package <name> --version <v>
//   status-comment.mjs failed       --prs <n,n,...> --run-url <url>
//   status-comment.mjs not-shipped  --prs <n,n,...>
//   status-comment.mjs released     --prs <n,n,...> --release <tag> --release-url <url>
//
// A push writes `queued` (or `not-shipped`) on the PRs it carries; an on-demand
// canary then writes `published` (or `failed`) on every shipping PR since the
// canary before it, and a release only adds its released line.

import { fileURLToPath } from "node:url";
import { readComment, upsertComment } from "./github.mjs";

export const MARKER = "<!-- publisher-release-status -->";

function option(name) {
  const index = process.argv.indexOf(`--${name}`);
  return index === -1 ? undefined : process.argv[index + 1];
}

/** The canary part of the comment for a state. */
export function canaryText(
  state,
  { name = "@malloy-publisher/server", version, runUrl },
) {
  switch (state) {
    case "queued":
      return "⏳ The next release contains this PR. A canary of `main` is built on demand.";
    case "published":
      return [
        `📦 Canary: \`${version}\``,
        "",
        "```",
        `npm i ${name}@${version}`,
        "```",
        ...(name === "@malloy-publisher/server"
          ? [
              "",
              `The Docker image \`ms2data/malloy-publisher:${version}\` is built in the same run.`,
            ]
          : []),
      ].join("\n");
    case "failed":
      return [
        `⚠️ The canary containing this PR did not publish ([run](${runUrl})). Re-run it, or dispatch another canary.`,
        "",
        "Every canary built after this merge contains the change: `npm view @malloy-publisher/server@canary version` shows the newest.",
      ].join("\n");
    case "not-shipped":
      return "This PR changes nothing that ships, so it has no prerelease and no release entry.";
    default:
      throw new Error(`unknown state "${state}"`);
  }
}

/** Add the released line to an existing comment body, once. */
export function withReleased(body, tag, releaseUrl) {
  const line = `🚀 Released in [${tag}](${releaseUrl}).`;
  if (body?.includes(line)) return body;
  return body ? `${body}\n\n${line}` : line;
}

/** Replace the canary part of a comment, keeping any released lines. */
export function withCanary(body, text) {
  const released = (body ?? "")
    .split("\n")
    .filter((line) => line.startsWith("🚀 Released"));
  return [text, ...released].join("\n\n");
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const state = process.argv[2];
  const prs = (option("prs") ?? "").split(",").filter(Boolean).map(Number);
  if (!prs.length) {
    console.error("status-comment: no PRs, so there is nothing to comment on");
    process.exit(0);
  }
  for (const pr of prs) {
    const body = await readComment(pr, MARKER);
    const updated =
      state === "released"
        ? withReleased(body, option("release"), option("release-url"))
        : withCanary(
            body,
            canaryText(state, {
              name: option("package"),
              version: option("version"),
              runUrl: option("run-url"),
            }),
          );
    await upsertComment(pr, MARKER, updated);
  }
}
