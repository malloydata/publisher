#!/usr/bin/env node
// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The release-status comment: one comment per merged PR, kept up to date with
// its canary and, later, the release that includes it.
//
//   status-comment.mjs building     --prs <n,n,...> --run-url <url>
//   status-comment.mjs published    --prs <n,n,...> --package <name> --version <v> [--next <v>]
//   status-comment.mjs failed       --prs <n,n,...> --run-url <url>
//   status-comment.mjs not-shipped  --prs <n,n,...>
//   status-comment.mjs released     --prs <n,n,...> --release <tag> --release-url <url>
//
// A push can carry several PRs when the merge queue lands them together; each
// gets the same canary, which contains all of them. A canary run writes only
// the comments of the PRs its push carries, and a release only adds its
// released line, so two runs never write the same state of one comment.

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
  { name = "@malloy-publisher/server", version, next, runUrl },
) {
  switch (state) {
    case "building":
      return `⏳ Building the canary that contains this PR ([run](${runUrl})).`;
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
              "The Docker image of this commit, or of a later one, follows within the hour.",
            ]
          : []),
        ...(next
          ? [
              "",
              `Next breaking release, with pending breaks switched on: \`${next}\``,
            ]
          : []),
      ].join("\n");
    case "failed":
      return [
        `⚠️ The canary containing this PR did not publish ([run](${runUrl})). Re-running the run publishes it.`,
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
              next: option("next"),
              runUrl: option("run-url"),
            }),
          );
    await upsertComment(pr, MARKER, updated);
  }
}
