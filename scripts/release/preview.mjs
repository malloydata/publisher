#!/usr/bin/env node
// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The "Next release" issue: what the next release from main would publish,
// rewritten on every push to main and after every release. A `hold-release`
// label on it holds the daily release.
//
//   node scripts/release/preview.mjs update --plan <plan.json> --notes <notes.md>
//   node scripts/release/preview.mjs held      prints held=true or held=false
//
// It is an issue rather than a PR because nothing about it merges: a release is
// a tag on a commit already on main. The workflow's GITHUB_TOKEN writes it.

import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { hasToken, repo, request } from "./github.mjs";

export const LABEL = "release-preview";
export const HOLD = "hold-release";
export const MARKER = "<!-- publisher-release-preview -->";
const TITLE = "Next release";
// GitHub refuses an issue body over 65,536 characters.
const LIMIT = 60_000;

/** The issue body for a plan. */
export function previewBody(plan, notes) {
  const sha = plan.sha.slice(0, 7);
  const lead = [
    MARKER,
    `What the next release publishes, as of \`main\` at ${sha}. This issue is rewritten on every push to main.`,
    "",
    `The release runs daily at 07:00 UTC and tags the newest commit that passed macOS, Windows and the main-thread check. Add the \`${HOLD}\` label to this issue to hold it; remove the label to let the next run release.`,
    "",
  ];
  if (!plan.releases.length) {
    return [
      ...lead,
      "Nothing that ships has merged since the last release.",
      "",
    ].join("\n");
  }
  const table = [
    "| Package | Last release | Next |",
    "| --- | --- | --- |",
    ...plan.releases.map(
      (r) =>
        `| ${r.line === "publisher" ? "Publisher" : `\`${r.packages[0]}\``} | ${r.previous ?? "—"} | **${r.version}** (${r.level}) |`,
    ),
    "",
  ];
  let body = [...lead, ...table, notes].join("\n");
  if (body.length > LIMIT) {
    const headings = notes
      .split("\n")
      .filter((line) => /^#{3,4} /.test(line))
      .map((line) =>
        line.startsWith("### ")
          ? `\n**${line.slice(4)}**\n`
          : `- ${line.slice(5)}`,
      );
    body = [
      ...lead,
      ...table,
      "The notes are too long for an issue; their headings:",
      ...headings,
    ].join("\n");
  }
  return body.slice(0, LIMIT);
}

async function findIssue() {
  const issues = await request(
    "GET",
    `/repos/${repo()}/issues?state=open&labels=${LABEL}&per_page=10`,
  );
  return (
    issues.find(
      (issue) => !issue.pull_request && issue.body?.startsWith(MARKER),
    ) ?? null
  );
}

function option(name) {
  const index = process.argv.indexOf(`--${name}`);
  return index === -1 ? undefined : process.argv[index + 1];
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const command = process.argv[2];
  if (!hasToken()) {
    console.error("preview: no token");
    process.exit(command === "held" ? 1 : 0);
  }
  if (command === "held") {
    const issue = await findIssue();
    const held = Boolean(issue?.labels.some((label) => label.name === HOLD));
    console.log(`held=${held}`);
  } else if (command === "update") {
    const plan = JSON.parse(readFileSync(option("plan"), "utf8"));
    const body = previewBody(plan, readFileSync(option("notes"), "utf8"));
    const issue = await findIssue();
    if (issue) {
      await request("PATCH", `/repos/${repo()}/issues/${issue.number}`, {
        body,
      });
      console.log(`updated #${issue.number}`);
    } else {
      try {
        await request("POST", `/repos/${repo()}/labels`, {
          name: LABEL,
          color: "ededed",
          description: "The issue showing what the next release publishes",
        });
      } catch (error) {
        if (!/: 422 /.test(error.message)) throw error; // 422: it exists
      }
      const created = await request("POST", `/repos/${repo()}/issues`, {
        title: TITLE,
        body,
        labels: [LABEL],
      });
      console.log(`created #${created.number}`);
    }
  } else {
    console.error(`preview: unknown command "${command}"`);
    process.exit(1);
  }
}
