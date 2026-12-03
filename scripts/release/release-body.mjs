#!/usr/bin/env node
// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The GitHub Release page for a release: install lines, then its notes.
//
//   node scripts/release/release-body.mjs --plan <plan.json> --notes <notes.md> --out <body.md>
//
// Prints `cut=true` or `cut=false`. GitHub refuses a body over 125,000
// characters, after npm and Docker have already published. Notes too long for
// the page are replaced by an index of their headings, and the release attaches
// the full notes as a file, so the body always fits and nothing is lost.

import { readFileSync, writeFileSync } from "node:fs";
import { fileURLToPath } from "node:url";

export const LIMIT = 125_000;
export const NOTES_FILE = "RELEASE-NOTES.md";

/** The install lines for a release's packages. */
export function installLines(releases) {
  const lines = [];
  for (const { line, version, packages } of releases) {
    if (line === "publisher") {
      lines.push(
        `npm i @malloy-publisher/server@${version}`,
        `docker pull ms2data/malloy-publisher:${version}`,
      );
    } else {
      lines.push(`npm i ${packages[0]}@${version}`);
    }
  }
  return ["```bash", ...lines, "```"].join("\n");
}

/** The page body, and whether the notes had to be cut to an index. */
export function releaseBody({ releases, notes }) {
  const install = installLines(releases);
  const full = `${install}\n\n${notes}\n`;
  if (full.length <= LIMIT) return { body: full, cut: false };

  const headings = notes
    .split("\n")
    .filter((line) => /^#{3,4} /.test(line))
    .map((line) =>
      line.startsWith("### ")
        ? `\n**${line.slice(4)}**\n`
        : `- ${line.slice(5)}`,
    );
  const lead = `This release's notes are too long for this page; they are attached below as ${NOTES_FILE}.`;
  const index = `${install}\n\n${lead} What they cover:\n${headings.join("\n")}\n`;
  return {
    body: index.length <= LIMIT ? index : `${install}\n\n${lead}\n`,
    cut: true,
  };
}

function option(name) {
  const index = process.argv.indexOf(`--${name}`);
  return index === -1 ? undefined : process.argv[index + 1];
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const plan = JSON.parse(readFileSync(option("plan"), "utf8"));
  const notes = readFileSync(option("notes"), "utf8");
  const { body, cut } = releaseBody({ releases: plan.releases, notes });
  writeFileSync(option("out"), body);
  console.log(`cut=${cut}`);
}
