#!/usr/bin/env node
// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Write the release's notes into each package it publishes, as CHANGELOG.md.
//
//   node scripts/release/package-notes.mjs --plan <plan.json> --notes <notes.md>
//
// The repository keeps no changelog: a release's notes live on its GitHub
// Release. A package's tarball still carries the notes of the release that
// published it, with a link to every other, for anyone reading node_modules.

import { readFileSync, writeFileSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { DIRS } from "./paths.mjs";

/** A package's CHANGELOG.md for one release. */
export function packageChangelog({ version, date, notes, repoUrl }) {
  return [
    "# Changelog",
    "",
    `## ${version} — ${date}`,
    "",
    notes.trim(),
    "",
    `Every release's notes: ${repoUrl}/releases`,
    "",
  ].join("\n");
}

function option(name) {
  const index = process.argv.indexOf(`--${name}`);
  return index === -1 ? undefined : process.argv[index + 1];
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const plan = JSON.parse(readFileSync(option("plan"), "utf8"));
  const notes = readFileSync(option("notes"), "utf8");
  const repoUrl = `https://github.com/${process.env.GITHUB_REPOSITORY ?? "malloydata/publisher"}`;
  const date = new Date().toISOString().slice(0, 10);
  for (const release of plan.releases) {
    for (const name of release.packages) {
      const file = path.join(DIRS[name], "CHANGELOG.md");
      writeFileSync(
        file,
        packageChangelog({ version: release.version, date, notes, repoUrl }),
      );
      console.log(`wrote ${file}`);
    }
  }
}
