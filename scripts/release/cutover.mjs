#!/usr/bin/env node
// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The one-time move from RELEASE_NOTES.md to changesets and tag releases, run
// on the cutover PR's branch right before it merges, so it sees main's last
// notes.
//
//   node scripts/release/cutover.mjs
//
//  - Each `## [Unreleased] — <title>` section becomes `.changeset/<today>-<title>.md`
//    for the Publisher packages, so the first release under the new process
//    carries the notes written for it under the old one: a patch, or a minor
//    for a section marked breaking. Each covers the PR that added the section,
//    so the note replaces that PR's title in the release notes and credits it.
//  - RELEASE_NOTES.md, without those sections, moves to
//    changelog/RELEASE_NOTES.md, the archive of every release up to the cutover.
//  - The Publisher packages' versions become the `0.0.0-dev` placeholder that
//    skills and the scaffolder already carry: a release's versions come from
//    its tags, and the build writes them.

import { execFileSync } from "node:child_process";
import { mkdirSync, readFileSync, renameSync, writeFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { formatChangeset } from "./changesets.mjs";
import { DIRS, PUBLISHER, PUBLISHER_GROUP } from "./paths.mjs";
import { prNumberOf } from "./titles.mjs";

const HEADING = /^## \[Unreleased\]\s*(?:—|-|:)\s*(.+)$/;

/** Split RELEASE_NOTES.md into its unreleased sections and the rest. */
export function splitUnreleased(text) {
  const lines = text.split("\n");
  const kept = [];
  const sections = [];
  let current = null;
  for (const line of lines) {
    if (line.startsWith("## ")) {
      const match = HEADING.exec(line);
      current = match
        ? { heading: line, title: match[1].trim(), body: [] }
        : null;
      if (current) {
        sections.push(current);
        continue;
      }
    }
    if (current) current.body.push(line);
    else kept.push(line);
  }
  return {
    sections: sections.map((s) => {
      // "(BREAKING) …" and "breaking: …" headings mark a breaking change,
      // merged when a breaking change was a minor bump; it still is one.
      const breaking = /^\(?breaking\)?:?\s+/i.exec(s.title);
      const title = breaking ? s.title.slice(breaking[0].length) : s.title;
      return {
        heading: s.heading,
        title: title[0].toUpperCase() + title.slice(1),
        note: s.body.join("\n").trim(),
        level: breaking ? "minor" : "patch",
      };
    }),
    rest: kept.join("\n"),
  };
}

function slug(title, used, date) {
  let base = title
    .toLowerCase()
    .replace(/`/g, "")
    .replace(/[^a-z0-9]+/g, "-")
    .replace(/^-|-$/g, "")
    .slice(0, 48)
    .replace(/-$/, "");
  let name = `${date}-${base}`;
  for (let i = 2; used.has(name); i++) name = `${date}-${base}-${i}`;
  used.add(name);
  return name;
}

/** The PR that added a heading to RELEASE_NOTES.md, or null. */
function prThatAdded(heading) {
  const subjects = execFileSync(
    "git",
    [
      "log",
      "--format=%s",
      "--reverse",
      `-S${heading}`,
      "--",
      "RELEASE_NOTES.md",
    ],
    { encoding: "utf8" },
  ).split("\n");
  return subjects[0] ? prNumberOf(subjects[0]) : null;
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const notes = readFileSync("RELEASE_NOTES.md", "utf8");
  const { sections, rest } = splitUnreleased(notes);
  const used = new Set();
  const today = new Date().toISOString().slice(0, 10);
  for (const section of sections) {
    const name = slug(section.title, used, today);
    writeFileSync(
      `.changeset/${name}.md`,
      formatChangeset({
        releases: [{ name: PUBLISHER, level: section.level }],
        title: section.title,
        note: section.note,
        covers: prThatAdded(section.heading),
      }),
    );
  }
  mkdirSync("changelog", { recursive: true });
  // The archive's own description of the old process goes; a line saying what
  // the file now is takes its place.
  const archived = rest.replace(
    /\n## How this file is used\n[\s\S]*?(?=\n## \[)/,
    "\nThe release notes of every release up to the move to tag releases, newest first. Later releases are on the repository's [GitHub Releases](https://github.com/malloydata/publisher/releases) page, and [RELEASING.md](../RELEASING.md) describes the process.\n",
  );
  writeFileSync("RELEASE_NOTES.md", archived);
  renameSync("RELEASE_NOTES.md", "changelog/RELEASE_NOTES.md");
  execFileSync("node", [
    "scripts/set-version.mjs",
    "0.0.0-dev",
    ...PUBLISHER_GROUP.map((name) => `${DIRS[name]}/package.json`),
  ]);
  console.log(
    `converted ${sections.length} [Unreleased] section(s) to changesets`,
  );
}
