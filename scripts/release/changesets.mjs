// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Read the changeset files in `.changeset/`.
//
// A changeset is YAML front matter naming packages and bump levels, then the
// release note: its first line is the title, the rest the narrative. A final
// line `Covers #1234` says the note describes that earlier PR, and replaces the
// entry that PR would otherwise get from its title. A last section headed
// `## Upgrading` is the change's part of the upgrade guide (upgrade-guide.mjs),
// kept out of the note.
//
// The front matter is parsed here rather than with Changesets' own reader so
// that the Release check and the version script need no install; the shape is
// the one Changesets writes, `"<package>": <level>` per line.

import { readdirSync, readFileSync } from "node:fs";
import path from "node:path";
import { parseUpgrade, UPGRADING } from "./upgrade-guide.mjs";

export const LEVELS = ["patch", "minor", "major"];

const FRONT = /^---\r?\n([\s\S]*?)\r?\n---\r?\n?([\s\S]*)$/;
const RELEASE = /^\s*["']?(@?[a-z0-9][\w./-]*)["']?\s*:\s*(\w+)\s*$/i;
const COVERS = /^covers\s+#(\d+)\s*$/i;

/**
 * Parse one changeset's text. Throws with a message naming the file when it is
 * not a changeset.
 */
export function parseChangeset(text, file = "changeset") {
  const match = FRONT.exec(text);
  if (!match) {
    throw new Error(`${file}: no front matter between --- lines`);
  }
  const releases = [];
  for (const line of match[1].split(/\r?\n/)) {
    if (!line.trim()) continue;
    const release = RELEASE.exec(line);
    if (!release) {
      throw new Error(`${file}: cannot read front matter line "${line}"`);
    }
    releases.push({ name: release[1], level: release[2] });
  }
  if (releases.length === 0) {
    throw new Error(`${file}: names no package`);
  }

  const lines = match[2].replace(/\s+$/, "").split(/\r?\n/);
  let covers = null;
  const last = lines.length
    ? COVERS.exec(lines[lines.length - 1].trim())
    : null;
  if (last) {
    covers = Number(last[1]);
    lines.pop();
  }
  while (lines.length && !lines[0].trim()) lines.shift();
  const title = (lines.shift() ?? "").trim();
  if (!title) {
    throw new Error(`${file}: has no title line`);
  }
  let upgrade = null;
  const at = lines.findIndex((line) => line.trim() === UPGRADING);
  if (at !== -1) {
    const text = lines.splice(at).slice(1).join("\n").trim();
    upgrade = { text, sections: parseUpgrade(text, file) };
  }
  const note = lines.join("\n").trim();
  return { releases, title, note, covers, upgrade };
}

/** The changeset files in a directory, read and parsed, by file name. */
export function readChangesets(dir) {
  let names;
  try {
    names = readdirSync(dir);
  } catch {
    return [];
  }
  return names
    .filter(
      (name) => name.endsWith(".md") && name.toLowerCase() !== "readme.md",
    )
    .sort()
    .map((name) => ({
      file: path.join(dir, name),
      id: name.replace(/\.md$/, ""),
      ...parseChangeset(readFileSync(path.join(dir, name), "utf8"), name),
    }));
}

/** Render a changeset file, the inverse of parseChangeset. */
export function formatChangeset({
  releases,
  title,
  note = "",
  covers = null,
  upgrade = null,
}) {
  const front = releases
    .map(({ name, level }) => `"${name}": ${level}`)
    .join("\n");
  const guide = upgrade ? `${UPGRADING}\n\n${upgrade.text}` : "";
  const body = [title, note, guide].filter(Boolean).join("\n\n");
  const tail = covers ? `\n\nCovers #${covers}` : "";
  return `---\n${front}\n---\n\n${body}${tail}\n`;
}
