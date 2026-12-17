// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The upgrade guide: what each change in a release asks of whoever has to act.
//
// A changeset carries its change's part of the guide in a final `## Upgrading`
// section, one `### <audience>` heading per group of readers. The release
// gathers every part into one guide, at the top of its notes, so no PR edits a
// shared file. RELEASING.md, "Landing a breaking change", is the prose.
//
//   ## Upgrading
//
//   ### API clients and hosts
//
//   | Situation | Before | After | What to do |
//   | --- | --- | --- | --- |
//   | `GET …/old` | answered 200 | answers 404 | Call `GET …/new` |
//
//   ### Check before you upgrade
//
//   - Search your client for `…/old`.
//
// `Before` and `After` are written as those words: the release names the
// versions, which a PR cannot know.

/** The line that starts a changeset's part of the guide. */
export const UPGRADING = "## Upgrading";

const TABLE = ["Situation", "Before", "After", "What to do"];

/** The guide's sections, in order. A section without `header` is prose. */
export const AUDIENCES = [
  { name: "Package authors", header: TABLE },
  { name: "API clients and hosts", header: TABLE },
  { name: "Operators", header: TABLE },
  { name: "Metrics", header: ["Metric", "After", "What to do"] },
  { name: "Check before you upgrade" },
];

/** The cells of a markdown table row; a `\|` stays inside its cell. */
function cells(line) {
  const inner = line.trim().replace(/^\|/, "").replace(/\|$/, "");
  return inner.split(/(?<!\\)\|/).map((cell) => cell.trim());
}

const SEPARATOR = /^\|?(\s*:?-+:?\s*\|)+\s*:?-*:?\s*$/;

function tableRows(lines, audience, where) {
  const text = lines.filter((line) => line.trim());
  const expected = `| ${audience.header.join(" | ")} |`;
  if (text.length < 3) {
    throw new Error(
      `${where}: "### ${audience.name}" holds no table. Write a header row \`${expected}\`, a separator row, then one row per change.`,
    );
  }
  const [head, separator, ...rows] = text;
  const got = cells(head);
  if (
    got.length !== audience.header.length ||
    got.some((cell, i) => cell !== audience.header[i])
  ) {
    throw new Error(
      `${where}: "### ${audience.name}" has the header \`${head.trim()}\`; expected \`${expected}\`. Write Before and After as those words: the release names the versions.`,
    );
  }
  if (!SEPARATOR.test(separator.trim())) {
    throw new Error(
      `${where}: "### ${audience.name}" needs a separator row (\`| --- | … |\`) under its header.`,
    );
  }
  for (const row of rows) {
    if (!row.trim().startsWith("|")) {
      throw new Error(
        `${where}: "### ${audience.name}" holds text that is not a table row: "${row.trim()}". Put prose in the note above "${UPGRADING}", or under "### Check before you upgrade".`,
      );
    }
    if (cells(row).length !== audience.header.length) {
      throw new Error(
        `${where}: a row under "### ${audience.name}" has ${cells(row).length} cells; expected ${audience.header.length}, as \`${expected}\`. Escape a | inside a cell as \\|.`,
      );
    }
  }
  return rows.map((row) => row.trim());
}

/**
 * Parse a changeset's `## Upgrading` section, the lines after that heading.
 * Returns { audience name → rows (a table) or text (prose) }. Throws with a
 * message naming the file and what to write instead.
 */
export function parseUpgrade(text, where = "changeset") {
  const sections = {};
  let current = null;
  const lines = [];
  const close = () => {
    if (!current) return;
    if (current.header) {
      sections[current.name] = tableRows(lines, current, where);
    } else {
      const prose = lines.join("\n").trim();
      if (!prose) {
        throw new Error(
          `${where}: "### ${current.name}" is empty. Write what to check, or remove the heading.`,
        );
      }
      sections[current.name] = prose;
    }
    lines.length = 0;
  };
  for (const line of text.split(/\r?\n/)) {
    const heading = /^###\s+(.*?)\s*$/.exec(line);
    if (heading) {
      close();
      current = AUDIENCES.find((a) => a.name === heading[1]);
      if (!current) {
        throw new Error(
          `${where}: "${UPGRADING}" has the heading "### ${heading[1]}"; use one of ${AUDIENCES.map((a) => `"### ${a.name}"`).join(", ")}.`,
        );
      }
      if (sections[current.name]) {
        throw new Error(
          `${where}: "### ${current.name}" appears twice under "${UPGRADING}"; put its rows under one heading.`,
        );
      }
      continue;
    }
    if (/^#{1,2}\s/.test(line)) {
      throw new Error(
        `${where}: "${line.trim()}" follows "${UPGRADING}", which must be the last section of the changeset (before any Covers line).`,
      );
    }
    if (!current) {
      if (line.trim()) {
        throw new Error(
          `${where}: "${UPGRADING}" holds text before its first "### <audience>" heading: "${line.trim()}".`,
        );
      }
      continue;
    }
    lines.push(line);
  }
  close();
  if (!Object.keys(sections).length) {
    throw new Error(
      `${where}: "${UPGRADING}" has no "### <audience>" section; remove the heading, or add one of ${AUDIENCES.map((a) => `"### ${a.name}"`).join(", ")}.`,
    );
  }
  return sections;
}

/**
 * The labels of the Before and After columns: `0.26.x` and `0.27.0` for a
 * minor, the exact previous version for a patch.
 */
export function versionLabels(previous, version) {
  const [major, minor] = version.split(".");
  const [pMajor, pMinor] = previous.split(".");
  const before =
    major === pMajor && minor === pMinor ? previous : `${pMajor}.${pMinor}.x`;
  return { before, after: version };
}

/**
 * The guide for a release, as a section of its notes, or "" when no changeset
 * in it has an `## Upgrading` section.
 *
 * @param changesets  the release's changesets, in notes order, each with
 *                    `upgrade` as parseChangeset returns it, or null
 */
export function renderUpgradeGuide({ version, previous, changesets }) {
  const parts = changesets.map((c) => c.upgrade?.sections).filter(Boolean);
  if (!parts.length) return "";
  const { before, after } = versionLabels(previous, version);
  const label = (cell) =>
    cell === "Before" ? before : cell === "After" ? after : cell;

  const out = [
    `### Upgrading to ${version}`,
    "",
    `What changes from ${before}, by who has to act. Each change's own note, below, has the detail.`,
    "",
  ];
  for (const audience of AUDIENCES) {
    const found = parts.map((p) => p[audience.name]).filter(Boolean);
    if (!found.length) continue;
    out.push(`#### ${audience.name}`, "");
    if (audience.header) {
      out.push(
        `| ${audience.header.map(label).join(" | ")} |`,
        `| ${audience.header.map(() => "---").join(" | ")} |`,
        ...found.flat(),
        "",
      );
    } else {
      out.push(found.join("\n\n"), "");
    }
  }
  return out.join("\n");
}
