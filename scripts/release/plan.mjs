// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// What a release contains, and how its notes read.
//
// The inputs are the commits since a line's last release (one per merged PR,
// oldest first) and the changesets those commits added. The output is one entry
// per PR that changed shipped code or carries a changeset, and the bump level
// per package: a shipped PR without a changeset is a patch, or a minor when its
// title is breaking, and its title is its entry.
//
// Nothing here touches git or the file system; git.mjs collects the inputs.

import { isShipped, packagesForPaths } from "./paths.mjs";
import {
  GROUPS,
  GROUP_HEADINGS,
  groupOf,
  levelOf,
  parseTitle,
  prNumberOf,
} from "./titles.mjs";

const RANK = { patch: 1, minor: 2, major: 3 };

/** The higher of two bump levels, either of which may be undefined. */
export function maxLevel(a, b) {
  if (!a) return b;
  if (!b) return a;
  return RANK[b] > RANK[a] ? b : a;
}

/**
 * Build the release plan.
 *
 * @param commits  [{ sha, subject, files, author? }], oldest first, since the
 *                 last release (exclusive).
 * @param changesets  [{ id, releases, title, note, covers, pr }] added in the
 *                 same range, where `pr` is the PR that added the file, when it
 *                 is known.
 */
export function planRelease({ commits, changesets }) {
  const entries = [];
  const byPr = new Map();

  for (const commit of commits) {
    const pr = prNumberOf(commit.subject);
    const title = parseTitle(commit.subject);
    const shippedFiles = commit.files.filter(isShipped);
    const packages = packagesForPaths(shippedFiles);
    const entry = {
      pr,
      sha: commit.sha,
      subject: commit.subject,
      author: commit.author ?? null,
      title,
      group: title ? groupOf(title) : "other",
      level: title ? levelOf(title) : "patch",
      packages,
      shipped: shippedFiles.length > 0,
      changesets: [],
      coveredBy: null,
    };
    entries.push(entry);
    if (pr !== null) byPr.set(pr, entry);
  }

  const levels = new Map();
  const raise = (name, level) =>
    levels.set(name, maxLevel(levels.get(name), level));

  for (const changeset of changesets) {
    const owner = changeset.covers ?? changeset.pr;
    const entry =
      owner !== null && owner !== undefined ? byPr.get(owner) : undefined;
    if (entry) {
      entry.changesets.push(changeset);
      if (changeset.covers) entry.coveredBy = changeset.pr ?? null;
    } else {
      // A changeset whose PR is not in this range (one covering a PR released
      // already, or written before the cutover) still ships as its own entry.
      entries.push({
        pr: owner ?? null,
        sha: null,
        subject: changeset.title,
        author: null,
        title: null,
        group: "other",
        level: "patch",
        packages: new Set(),
        shipped: false,
        changesets: [changeset],
        coveredBy: null,
      });
    }
    for (const { name, level } of changeset.releases) raise(name, level);
  }

  for (const entry of entries) {
    for (const changeset of entry.changesets) {
      for (const { level } of changeset.releases) {
        entry.level = maxLevel(entry.level, level);
      }
    }
    if (entry.level === "minor" || entry.level === "major")
      entry.group = "breaking";
    if (!entry.shipped) continue;
    for (const name of entry.packages) raise(name, entry.level);
  }

  const included = entries.filter((e) => e.shipped || e.changesets.length > 0);
  return { entries: included, levels };
}

/** Bump a plain `major.minor.patch` version by a level. */
export function bumpVersion(version, level) {
  const match = /^(\d+)\.(\d+)\.(\d+)$/.exec(version);
  if (!match) {
    throw new Error(`cannot bump "${version}": expected major.minor.patch`);
  }
  const [major, minor, patch] = match.slice(1).map(Number);
  if (level === "major") return `${major + 1}.0.0`;
  if (level === "minor") return `${major}.${minor + 1}.0`;
  if (level === "patch") return `${major}.${minor}.${patch + 1}`;
  throw new Error(`unknown bump level "${level}"`);
}

/**
 * Compare two versions by semver precedence: negative when `a` sorts first.
 * Numeric prerelease identifiers compare as numbers, so prereleases built by
 * prereleaseVersion sort in merge order.
 */
export function compareVersions(a, b) {
  const split = (v) => {
    const [core, pre] = v.split("+")[0].split(/-(.*)/s);
    return {
      core: core.split(".").map(Number),
      pre: pre ? pre.split(".") : [],
    };
  };
  const x = split(a);
  const y = split(b);
  for (let i = 0; i < 3; i++) {
    if (x.core[i] !== y.core[i]) return x.core[i] - y.core[i];
  }
  if (!x.pre.length || !y.pre.length) return y.pre.length - x.pre.length;
  for (let i = 0; i < Math.max(x.pre.length, y.pre.length); i++) {
    const p = x.pre[i];
    const q = y.pre[i];
    if (p === undefined) return -1;
    if (q === undefined) return 1;
    const pNum = /^\d+$/.test(p);
    const qNum = /^\d+$/.test(q);
    if (pNum && qNum) {
      if (Number(p) !== Number(q)) return Number(p) - Number(q);
    } else if (pNum !== qNum) {
      return pNum ? -1 : 1;
    } else if (p !== q) {
      return p < q ? -1 : 1;
    }
  }
  return 0;
}

/**
 * The prerelease version of a commit: the version the next release would have,
 * then the channel, the commit's merge time and its short hash. Prerelease
 * identifiers compare left to right and numerically, so builds sort in merge
 * order and below the release they lead to. The hash carries a `g` (as `git
 * describe` writes it): a hash of digits alone starting with 0 would be a
 * numeric identifier with a leading zero, which semver forbids.
 */
export function prereleaseVersion(nextVersion, channel, committedAt, sha) {
  const stamp = new Date(committedAt)
    .toISOString()
    .replace(/[-:T]/g, "")
    .slice(0, 14);
  return `${nextVersion}-${channel}.${stamp}.g${sha.slice(0, 7)}`;
}

function entryTitle(entry) {
  if (!entry.title) return entry.subject.replace(/ \(#\d+\)$/, "");
  const scope = entry.title.scope ? `**${entry.title.scope}:** ` : "";
  return `${scope}${entry.title.subject}`;
}

function credit(entry, repoUrl) {
  const parts = [];
  if (entry.pr) parts.push(`[#${entry.pr}](${repoUrl}/pull/${entry.pr})`);
  if (entry.author) parts.push(`by @${entry.author}`);
  return parts.join(" ");
}

/**
 * A release's notes: the other packages it released, its upgrade guide (as
 * renderUpgradeGuide gives it, or ""), then its entries by group. Entries with
 * a changeset get a heading and their note; the rest are one line each.
 */
export function renderNotes({ entries, also = [], repoUrl, upgrade = "" }) {
  const out = [];
  if (also.length) {
    out.push(
      `Also released: ${also.map(({ name, version }) => `\`${name}\` ${version}`).join(", ")}.`,
      "",
    );
  }
  if (upgrade) out.push(upgrade.trimEnd(), "");
  for (const group of GROUPS) {
    const inGroup = entries.filter((e) => e.group === group);
    if (!inGroup.length) continue;
    out.push(`### ${GROUP_HEADINGS[group]}`, "");
    const lines = [];
    for (const entry of inGroup) {
      if (entry.changesets.length) {
        for (const changeset of entry.changesets) {
          out.push(`#### ${changeset.title}`, "");
          if (changeset.note) out.push(changeset.note, "");
          const by = credit(entry, repoUrl);
          if (by) out.push(`(${by})`, "");
        }
      } else {
        const by = credit(entry, repoUrl);
        lines.push(`- ${entryTitle(entry)}${by ? ` (${by})` : ""}`);
      }
    }
    if (lines.length) out.push(...lines, "");
  }
  if (!out.length) out.push("No user-facing changes.", "");
  return out.join("\n");
}

/** The PR numbers a release's notes credit. */
export function prsInNotes(notes) {
  return new Set([...notes.matchAll(/\[#(\d+)\]\(/g)].map((m) => Number(m[1])));
}
