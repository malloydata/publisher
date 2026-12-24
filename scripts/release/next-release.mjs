#!/usr/bin/env node
// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// What releasing a commit would publish: each line's next version, its tags,
// and the notes.
//
//   node scripts/release/next-release.mjs [--ref <sha>] [--out <dir>] [--version <x.y.z>]
//
// Each line (Publisher, skills, the scaffolder) counts its notes from its last
// finished release: the shipped PRs since it decide its level, and a line with
// none is not released. Its version goes past its newest tag, finished or not,
// so a version a run tagged and then abandoned is never reused, and that
// version's changes are in the next release's notes. The scaffolder pins the
// Publisher version, so it is released with every Publisher release.
//
// --version plans the Publisher line at an admin's chosen version, as the
// release workflow's `version` input does (unchecked here: this only plans).
// Writes plan.json and notes.md to --out, or prints the plan. Which commit a
// release takes is release-candidate.mjs's decision; this plans any commit.

import { execFileSync } from "node:child_process";
import { mkdirSync, writeFileSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import {
  changesetsBetween,
  commitOf,
  commitsBetween,
  isAncestor,
  lastRelease,
  releaseTags,
} from "./git.mjs";
import { authorsOf, repo } from "./github.mjs";
import { DIRS, LINES } from "./paths.mjs";
import {
  bumpVersion,
  compareVersions,
  maxLevel,
  planRelease,
  renderNotes,
} from "./plan.mjs";

const PUBLISHER_LINE = LINES.find((line) => line.id === "publisher");

function touches(entry, line) {
  return (
    [...entry.packages].some((name) => line.packages.includes(name)) ||
    entry.changesets.some((c) =>
      c.releases.some(({ name }) => line.packages.includes(name)),
    )
  );
}

/**
 * Plan the release of `ref`.
 *
 * @param fallbackVersion  name → the version a line with no tag yet counts
 *                         from (its npm `latest`); its commits count from the
 *                         Publisher line's last release.
 * @param finished         tag → whether its release finished (has a published
 *                         GitHub Release). Notes count from the last finished
 *                         release; the version goes past the newest tag.
 * @param version          an admin's chosen Publisher version, which replaces
 *                         the computed one (checked by overrideProblems
 *                         first). The other lines keep their own rules, and
 *                         the notes are unchanged: a breaking change is still
 *                         listed as one.
 * @param olderLine        an older line's one-time release (older-line.mjs) of
 *                         exactly this Publisher version. Only tags in `ref`'s
 *                         history count, only the Publisher line is released,
 *                         and anything but that line's next patch is refused.
 */
export function nextRelease({
  ref = "HEAD",
  cwd = process.cwd(),
  fallbackVersion = () => {
    throw new Error("no fallback version");
  },
  finished = () => true,
  version: chosen = null,
  olderLine = null,
} = {}) {
  const { sha, committedAt } = commitOf(ref, cwd);
  // From an older line, a newer line's tag is no release of this history.
  const seen = (tag) => !olderLine || isAncestor(tag, ref, cwd);
  const accept = (tag) => finished(tag) && seen(tag);
  const anchor = lastRelease(PUBLISHER_LINE, { ref, accept, cwd });
  if (!anchor) throw new Error("no Publisher release to count from");

  const lines = LINES.map((line) => {
    const last = (line === PUBLISHER_LINE
      ? anchor
      : lastRelease(line, { ref, accept, cwd })) ?? {
      tag: null,
      version: fallbackVersion(line.packages[0]),
      sha: null,
      base: anchor.base,
    };
    // The newest tag, finished or not: the version goes past it.
    const newest = lastRelease(line, { ref, accept: seen, cwd });
    const abandoned =
      newest &&
      newest.tag !== last.tag &&
      compareVersions(newest.version, last.version) > 0
        ? newest
        : null;
    const { entries, levels } = planRelease({
      commits: commitsBetween(last.base, ref, cwd),
      changesets: changesetsBetween(last.base, ref, cwd),
    });
    let level;
    for (const name of line.packages) level = maxLevel(level, levels.get(name));
    return {
      line,
      last,
      abandoned,
      level: level ?? null,
      entries: entries.filter((entry) => touches(entry, line)),
    };
  });

  const publisher = lines.find((l) => l.line === PUBLISHER_LINE);
  const scaffolder = lines.find((l) => l.line.id === "scaffolder");
  if (olderLine) {
    // The skills and the scaffolder have one line each, whose newest release
    // is the current one's: an older line publishes neither.
    const others = lines.filter((l) => l !== publisher && l.level);
    if (others.length) {
      throw new Error(
        `an older line releases the Publisher packages alone, and this one changes ${others.map((l) => l.line.id).join(", ")}`,
      );
    }
    if (publisher.level !== "patch") {
      throw new Error(
        `an older line releases a patch, and this one is ${publisher.level ? `a ${publisher.level}` : "empty"}`,
      );
    }
  } else if (publisher.level && scaffolder && !scaffolder.level) {
    scaffolder.level = "patch";
  }
  for (const l of lines) {
    if (l.level === "major") {
      throw new Error(
        `${l.line.id} would be a major release; while Publisher is pre-1.0 a breaking change is a minor`,
      );
    }
    // From the last finished release, at the level of everything since it,
    // then past any version a tag already claims: after an abandoned v0.20.0,
    // a fix is v0.20.1, not a second minor.
    let version = l.level ? bumpVersion(l.last.version, l.level) : null;
    const taken = new Set(releaseTags(l.line, { cwd }).map((t) => t.version));
    while (version && taken.has(version)) {
      version = bumpVersion(version, "patch");
    }
    l.version = version;
  }
  if (olderLine && publisher.version !== olderLine) {
    throw new Error(
      `this commit's next patch is ${publisher.version}, not ${olderLine}`,
    );
  }
  let override = null;
  if (chosen) {
    if (!publisher.version) {
      throw new Error(
        `the Publisher line ships nothing new, so there is no release to number ${chosen}`,
      );
    }
    override = { computed: publisher.version, version: chosen };
    publisher.version = chosen;
  }
  return { sha, committedAt, anchor, lines, override };
}

const PLAIN_VERSION = /^(0|[1-9]\d*)\.(0|[1-9]\d*)\.(0|[1-9]\d*)$/;

/**
 * The problems with numbering the next Publisher release `version`, by hand.
 * Fails closed: the version must be a plain major.minor.patch, chosen by a
 * repository admin, above npm's `latest` of every Publisher package and above
 * every Publisher tag (finished or not), and not yet claimed by a tag, a
 * GitHub Release or an npm version.
 *
 * @param permission  the dispatcher's repository permission
 * @param latest      package → its npm `latest`
 * @param onNpm       (package, version) → whether npm has that version
 * @param tags        the Publisher line's tag versions
 * @param releases    the GitHub Releases' tag names
 */
export function overrideProblems({
  version,
  permission,
  latest = {},
  onNpm = () => false,
  tags = [],
  releases = [],
}) {
  if (permission !== "admin") {
    return [`a version override is for repository admins, not ${permission}`];
  }
  if (!PLAIN_VERSION.test(version ?? "")) {
    return [`"${version}" is not a plain major.minor.patch version`];
  }
  const problems = [];
  for (const [name, current] of Object.entries(latest)) {
    if (compareVersions(version, current) <= 0) {
      problems.push(`${version} is not above ${name}'s npm latest ${current}`);
    }
  }
  const newest = [...tags].sort(compareVersions).at(-1);
  if (newest && compareVersions(version, newest) <= 0) {
    problems.push(
      `${version} is not above the newest Publisher tag v${newest}`,
    );
  }
  const tag = `${PUBLISHER_LINE.tagPrefix}${version}`;
  if (tags.includes(version)) problems.push(`${tag} is already a tag`);
  if (releases.includes(tag))
    problems.push(`${tag} is already a GitHub Release`);
  for (const name of PUBLISHER_LINE.packages) {
    if (onNpm(name, version)) problems.push(`${name}@${version} is on npm`);
  }
  return problems;
}

/**
 * The plan for a release: what is released, at which versions and tags, the
 * version of every package in play (a package not released keeps its last
 * version, which its dependents' published ranges name), the notes and the
 * PRs they credit.
 */
export function releasePlan(next, { repoUrl, authors = new Map() }) {
  const released = next.lines.filter((l) => l.version);
  const versions = {};
  for (const l of next.lines) {
    const version = released.includes(l) ? l.version : l.last.version;
    for (const name of l.line.packages) versions[name] = version;
  }

  const entries = [];
  const seen = new Set();
  for (const l of released) {
    for (const entry of l.entries) {
      const key = entry.sha ?? entry.changesets.map((c) => c.id).join(",");
      if (seen.has(key)) continue;
      seen.add(key);
      entries.push({
        ...entry,
        author: entry.author ?? authors.get(entry.pr) ?? null,
      });
    }
  }
  const [primary, ...others] = released;
  const abandoned = released
    .filter((l) => l.abandoned)
    .map((l) => l.abandoned.tag);
  const unreleasedNote = abandoned.length
    ? `Includes the changes of ${abandoned.join(", ")}, tagged but not released.\n\n`
    : "";
  const notes = primary
    ? unreleasedNote +
      renderNotes({
        entries,
        also: others.map((l) => ({
          name: l.line.packages.length > 1 ? "Publisher" : l.line.packages[0],
          version: l.version,
        })),
        repoUrl,
      })
    : "";
  return {
    sha: next.sha,
    override: next.override ?? null,
    abandoned,
    committedAt: next.committedAt,
    releases: released.map((l) => ({
      line: l.line.id,
      version: l.version,
      tag: `${l.line.tagPrefix}${l.version}`,
      previous: l.last.tag,
      level: l.level,
      packages: l.line.packages,
    })),
    primary: primary
      ? {
          line: primary.line.id,
          version: primary.version,
          tag: `${primary.line.tagPrefix}${primary.version}`,
        }
      : null,
    versions,
    dirs: released.flatMap((l) => l.line.packages.map((name) => DIRS[name])),
    prs: [...new Set(entries.map((e) => e.pr).filter(Boolean))],
    notes,
  };
}

/** Write a plan's plan.json and notes.md to a directory. */
export function writePlan(out, plan) {
  mkdirSync(out, { recursive: true });
  writeFileSync(
    path.join(out, "plan.json"),
    `${JSON.stringify(plan, null, 2)}\n`,
  );
  writeFileSync(path.join(out, "notes.md"), plan.notes ?? "");
}

/** npm's `latest` of a package, for a line not tagged yet. */
export function npmLatest(name) {
  return execFileSync("npm", ["view", name, "dist-tags.latest"], {
    encoding: "utf8",
  }).trim();
}

/** Plan `ref` with authors read from GitHub, ready to write or publish. */
export async function planWithAuthors(next, options = {}) {
  const prs = next.lines.flatMap((l) => l.entries.map((e) => e.pr));
  return releasePlan(next, {
    repoUrl: `https://github.com/${repo()}`,
    authors: await authorsOf(prs.filter(Boolean)),
    ...options,
  });
}

function option(name, fallback) {
  const index = process.argv.indexOf(`--${name}`);
  return index === -1 ? fallback : process.argv[index + 1];
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const out = option("out", null);
  const plan = await planWithAuthors(
    nextRelease({
      ref: option("ref", "HEAD"),
      fallbackVersion: npmLatest,
      version: option("version", null),
    }),
  );
  if (out) writePlan(out, plan);
  const { notes, ...summary } = plan;
  console.log(JSON.stringify(summary, null, 2));
  if (!out) console.log(`\n${notes}`);
}
