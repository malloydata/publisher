#!/usr/bin/env node
// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// What releasing a commit would publish: each line's next version, its tags,
// and the notes.
//
//   node scripts/release/next-release.mjs [--ref <sha>] [--series 0.N] [--out <dir>]
//
// Each line (Publisher, skills, the scaffolder) counts from its own newest tag:
// the shipped PRs since it decide its level, and a line with none is not
// released. The scaffolder pins the Publisher version, so it is released with
// every Publisher release. With --series (a release/0.N.x branch) only the
// Publisher line is in play, counted from that series' newest tag.
//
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
  shaOf,
  tagsAt,
} from "./git.mjs";
import { authorsOf, repo } from "./github.mjs";
import { DIRS, LINES } from "./paths.mjs";
import { bumpVersion, maxLevel, planRelease, renderNotes } from "./plan.mjs";

const PUBLISHER_LINE = LINES.find((line) => line.id === "publisher");

/** The lines a branch releases: all of them on main, Publisher's on a series. */
export function linesFor(series) {
  return series ? [PUBLISHER_LINE] : LINES;
}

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
 * @param skipSha          tags on this commit are passed over (--resume).
 */
export function nextRelease({
  ref = "HEAD",
  series = null,
  cwd = process.cwd(),
  fallbackVersion = () => {
    throw new Error("no fallback version");
  },
  skipSha = null,
} = {}) {
  const { sha, committedAt } = commitOf(ref, cwd);
  const anchor = lastRelease(PUBLISHER_LINE, { ref, series, skipSha, cwd });
  if (!anchor) {
    throw new Error(
      `no Publisher release tag${series ? ` in ${series}` : ""} to count from`,
    );
  }

  const lines = linesFor(series).map((line) => {
    const last = (line === PUBLISHER_LINE
      ? anchor
      : lastRelease(line, { ref, skipSha, cwd })) ?? {
      tag: null,
      version: fallbackVersion(line.packages[0]),
      sha: null,
      base: anchor.base,
    };
    const { entries, levels } = planRelease({
      commits: commitsBetween(last.base, ref, cwd),
      changesets: changesetsBetween(last.base, ref, cwd),
    });
    let level;
    for (const name of line.packages) level = maxLevel(level, levels.get(name));
    return {
      line,
      last,
      level: level ?? null,
      entries: entries.filter((entry) => touches(entry, line)),
    };
  });

  const publisher = lines.find((l) => l.line === PUBLISHER_LINE);
  const scaffolder = lines.find((l) => l.line.id === "scaffolder");
  if (publisher.level && scaffolder && !scaffolder.level) {
    scaffolder.level = "patch";
  }
  for (const l of lines) {
    if (l.level === "major") {
      throw new Error(
        `${l.line.id} would be a major release; while Publisher is pre-1.0 a breaking change is a minor`,
      );
    }
    l.version = l.level ? bumpVersion(l.last.version, l.level) : null;
  }
  return { sha, committedAt, anchor, lines };
}

/**
 * A release that was tagged but not finished: the newest tag of a line whose
 * commit's release tags have no GitHub Release. Only a tag on `ref`'s own
 * history counts, so a tag on a commit the branch never held is not finished
 * for it. Null when every release is finished.
 */
export async function unfinishedRelease({
  ref = "HEAD",
  series = null,
  cwd = process.cwd(),
  hasRelease,
}) {
  for (const line of linesFor(series)) {
    const [newest] = releaseTags(line, { series, cwd });
    if (!newest) continue;
    const sha = shaOf(newest.tag, cwd);
    if (!isAncestor(sha, ref, cwd)) continue;
    const tags = tagsAt(sha, cwd).filter((tag) =>
      LINES.some((l) => tag.startsWith(l.tagPrefix)),
    );
    let finished = false;
    for (const tag of tags) {
      if (await hasRelease(tag)) finished = true;
    }
    if (!finished) return { sha, tags };
  }
  return null;
}

/**
 * The plan for a release: what is released, at which versions and tags, the
 * version of every package in play (a package not released keeps its last
 * version, which its dependents' published ranges name), the notes and the
 * PRs they credit. `tagged` (resume) maps a line id to the version its tag on
 * this commit already names.
 */
export function releasePlan(
  next,
  { repoUrl, authors = new Map(), tagged = null },
) {
  const released = next.lines.filter((l) =>
    tagged ? tagged.has(l.line.id) : l.version,
  );
  for (const l of released) {
    if (tagged) l.version = tagged.get(l.line.id);
  }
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
  const notes = primary
    ? renderNotes({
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
      series: option("series", null),
      fallbackVersion: npmLatest,
    }),
  );
  if (out) writePlan(out, plan);
  const { notes, ...summary } = plan;
  console.log(JSON.stringify(summary, null, 2));
  if (!out) console.log(`\n${notes}`);
}
