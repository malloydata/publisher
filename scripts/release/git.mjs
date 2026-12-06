// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Read the release plan's inputs from git: each line's last release (its newest
// tag), the commits since it, and the changesets those commits added.
//
// A release is a tag on a commit. Releases cut by the process before tags were
// put on main's own commits are tagged on a commit made beside main, so a
// release's base is the merge base of its tag and the commit being released,
// which for a tag on main is the tagged commit itself.

import { execFileSync } from "node:child_process";
import { parseChangeset } from "./changesets.mjs";
import { compareVersions } from "./plan.mjs";
import { prNumberOf } from "./titles.mjs";

function git(args, cwd) {
  return execFileSync("git", args, {
    cwd,
    encoding: "utf8",
    maxBuffer: 64 * 1024 * 1024,
    stdio: ["ignore", "pipe", "pipe"],
  });
}

const MARK = "\u0001";
const RELEASE_VERSION = /^\d+\.\d+\.\d+$/;
const RELEASE_BRANCH = /^release\/(\d+\.\d+)\.x$/;

/**
 * The version line a patch branch releases (`release/0.19.x` → `0.19`), or
 * null for any other name: main and `release/<major>.<minor>.x` are the only
 * branches a release comes from.
 */
export function releaseBranchLine(branch) {
  return RELEASE_BRANCH.exec(branch ?? "")?.[1] ?? null;
}

/** The remote refs a release's commit may be on: main and every patch branch. */
export function releaseRefs(cwd = process.cwd()) {
  const branches = git(
    [
      "for-each-ref",
      "--format=%(refname:lstrip=3)",
      "refs/remotes/origin/release/",
    ],
    cwd,
  )
    .split("\n")
    .filter((name) => releaseBranchLine(name));
  return ["origin/main", ...branches.map((name) => `origin/${name}`)];
}

/**
 * A line's release tags, newest first: `{ tag, version }`. Prerelease versions
 * are never tagged, and a tag that is not a plain version is ignored.
 */
export function releaseTags(line, { cwd = process.cwd() } = {}) {
  return git(["tag", "--list", `${line.tagPrefix}*`], cwd)
    .split("\n")
    .filter(Boolean)
    .map((tag) => ({ tag, version: tag.slice(line.tagPrefix.length) }))
    .filter(({ version }) => RELEASE_VERSION.test(version))
    .sort((a, b) => compareVersions(b.version, a.version));
}

/** The commit a tag or other ref names. */
export function shaOf(ref, cwd = process.cwd()) {
  return git(["rev-list", "-n", "1", ref], cwd).trim();
}

/** The commit time and full hash of a ref. */
export function commitOf(ref = "HEAD", cwd = process.cwd()) {
  const [sha, committedAt] = git(["log", "-1", "--format=%H%x09%cI", ref], cwd)
    .trim()
    .split("\t");
  return { sha, committedAt };
}

/**
 * A line's last release as seen from `ref`: its newest tag that `accept` takes,
 * the tagged commit, and the base the next release counts from. Null when the
 * line has no such tag. `accept` (every tag by default) is how a release
 * counts its notes from the last release that finished.
 */
export function lastRelease(
  line,
  { ref = "HEAD", accept = () => true, cwd = process.cwd() } = {},
) {
  for (const { tag, version } of releaseTags(line, { cwd })) {
    if (!accept(tag)) continue;
    const sha = shaOf(tag, cwd);
    let base;
    try {
      base = git(["merge-base", tag, ref], cwd).trim();
    } catch {
      continue; // no history in common with ref
    }
    return { tag, version, sha, base };
  }
  return null;
}

/**
 * The commits on `ref`'s first-parent history after `base`, oldest first, each
 * with the files it changed.
 */
export function commitsBetween(base, ref = "HEAD", cwd = process.cwd()) {
  const log = git(
    [
      "log",
      "--first-parent",
      "--no-renames",
      `--format=${MARK}%H%x09%cI%x09%s`,
      "--name-only",
      `${base}..${ref}`,
    ],
    cwd,
  );
  const commits = [];
  for (const chunk of log.split(MARK).slice(1)) {
    const [header, ...rest] = chunk.split("\n");
    const [sha, committedAt, subject] = header.split("\t");
    commits.push({
      sha,
      committedAt,
      subject,
      files: rest.map((line) => line.trim()).filter(Boolean),
    });
  }
  return commits.reverse();
}

/**
 * The changesets added after `base` on `ref`'s first-parent history, as they
 * read at `ref`, each with the PR whose commit added it. One added and then
 * deleted before `ref` is gone; one added before `base` was released already,
 * whatever edits it had since.
 */
export function changesetsBetween(base, ref = "HEAD", cwd = process.cwd()) {
  const log = git(
    [
      "log",
      "--first-parent",
      "--no-renames",
      "--diff-filter=A",
      `--format=${MARK}%s`,
      "--name-only",
      `${base}..${ref}`,
      "--",
      ".changeset/",
    ],
    cwd,
  );
  const added = new Map();
  for (const chunk of log.split(MARK).slice(1)) {
    const [subject, ...files] = chunk.split("\n");
    for (const file of files.map((f) => f.trim()).filter(Boolean)) {
      if (/^\.changeset\/[^/]+\.md$/.test(file) && !/readme\.md$/i.test(file)) {
        added.set(file, prNumberOf(subject));
      }
    }
  }
  const changesets = [];
  for (const [file, pr] of [...added].sort(([a], [b]) => a.localeCompare(b))) {
    let text;
    try {
      text = git(["show", `${ref}:${file}`], cwd);
    } catch {
      continue;
    }
    changesets.push({
      file,
      id: file.replace(/^\.changeset\//, "").replace(/\.md$/, ""),
      pr,
      ...parseChangeset(text, file),
    });
  }
  return changesets;
}

/** Whether `sha` is on `ref`'s history. */
export function isAncestor(sha, ref = "HEAD", cwd = process.cwd()) {
  try {
    git(["merge-base", "--is-ancestor", sha, ref], cwd);
    return true;
  } catch {
    return false;
  }
}

/** The release tags on one commit. */
export function tagsAt(sha, cwd = process.cwd()) {
  return git(["tag", "--points-at", sha], cwd).split("\n").filter(Boolean);
}

/**
 * The PRs a push carries: the PR number of every first-parent commit after
 * `before` up to `after`. A merge queue may land several PRs in one push. When
 * `before` is not an ancestor (a new branch), only `after` is read.
 */
export function prsInPush(before, after, cwd = process.cwd()) {
  let range = [`-1`, after];
  if (before && !/^0+$/.test(before)) {
    try {
      git(["merge-base", "--is-ancestor", before, after], cwd);
      range = [`${before}..${after}`];
    } catch {
      // not an ancestor, or not fetched
    }
  }
  return git(["log", "--first-parent", "--format=%s", ...range], cwd)
    .split("\n")
    .filter(Boolean)
    .map(prNumberOf)
    .filter((pr) => pr !== null)
    .reverse();
}
