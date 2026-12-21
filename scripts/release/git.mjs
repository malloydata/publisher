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
import process from "node:process";
import { parseChangeset } from "./changesets.mjs";
import { RELEASE_BRANCH } from "./markers.mjs";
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

// A release branch lands on main as a merge commit (docs/release-process.md,
// section 3): GitHub's "Merge pull request #N from <owner>/release/<x.y>" or
// git's "Merge branch 'release/<x.y>'". Its PRs are squashes on the branch's own
// first-parent line, not on main's.
const MERGE_SUBJECT =
  /^Merge (?:pull request #\d+ from [^/\s]+\/(\S+)|branch '([^']+)'(?: into \S+)?)$/;

/**
 * Whether `tip` is on the release branch for `version`, so a merge whose subject
 * names that branch really landed it: `tip` is an ancestor of (or is) the
 * branch's tip as fetched, `origin/release/<version>`, or, once the branch is
 * gone, `tag`, the tag its release made.
 */
function onReleaseBranch(tip, version, tag, cwd) {
  return [`refs/remotes/origin/release/${version}`, `refs/tags/${tag}`].some(
    (ref) => {
      try {
        git(["merge-base", "--is-ancestor", tip, ref], cwd);
        return true;
      } catch {
        return false; // not an ancestor, or no such ref
      }
    },
  );
}

/**
 * The range of a release-branch landing's own commits, `<merge base>..<sha>^2`,
 * or null when `sha` with these parents and subject is not a landing. A merge
 * whose subject names a release branch but whose second parent is not on it
 * is read as an ordinary commit, with a warning.
 */
function landingRange(sha, parents, subject, cwd) {
  if (parents.length !== 2) return null;
  const m = MERGE_SUBJECT.exec(subject);
  const version = m && RELEASE_BRANCH.exec(m[1] ?? m[2])?.[1];
  if (!version) return null;
  const tag = `v${/^\d+\.\d+$/.test(version) ? `${version}.0` : version}`;
  if (!onReleaseBranch(parents[1], version, tag, cwd)) {
    console.warn(
      `release: ${sha} names release/${version} but its second parent is not on origin/release/${version} or tag ${tag}; its PRs are not read from the branch`,
    );
    return null;
  }
  const base = git(["merge-base", parents[0], parents[1]], cwd).trim();
  return `${base}..${parents[1]}`;
}

/**
 * The commits of `git log --first-parent <args> <range>`, oldest first, each
 * `{ sha, parents, committedAt, subject, rest }` with `rest` the lines after
 * its header. A release-branch landing is replaced by the commits on the
 * branch's first-parent line, read the same way with `onBranch` (no merges, so
 * a sync merge of main, whose patches are on main's own line, is skipped).
 */
function firstParentLog(args, range, cwd, onBranch = [], landings = true) {
  const log = git(
    [
      "log",
      "--first-parent",
      ...onBranch,
      `--format=${MARK}%H%x09%P%x09%cI%x09%s`,
      ...args.before,
      range,
      ...args.after,
    ],
    cwd,
  );
  const commits = [];
  for (const chunk of log.split(MARK).slice(1).reverse()) {
    const [header, ...rest] = chunk.split("\n");
    const [sha, parents, committedAt, subject] = header.split("\t");
    const parentList = parents.split(" ").filter(Boolean);
    const branch = landings && landingRange(sha, parentList, subject, cwd);
    if (branch) {
      commits.push(...firstParentLog(args, branch, cwd, ["--no-merges"]));
    } else {
      commits.push({ sha, parents: parentList, committedAt, subject, rest });
    }
  }
  return commits;
}

/**
 * The commits on `ref`'s first-parent history after `base`, oldest first, each
 * with the files it changed. A release branch's landing reads as the branch's
 * own commits; with `landings: false` it reads as the landing commit itself,
 * which is what the release gates mark and a release takes.
 */
export function commitsBetween(
  base,
  ref = "HEAD",
  cwd = process.cwd(),
  { landings = true } = {},
) {
  return firstParentLog(
    { before: ["--no-renames", "--name-only"], after: [] },
    `${base}..${ref}`,
    cwd,
    [],
    landings,
  ).map(({ sha, committedAt, subject, rest }) => ({
    sha,
    committedAt,
    subject,
    files: rest.map((line) => line.trim()).filter(Boolean),
  }));
}

/**
 * The changesets added after `base` on `ref`'s first-parent history, as they
 * read at `ref`, each with the PR whose commit added it. One added and then
 * deleted before `ref` is gone; one added before `base` was released already,
 * whatever edits it had since. A release branch's landing reads as the
 * branch's own commits.
 */
export function changesetsBetween(base, ref = "HEAD", cwd = process.cwd()) {
  const commits = firstParentLog(
    {
      before: ["--no-renames", "--diff-filter=A", "--name-only"],
      after: ["--", ".changeset/"],
    },
    `${base}..${ref}`,
    cwd,
  );
  const added = new Map();
  // Newest first, so the oldest commit that added a file names its PR, as
  // when this read git log's own order.
  for (const { subject, rest: files } of commits.reverse()) {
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
  let limit = ["-1"];
  let range = after;
  if (before && !/^0+$/.test(before)) {
    try {
      git(["merge-base", "--is-ancestor", before, after], cwd);
      limit = [];
      range = `${before}..${after}`;
    } catch {
      // not an ancestor, or not fetched
    }
  }
  return firstParentLog({ before: limit, after: [] }, range, cwd)
    .map(({ subject }) => prNumberOf(subject))
    .filter((pr) => pr !== null);
}
