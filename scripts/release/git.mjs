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
// section 3): GitHub's "Merge pull request #N from malloydata/release/<x.y>" or
// git's "Merge branch 'release/<x.y>'" (with " into <branch>" when merged into
// a branch other than main). Its PRs are squashes on the branch's own
// first-parent line, not on main's.
const LANDING_SUBJECT =
  /^Merge (?:pull request #\d+ from malloydata\/(\S+)|branch '([^']+)'(?: into \S+)?)$/;

const succeeds = (args, cwd) => {
  try {
    git(args, cwd);
    return true;
  } catch {
    return false;
  }
};

const hasRef = (ref, cwd) =>
  succeeds(["rev-parse", "--verify", "--quiet", ref], cwd);

/**
 * The ref holding `release/<version>`'s first-parent line, fetching it when
 * the checkout lacks it, or null. The repository may delete a head branch once
 * its PR merges, so a landed release branch can be gone from origin by the
 * time its release is planned. Then the landing PR's head, `refs/pull/<pr>/head`,
 * which GitHub freezes at the merge, stands in for it, and `landingProblem`
 * accepts it only when it is exactly the merge's second parent. Reading a log
 * may therefore fetch from origin and write under `refs/remotes/origin/`.
 */
function landedBranchRef(version, pr, cwd) {
  const fetched = (from, to) =>
    hasRef(to, cwd) ||
    (succeeds(
      ["fetch", "--quiet", "--no-tags", "origin", `+${from}:${to}`],
      cwd,
    ) &&
      hasRef(to, cwd));
  const branch = `refs/remotes/origin/release/${version}`;
  if (fetched(`refs/heads/release/${version}`, branch))
    return { ref: branch, pull: false };
  const head = `refs/remotes/origin/pull/${pr}/head`;
  if (pr && fetched(`refs/pull/${pr}/head`, head))
    return { ref: head, pull: true };
  return null;
}

/**
 * Why merge `sha` of `parents` is not the landing of `release/<version>`, or
 * null when it is: its second parent is on the branch's first-parent line as
 * fetched (or, with the branch gone, is its landing PR's head exactly), is not
 * already on main, and the merge adds no content of its own.
 */
function landingProblem(sha, parents, version, pr, cwd) {
  const [main, branch] = parents;
  const found = landedBranchRef(version, pr, cwd);
  if (!found)
    return pr
      ? `release/${version} is not on origin and PR #${pr}'s head could not be fetched`
      : `origin/release/${version} is not fetched`;
  if (found.pull) {
    // A pull ref is not protected the way release/* is: anyone can open a PR,
    // so only its exact head, the commit the merge took, proves the landing.
    if (git(["rev-parse", found.ref], cwd).trim() !== branch)
      return `PR #${pr}'s head is not its second parent`;
  } else {
    const line = git(["rev-list", "--first-parent", found.ref], cwd).split(
      "\n",
    );
    if (!line.includes(branch))
      return `its second parent is not on origin/release/${version}'s first-parent line`;
  }
  if (succeeds(["merge-base", "--is-ancestor", branch, main], cwd))
    return "its second parent is already on main";
  let merged;
  try {
    merged = git(["merge-tree", "--write-tree", main, branch], cwd).split(
      "\n",
    )[0];
  } catch (error) {
    // Exit 1 is a conflict; anything else is git refusing the command, which
    // a git older than 2.38 does for --write-tree.
    if (error.status === 1) return "its parents do not merge cleanly";
    throw new Error(
      `release: cannot check ${sha} as a landing of release/${version}: \`git merge-tree --write-tree\` failed, and it needs git 2.38 or newer (${String(error.stderr ?? error.message).trim()})`,
    );
  }
  if (merged !== git(["rev-parse", `${sha}^{tree}`], cwd).trim())
    return "its tree is not the clean merge of its parents";
  return null;
}

/**
 * The range of a release-branch landing's own commits, `<merge base>..<sha>^2`,
 * or null when `sha` is not a landing. A merge whose subject names a release
 * branch but fails the landing checks is read as an ordinary commit, so its
 * own content and changesets still count, with a warning (an error under
 * RELEASE_LANDINGS=strict).
 */
function landingRange(sha, parents, subject, cwd) {
  if (parents.length !== 2) return null;
  const m = LANDING_SUBJECT.exec(subject);
  const version = m && RELEASE_BRANCH.exec(m[1] ?? m[2])?.[1];
  if (!version) return null;
  const pr = /^Merge pull request #(\d+) /.exec(subject)?.[1];
  const problem = landingProblem(sha, parents, version, pr, cwd);
  if (problem) {
    const message = `${sha} names release/${version} but is not its landing: ${problem}. It reads as one commit, not the branch's PRs.`;
    // Set on the release paths (release.yml, release-gates.yml), so a release
    // never plans from a merge it could not verify.
    if (process.env.RELEASE_LANDINGS === "strict")
      throw new Error(`release: ${message}`);
    console.warn(`release: ${message}`);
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

/** The file whose presence in a commit means that commit has the -dlt image's Dockerfile target. */
const DLT_IMAGE_FILE = "docker/dlt/publisher-dlt-supervisor";

// Removable with `dlt_image`, release.yml's skipped-when-predates and ::notice branches, and record.mjs's --dlt-image flag and `dltImage === "false"` exemption, once a Publisher release whose record has `image-dlt` is tagged.
/**
 * Whether `sha` contains the -dlt image. A fresh release stages that image only
 * for a commit that does: the workflow runs from main, but the image builds
 * from the commit, and an older one has no target to build. A sha that is not a
 * commit here throws, and so does any git failure, so a shallow clone cannot
 * read as "no image".
 */
export function hasDltImage(sha, cwd = process.cwd()) {
  try {
    git(["rev-parse", "--verify", "--quiet", `${sha}^{commit}`], cwd);
  } catch {
    throw new Error(`${sha} is not a commit in this checkout`);
  }
  return (
    git(
      ["ls-tree", "--full-tree", "--name-only", sha, "--", DLT_IMAGE_FILE],
      cwd,
    ).trim() !== ""
  );
}

/** The release tags on one commit. */
export function tagsAt(sha, cwd = process.cwd()) {
  return git(["tag", "--points-at", sha], cwd).split("\n").filter(Boolean);
}
