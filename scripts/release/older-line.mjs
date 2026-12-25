#!/usr/bin/env node
// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// A one-time release from an older line (docs/release-process.md, "Maintenance
// patches for a held version"): one named commit, off main, on a file's say-so.
//
//   node scripts/release/older-line.mjs gate --commit <full sha>
//        whether the release gates may test this commit; prints upgrade_from=,
//        the release its upgrade gate starts from (GitHub outputs)
//
// Releases come from main, and only the current line gets them. The one way
// past that is an entry on main, docs/process-decisions/older-lines/<version>.md,
// that names the line, the version and the commit. With no entry for the
// version a dispatch names, release-candidate.mjs and release-gates.yml do what
// they always did. With one, every condition here must hold, or nothing is
// gated or released:
//
// - the commit is the head of release/<line>, and the branch's rules refuse a
//   delete, a force push and a push without a pull request;
// - the line is older than the newest release's, and the version is exactly
//   its next patch, whose previous release is in the commit's history;
// - to release: a repository admin named that version and that commit by hand,
//   every gate marked that commit passed, and its upgrade gate started from the
//   line's previous release. `skip_gates` is refused.
//
// Such a release publishes the Publisher packages alone, under the npm dist-tag
// `release-<line>`. npm's `latest` and `build`, Docker's `latest`, GitHub's
// latest release and the Docker Hub page stay as they are.

import { execFileSync } from "node:child_process";
import { appendFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { baselineOf } from "./gate-reuse.mjs";
import { releaseTags } from "./git.mjs";
import { repo, request } from "./github.mjs";
import { LINES, PUBLISHER_GROUP } from "./paths.mjs";
import { compareVersions } from "./plan.mjs";
import { DIR, olderLinePath, parseEntry } from "./process-decisions.mjs";
import { GATES, passed } from "./statuses.mjs";

const PUBLISHER_LINE = LINES.find((line) => line.id === "publisher");
const PLAIN_VERSION = /^(0|[1-9]\d*)\.(0|[1-9]\d*)\.(0|[1-9]\d*)$/;

/** The rules release/<line> must have, as GitHub names them. */
export const BRANCH_RULES = ["deletion", "non_fast_forward", "pull_request"];

const lineOfVersion = (version) => version.split(".").slice(0, 2).join(".");

/** The npm dist-tag an older line's release takes, never `latest` or `build`. */
export const distTagOf = (line) => `release-${line}`;

const git = (args, cwd) =>
  execFileSync("git", args, {
    cwd,
    encoding: "utf8",
    stdio: ["ignore", "pipe", "pipe"],
  }).trim();

/**
 * The entry for `version` at `ref`, or null when there is none. Throws when
 * the entry cannot be read as one.
 */
export function olderLineEntry(version, { ref = "origin/main", cwd } = {}) {
  if (!PLAIN_VERSION.test(version ?? "")) return null;
  const file = olderLinePath(version);
  if (!git(["ls-tree", "--name-only", ref, "--", file], cwd)) return null;
  return parseEntry(
    "older-lines",
    `${version}.md`,
    git(["show", `${ref}:${file}`], cwd),
  );
}

/** The entry at `ref` that names `commit`, or null. Two are refused. */
export function entryForCommit(commit, { ref = "origin/main", cwd } = {}) {
  const versions = git(
    ["ls-tree", "--name-only", ref, "--", `${DIR}/older-lines/`],
    cwd,
  )
    .split("\n")
    .map((file) => /([^/]+)\.md$/.exec(file)?.[1])
    .filter((version) => PLAIN_VERSION.test(version ?? ""));
  const named = versions
    .map((version) => olderLineEntry(version, { ref, cwd }))
    .filter((entry) => entry?.commit === commit);
  if (named.length > 1) {
    throw new Error(
      `${commit} is named by ${named.map((e) => e.name).join(" and ")}; one entry names one release`,
    );
  }
  return named[0] ?? null;
}

/**
 * What git and GitHub say of `entry`: the head of release/<line>, the types of
 * the rules on it, every Publisher version tagged, the line's previous release
 * and whether it is on the commit's first-parent line.
 */
export async function olderLineFacts(entry, { cwd, call = request } = {}) {
  const branch = `release/${entry.line}`;
  let branchHead = null;
  try {
    branchHead = git(
      ["rev-parse", "--verify", `refs/remotes/origin/${branch}`],
      cwd,
    );
  } catch {
    // No such branch: branchHead stays null, which is refused.
  }
  const rules = await call(
    "GET",
    `/repos/${repo()}/rules/branches/${encodeURIComponent(branch)}`,
  );
  const tagged = releaseTags(PUBLISHER_LINE, { cwd }).map((t) => t.version);
  const previous = previousOf(entry, tagged);
  let previousOnLine = false;
  if (branchHead && previous) {
    const sha = git(["rev-list", "-n", "1", `refs/tags/v${previous}`], cwd);
    previousOnLine = git(["rev-list", "--first-parent", branchHead], cwd)
      .split("\n")
      .includes(sha);
  }
  return {
    branchHead,
    rules: (rules ?? []).map((rule) => rule.type),
    tagged,
    previous,
    previousOnLine,
  };
}

/** The newest release of the entry's line before its version, or null. */
function previousOf({ line, version }, tagged) {
  return (
    tagged
      .filter((v) => lineOfVersion(v) === line && v !== version)
      .sort(compareVersions)
      .at(-1) ?? null
  );
}

/** Why the gates may not test `commit` on `entry`'s say-so: none may be left. */
export function gateProblems(entry, commit, facts) {
  const { line, version } = entry;
  const branch = `release/${line}`;
  const problems = [];
  if (commit !== entry.commit) {
    problems.push(`${entry.name} names commit ${entry.commit}, not ${commit}`);
  }
  if (facts.branchHead !== entry.commit) {
    problems.push(
      `${entry.commit} is not the head of ${branch} (${facts.branchHead ?? "no such branch"})`,
    );
  }
  const missing = BRANCH_RULES.filter((rule) => !facts.rules.includes(rule));
  if (missing.length) {
    problems.push(`${branch} is not protected: no ${missing.join(", ")} rule`);
  }
  const newest = [...facts.tagged].sort(compareVersions).at(-1);
  if (
    !newest ||
    compareVersions(`${line}.0`, `${lineOfVersion(newest)}.0`) >= 0
  ) {
    problems.push(`${line} is not older than the current line (v${newest})`);
  }
  const { previous } = facts;
  const next = previous
    ? `${line}.${Number(previous.split(".")[2]) + 1}`
    : null;
  if (version !== next) {
    problems.push(
      `${version} is not the next patch of ${line}${next ? `, which is ${next}` : ", which has no release"}`,
    );
  } else if (!facts.previousOnLine) {
    problems.push(`v${previous} is not on ${branch}'s first-parent line`);
  }
  return problems;
}

/**
 * Why `entry` may not be released: gateProblems, and the dispatch and the
 * marks. `marks` is the commit's newest trusted status per context.
 * `resuming` is a release of this version already tagged and not finished,
 * whose own tag and GitHub Release are not in its way.
 */
export function releaseProblems(
  entry,
  {
    commit,
    permission,
    skipGates = false,
    marks,
    facts,
    releases = [],
    onNpm = () => false,
    resuming = false,
  },
) {
  const { version } = entry;
  if (permission !== "admin") {
    return [
      `a release from an older line is for repository admins, not ${permission}`,
    ];
  }
  if (!commit) {
    return [`${version} is an older line's: name its commit too, in full`];
  }
  const problems = gateProblems(entry, commit, facts);
  if (skipGates) {
    problems.push("skip_gates does not apply to a release from an older line");
  }
  if (!passed(marks, GATES)) {
    problems.push(
      `${entry.commit} does not carry a passing ${GATES.join(", ")}`,
    );
  } else {
    const from = baselineOf(marks.get("publisher/upgrade").description);
    if (from !== facts.previous) {
      problems.push(
        `its publisher/upgrade mark is from ${from ?? "no named release"}, not from ${facts.previous}`,
      );
    }
  }
  if (!resuming) {
    if (facts.tagged.includes(version))
      problems.push(`v${version} is already a tag`);
    if (releases.includes(`v${version}`))
      problems.push(`v${version} is already a GitHub Release`);
    for (const name of PUBLISHER_GROUP) {
      if (onNpm(name, version)) problems.push(`${name}@${version} is on npm`);
    }
  }
  return problems;
}

function option(name) {
  const index = process.argv.indexOf(`--${name}`);
  return index === -1 ? undefined : process.argv[index + 1];
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const commit = option("commit");
  if (process.argv[2] !== "gate" || !/^[0-9a-f]{40}$/.test(commit ?? "")) {
    console.error("usage: older-line.mjs gate --commit <full sha>");
    process.exit(1);
  }
  const entry = entryForCommit(commit);
  if (!entry) {
    console.error(`no entry in ${DIR}/older-lines on main names ${commit}`);
    process.exit(1);
  }
  const facts = await olderLineFacts(entry);
  const problems = gateProblems(entry, commit, facts);
  if (problems.length) {
    for (const problem of problems) {
      console.error(`::error title=Older line::${problem}`);
    }
    process.exit(1);
  }
  const line = `upgrade_from=${facts.previous}`;
  console.log(line);
  if (process.env.GITHUB_OUTPUT) {
    appendFileSync(process.env.GITHUB_OUTPUT, `${line}\n`);
  }
}
