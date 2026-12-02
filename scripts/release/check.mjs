#!/usr/bin/env node
// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The `Release` check, run on every pull request and merge-queue entry.
//
//   node scripts/release/check.mjs --base <base sha or ref> --base-branch <name>
//                                  --head-branch <name> [--title <PR title>]
//
// Without --title it reads the title from the head commit's subject, which on a
// merge-queue entry is the PR's squash commit. Apart from a breaking change, it
// never asks whether a changeset exists: a missing one changes nothing about
// what ships. The repository variable RELEASE_WINDOWS, passed in the
// environment, decides where a breaking change may go: "true" holds it to a
// window/0.N branch; anything else lets it into main. The rules are
// RELEASING.md's "The Release check"; keep the two in step.

import { execFileSync } from "node:child_process";
import { fileURLToPath } from "node:url";
import { parseChangeset } from "./changesets.mjs";
import { RELEASED_PACKAGES } from "./paths.mjs";
import { readRegistry, reached } from "./pending-breaks.mjs";
import { parseTitle } from "./titles.mjs";

/**
 * Check one PR. Every input is plain data, so the rules are testable without
 * git.
 *
 * @param title        the PR title (or squash-commit subject)
 * @param baseBranch   the branch the PR merges into
 * @param headBranch   the PR's branch
 * @param files        [{ status: "A"|"M"|"D"|..., path }] changed by the PR
 * @param changesets   [{ path, text }] added or modified changeset files
 * @param registry     pending-breaks.json's entries as the PR leaves them
 * @param windows      whether breaking changes go through windows (RELEASE_WINDOWS)
 */
export function checkPullRequest({
  title,
  baseBranch,
  headBranch,
  files = [],
  changesets = [],
  registry = [],
  windows = false,
}) {
  const problems = [];
  const intoWindow = /^window\/0\.\d+$/.test(baseBranch);
  // The window's own merge into main on its due date carries every break.
  const windowLanding =
    /^window\/0\.\d+$/.test(headBranch) && baseBranch === "main";

  const parsed = parseTitle(title);
  if (!parsed) {
    problems.push(
      `The title "${title}" is not a conventional commit title: write "type(scope): subject", where type is feat, fix, perf, refactor, chore, docs, test, ci, build, style or revert, and add ! before the colon for a breaking change.`,
    );
  }

  let breakingChangeset = false;
  for (const { path, text } of changesets) {
    let changeset;
    try {
      changeset = parseChangeset(text, path);
    } catch (error) {
      problems.push(`${error.message}.`);
      continue;
    }
    for (const { name, level } of changeset.releases) {
      if (!RELEASED_PACKAGES.includes(name)) {
        problems.push(
          `${path} names "${name}", which is not a package this repository releases.`,
        );
      }
      if (level === "major") {
        problems.push(
          `${path} is "major", which would make Publisher 1.0.0. A breaking change is "minor" while Publisher is pre-1.0.`,
        );
      } else if (level === "minor") {
        // The cutover's conversion of RELEASE_NOTES.md carries the breaking
        // notes merged under the old process. Only the PR that deletes
        // RELEASE_NOTES.md can do that, so the exception ends with the file.
        const cutover =
          /^\.changeset\/unreleased-[^/]+\.md$/.test(path) &&
          files.some((f) => f.status === "D" && f.path === "RELEASE_NOTES.md");
        if (!cutover) breakingChangeset = true;
      } else if (level !== "patch") {
        problems.push(
          `${path} has level "${level}"; use patch, or minor for a breaking change.`,
        );
      }
    }
  }

  const breaking = Boolean(parsed?.breaking) || breakingChangeset;
  const intoRelease = baseBranch.startsWith("release/");
  if (breaking && (intoRelease || (windows && !intoWindow && !windowLanding))) {
    problems.push(
      intoRelease
        ? "A breaking change cannot be backported to a release branch."
        : `Breaking changes go through windows here (RELEASE_WINDOWS is on), so this merges only into a window/0.N branch, not ${baseBranch}. Until the window, land it behind an opt-in or as a deprecation and register it in pending-breaks.json.`,
    );
  }
  if (parsed?.breaking && changesets.length === 0) {
    problems.push(
      "A breaking change needs a changeset whose note is the migration step.",
    );
  }

  if (windowLanding) {
    // The window's landing makes the 0.N release; every break promised for it
    // has to be in it, or moved to a later line, before it lands.
    const line = headBranch.slice("window/".length);
    for (const entry of registry) {
      if (reached(`${line}.0`, entry.breaksIn)) {
        problems.push(
          `pending-breaks.json still promises ${entry.id} for ${entry.breaksIn}. Make the break in window/${line}, deleting the entry and its markers, or move breaksIn to a later line.`,
        );
      }
    }
  }
  return problems;
}

function git(...args) {
  return execFileSync("git", args, {
    encoding: "utf8",
    maxBuffer: 64 * 1024 * 1024,
  });
}

function option(name, fallback) {
  const index = process.argv.indexOf(`--${name}`);
  return index === -1 ? fallback : process.argv[index + 1];
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const base = option("base");
  const baseBranch = option("base-branch");
  const headBranch = option("head-branch", "");
  const title =
    option("title") ?? git("log", "-1", "--format=%s", "HEAD").trim();

  const files = git("diff", "--no-renames", "--name-status", `${base}...HEAD`)
    .split("\n")
    .filter(Boolean)
    .map((line) => {
      const [status, path] = line.split("\t");
      return { status: status[0], path };
    });
  const changesets = files
    .filter(
      ({ status, path }) =>
        status !== "D" &&
        /^\.changeset\/[^/]+\.md$/.test(path) &&
        !/README\.md$/i.test(path),
    )
    .map(({ path }) => ({ path, text: git("show", `HEAD:${path}`) }));
  let registry = [];
  try {
    registry = readRegistry("pending-breaks.json");
  } catch (error) {
    if (error.code !== "ENOENT") throw error;
  }

  const problems = checkPullRequest({
    title,
    baseBranch,
    headBranch,
    files,
    changesets,
    registry,
    windows: process.env.RELEASE_WINDOWS === "true",
  });
  for (const problem of problems)
    console.log(`::error title=Release check::${problem}`);
  if (problems.length) process.exit(1);
  console.log("Release check passed.");
}
