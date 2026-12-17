#!/usr/bin/env node
// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The `Release` check, run on every pull request and merge-queue entry.
//
//   node scripts/release/check.mjs --base <base sha or ref> [--title <PR title>]
//
// Without --title it reads the title from the head commit's subject, which on a
// merge-queue entry is the PR's squash commit. Apart from a breaking change, it
// never asks whether a changeset exists: a missing one changes nothing about
// what ships. It also refuses an edit to an upgrade guide the release builds.
// The rules are RELEASING.md's "The Release check"; keep the two in step.

import { execFileSync } from "node:child_process";
import { fileURLToPath } from "node:url";
import { parseChangeset } from "./changesets.mjs";
import { UPGRADING } from "./upgrade-guide.mjs";
import { RELEASED_PACKAGES } from "./paths.mjs";
import { parseTitle } from "./titles.mjs";

/**
 * A warning for a title the release cannot sort, or null. Such a title still
 * releases, as a patch under Other changes, so the check passes with it.
 */
export function titleWarning(title) {
  if (parseTitle(title)) return null;
  return `The title "${title}" is not a conventional commit title, so the release lists it under Other changes, as a patch. Write "type(scope): subject" (feat, fix, perf, refactor, docs, …), with ! before the colon for a breaking change.`;
}

/**
 * The upgrade guides kept in docs/ as history. Every later guide is built from
 * changesets when its release is cut (upgrade-guide.mjs), so no PR writes one.
 */
export const FROZEN_GUIDES = ["0.23", "0.24", "0.25", "0.26"].map(
  (v) => `docs/upgrading-to-${v}.md`,
);

const GUIDE = /^docs\/upgrading-to-[^/]+\.md$/;

/**
 * A warning for a breaking PR whose changesets add nothing to the upgrade
 * guide, or null. It still passes: the note alone may say all there is.
 */
export function upgradeWarning({ title, changesets = [] }) {
  if (!parseTitle(title)?.breaking || !changesets.length) return null;
  if (changesets.some(({ text }) => text.includes(`\n${UPGRADING}`))) {
    return null;
  }
  return `This breaking change adds no row to the upgrade guide. Add a "${UPGRADING}" section at the end of its changeset, with a "### <audience>" table row for each reader who has to act. RELEASING.md, "Landing a breaking change", shows the format.`;
}

/**
 * Check one PR. Every input is plain data, so the rules are testable without
 * git.
 *
 * @param title        the PR title (or squash-commit subject)
 * @param changesets   [{ path, text, baseText? }] added or modified changeset
 *                     files; `baseText` is a modified file's text at the base
 * @param files        [{ status, path }] every file the PR adds (A), modifies
 *                     (M) or deletes (D)
 */
export function checkPullRequest({ title, changesets = [], files = [] }) {
  const problems = [];

  for (const { status, path } of files) {
    if (status === "D" || !GUIDE.test(path) || FROZEN_GUIDES.includes(path)) {
      continue;
    }
    problems.push(
      `${path} is not edited by hand: the release builds each upgrade guide from its changesets and puts it at the top of its notes. Move this text into this PR's changeset, under a final "${UPGRADING}" section, one "### <audience>" table row per change (RELEASING.md, "Landing a breaking change"), and drop the edit to ${path}.`,
    );
  }

  const parsed = parseTitle(title);

  for (const { path, text, baseText } of changesets) {
    let changeset;
    try {
      changeset = parseChangeset(text, path);
    } catch (error) {
      problems.push(`${error.message}.`);
      continue;
    }
    // A changeset belongs to the PR that added it, so a later PR may edit a
    // breaking one (its wording, its upgrade rows) without a ! of its own; it
    // may not make one breaking.
    const minorAtBase = new Set();
    try {
      for (const { name, level } of parseChangeset(baseText ?? "").releases) {
        if (level === "minor") minorAtBase.add(name);
      }
    } catch {
      // Added here, or unreadable at the base: every minor is this PR's.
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
      } else if (
        level === "minor" &&
        !parsed?.breaking &&
        !minorAtBase.has(name)
      ) {
        // Changesets' own tool calls minor a feature; here it is a breaking
        // release, which a ^0.N range never takes.
        problems.push(
          `${path} is "minor", which here means breaking: a feature or a fix is "patch". If the change is breaking, add ! to the title.`,
        );
      } else if (level !== "patch" && level !== "minor") {
        problems.push(
          `${path} has level "${level}"; use patch, or minor for a breaking change.`,
        );
      }
    }
  }

  if (parsed?.breaking && changesets.length === 0) {
    problems.push(
      "A breaking change needs a changeset whose note is the migration step.",
    );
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
    .map(({ status, path }) => ({
      path,
      text: git("show", `HEAD:${path}`),
      baseText: status === "M" ? git("show", `${base}:${path}`) : undefined,
    }));
  for (const warning of [
    titleWarning(title),
    upgradeWarning({ title, changesets }),
  ].filter(Boolean)) {
    console.log(`::warning title=Release check::${warning}`);
  }
  const problems = checkPullRequest({ title, changesets, files });
  for (const problem of problems)
    console.log(`::error title=Release check::${problem}`);
  if (problems.length) process.exit(1);
  console.log("Release check passed.");
}
