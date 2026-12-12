// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Conventional-commit PR titles: parse one, and say what it means for a release.
//
// The repository squash-merges, so a PR's title is the subject of its commit on
// `main`, with GitHub's ` (#1234)` appended. While Publisher is pre-1.0 the
// title decides two things: whether the change is breaking (a minor bump) or
// not (a patch), and which group of the release notes its entry goes in.

const TITLE =
  /^(?<type>[a-z]+)(?:\((?<scope>[^()]+)\))?(?<bang>!)?: (?<subject>\S.*?)(?: \(#(?<pr>\d+)\))?$/;

// The title GitHub's Revert button gives a PR: `Revert "<the reverted title>"`.
const GITHUB_REVERT = /^Revert "(?<subject>.+)"(?: \(#(?<pr>\d+)\))?$/;

/**
 * Parse a PR title or squash-commit subject, `type(scope)!: subject`. Returns
 * null when it does not have that shape. GitHub's own
 * `Revert "…"` title reads as `revert:`, a patch; a revert that breaks
 * something is retitled `revert!: …`.
 */
export function parseTitle(text) {
  const revert = GITHUB_REVERT.exec(text.trim());
  if (revert) {
    const { subject, pr } = revert.groups;
    return {
      type: "revert",
      scope: null,
      breaking: false,
      subject: `Revert "${subject}"`,
      pr: pr ? Number(pr) : null,
    };
  }
  // Any lowercase word is a type: feat, fix and perf sort into Features and
  // Fixes, and any other into Other changes (groupOf), so `skills(x): …` reads
  // as well as `docs: …`, and its `!` still counts.
  const match = TITLE.exec(text.trim());
  if (!match) return null;
  const { type, scope, bang, subject, pr } = match.groups;
  return {
    type,
    scope: scope ?? null,
    breaking: bang === "!",
    subject,
    pr: pr ? Number(pr) : null,
  };
}

/** The pull request number GitHub appended to a squash-commit subject. */
export function prNumberOf(subject) {
  const match = / \(#(\d+)\)$/.exec(subject.trim());
  return match ? Number(match[1]) : null;
}

/**
 * The Changesets bump level a title implies. Pre-1.0, a breaking change is a
 * minor and everything else a patch; Changesets' `major` would jump to 1.0.0.
 */
export function levelOf(title) {
  return title.breaking ? "minor" : "patch";
}

export const GROUPS = ["breaking", "features", "fixes", "other"];

export const GROUP_HEADINGS = {
  breaking: "Breaking changes",
  features: "Features",
  fixes: "Fixes",
  other: "Other changes",
};

/** The group of the release notes a title's entry belongs in. */
export function groupOf(title) {
  if (title.breaking) return "breaking";
  if (title.type === "feat") return "features";
  if (title.type === "fix" || title.type === "perf") return "fixes";
  return "other";
}
