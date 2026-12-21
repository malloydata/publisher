// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The one definition of every branch name and comment the release gate reads
// (docs/release-process.md). Each format lives here once, with the check of
// who may post it; merge-when-green.mjs, branch-watch.mjs and the quarantine
// scripts import it, and a drift spec (markers.spec.ts) fails when another
// file under scripts/ defines its own.
//
//   RELEASE_BRANCH, releaseMinor(ref)      release/<minor>, minor x.y or x.y.z
//   SYNC_BRANCH, syncBranch(ref)           sync/<minor>-<main sha10>, a sync of main into release/<minor>
//   newestMarker, markerAtHead             <!-- review|security-review: pass|fail @<sha>[ tier: t][ checks: a=pass,...] -->
//   passMarkerShas                         the full shas a PR's pass markers name (a review carried across a rebase)
//   formatMarker                           the same, written
//   maintainerStatement, maintainerLine    Maintainer review (YYYY-MM-DD): approved at head <sha10>
//                                          Maintainer read (YYYY-MM-DD): read at head <sha10>
//   exceptionLogged                        a named exception in docs/process-decisions.md's Exceptions log
//   SECURITY_REVIEW_LINE, approvesQuarantine   Security-review: approved (a backstop quarantine)
//   markerAuthorTrusted                    whose comment counts
//
// Who counts: with the agent Apps on (PUBLISHER_AGENT_IDENTITY=apps), the
// reviewer App's bot or a maintainer by user id (identities.mjs,
// trustedMarkerAuthor). Off, today's rule for each format, which its caller
// passes (a member with write access for gate markers, the named accounts for
// the quarantine line).

import { appsOn, isMaintainer, trustedMarkerAuthor } from "./identities.mjs";

// ---- Branches --------------------------------------------------------------

/** A release branch: `release/<minor>`, the minor `x.y` or a patch line `x.y.z`. */
export const RELEASE_BRANCH = /^release\/(\d+\.\d+(?:\.\d+)?)$/;

/**
 * A sync of `main` into a release branch: `sync/<minor>-<first 10 of main's
 * sha>`, one branch per sync so two never collide. The name alone exempts
 * nothing: merge-when-green.mjs checks the head merges that sha and compares it with a clean merge.
 */
export const SYNC_BRANCH = /^sync\/(\d+\.\d+(?:\.\d+)?)-([0-9a-f]{10})$/;

/** The minor a release branch carries, or null. */
export const releaseMinor = (ref) =>
  String(ref ?? "").match(RELEASE_BRANCH)?.[1] ?? null;

/** `{ minor, sha }` of a sync branch's name, or null. */
export function syncBranch(ref) {
  const m = String(ref ?? "").match(SYNC_BRANCH);
  return m ? { minor: m[1], sha: m[2] } : null;
}

/** The sync branch for `minor` at `main`'s `sha`. */
export const syncBranchName = (minor, sha) =>
  `sync/${minor}-${String(sha).slice(0, 10)}`;

// ---- Authors ---------------------------------------------------------------

/** Comment and review authors whose markers count, with the Apps off. */
export const MEMBERS = new Set(["OWNER", "MEMBER", "COLLABORATOR"]);

const login = (s) =>
  String(s ?? "")
    .replace(/^@/, "")
    .toLowerCase();

/**
 * Whether a comment's author may post a gate marker. Apps on: the reviewer
 * App's bot or a maintainer by user id. Off: a member (author association)
 * that `canWrite` accepts.
 */
export function markerAuthorTrusted({
  author,
  authorAssociation,
  canWrite = () => true,
  env = process.env,
}) {
  if (appsOn(env)) return trustedMarkerAuthor(author);
  return MEMBERS.has(authorAssociation) && canWrite(login(author?.login));
}

// ---- Gate markers ----------------------------------------------------------

/** The gate marker kinds. */
export const MARKER_KINDS = ["review", "security-review"];

/** A gate marker, written: `<!-- <kind>: <verdict> @<sha>[ tier: <t>][ checks: a=pass,...] -->`. */
export function formatMarker({ kind, verdict = "pass", sha, tier, checks }) {
  const list = checks?.length
    ? ` checks: ${checks.map((c) => (c.includes("=") ? c : `${c}=pass`)).join(",")}`
    : "";
  return `<!-- ${kind}: ${verdict} @${sha}${tier ? ` tier: ${tier}` : ""}${list} -->`;
}

/**
 * The newest marker of `kind` naming `head`, not hidden, by a trusted author
 * (markerAuthorTrusted): `{ verdict, tier?, checks, results, named }` (named:
 * the sha as the marker wrote it), or null.
 * Anything that looks like a marker of the kind and names the head (7 or
 * more characters of it) counts, whatever surrounds the sha; one that is not
 * exactly a pass reads as a fail, so a malformed fail never leaves an earlier
 * pass standing. That covers a near miss of the form too: a space before the
 * colon, no `@`, a sha under 10 characters, no closing `-->`, a verdict like
 * `pass-ish`. With the agent Apps on, an edited comment counts for nothing:
 * the identity GitHub shows is the comment's first author, not its editor.
 */
export function newestMarker({
  kind,
  head,
  comments,
  canWrite = () => true,
  env = process.env,
}) {
  if (!MARKER_KINDS.includes(kind)) throw new Error(`unknown marker kind ${kind}`);
  const loose = new RegExp(
    `<!--\\s*${kind}\\s*:?\\s*([^\\s@]*)\\s*@?\\s*([0-9a-f]{7,40})(?![0-9a-f])([\\s\\S]*?)(?:-->|$)`,
    "gi",
  );
  const strict = new RegExp(
    `^<!--\\s*${kind}:\\s*(pass)\\s*@([0-9a-f]{10,40})(?![0-9a-f])([\\s\\S]*?)-->$`,
  );
  const item = "[^\\s,=]+=[a-z]+";
  const checksRe = new RegExp(
    `^\\s*(?:tier:\\s*(low|medium|high)\\s*)?(?:checks:\\s*(${item}(?:\\s*,\\s*${item})*)\\s*)?$`,
  );
  let found = null;
  for (const c of comments ?? []) {
    if (c.isMinimized) continue;
    if (appsOn(env) && (c.lastEditedAt || c.editor)) continue;
    if (
      !markerAuthorTrusted({
        author: c.author,
        authorAssociation: c.authorAssociation,
        canWrite,
        env,
      })
    )
      continue;
    for (const near of String(c.body ?? "").matchAll(loose)) {
      if (!head.startsWith(near[2].toLowerCase())) continue;
      const m = near[0].match(strict);
      const rest = m?.[3].match(checksRe);
      const verdict = m && rest ? "pass" : "fail";
      const results = Object.fromEntries(
        (rest?.[2] ?? "")
          .split(",")
          .map((x) => x.trim())
          .filter(Boolean)
          .map((x) => {
            const at = x.lastIndexOf("=");
            return [x.slice(0, at), x.slice(at + 1)];
          }),
      );
      found = {
        verdict,
        ...(rest?.[1] ? { tier: rest[1] } : {}),
        checks: Object.keys(results),
        results,
        // The sha as written, so a caller can insist on the full head.
        named: near[2].toLowerCase(),
      };
    }
  }
  return found;
}

/**
 * The full shas the pass markers of `kind` in `comments` name, newest first,
 * each once; a marker naming a prefix names none. Who posted them is not
 * checked here: newestMarker decides each one.
 */
export function passMarkerShas({ kind, comments }) {
  if (!MARKER_KINDS.includes(kind)) throw new Error(`unknown marker kind ${kind}`);
  const re = new RegExp(`<!--\\s*${kind}:\\s*pass\\s*@([0-9a-f]{40})(?![0-9a-f])`, "gi");
  const named = [];
  for (const c of comments ?? []) {
    if (c.isMinimized) continue;
    for (const m of String(c.body ?? "").matchAll(re)) named.push(m[1].toLowerCase());
  }
  return [...new Set(named.reverse())];
}

/** Whether the newest marker of `kind` naming `head` says pass. */
export function markerAtHead(opts) {
  return newestMarker(opts)?.verdict === "pass";
}

// ---- Maintainer statements -------------------------------------------------

/**
 * The maintainer's statements, one grammar with a verb per kind:
 * "Maintainer review (YYYY-MM-DD): approved at head <sha10>" (an approval)
 * and "Maintainer read (YYYY-MM-DD): read at head <sha10>" (a recorded read).
 * Only a comment's first line counts, exactly.
 */
const MAINTAINER_VERB = { review: "approved", read: "read" };
const MAINTAINER_LINE =
  /^Maintainer (review|read) \((\d{4}-\d{2}-\d{2})\): (approved|read) at head ([0-9a-f]{10})$/;

/** A maintainer statement, written. */
export const maintainerLine = (kind, date, sha) =>
  `Maintainer ${kind} (${date}): ${MAINTAINER_VERB[kind]} at head ${String(sha).slice(0, 10)}`;

/** `{ kind, date, sha }` of a comment's first line, or null. */
export function maintainerStatement(body) {
  const first = String(body ?? "").split(/\r?\n/)[0].trim();
  const m = first.match(MAINTAINER_LINE);
  if (!m || MAINTAINER_VERB[m[1]] !== m[3]) return null;
  return { kind: m[1], date: m[2], sha: m[4] };
}

/**
 * Whether a comment holds the maintainer's `kind` statement at `head` from
 * one of `people` (logins). With the Apps on, the author must also be a
 * maintainer by user id (identities.mjs).
 */
export function maintainerSaid({ comment, kind, head, people, env = process.env }) {
  const s = maintainerStatement(comment.body);
  if (!s || s.kind !== kind || s.sha !== head.slice(0, 10)) return false;
  if (!people.has(login(comment.author?.login))) return false;
  return appsOn(env) ? isMaintainer(comment.author) : true;
}

// ---- Named exceptions ------------------------------------------------------

/**
 * Whether the "Exceptions log" section of docs/process-decisions.md has a
 * line naming pull request `pr` (`#<pr>`).
 */
export function exceptionLogged(text, pr) {
  const lines = String(text ?? "").split(/\r?\n/);
  const start = lines.findIndex((l) => /^##\s+Exceptions log\b/i.test(l));
  if (start < 0) return false;
  const named = new RegExp(`#${pr}(?!\\d)`);
  for (const line of lines.slice(start + 1)) {
    if (/^##\s/.test(line)) break;
    if (named.test(line)) return true;
  }
  return false;
}

// ---- Quarantine security review --------------------------------------------

/** The line a security reviewer comments to approve a backstop quarantine. */
export const SECURITY_REVIEW_LINE = "Security-review: approved";

/** Whether a comment body holds the quarantine approval line, exactly, on a line of its own. */
export const approvesQuarantine = (body) =>
  String(body ?? "")
    .split(/\r?\n/)
    .some((line) => line.trim() === SECURITY_REVIEW_LINE);

/**
 * Whether `user` (a REST user) may approve a quarantine: with the Apps on,
 * the reviewer App's bot or a maintainer by id; off, one of `reviewers`.
 */
export function quarantineReviewerTrusted(user, reviewers, env = process.env) {
  if (appsOn(env)) return trustedMarkerAuthor(user);
  return reviewers.includes(user?.login);
}
