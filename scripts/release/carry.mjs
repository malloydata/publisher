#!/usr/bin/env node
// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// A release-branch review carried across a clean rebase
// (docs/release-process.md, section 2, step 3). Everything here is read from
// git and the PR's review markers, never from a comment that says a review
// was carried: such a note is for people, and is never evidence.
//
//   carriedReview   merge-when-green.mjs's decision at a PR's head
//   verifiedCarry   the same, from git alone, for a report that reads a merged
//                   PR (the landing report): the one function to call
//
// A carry holds when an earlier head has a passing review marker from a
// trusted author naming its full sha, and:
//   (a) the PR's diff from its merge base is the same patch at both heads
//       (git patch-id --verbatim);
//   (b) the base commits gained touch nothing its derived specs read
//       (baseChangeReasons), and the checks derived at the new head are the
//       marker's own, each passed, and the marker's tier is not below the
//       diff's (carriedGates);
//   (c) none of them is a lockfile or dependency manifest;
//   (d) a security-path or high-tier PR has a passing security review naming
//       the full new head or the full earlier head (carriedGates);
//   (e) when the base gained anything but documentation, drift, typecheck and
//       lint passed again at the new head: a tier-less block naming the full
//       head (review-tier.mjs --run --always; alwaysRerunAt).

import { spawnSync } from "node:child_process";
import { newestMarker, passMarkerShas } from "./markers.mjs";
import { securityFiles } from "./merge-when-green.mjs";
import { ALWAYS, below, computeTier, deriveChecks, filesFromGit, gitRepo, isDoc } from "./review-tier.mjs";

const listed = (list) => `${list.slice(0, 3).join(", ")}${list.length > 3 ? ", ..." : ""}`;

/** The unit a file shares with its neighbours: its workspace package, or scripts/, .github/ or docs/; else none. */
export function unitOf(file) {
  const pkg = String(file).match(/^packages\/[^/]+\//);
  if (pkg) return pkg[0];
  const top = String(file).match(/^(scripts|\.github|docs)\//);
  return top ? top[0] : null;
}

/** A lockfile or dependency manifest: what installs the PR's dependencies. */
export const isLockfile = (f) =>
  /(?:^|\/)(?:bun\.lockb?|package-lock\.json|package\.json|yarn\.lock|pnpm-lock\.yaml|uv\.lock|poetry\.lock|pyproject\.toml|requirements[^/]*\.txt)$/.test(f);

/**
 * Inputs every derived spec reads besides its own imports: scripts/ (the test
 * helpers and the runners), examples/ (the served packages), any package.json
 * (its `scripts` run the specs) and the root config.
 */
export const isSpecInput = (f) =>
  f.startsWith("scripts/") || f.startsWith("examples/") || /(?:^|\/)package\.json$/.test(f) || (!f.includes("/") && !isDoc(f));

/**
 * Why base commits that change `changed` could change what a PR's derived
 * specs read, each a reason, or none: a file the PR touches; a file in its
 * unit (unitOf); a spec among its derived checks (`wanted`); a lockfile or
 * dependency manifest; an input of every spec (isSpecInput). The always-checks
 * (drift, typecheck, lint) read the whole repository, so they are not judged
 * here: a carry reruns them whenever the base moved by more than
 * documentation (carriedReview).
 */
export function baseChangeReasons({ changed, files, wanted = [] }) {
  const reasons = [];
  const mine = new Set(files);
  const units = new Set(files.map(unitOf).filter(Boolean));
  const specs = new Set(wanted.filter((c) => c.startsWith("spec:")).map((c) => c.slice(5)));
  const locks = changed.filter(isLockfile);
  const same = changed.filter((f) => mine.has(f));
  const near = changed.filter((f) => !mine.has(f) && units.has(unitOf(f)));
  const derived = changed.filter((f) => !mine.has(f) && !units.has(unitOf(f)) && specs.has(f));
  const inputs = changed.filter((f) => !mine.has(f) && !units.has(unitOf(f)) && !specs.has(f) && !isLockfile(f) && isSpecInput(f));
  if (same.length) reasons.push(`those commits touch files it touches (${listed(same)})`);
  if (near.length) reasons.push(`those commits touch its package (${listed(near)})`);
  if (derived.length) reasons.push(`those commits touch a spec its checks run (${listed(derived)})`);
  if (locks.length) reasons.push(`those commits touch a lockfile (${listed(locks)})`);
  if (inputs.length) reasons.push(`those commits touch an input of every spec (${listed(inputs)})`);
  return reasons;
}

/** A passing, tier-less block of exactly the always-checks: their rerun at a head. */
export function isAlwaysRerun(marker) {
  if (marker?.verdict !== "pass" || marker.tier) return false;
  const have = Object.keys(marker.results ?? {});
  return have.length === ALWAYS.length && ALWAYS.every((c) => marker.results[c] === "pass");
}

/**
 * Whether the newest review marker naming `head` is the always-checks rerun
 * (isAlwaysRerun) and names all 40 characters of it: a prefix names every
 * commit that shares it, so it never counts.
 */
export function alwaysRerunAt({ head, comments, canWrite, env }) {
  const m = newestMarker({ kind: "review", head, comments, canWrite, env });
  return m?.named === head && isAlwaysRerun(m);
}

/**
 * Whether the PR's diff at `head` is its diff at `from`, and what the base
 * gained between the two: `{ samePatch, gained, newBase }`. Each head's diff is read
 * from its merge base with `base`'s tip, and compared by `git patch-id
 * --verbatim` (whitespace kept; line offsets ignored, as `git range-diff`
 * shows `=`). Throws when either head cannot be fetched or the old merge base
 * is not an ancestor of the new one.
 */
export function rebaseCheck({ from, head, base, git }) {
  const run = (args, input) => {
    const r = git(args, input);
    if (r.status !== 0) throw new Error(`git ${args[0]} exited ${r.status}: ${(r.stderr ?? "").trim().split("\n").pop()}`);
    return r.stdout ?? "";
  };
  run(["fetch", "-q", "origin", from, head, `+refs/heads/${base}:refs/remotes/origin/${base}`]);
  const tip = `refs/remotes/origin/${base}`;
  const oldBase = run(["merge-base", from, tip]).trim();
  const newBase = run(["merge-base", head, tip]).trim();
  if (git(["merge-base", "--is-ancestor", oldBase, newBase]).status !== 0) {
    throw new Error(`its earlier merge base ${oldBase.slice(0, 10)} is not under its new one ${newBase.slice(0, 10)}`);
  }
  const id = (a, b) => run(["patch-id", "--verbatim"], run(["diff", "--full-index", "--no-color", "--binary", a, b])).split(" ")[0].trim();
  const before = id(oldBase, from);
  const samePatch = before !== "" && before === id(newBase, head);
  const gained = run(["diff", "--name-only", "--no-renames", oldBase, newBase]).split("\n").filter(Boolean);
  return { samePatch, gained, newBase };
}

/** rebaseCheck through the git on PATH, in the current directory. */
export function gitRebaseCheck(opts) {
  const git = (args, input) => spawnSync("git", args, { encoding: "utf8", input, maxBuffer: 256 * 1024 * 1024 });
  return rebaseCheck({ ...opts, git });
}

/**
 * Why a review at an earlier head does not carry to this one, each a reason,
 * or none: (a) the rebase changed the PR's own diff; (b) the base commits it
 * gained change what its derived specs read; (c) among them, a lockfile or
 * dependency manifest (both in baseChangeReasons); (e) they change anything
 * but documentation, a security path included, and the always-checks were not
 * rerun at this head (`rerun`). That the derived checks are the same at the
 * new head is the marker comparison's (checksDiff).
 */
export function carryRefusal({ samePatch, gained, files, wanted, rerun = false }) {
  const moved = gained.filter((f) => !isDoc(f));
  return [
    ...(samePatch ? [] : ["the rebase changed the PR's own diff"]),
    ...baseChangeReasons({ changed: gained, files, wanted }),
    ...(moved.length && !rerun
      ? [
          `the base moved (${listed(moved)}), so drift, typecheck and lint must run again on this head: ` +
            "post the block of `review-tier.mjs <base>..<head> --run --always`",
        ]
      : []),
  ];
}

/** Whether a passing security-review marker from a trusted author names all of `head`. */
export function securityReviewAt({ head, comments, canWrite, env }) {
  const m = newestMarker({ kind: "security-review", head, comments, canWrite, env });
  return m?.verdict === "pass" && m.named === head;
}

/**
 * Why the passing review marker `review` at the earlier head `from` may not
 * stand for `pinned`, each a reason, or none: its checks are not exactly
 * `wanted`, each passed; it has no tier, or one below `tier` (computeTier at
 * `pinned`); or (d) the PR is high tier or touches a security path (`secure`)
 * and no passing security review names the full `pinned` or the full `from`.
 */
export function carriedGates({ review, from, pinned, wanted, tier, secure = [], comments, canWrite, env }) {
  const reasons = [];
  const have = review.checks ?? [];
  const differ = [...wanted.filter((c) => !have.includes(c)), ...have.filter((c) => !wanted.includes(c))];
  const failed = have.filter((c) => review.results?.[c] !== "pass");
  if (differ.length) reasons.push(`the checks derived at the head differ from the marker's (${listed(differ)})`);
  if (failed.length) reasons.push(`the marker records ${listed(failed)} as not passed`);
  if (tier && !review.tier) reasons.push(`the marker has no tier (the diff needs ${tier.tier})`);
  else if (tier && below(review.tier, tier.tier)) reasons.push(`the marker claims ${review.tier}, the diff needs ${tier.tier}`);
  const high = tier?.tier === "high" || review.tier === "high";
  if ((secure.length || high) && !securityReviewAt({ head: pinned, comments, canWrite, env }) && !securityReviewAt({ head: from, comments, canWrite, env })) {
    reasons.push(
      `no security review names ${pinned} or ${from} (${secure.length ? `security paths: ${listed(secure)}` : "a high-tier change"})`,
    );
  }
  return reasons;
}

/**
 * The review marker of an earlier head of this PR, carried to `pinned`
 * (`{ review, from, rerun }`), or `{ why }` saying why none was. Candidates
 * are the full shas the PR's review markers name, newest first, three at
 * most; each must have a passing marker from a trusted author naming all of
 * it (newestMarker), and neither carryRefusal nor carriedGates may find
 * anything, with the always-checks rerun read at `pinned` itself
 * (alwaysRerunAt). `files`, `wanted`, `tier` and `secure` are the PR's paths,
 * the checks derived at `pinned`, its computeTier, and the security paths it
 * touches. merge-when-green.mjs and verifiedCarry both decide through here.
 */
export function carriedReview({ comments, canWrite, env, pinned, base, files, wanted, tier = null, secure = [], rebaseCheck: check }) {
  const rerun = alwaysRerunAt({ head: pinned, comments, canWrite, env });
  const candidates = passMarkerShas({ kind: "review", comments }).filter((s) => s !== pinned).slice(0, 3);
  let why = "";
  for (const from of candidates) {
    const review = newestMarker({ kind: "review", head: from, comments, canWrite, env });
    if (review?.verdict !== "pass" || review.named !== from) continue;
    let found;
    try {
      found = check({ from, head: pinned, base });
    } catch (e) {
      why ||= `${from.slice(0, 10)}: ${e.message}`;
      continue;
    }
    const reasons = [
      ...carryRefusal({ ...found, files, wanted, rerun }),
      ...carriedGates({ review, from, pinned, wanted, tier, secure, comments, canWrite, env }),
    ];
    if (!reasons.length) return { review, from, rerun };
    why ||= `${from.slice(0, 10)}: ${reasons.join("; ")}`;
  }
  return { why };
}

/**
 * Whether the review of the merged PR head `head` into `base` is carried from
 * an earlier head, read from git and the PR's markers alone: `{ review, from,
 * rerun }` or `{ why }`. For a report over merged PRs, such as the landing
 * report. It derives the PR's files, checks, tier and security paths at
 * `head` from its diff against its merge base with `base`, then decides
 * through carriedReview, the function merge-when-green.mjs uses, so the two
 * cannot disagree. A comment saying a review was carried is never read.
 * `comments` are the PR's; `canWrite` and `env` decide whose markers count,
 * as for newestMarker; `git(args, input)` returns spawnSync's result and
 * defaults to the git on PATH.
 */
export function verifiedCarry({ head, base, comments, canWrite, env, git = defaultGit }) {
  const text = (args) => {
    const r = git(args);
    if (r.status !== 0) throw new Error(`git ${args[0]} exited ${r.status}`);
    return r.stdout ?? "";
  };
  let facts;
  try {
    text(["fetch", "-q", "origin", head, `+refs/heads/${base}:refs/remotes/origin/${base}`]);
    const newBase = text(["merge-base", head, `refs/remotes/origin/${base}`]).trim();
    const parsed = filesFromGit(`${newBase}...${head}`, text);
    const files = parsed.map((f) => f.file);
    facts = {
      files,
      wanted: deriveChecks(parsed, gitRepo(head, text)),
      tier: computeTier(parsed),
      secure: securityFiles([...new Set(parsed.flatMap((f) => [f.file, f.previous].filter(Boolean)))]),
    };
  } catch (e) {
    return { why: `the head's diff could not be read: ${e.message}` };
  }
  const r = carriedReview({
    comments, canWrite, env, pinned: head, base, ...facts, rebaseCheck: (o) => rebaseCheck({ ...o, git }),
  });
  return r.review ? r : { why: r.why || "no earlier head has a passing review marker naming its full sha" };
}

function defaultGit(args, input) {
  return spawnSync("git", args, { encoding: "utf8", input, maxBuffer: 256 * 1024 * 1024 });
}
