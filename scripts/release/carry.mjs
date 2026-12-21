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
//       marker's own (merge-when-green.mjs checksDiff);
//   (c) none of them is a lockfile or dependency manifest;
//   (d) a security-path or high-tier PR has the security review at that same
//       earlier head (merge-when-green.mjs);
//   (e) when the base gained anything but documentation, drift, typecheck and
//       lint passed again at the new head: a tier-less block naming the full
//       head (review-tier.mjs --run --always; alwaysRerunAt).

import { spawnSync } from "node:child_process";
import { newestMarker, passMarkerShas } from "./markers.mjs";
import { ALWAYS, deriveChecks, filesFromGit, gitRepo, isDoc } from "./review-tier.mjs";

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

/**
 * The review marker of an earlier head of this PR, carried to `pinned`
 * (`{ review, from }`), or `{ why }` saying why none was. Candidates are the
 * full shas the PR's review markers name, newest first, three at most; each
 * must have a passing marker from a trusted author naming all of it
 * (newestMarker), and carryRefusal must find nothing, with the always-checks
 * rerun read at `pinned` itself (alwaysRerunAt). `files` and `wanted` are the
 * PR's paths and the checks derived at `pinned`.
 */
export function carriedReview({ comments, canWrite, env, pinned, base, files, wanted, rebaseCheck: check }) {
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
    const reasons = carryRefusal({ ...found, files, wanted, rerun });
    if (!reasons.length) return { review, from, rerun };
    why ||= `${from.slice(0, 10)}: ${reasons.join("; ")}`;
  }
  return { why };
}

/**
 * Whether the review of the merged PR head `head` into `base` is carried from
 * an earlier head, read from git and the PR's markers alone: `{ review, from }`
 * or `{ why }`. For a report over merged PRs, such as the landing report: it
 * reruns the patch-id comparison and the base-change rule, reads the
 * always-checks rerun at `head`, and derives the PR's files and checks at
 * `head` from its diff against its merge base. A comment saying a review was
 * carried is never read. `comments` are the PR's; `canWrite` and `env` decide
 * whose markers count, as for newestMarker; `git(args, input)` returns
 * spawnSync's result and defaults to the git on PATH.
 */
export function verifiedCarry({ head, base, comments, canWrite, env, git = defaultGit }) {
  const text = (args) => {
    const r = git(args);
    if (r.status !== 0) throw new Error(`git ${args[0]} exited ${r.status}`);
    return r.stdout ?? "";
  };
  // The PR's files and derived checks at the head, from its diff against its
  // merge base (the same for every candidate).
  let atHead = null;
  const facts = (newBase) => {
    if (!atHead) {
      const files = filesFromGit(`${newBase}...${head}`, text);
      atHead = { files: files.map((f) => f.file), wanted: deriveChecks(files, gitRepo(head, text)) };
    }
    return atHead;
  };
  const rerun = alwaysRerunAt({ head, comments, canWrite, env });
  const candidates = passMarkerShas({ kind: "review", comments }).filter((s) => s !== head).slice(0, 3);
  let why = "";
  for (const from of candidates) {
    const review = newestMarker({ kind: "review", head: from, comments, canWrite, env });
    if (review?.verdict !== "pass" || review.named !== from) continue;
    try {
      const found = rebaseCheck({ from, head, base, git });
      const { files, wanted } = facts(found.newBase);
      const reasons = carryRefusal({ ...found, files, wanted, rerun });
      const differ = [...wanted.filter((c) => !review.checks.includes(c)), ...review.checks.filter((c) => !wanted.includes(c))];
      if (differ.length) reasons.push(`the checks derived at the head differ from the marker's (${listed(differ)})`);
      if (!reasons.length) return { review, from, rerun };
      why ||= `${from.slice(0, 10)}: ${reasons.join("; ")}`;
    } catch (e) {
      why ||= `${from.slice(0, 10)}: ${e.message}`;
    }
  }
  return { why: why || "no earlier head has a passing review marker naming its full sha" };
}

function defaultGit(args, input) {
  return spawnSync("git", args, { encoding: "utf8", input, maxBuffer: 256 * 1024 * 1024 });
}
