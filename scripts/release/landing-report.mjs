#!/usr/bin/env node
// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The landing report: what a release branch, or a patch, carries to `main`,
// read from GitHub and git, with the gaps that stop it.
//
//   node scripts/release/landing-report.mjs <minor or patch> [options]
//   node scripts/release/landing-report.mjs --patch <version> <prev-tag>..<commit> [options]
//
// Options:
//   --json                   print the report as JSON instead of Markdown
//   --private-out <path>     also write the private appendix there (never to GitHub)
//   --consumer-rows <path>   the consumer rows the private appendix quotes
//   --exception <text>       a named exception, flagged for the maintainer (repeatable)
//   --ledger <ledger.json>   flag the ledger's `waivers` and its `namedExceptions`,
//                            each rewording with its id and both texts, whole
//   --dry-run                a release branch's landing dry run: exit 1 only for
//                            what blocks the landing now (see below)
//   --skip-run <id>          leave this workflow run out of the tip's CI (the
//                            dry run's own run, still going while it reports)
//
// `<minor>` (`0.30`, or a patch line such as `0.28.6`) reports `release/<minor>` against its merge base with
// `origin/main`; `--patch` reports the range on `main`, or, when its tip is
// off main, lands `release/<version>` the same way. The Markdown is the
// landing PR's body (or the patch's announcement), and is public: it never
// holds the consumer rows, which go only to `--private-out`.
//
// It opens with "Flagged for the maintainer": security-path changes
// (security-paths.mjs), annotation- and API-surface changes
// (.github/CODEOWNERS), migrations, changes under .github/, and named
// exceptions. Then each PR with its review marker and the checks it names,
// reverts and fix-forwards, migrations, changesets and upgrade rows, and the
// CI runs and gate marks on the tip.
//
// The review and security-review markers are the merge guard's
// (markers.mjs): the newest one naming the PR's merged head, from an author
// markerAuthorTrusted accepts, on a comment not hidden, and it must say pass.
// On a release branch, PRs merged as a batch may have one batch record
// (markers.mjs newestBatchRecord) in place of a marker at each merged head:
// their checks ran once, on the combined commit. Each PR still needs its own
// passing markers at the head the record says was reviewed, a head it really
// had, and no newer marker that is not a pass. The record counts only when
// verifyBatch finds all this and the branch as it says; otherwise it covers no
// PR and is itself a gap.
// PRs landed as a group (merge-group.mjs) have one marker for their checks, on
// the last of them. The report shows it for each when the branch landed as it
// says, and for the PRs a stopped group landed when the next group starts
// straight after them (coverGroups). On a branch that takes groups, a PR whose
// own marker names no checks and that no group covers is a gap.
// Main arrives on a release branch only through a sync PR (a
// `sync/<minor>-<main sha10>` head, markers.mjs SYNC_BRANCH, whose minor is
// the branch's; one commit of its own, a merge whose second parent is that
// main commit), merged as a merge commit: it is listed under main merges, and
// main's own changes are not counted as the branch's. A sync is clean when
// `git merge-tree` of its parents has no conflict and gives its tree, the
// same check merge-when-green.mjs's syncMergeExtra makes before it exempts a
// sync from review; a clean one needs no review, and any other needs a
// passing review marker at its head. The PR body is never read for this.
//
// A squash counts as a PR's only when GitHub's `mergeCommit` for the PR its
// subject names is that very commit: the `(#N)` in a subject is a claim, and
// the merge commit is the check, in both modes. A sync's own merge commit on
// the branch (GitHub's) must also be the clean merge of its parents.
//
// Exit 1 lists the gaps: a PR without a passing review marker naming its
// merged head, a security-path PR without a security-review marker naming it
// (a verified batch record stands for both), a batch record refused, a
// conflicted sync without a review, a sync whose merge into the branch is not
// the clean merge, a first-parent commit that is neither a PR's squash (by its
// merge commit) nor a sync PR's merge, a PR number two commits name, a PR
// merged into the release branch that no commit is the squash of, a commit
// without a DCO sign-off, a tip whose latest CI is not green, or a gate mark
// missing or failing.
// Otherwise exit 3 ("flagged for the maintainer") when anything is flagged,
// and 0 ("nothing flagged") when nothing is. The landing's approval reads the
// flagged section first, for a patch too (docs/release-process.md). Exit 2 is a usage
// error. docs/release-process.md has the comment conventions.
//
// A release branch's report also names its open landing PR, if any, and says
// whether the tip merges into `origin/main` cleanly (`git merge-tree`); a
// conflict is a gap, resolved by a sync merge. With `--dry-run`
// (landing-dry-run.yml, on each push to the branch) the gaps are reported but
// only a conflict with main exits 1; any other gap, or anything flagged,
// exits 3, and nothing at all exits 0.

import { execFileSync } from "node:child_process";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";
import {
  isPullRequestRun,
  LANDING_DRY_RUN,
  windowsPassed,
} from "./branch-watch.mjs";
import { repo } from "./github.mjs";
import { ARTIFACT } from "./gate-reuse.mjs";
import { appsOn, prComments } from "./identities.mjs";
import {
  formatMarker,
  groupMarkers,
  MARKER_KINDS,
  markerAtHead,
  newestBatchRecord,
  newestMarker,
  newestMarkerAnywhere,
  PLATFORM_CHECK,
  releaseMinor,
  syncBranch,
} from "./markers.mjs";
import { GROUP_BASES } from "./merge-group.mjs";
import { deriveChecks, gitRepo } from "./review-tier.mjs";
import { ALL_SECURITY_PATHS } from "./security-paths.mjs";
import { fenced } from "./shown-text.mjs";
import { GATES } from "./statuses.mjs";
import {
  GATE_PREFIX,
  MAC_TESTS,
  macsNotPassed,
  NOT_PASSED,
  ROLLUP,
  runJobs,
} from "./unavailable-macs.mjs";

export const MIGRATIONS_PATH = "packages/server/src/storage/migrations";
const MIGRATION_FILE = /^\d{4}_[a-z0-9_]+\.ts$/;

/**
 * The gates' workflow file. A gate run is listed by this file, never by its
 * `name:`, which another workflow in the tip's tree could also carry.
 */
const GATE_WORKFLOW_FILE = "release-gates.yml";

/** Repository permissions whose holders may post a gate marker (Apps off). */
const WRITERS = new Set(["admin", "maintain", "write"]);

/** A CODEOWNERS pattern as a regular expression over a repository path. */
export function globToRegex(pattern) {
  const anchored = pattern.startsWith("/");
  const dir = pattern.endsWith("/");
  const body = pattern
    .replace(/^\//, "")
    .replace(/\/$/, "")
    .replace(/[.+?^${}()|[\]\\]/g, "\\$&")
    .replace(/\*\*/g, "\u0000")
    .replace(/\*/g, "[^/]*")
    .replace(/\u0000/g, ".*");
  return new RegExp(`${anchored ? "^" : "(^|/)"}${body}${dir ? "/" : "(/|$)"}`);
}

/** The patterns a CODEOWNERS file lists. */
export function codeownersPatterns(text) {
  return text
    .split("\n")
    .map((l) => l.trim())
    .filter((l) => l && !l.startsWith("#"))
    .map((l) => l.split(/\s+/)[0]);
}

export function matching(files, patterns) {
  const res = patterns.map(globToRegex);
  return files.filter((f) => res.some((re) => re.test(f)));
}

function short(sha) {
  return (sha ?? "").slice(0, 10);
}

/** A marker's checks as `name=result`, in the order it lists them. */
export function markerChecks(marker) {
  return Object.entries(marker?.results ?? {}).map(([k, v]) => `${k}=${v}`);
}

function parseArgs(argv) {
  const opts = { exceptions: [], json: false };
  const rest = [];
  for (let i = 0; i < argv.length; i++) {
    const a = argv[i];
    const value = () => {
      if (!argv[i + 1]) throw new Error(`${a} needs a value`);
      return argv[++i];
    };
    if (a === "--json") opts.json = true;
    else if (a === "--patch") opts.patch = value();
    else if (a === "--private-out") opts.privateOut = value();
    else if (a === "--consumer-rows") opts.consumerRows = value();
    else if (a === "--exception") opts.exceptions.push(value());
    else if (a === "--ledger") opts.ledger = value();
    else if (a === "--dry-run") opts.dryRun = true;
    else if (a === "--skip-run") {
      const id = value();
      if (!/^\d+$/.test(id)) throw new Error("--skip-run takes a run id");
      opts.skipRun = Number(id);
    } else if (a.startsWith("--")) throw new Error(`unknown option ${a}`);
    else rest.push(a);
  }
  if (opts.patch) {
    if (opts.dryRun) throw new Error("--dry-run reports a release branch");
    if (!/^\d+\.\d+\.\d+$/.test(opts.patch)) {
      throw new Error("--patch takes a version, such as 0.29.3");
    }
    const m = /^(.+)\.\.(.+)$/.exec(rest[0] ?? "");
    if (!m || rest.length !== 1) {
      throw new Error("--patch needs one <prev-tag>..<commit> range");
    }
    opts.from = m[1];
    opts.to = m[2];
    opts.minor = opts.patch.split(".").slice(0, 2).join(".");
  } else {
    // The release branch's line, as markers.mjs RELEASE_BRANCH reads it: a
    // minor `x.y`, or a patch line `x.y.z` (docs/release-process.md).
    opts.minor = rest.length === 1 ? releaseMinor(`release/${rest[0]}`) : null;
    if (!opts.minor) {
      throw new Error(
        "name one release branch, such as 0.30 or 0.28.6, or use --patch",
      );
    }
  }
  return opts;
}

const SEP = "\u0001";
const END = "\u0002";

function parseLog(text) {
  return text
    .split(END)
    .map((r) => r.replace(/^\n/, ""))
    .filter((r) => r.trim())
    .map((r) => {
      const [sha, parents, subject, body] = r.split(SEP);
      return {
        sha,
        parents: parents.split(" ").filter(Boolean),
        subject,
        body: body ?? "",
      };
    });
}

/**
 * Text from a PR title, commit subject or other outside source, made inert in
 * Markdown: no HTML (so no `<!--` that could plant a marker), no link, code
 * span or emphasis, no line break.
 */
export function mdText(s) {
  const entity = { "<": "&lt;", ">": "&gt;", "&": "&amp;", "@": "&#64;" };
  return String(s ?? "")
    .replace(/[\\`*_[\]<>&|@]/g, (ch) => entity[ch] ?? `\\${ch}`)
    .replace(/\s*[\r\n]+\s*/g, " ");
}

/**
 * A file path or other name from git, as a code span: inert (no HTML, no
 * mention) unless it could close the span, when it is escaped text instead.
 */
export function code(s) {
  const text = String(s ?? "");
  return /^[^`\r\n]*$/.test(text) && text ? `\`${text}\`` : mdText(text);
}

function json(io, args) {
  return JSON.parse(io.gh(args));
}

/**
 * Whether `commit` is the clean merge of `ours` and `theirs`: `git merge-tree`
 * has no conflict and its tree is the commit's. `differs` names the files
 * the commit's tree differs in (or why it could not be recomputed).
 */
function cleanMerge(io, ours, theirs, commit) {
  let tree = null;
  let conflicted = false;
  try {
    tree = io
      .git(["merge-tree", "--write-tree", ours, theirs])
      .split("\n")[0]
      .trim();
  } catch (e) {
    conflicted = true;
    tree =
      String(e.stdout ?? "")
        .split("\n")[0]
        .trim() || null;
  }
  if (!tree) {
    return {
      clean: false,
      conflicted,
      differs: ["(the merge could not be recomputed)"],
    };
  }
  const differs = io
    .git(["diff", "--name-only", tree, commit])
    .split("\n")
    .filter(Boolean);
  return { clean: !conflicted && differs.length === 0, conflicted, differs };
}

/**
 * The paths `git diff <args>` prints, one entry each. Always with -z: without
 * it git quotes a name holding a non-ASCII character, a quote or a backslash
 * (`"dir/\303\251.ts"`), and a quoted name matches no security path.
 */
function diffPaths(io, args) {
  return io
    .git(["diff", "-z", ...args])
    .split("\0")
    .filter(Boolean);
}

/** Every head a PR has had, as GitHub's timeline lists them: its commits, and both sides of each force push. */
const PR_HEADS = `query($owner: String!, $repo: String!, $pr: Int!, $endCursor: String) {
  repository(owner: $owner, name: $repo) {
    pullRequest(number: $pr) {
      timelineItems(first: 100, after: $endCursor, itemTypes: [PULL_REQUEST_COMMIT, HEAD_REF_FORCE_PUSHED_EVENT]) {
        pageInfo { hasNextPage endCursor }
        nodes {
          ... on PullRequestCommit { commit { oid } }
          ... on HeadRefForcePushedEvent { beforeCommit { oid } afterCommit { oid } }
        }
      }
    }
  }
}`;

function prHeads(io, fullRepo, n) {
  const [owner, name] = fullRepo.split("/");
  return new Set(
    io
      .gh([
        "api",
        "graphql",
        "--paginate",
        "-f",
        `owner=${owner}`,
        "-f",
        `repo=${name}`,
        "-F",
        `pr=${n}`,
        "-f",
        `query=${PR_HEADS}`,
        "--jq",
        ".data.repository.pullRequest.timelineItems.nodes[] | (.commit, .beforeCommit, .afterCommit) | .oid // empty",
      ])
      .split("\n")
      .filter(Boolean),
  );
}

/**
 * What a PR's own markers say against its entry in a batch record. The record
 * stands in for a marker at the merged head only: the reviewed head needs a
 * real pass, and no marker since may say anything else.
 */
function markerProblems({ pr, entry, tested, canWrite, env }) {
  const { comments } = pr;
  const problems = [];
  for (const kind of MARKER_KINDS) {
    const at = (head) =>
      newestMarker({ kind, head, comments, canWrite, env })?.verdict;
    const needed = kind === "review" || entry.security === "pass";
    if (needed && at(entry.reviewed) !== "pass") {
      problems.push(
        `#${pr.number} has no passing ${kind} marker at its reviewed head ${short(entry.reviewed)}`,
      );
    }
    const named = new Set([entry.reviewed, entry.merged, tested]);
    for (const head of named) {
      if ((at(head) ?? "pass") !== "pass") {
        problems.push(
          `#${pr.number} has a failing ${kind} marker at ${short(head)}`,
        );
      }
    }
    const newest = newestMarkerAnywhere({ kind, comments, canWrite, env });
    if (newest && newest.verdict !== "pass" && !named.has(newest.head)) {
      problems.push(
        `#${pr.number}'s newest ${kind} marker, at ${short(newest.head)}, is not a pass`,
      );
    }
  }
  return problems;
}

/** Why GitHub does not show `entry.reviewed` as a head this PR has had, or null. */
function headProblem({ pr, entry, io, fullRepo }) {
  if (entry.reviewed === pr.head) return null;
  let heads;
  try {
    heads = prHeads(io, fullRepo, pr.number);
  } catch (e) {
    return `could not read the heads #${pr.number} has had (${e.message})`;
  }
  return heads.has(entry.reviewed)
    ? null
    : `#${pr.number} never had the reviewed head ${short(entry.reviewed)}`;
}

/**
 * What is wrong with the batch record on PR `on`, checked against the branch,
 * and the files each of its squashes changed: `{ problems, files }`. Read
 * here, not from the record: that each PR is a squash on the branch at the
 * head it names, one straight after another; that the tested commit has the
 * tested tree, and the branch had that same tree after the last squash; the
 * security paths each squash changed; the checks the whole batch derives; and
 * that each PR had the reviewed head and carries its own passing markers there
 * (markerProblems). That the merged head is the reviewed change moved onto the
 * tip, and what the check run concluded, is the record's word.
 */
function verifyBatch({
  record,
  on,
  branch,
  prs,
  firstParent,
  io,
  fullRepo,
  canWrite,
  env,
}) {
  const files = new Map();
  if (record.malformed) {
    return { problems: ["its newest record is not in the exact form"], files };
  }
  const problems = [];
  const last = record.prs.at(-1).number;
  if (record.branch !== branch) problems.push(`it is for ${record.branch}`);
  if (last !== on) problems.push(`it belongs on its last PR, #${last}`);
  const squashes = [];
  for (const entry of record.prs) {
    const pr = prs.find((p) => p.number === entry.number);
    if (!pr) {
      problems.push(`#${entry.number} is not a PR squashed into ${branch}`);
      continue;
    }
    squashes.push(firstParent.findIndex((c) => c.sha === pr.squash));
    if (pr.head !== entry.merged) {
      problems.push(
        `#${pr.number} merged at ${short(pr.head)}, not ${short(entry.merged)}`,
      );
    }
    problems.push(
      ...markerProblems({ pr, entry, tested: record.commit, canWrite, env }),
    );
    const unknown = headProblem({ pr, entry, io, fullRepo });
    if (unknown) problems.push(unknown);
  }
  // The log is newest first, so each squash sits just before the one it follows.
  if (squashes.some((at, i) => i > 0 && at !== squashes[i - 1] - 1)) {
    problems.push("its PRs did not merge one after the other in its order");
  }
  if (problems.length) return { problems, files };

  let tested = "";
  try {
    tested = io
      .gh([
        "api",
        `repos/${fullRepo}/git/commits/${record.commit}`,
        "--jq",
        ".tree.sha",
      ])
      .trim();
  } catch {
    return {
      problems: [
        `could not read the tested commit ${short(record.commit)} on GitHub`,
      ],
      files,
    };
  }
  if (tested !== record.tree) {
    problems.push(
      `the tested commit ${short(record.commit)} has the tree ${short(tested)}, not ${short(record.tree)}`,
    );
  }
  try {
    const commits = squashes.map((at) => firstParent[at]);
    const [from, to] = [commits[0].parents[0], commits.at(-1).sha];
    const landed = io.git(["rev-parse", `${to}^{tree}`]).trim();
    if (landed !== record.tree) {
      problems.push(
        `the branch's tree after its last squash ${short(to)} is ${short(landed)}, not the tested ${short(record.tree)}`,
      );
    }
    // Without renames, so a file moved off a security path still shows there.
    const diff = (what, a, b) => diffPaths(io, [what, "--no-renames", a, b]);
    record.prs.forEach((entry, i) => {
      const changed = diff(
        "--name-only",
        commits[i].parents[0],
        commits[i].sha,
      );
      files.set(entry.number, changed);
      const secure = matching(changed, ALL_SECURITY_PATHS);
      if (secure.length && entry.security !== "pass") {
        problems.push(
          `#${entry.number} changes a security path (${secure.join(", ")}) and its security verdict is ${entry.security}`,
        );
      }
    });
    // With -z, a status and its path are two entries.
    const rows = diff("--name-status", from, to);
    const whole = [];
    for (let i = 0; i < rows.length; i += 2) {
      whole.push({
        file: rows[i + 1],
        status: rows[i] === "D" ? "removed" : "modified",
      });
    }
    const lacks = deriveChecks(whole, gitRepo(to, io.git)).filter(
      (c) => !Object.hasOwn(record.results, c),
    );
    if (lacks.length) problems.push(`its checks lack ${lacks.join(", ")}`);
  } catch (e) {
    problems.push(`it could not be verified (${e.message})`);
  }
  return { problems, files };
}

/**
 * What landed of a group's marker: `{ landed, problem }`, the first of its PRs
 * that are on the branch at the heads it names, one straight after another from
 * the commit it was tested on; and why that is not the whole tested version, or
 * null.
 */
function groupLanding({ marker, branch, prs, firstParent, io }) {
  const landed = [];
  let at = marker.base;
  const but = (problem) => ({ landed, problem });
  if (marker.branch !== branch) return but(`it is for ${marker.branch}`);
  for (const { pr: number, head } of marker.prs) {
    const pr = prs.find((p) => p.number === number);
    if (!pr) return but(`#${number} is not a PR squashed into ${branch}`);
    if (pr.head !== head)
      return but(`#${number} landed at ${short(pr.head)}, not ${short(head)}`);
    if (firstParent.find((c) => c.sha === pr.squash)?.parents.join() !== at) {
      return but(`#${number} did not land straight after ${short(at)}`);
    }
    landed.push(pr);
    at = pr.squash;
  }
  const tree = io.git(["rev-parse", `${at}^{tree}`]).trim();
  return but(
    tree === marker.tree
      ? null
      : `the branch's tree after it is ${short(tree)}, not the tested ${short(marker.tree)}`,
  );
}

/**
 * The PRs landed as groups (merge-group.mjs), each given `group`, or
 * `groupProblem`, why the marker naming it is not of what landed. A group that
 * landed whole counts by the newest marker on its last PR. One that stopped
 * covers the first PRs it landed when a covered group starts straight after
 * them, since that one's tested tree holds them. `trees` lists the tested trees
 * that hold a PR, each with the PR its markers are on: its own group's, then
 * those of the groups that followed; the last one landed.
 */
function coverGroups({ prs, canWrite, env, ...on }) {
  const stopped = [];
  const starts = new Map();
  const cover = ({ marker, last, landed }, next = null) => {
    const trees = [{ on: last, tree: marker.tree }, ...(next ?? [])];
    for (const pr of landed) {
      pr.group ??= {
        on: last,
        prs: marker.prs.map((p) => p.pr),
        tree: marker.tree,
        checks: markerChecks(marker),
        next: next?.[0].on ?? null,
        trees,
      };
    }
    starts.set(marker.base, trees);
  };
  for (const { number: last, comments } of prs) {
    const markers = groupMarkers({ comments, canWrite, env });
    markers.forEach((marker, i) => {
      if (marker.verdict !== "pass" || marker.prs.at(-1).pr !== last) return;
      const { landed, problem } = groupLanding({ marker, prs, ...on });
      if (!problem && i === markers.length - 1)
        return cover({ marker, last, landed });
      // The rest may have landed at the same heads, in a group of their own.
      stopped.push({
        marker,
        last,
        landed: landed.slice(0, marker.prs.length - 1),
      });
      for (const { pr } of marker.prs) {
        const named = prs.find((p) => p.number === pr);
        if (named)
          named.groupProblem = `the group marker on #${last} is not of what landed: ${problem ?? "a newer one voids it"}`;
      }
    });
  }
  // One stopped group may be followed by another.
  for (let i = 0; i < stopped.length; i++) {
    for (const group of stopped) {
      const n = group.landed.findIndex((pr) => starts.has(pr.squash)) + 1;
      if (n)
        cover(
          { ...group, landed: group.landed.slice(0, n) },
          starts.get(group.landed[n - 1].squash),
        );
    }
  }
}

/** Read everything the report needs. `io.git` and `io.gh` take an argument list and return stdout. */
export function collect(opts, io) {
  const fullRepo = io.repo ?? repo();
  const env = io.env ?? process.env;
  const apps = appsOn(env);
  // With the Apps on, comments come with each author's id and type.
  const commentsOf = (n, viewed) =>
    apps
      ? prComments((args) => {
          // The report's repository, not the working directory's: the query
          // names its owner and repo as -F fields.
          const [owner, name] = fullRepo.split("/");
          const pinned = args.map((a) =>
            a === "owner={owner}"
              ? `owner=${owner}`
              : a === "repo={repo}"
                ? `repo=${name}`
                : a,
          );
          try {
            return { status: 0, stdout: io.gh(pinned), stderr: "" };
          } catch (e) {
            return { status: 1, stdout: "", stderr: String(e.message) };
          }
        }, n)
      : (viewed ?? []);
  const onMain = (sha) => {
    try {
      io.git(["merge-base", "--is-ancestor", sha, "origin/main"]);
      return true;
    } catch {
      return false;
    }
  };
  const tip = io
    .git(["rev-parse", opts.patch ? opts.to : `origin/release/${opts.minor}`])
    .trim();
  // A patch whose tip is off main is a patch line's release branch,
  // `release/<version>`, landing like a minor's: what it carries is what is
  // not on main, so main's commits a sync brought in are not its own.
  const branch =
    opts.patch && onMain(tip) ? "main" : `release/${opts.patch ?? opts.minor}`;
  const base =
    branch === "main"
      ? io.git(["rev-parse", opts.from]).trim()
      : io.git(["merge-base", "origin/main", tip]).trim();
  const fmt = `--format=%H${SEP}%P${SEP}%s${SEP}%b${END}`;
  const commits = parseLog(io.git(["log", fmt, `${base}..${tip}`]));
  const firstParent = parseLog(
    io.git(["log", "--first-parent", fmt, `${base}..${tip}`]),
  );

  const view = (n, fields) =>
    json(io, ["pr", "view", String(n), "--repo", fullRepo, "--json", fields]);
  // Whether a login may post a gate marker with the Apps off: write access
  // to the report's repository, as merge-when-green.mjs reads it.
  const permission = new Map();
  const canWrite = (who) => {
    if (!who) return false;
    if (!permission.has(who)) {
      let level = "";
      try {
        level = io
          .gh([
            "api",
            `repos/${fullRepo}/collaborators/${who}/permission`,
            "--jq",
            ".permission",
          ])
          .trim();
      } catch {
        // Not a collaborator, or unreadable: not trusted.
      }
      permission.set(who, WRITERS.has(level));
    }
    return permission.get(who);
  };
  const minor = releaseMinor(branch);
  const squashes = [];
  const syncs = [];
  const unattributed = [];
  const named = new Map();
  const gapsFound = [];
  for (const c of firstParent) {
    // Already on main: not a landing commit (a release branch cut from a tag
    // has main's commits after the tag below its sync).
    if (branch !== "main" && onMain(c.sha)) continue;
    const squash = /\(#(\d+)\)\s*$/.exec(c.subject);
    if (c.parents.length === 1 && squash) {
      const n = Number(squash[1]);
      named.set(n, [...(named.get(n) ?? []), c.sha]);
      squashes.push({ n, commit: c });
      continue;
    }
    // A sync PR merged as a merge commit: its head branch is this release
    // branch's sync name (markers.mjs SYNC_BRANCH), and its one commit of its
    // own (the others it lists are main's) is a merge whose second parent is
    // the main commit that name carries, on main.
    const merged = /^Merge pull request #(\d+) from /.exec(c.subject);
    if (c.parents.length === 2 && merged) {
      const p = view(
        merged[1],
        "number,title,url,headRefName,headRefOid,commits,comments,mergeCommit",
      );
      const head = p.headRefOid;
      const headParents = io
        .git(["rev-list", "--parents", "-n", "1", head])
        .trim()
        .split(" ");
      const second = headParents.length === 3 ? headParents[2] : undefined;
      const own = (p.commits ?? [])
        .map((x) => x.oid)
        .filter((oid) => oid === head || !onMain(oid));
      const sync = syncBranch(p.headRefName);
      if (
        sync &&
        minor !== null &&
        sync.minor === minor &&
        p.mergeCommit?.oid === c.sha &&
        c.parents[1] === head &&
        own.length === 1 &&
        own[0] === head &&
        second &&
        second.startsWith(sync.sha) &&
        onMain(second)
      ) {
        // Clean from git, never from the PR body: redo the merge of the
        // sync commit's parents; it is clean only when that merge has no
        // conflict and its tree is the sync commit's tree (the check
        // merge-when-green.mjs's syncMergeExtra makes before it merges one).
        const resolution = cleanMerge(io, headParents[1], second, head);
        // GitHub's own merge of the sync into the branch: it too must be
        // the clean merge of its parents, or the branch carries an edit no
        // review saw.
        const landed = cleanMerge(io, c.parents[0], c.parents[1], c.sha);
        syncs.push({
          landedClean: landed.clean,
          landedDiffers: landed.differs,
          number: p.number,
          title: p.title,
          url: p.url,
          head: p.headRefOid,
          mergeSha: c.sha,
          mainSha: second,
          clean: resolution.clean,
          conflicted: resolution.conflicted,
          resolved: resolution.clean ? [] : resolution.differs,
          comments: commentsOf(p.number, p.comments),
        });
        continue;
      }
    }
    unattributed.push(c);
  }
  for (const [n, shas] of named) {
    if (shas.length > 1) {
      gapsFound.push(
        `#${n} is named by ${shas.length} commits (${shas.map(short).join(", ")}): a PR has one squash`,
      );
    }
  }
  const prs = [];
  const viewed = new Map();
  for (const { n, commit } of squashes) {
    if (!viewed.has(n)) {
      viewed.set(
        n,
        view(
          n,
          "number,title,url,baseRefName,headRefOid,files,labels,comments,mergeCommit",
        ),
      );
    }
    const p = viewed.get(n);
    if (p.baseRefName !== branch) {
      // Merged into another base (main, say) and pushed here by hand:
      // GitHub's merge commit may match, but the review was for that base.
      unattributed.push({
        ...commit,
        why: `names #${n}, which merged into ${p.baseRefName || "no branch"}, not ${branch}`,
      });
      continue;
    }
    if (p.mergeCommit?.oid !== commit.sha) {
      unattributed.push({
        ...commit,
        why: `names #${n}, whose merge commit is ${p.mergeCommit?.oid ? short(p.mergeCommit.oid) : "none"}`,
      });
      continue;
    }
    prs.push({
      number: p.number,
      title: p.title,
      url: p.url,
      head: p.headRefOid,
      squash: commit.sha,
      files: (p.files ?? []).map((f) => f.path),
      labels: (p.labels ?? []).map((l) => l.name),
      comments: commentsOf(p.number, p.comments),
    });
  }
  // On main every first-parent commit in the range must be some PR's
  // squash by its merge commit (else it is unattributed), which is the same
  // cross-check: a PR merged into main in the range is named, or a gap.
  if (branch !== "main") {
    const listed = json(io, [
      "pr",
      "list",
      "--repo",
      fullRepo,
      "--base",
      branch,
      "--state",
      "merged",
      "--limit",
      "500",
      "--json",
      "number",
    ]).map((p) => p.number);
    for (const n of listed) {
      if (
        !prs.some((x) => x.number === n) &&
        !syncs.some((x) => x.number === n)
      ) {
        gapsFound.push(
          `#${n} merged into ${branch} but no commit on its first-parent line is its merge commit (squashed under another title, or dropped by a force-push)`,
        );
      }
    }
  }

  // Batch records, on a release branch only. A refused one covers no PR.
  for (const { number: on, comments } of branch === "main" ? [] : [...prs]) {
    const record = newestBatchRecord({ comments, canWrite, env });
    if (!record) continue;
    const { problems, files } = verifyBatch({
      record,
      on,
      branch,
      prs,
      firstParent,
      io,
      fullRepo,
      canWrite,
      env,
    });
    if (problems.length) {
      gapsFound.push(`#${on}: batch record refused: ${problems.join("; ")}`);
      continue;
    }
    for (const { number, ...entry } of record.prs) {
      const pr = prs.find((p) => p.number === number);
      // GitHub lists a stacked PR's files with those of the PRs below it; its squash holds its own.
      pr.files = files.get(number);
      pr.batch = {
        on,
        ...entry,
        commit: record.commit,
        tree: record.tree,
        checks: markerChecks(record),
      };
    }
  }

  // PRs landed as a group (merge-group.mjs): their checks are in one marker, on the last of them.
  if (branch !== "main")
    coverGroups({ prs, canWrite, env, branch, firstParent, io });

  const changed = diffPaths(io, ["--name-only", base, tip]);
  const added = (prefix) =>
    diffPaths(io, ["--name-only", "--diff-filter=A", base, tip, "--", prefix]);
  const migrations = added(MIGRATIONS_PATH)
    .map((f) => f.split("/").pop())
    .filter((f) => MIGRATION_FILE.test(f))
    .map((f) => f.replace(/\.ts$/, ""));
  const changesets = added(".changeset")
    .filter((f) => f.endsWith(".md") && !f.endsWith("README.md"))
    .map((file) => {
      const text = io.git(["show", `${tip}:${file}`]);
      const level = /:\s*(patch|minor|major)\s*$/m.exec(text)?.[1] ?? "?";
      const note =
        text
          .replace(/^---[\s\S]*?---\s*/, "")
          .split("\n")
          .find((l) => l.trim()) ?? "";
      return { file, level, note: note.trim() };
    });
  // One upgrade guide per minor: a patch line `x.y.z` adds its rows to `x.y`'s.
  const upgradeDoc = `docs/upgrading-to-${opts.minor.split(".").slice(0, 2).join(".")}.md`;
  const upgradeRows = io
    .git(["diff", base, tip, "--", upgradeDoc])
    .split("\n")
    .filter((l) => /^\+\s*(\||- )/.test(l) && !/^\+\s*\|\s*-+/.test(l))
    .map((l) => l.slice(1).trim());

  const codeowners = (() => {
    try {
      return io.git(["show", `${tip}:.github/CODEOWNERS`]);
    } catch {
      return "";
    }
  })();

  const runs = json(io, [
    "run",
    "list",
    "--repo",
    fullRepo,
    "--commit",
    tip,
    "--limit",
    "100",
    "--json",
    "databaseId,workflowName,event,headBranch,status,conclusion,url,createdAt",
  ]).filter(
    // The landing dry run is advisory, never the tip's CI (branch-watch.mjs),
    // and nothing waits for the release's Mac tests.
    // Nor is a pull request's run: the open landing PR's head is the tip, and
    // its newer run, skipped or passed, would hide the push run's failure.
    (r) =>
      r.workflowName !== LANDING_DRY_RUN &&
      r.workflowName !== MAC_TESTS &&
      !isPullRequestRun({ event: r.event, branch: r.headBranch }) &&
      (opts.skipRun === undefined || r.databaseId !== opts.skipRun),
  );
  // The gate marks on the tip. A patch reads the commit statuses the gates
  // post on main. The gates post none off main (release-gates.yml records
  // them only), so a release branch reads the record of the newest completed
  // gate run on the tip (gate-reuse.mjs's `gate-marks` artifact), trusted
  // only when it names the tip's tree; anything else leaves every mark missing.
  // The newest run settles it whatever its conclusion: a failed run's marks
  // say what failed, a cancelled one has none, and an older passing run never
  // stands in for it (gate-reuse.mjs's rule). Re-run the gates instead.
  let gateRun = null;
  let gateRunIds = [];
  let statuses;
  if (branch === "main") {
    statuses = json(io, [
      "api",
      `repos/${fullRepo}/commits/${tip}/statuses?per_page=100`,
    ]);
  } else {
    const gateRuns = json(io, [
      "run",
      "list",
      "--repo",
      fullRepo,
      "--workflow",
      GATE_WORKFLOW_FILE,
      "--commit",
      tip,
      "--limit",
      "100",
      "--json",
      "databaseId,event,status,conclusion,url,createdAt",
    ]);
    gateRunIds = gateRuns
      .map((r) => r.databaseId)
      .filter((id) => id !== undefined);
    ({ run: gateRun, marks: statuses } = gateRecordMarks(io, gateRuns, tip));
    if (gateRun) gateRun = withoutMacs(io, fullRepo, gateRun);
  }

  // What the landing itself will meet: the open landing PR, and whether the
  // tip merges into main cleanly (a conflict is resolved by a sync merge
  // before the landing, which must be a clean merge).
  let landingPr = null;
  let mainMerge = null;
  if (branch !== "main") {
    landingPr =
      json(io, [
        "pr",
        "list",
        "--repo",
        fullRepo,
        "--base",
        "main",
        "--head",
        branch,
        "--state",
        "open",
        "--json",
        "number,url,headRefOid",
      ])[0] ?? null;
    mainMerge = mergeIntoMain(io, tip);
  }

  let waivers = [];
  // The ledger's named exceptions, without their consumer rows: the report is public.
  let ledgerExceptions = [];
  if (opts.ledger) {
    const ledger = JSON.parse(io.readFile(opts.ledger));
    ledgerExceptions = (ledger.namedExceptions ?? []).map((e) => ({
      issue: e.issue,
      pr: e.pr ?? null,
      what: String(e.what ?? ""),
      approvedBy: String(e.approvedBy ?? ""),
      adds: Array.isArray(e.adds) ? e.adds.map(String) : String(e.adds ?? ""),
      rewords: (Array.isArray(e.rewords) ? e.rewords : []).map((w) => ({
        id: String(w?.id),
        from: String(w?.from),
        to: String(w?.to),
      })),
    }));
    waivers = (ledger.waivers ?? []).map(
      (w) => `${w.rule}: ${w.why} (approved by ${w.approvedBy}, ${w.date})`,
    );
  }

  return {
    mode: opts.patch ? "patch" : "release",
    version: opts.patch ?? opts.minor,
    branch,
    base,
    tip,
    commits,
    syncs,
    unattributed,
    apps,
    env,
    canWrite,
    prs,
    collectGaps: gapsFound,
    changed,
    migrations,
    changesets,
    upgradeDoc,
    upgradeRows,
    surfacePatterns: codeownersPatterns(codeowners),
    // A gate run's verdict is its marks, never CI. On main its runs stay here.
    runs: runs
      .filter((r) => !gateRunIds.includes(r.databaseId))
      .map((r) =>
        r.workflowName === PLATFORM_WORKFLOW
          ? withoutMacs(io, fullRepo, r, PLATFORM_PREFIX)
          : r,
      ),
    gateRun,
    statuses,
    landingPr,
    mainMerge,
    exceptions: [...opts.exceptions, ...waivers],
    ledgerExceptions,
  };
}

/**
 * Whether `tip` merges into origin/main with no conflict, and the files that
 * conflict. `git merge-tree` exits 1 on a conflict; any other failure is an
 * error, reported as one (`error`), never as a conflict.
 */
function mergeIntoMain(io, tip) {
  try {
    io.git([
      "merge-tree",
      "--write-tree",
      "--name-only",
      "--no-messages",
      "origin/main",
      tip,
    ]);
    return { clean: true, conflicts: [] };
  } catch (e) {
    const lines = String(e.stdout ?? "")
      .split("\n")
      .map((l) => l.trim())
      .filter(Boolean);
    // On a conflict git prints the tree, then each conflicted file.
    if (e.status === 1 && lines.length > 1) {
      return { clean: false, conflicts: lines.slice(1) };
    }
    const why =
      String(e.stderr ?? "")
        .trim()
        .split("\n")
        .pop() ||
      e.message ||
      "git merge-tree failed";
    return { clean: false, conflicts: [], error: why };
  }
}

/** The workflow that runs the macOS and Windows suite on a branch's push, and its jobs' prefix. */
const PLATFORM_WORKFLOW = "Cross Platform (macOS, Windows)";
const PLATFORM_PREFIX = PLATFORM_CHECK.slice(0, -ROLLUP.length);

/**
 * A platform or gate run on the tip that has not passed, with `macs`, the Mac
 * jobs that have not passed in it, when every Windows job has, and every other
 * job under `prefix`: no Mac holds a landing. Only a gate run that still runs
 * the Macs in its platform gate (GATE_PREFIX) can lack one.
 * A run whose jobs cannot be read stays as it is.
 */
function withoutMacs(io, fullRepo, run, prefix = "") {
  if (!run.databaseId || run.conclusion === "success") return run;
  try {
    const jobs = runJobs(run.databaseId, (args) => io.gh(args), fullRepo);
    const macs = windowsPassed(jobs, prefix) && macsNotPassed(jobs);
    return macs ? { ...run, macs } : run;
  } catch {
    return run;
  }
}

/** The Mac jobs that had not passed when a gate mark was written. */
function markNote(statuses, gate) {
  const said = statuses.find((s) => s.context === gate)?.description ?? "";
  const at = said.indexOf(NOT_PASSED);
  return at === -1 ? "" : ` (${mdText(said.slice(at))})`;
}

/** A run's result, and its Mac jobs that have not passed. */
const resultOf = (r) =>
  `${r.conclusion || r.status}${r.macs ? ` (${r.macs})` : ""}`;

/**
 * The gate marks a release branch's tip earned, from the record of the newest
 * completed run of the gates' workflow file on it, and that run.
 */
function gateRecordMarks(io, gateRuns, tip) {
  const run =
    [...gateRuns]
      .filter(
        (r) =>
          r.status === "completed" &&
          (r.event === "push" || r.event === "workflow_dispatch"),
      )
      .sort((a, b) =>
        (b.createdAt ?? "").localeCompare(a.createdAt ?? ""),
      )[0] ?? null;
  if (!run) return { run, marks: [] };
  try {
    const record = io.gateRecord(run.databaseId);
    const tree = io.git(["rev-parse", `${tip}^{tree}`]).trim();
    if (record?.tree !== tree) return { run, marks: [] };
    const marks = (record.marks ?? []).map((m) => ({
      context: m.context,
      state: m.state,
      description: m.description,
      target_url: m.url,
    }));
    return { run, marks };
  } catch {
    return { run, marks: [] };
  }
}

/** The latest run of each workflow on the tip, and whether every one passed. */
export function ciState(runs) {
  const latest = new Map();
  for (const r of [...runs].sort((a, b) =>
    (a.createdAt ?? "").localeCompare(b.createdAt ?? ""),
  )) {
    latest.set(r.workflowName, r);
  }
  const list = [...latest.values()];
  const green =
    list.length > 0 &&
    list.every(
      (r) =>
        r.macs ||
        (r.status === "completed" &&
          ["success", "skipped", "neutral"].includes(r.conclusion)),
    );
  return { list, green };
}

/** Each gate mark's latest state on the tip. */
export function gateMarks(statuses) {
  const out = {};
  for (const gate of GATES) {
    out[gate] = statuses.find((s) => s.context === gate)?.state ?? "missing";
  }
  return out;
}

/** What the maintainer must read, and the gaps that stop the landing. */
export function assess(data) {
  const security = (files) => matching(files, ALL_SECURITY_PATHS);
  const surface = (files) => matching(files, data.surfacePatterns);
  const marker = (kind, x) =>
    newestMarker({
      kind,
      head: x.head ?? "",
      comments: x.comments,
      canWrite: data.canWrite,
      env: data.env,
    });
  const prs = data.prs.map((pr) => {
    const review = marker("review", pr);
    return {
      ...pr,
      securityFiles: security(pr.files),
      surfaceFiles: surface(pr.files),
      review,
      reviewed: review?.verdict === "pass",
      checks: markerChecks(review),
      securityReviewed: markerAtHead({
        kind: "security-review",
        head: pr.head ?? "",
        comments: pr.comments,
        canWrite: data.canWrite,
        env: data.env,
      }),
    };
  });
  const flagged = {
    security: security(data.changed),
    surface: surface(data.changed),
    migrations: data.migrations,
    infra: data.changed.filter((f) => f.startsWith(".github/")),
    exceptions: data.exceptions,
    ledgerExceptions: data.ledgerExceptions ?? [],
  };
  const anyFlagged = Object.values(flagged).some((l) => l.length > 0);

  const gaps = [];
  for (const pr of prs) {
    if (!pr.reviewed && !pr.batch) {
      gaps.push(
        `#${pr.number}: no passing review marker (${formatMarker({ kind: "review", sha: pr.head })}) for its merged head${pr.review ? ` (the newest says ${pr.review.verdict})` : ""}`,
      );
    }
    if (
      pr.securityFiles.length > 0 &&
      !pr.securityReviewed &&
      pr.batch?.security !== "pass"
    ) {
      gaps.push(
        `#${pr.number}: changes a security path (${pr.securityFiles.join(", ")}) and has no passing security-review marker (${formatMarker({ kind: "security-review", sha: pr.head })})`,
      );
    }
  }
  // Where groups land, a PR's own marker may leave its checks to a group's.
  for (const pr of GROUP_BASES.includes(data.branch) ? prs : []) {
    if (!pr.reviewed || pr.checks.length || pr.batch || pr.group) continue;
    gaps.push(
      `#${pr.number}: its review marker names no checks, and ${pr.groupProblem ?? "no group marker names it"}; run its checks at its merged head and post the marker with them`,
    );
  }
  // More than one PR of a group on a security path: merge-group.mjs needs one security review of the tree tested.
  // After a stop, one of a later tree that holds them counts too, and the latest tree reviewed decides.
  const secure = new Map();
  for (const pr of prs.filter((p) => p.group && p.securityFiles.length)) {
    secure.set(pr.group.tree, [...(secure.get(pr.group.tree) ?? []), pr]);
  }
  for (const [first, ...rest] of secure.values()) {
    const { trees } = first.group;
    const verdicts = trees.map(
      (t) =>
        marker("security-review", {
          head: t.tree,
          comments: prs.find((p) => p.number === t.on).comments,
        })?.verdict,
    );
    if (!rest.length || verdicts.findLast(Boolean) === "pass") continue;
    const { on, tree } = trees.at(-1);
    gaps.push(
      `${[first, ...rest].map((p) => `#${p.number}`).join(", ")}: each changes a security path, and #${on} has no passing security-review marker of their combined version (${formatMarker({ kind: "security-review", sha: tree })})`,
    );
  }
  // A clean sync needs no review; a conflicted one needs a review of its
  // resolutions, at its head.
  const syncs = data.syncs.map((x) => ({
    ...x,
    reviewed: marker("review", x)?.verdict === "pass",
  }));
  for (const x of syncs) {
    if (!x.clean && !x.reviewed) {
      gaps.push(
        `#${x.number}: a sync whose merge is not the clean merge of its parents (${x.conflicted ? "it conflicts" : "its tree differs"}${x.resolved.length ? `: ${x.resolved.join(", ")}` : ""}), with no passing review marker (${formatMarker({ kind: "review", sha: x.head })}) of the resolution`,
      );
    }
  }
  for (const x of syncs) {
    if (!x.landedClean) {
      gaps.push(
        `#${x.number}: its merge into the branch (${short(x.mergeSha)}) is not the clean merge of the branch and the sync head (${x.landedDiffers.join(", ") || "it conflicts"})`,
      );
    }
  }
  gaps.push(...(data.collectGaps ?? []));
  // Fail closed: every first-parent commit is a PR's squash (by GitHub's
  // merge commit for it) or a sync PR's merge.
  for (const c of data.unattributed) {
    gaps.push(
      `${short(c.sha)} "${c.subject}": on the branch's first-parent line but not a PR's squash or a sync PR's merge${c.why ? ` (it ${c.why})` : ""}`,
    );
  }
  for (const c of data.commits) {
    if (c.parents.length > 1) continue; // DCO skips merge commits.
    if (!/^Signed-off-by: .+ <.+>/m.test(c.body)) {
      gaps.push(`${short(c.sha)} "${c.subject}": no DCO Signed-off-by`);
    }
  }
  const ci = ciState(data.runs);
  if (!ci.green) {
    gaps.push(
      ci.list.length === 0
        ? `${short(data.tip)}: no CI run on the tip`
        : `${short(data.tip)}: the tip's latest CI is not green (${ci.list
            .filter((r) => r.conclusion !== "success" && !r.macs)
            .map((r) => `${r.workflowName}: ${r.conclusion || r.status}`)
            .join(", ")})`,
    );
  }
  if (data.mainMerge?.error) {
    gaps.push(
      `${short(data.tip)}: could not check the merge into main (${data.mainMerge.error})`,
    );
  } else if (data.mainMerge && !data.mainMerge.clean) {
    gaps.push(
      `${short(data.tip)}: does not merge cleanly into main (${data.mainMerge.conflicts.join(", ")}); merge main into the branch with a sync PR`,
    );
  }
  const gateRun = data.gateRun;
  if (gateRun && gateRun.conclusion !== "success" && !gateRun.macs) {
    gaps.push(
      `${short(data.tip)}: the newest gate run on the tip concluded ${gateRun.conclusion || gateRun.status}${gateRun.url ? ` (${gateRun.url})` : ""}; it settles the marks, an older passing run does not, so re-run the gates`,
    );
  }
  const marks = gateMarks(data.statuses);
  for (const [gate, state] of Object.entries(marks)) {
    // A gate run that lacks only Macs judged its platform gate by them.
    const macOnly = gate === "publisher/cross-platform" && gateRun?.macs;
    if (state !== "success" && !macOnly) {
      gaps.push(`${short(data.tip)}: gate mark ${gate} is ${state}`);
    }
  }
  const reverts = data.commits.filter((c) => /^revert\b/i.test(c.subject));
  const fixForwards = prs.filter(
    (p) => p.labels.includes("fix-forward") || /fix-forward/i.test(p.title),
  );
  return {
    ...data,
    prs,
    flagged,
    anyFlagged,
    gaps,
    ci,
    marks,
    syncs,
    reverts,
    fixForwards,
  };
}

function prLine(pr) {
  return `- [#${pr.number}](${pr.url}) ${mdText(pr.title)} (head \`${short(pr.head)}\`)`;
}

/** The specs among `checks` (`name=result`) that ran no test, for the end of a line; "" for none. */
function noTests(checks) {
  const specs = checks
    .filter((c) => /^spec:.*=skipped$/.test(c))
    .map((c) => c.slice("spec:".length, -"=skipped".length));
  return specs.length ? `; ran no test: ${specs.join(", ")}` : "";
}

/** A PR's review marker at its head: verdict, tier and the checks it names; or its batch record. */
function reviewLine(p) {
  if (!p.reviewed && p.batch) {
    const { on, reviewed, merged, commit, checks } = p.batch;
    return `batch record on #${on}: reviewed at \`${short(reviewed)}\`, merged at \`${short(merged)}\`; the checks ran once, on the combined commit \`${short(commit)}\`, not at this head: ${checks.join(", ")}`;
  }
  if (!p.review) return "missing";
  const tier = p.review.tier ? `, tier ${p.review.tier}` : "";
  const checks = p.checks.length
    ? `; checks: ${p.checks.join(", ")}${noTests(p.checks)}`
    : "";
  const next = p.group?.next
    ? `, which stopped after landing it; the group on #${p.group.next} was tested on top of it`
    : "";
  const group = p.group
    ? `; checked once as a group (${p.group.prs.map((n) => `#${n}`).join(", ")}; marker on #${p.group.on}, tree \`${short(p.group.tree)}\`${next}): ${p.group.checks.join(", ")}${noTests(p.group.checks)}`
    : "";
  return `${p.review.verdict} at \`${short(p.head)}\`${tier}${checks}${group}`;
}

function securityLine(p) {
  if (p.securityReviewed) return `pass at \`${short(p.head)}\``;
  return p.batch
    ? `${p.batch.security} in the batch record on #${p.batch.on}`
    : "missing";
}

function list(lines, empty = "- None.") {
  return lines.length ? lines.join("\n") : empty;
}

/** The public Markdown. It never holds the consumer rows. */
/**
 * A ledger's named exception, as flagged lines. Each rewording comes with its
 * id and both texts, whole, in code blocks: the patch's one approval is given
 * on this page, and a text cannot hide or rewrite what follows it.
 */
function ledgerExceptionLines(e) {
  const adds = Array.isArray(e.adds) ? e.adds.join("; ") : e.adds;
  const head =
    `- Named exception (ledger), #${mdText(String(e.issue))}` +
    (e.pr ? `, PR #${mdText(String(e.pr))}` : "") +
    `: ${mdText(e.what)} Adds: ${mdText(adds)} Approved by: ${mdText(e.approvedBy)}`;
  if (!e.rewords.length) return [head];
  return [
    head,
    ...e.rewords.flatMap((w) => [
      `  - Rewording of a message text, ${code(w.id)}, was:`,
      "",
      ...fenced(w.from, "    "),
      "",
      "    now:",
      "",
      ...fenced(w.to, "    "),
      "",
    ]),
  ];
}

export function renderMarkdown(r) {
  const verdict = r.anyFlagged
    ? "**flagged for the maintainer**"
    : "**nothing flagged**";
  const title =
    r.mode === "patch" && r.branch === "main"
      ? `# Landing report: patch ${r.version} (\`${short(r.base)}..${short(r.tip)}\`)`
      : `# Landing report: \`${r.branch}\` → \`main\` at \`${short(r.tip)}\``;
  const security = new Set(r.prs.filter((p) => p.securityFiles.length));
  const surface = new Set(
    r.prs.filter((p) => !security.has(p) && p.surfaceFiles.length),
  );
  const other = r.prs.filter((p) => !security.has(p) && !surface.has(p));
  const flaggedLines = [
    ...r.flagged.security.map((f) => `- Security path: ${code(f)}`),
    ...r.flagged.surface.map(
      (f) => `- Annotation or API surface (CODEOWNERS): ${code(f)}`,
    ),
    ...r.flagged.migrations.map((m) => `- Migration: ${code(m)}`),
    ...r.flagged.infra.map((f) => `- Infrastructure: ${code(f)}`),
    ...r.flagged.exceptions.map((e) => `- Named exception: ${mdText(e)}`),
    ...r.flagged.ledgerExceptions.flatMap(ledgerExceptionLines),
  ];
  const landing =
    r.branch === "main"
      ? []
      : [
          r.landingPr
            ? `Landing PR: [#${r.landingPr.number}](${r.landingPr.url}) at \`${short(r.landingPr.headRefOid)}\`${r.landingPr.headRefOid === r.tip ? "" : ` (not the tip, \`${short(r.tip)}\`)`}.`
            : `No landing PR is open: this is \`${r.branch}\`'s tip against \`main\`.`,
          "",
          r.mainMerge?.error
            ? `Could not check whether the tip merges into \`main\`: ${code(r.mainMerge.error)}.`
            : r.mainMerge?.clean
              ? "The tip merges into `main` cleanly."
              : `The tip does not merge into \`main\` cleanly: ${(r.mainMerge?.conflicts ?? []).map((f) => code(f)).join(", ")}.`,
          "",
        ];
  const out = [
    title,
    "",
    verdict,
    "",
    ...landing,
    "## Flagged for the maintainer",
    "",
    list(flaggedLines, "- Nothing flagged."),
    "",
  ];
  if (r.gaps.length) {
    out.push("## Gaps", "", list(r.gaps.map((g) => `- ${mdText(g)}`)), "");
  }
  out.push(
    "## 1. Security-path PRs",
    "",
    list(
      [...security].map(
        (p) =>
          `${prLine(p)}\n  - Paths: ${p.securityFiles.map((f) => `${code(f)}`).join(", ")}\n  - Security review: ${securityLine(p)}\n  - Review: ${reviewLine(p)}`,
      ),
    ),
    "",
    "## 2. Annotation- and API-surface PRs",
    "",
    list(
      [...surface].map(
        (p) =>
          `${prLine(p)}\n  - Paths: ${p.surfaceFiles.map((f) => `${code(f)}`).join(", ")}\n  - Review: ${reviewLine(p)}`,
      ),
    ),
    "",
    "## 3. Every other PR",
    "",
    list(
      other.map((p) => {
        return `${prLine(p)}\n  - Review: ${reviewLine(p)}`;
      }),
    ),
    "",
    "## 4. Reverts and fix-forwards",
    "",
    list([
      ...r.reverts.map(
        (c) => `- Revert \`${short(c.sha)}\`: ${mdText(c.subject)}`,
      ),
      ...r.fixForwards.map((p) => `- Fix-forward: ${prLine(p).slice(2)}`),
      ...r.syncs.map(
        (x) =>
          `- Main merged in by [#${x.number}](${x.url}) at \`${short(x.mergeSha)}\` (main \`${short(x.mainSha)}\`): ${
            !x.clean
              ? `${x.conflicted ? "conflicted" : "not the clean merge"}, resolved in ${x.resolved.map((f) => `${code(f)}`).join(", ") || "(unknown)"}; review ${x.reviewed ? "done" : "missing"}`
              : "clean"
          }`,
      ),
    ]),
    "",
    "## 5. Migrations added",
    "",
    list(r.migrations.map((m) => `- ${code(m)}`)),
    "",
    "## 6. Changesets and upgrade rows",
    "",
    list(
      r.changesets.map(
        (c) => `- ${code(c.file)} (${c.level}): ${mdText(c.note)}`,
      ),
      "- No changesets.",
    ),
    "",
    `Rows added to ${code(r.upgradeDoc)}:`,
    "",
    list(
      r.upgradeRows.map((l) => `    ${l}`),
      "- None.",
    ),
    "",
    "## 7. CI and gate marks on the tip",
    "",
    list(
      r.ci.list.map(
        (x) =>
          `- ${x.workflowName}: ${resultOf(x)}${x.url ? ` ([run](${x.url}))` : ""}`,
      ),
      "- No CI run on the tip.",
    ),
    "",
    ...(r.gateRun
      ? [
          `Gate marks from the newest gate run on the tip: ${resultOf(r.gateRun)}${r.gateRun.url ? ` ([run](${r.gateRun.url}))` : ""}.`,
          "",
        ]
      : r.branch === "main"
        ? []
        : [
            `The release gates have not been dispatched for this tip: \`gh workflow run release-gates.yml --ref ${r.branch}\` when it is the candidate.`,
            "",
          ]),
    list(
      Object.entries(r.marks).map(
        ([g, s]) => `- \`${g}\`: ${s}${markNote(r.statuses, g)}`,
      ),
    ),
    "",
  );
  return out.join("\n");
}

/** The private appendix: consumer rows and scan counts. Written only to a local file. */
export function renderPrivate(r, consumerRows, scanCounts) {
  return [
    `# Private appendix: ${r.mode} ${r.version} at ${short(r.tip)}`,
    "",
    "Not for GitHub.",
    "",
    "## Consumer rows",
    "",
    consumerRows?.trim() || "None given.",
    "",
    "## Scan counts",
    "",
    scanCounts
      ? Object.entries(scanCounts)
          .map(([k, v]) => `- ${k}: ${v}`)
          .join("\n") || "- No open alerts."
      : "- Unavailable.",
    "",
  ].join("\n");
}

function scanCountsOf(io, r) {
  try {
    const alerts = json(io, [
      "api",
      `repos/${io.repo ?? repo()}/code-scanning/alerts?state=open&per_page=100&ref=${r.mode === "patch" ? r.tip : `refs/heads/${r.branch}`}`,
    ]);
    const counts = {};
    for (const a of alerts) {
      const sev =
        a.rule?.security_severity_level ?? a.rule?.severity ?? "unknown";
      counts[sev] = (counts[sev] ?? 0) + 1;
    }
    return counts;
  } catch {
    return null;
  }
}

/** Run the command; returns `{ code, out, err }`. */
export function run(argv, io) {
  let opts;
  try {
    opts = parseArgs(argv);
  } catch (e) {
    return {
      code: 2,
      out: "",
      err: `${e.message}\nUsage: landing-report.mjs <minor or patch> [--dry-run] [--skip-run <id>] | --patch <version> <prev-tag>..<commit> [--json] [--private-out <path>] [--consumer-rows <path>] [--exception <text>] [--ledger <path>]`,
    };
  }
  const report = assess(collect(opts, io));
  const out = opts.json
    ? JSON.stringify(
        {
          mode: report.mode,
          version: report.version,
          base: report.base,
          tip: report.tip,
          anyFlagged: report.anyFlagged,
          flagged: report.flagged,
          gaps: report.gaps,
          prs: report.prs.map((p) => ({
            number: p.number,
            title: p.title,
            head: p.head,
            securityFiles: p.securityFiles,
            surfaceFiles: p.surfaceFiles,
            review: p.review?.verdict ?? null,
            tier: p.review?.tier ?? null,
            checks: p.checks,
            securityReview: p.securityReviewed,
            batch: p.batch ?? null,
            group: p.group ?? null,
          })),
          migrations: report.migrations,
          changesets: report.changesets,
          upgradeRows: report.upgradeRows,
          ci: report.ci.list,
          marks: report.marks,
          landingPr: report.landingPr,
          mainMerge: report.mainMerge,
          syncs: report.syncs.map((x) => ({
            number: x.number,
            mainSha: x.mainSha,
            clean: x.clean,
            resolved: x.resolved,
            reviewed: x.reviewed,
            landedClean: x.landedClean,
          })),
        },
        null,
        2,
      )
    : renderMarkdown(report);
  if (opts.privateOut) {
    const rows = opts.consumerRows ? io.readFile(opts.consumerRows) : "";
    io.writeFile(
      opts.privateOut,
      renderPrivate(report, rows, scanCountsOf(io, report)),
    );
  }
  let code = 0;
  let err = "nothing flagged";
  if (opts.dryRun) {
    // Only a conflict with main blocks the landing now; every other gap is
    // closed before the landing, so the dry run reports it and passes.
    if (report.mainMerge?.error) {
      code = 1;
      err = `landing report error: could not check the merge into main (${report.mainMerge.error})`;
    } else if (report.mainMerge && !report.mainMerge.clean) {
      code = 1;
      err = `landing blocked: the tip does not merge cleanly into main (${report.mainMerge.conflicts.join(", ")})`;
    } else if (report.gaps.length || report.anyFlagged) {
      code = 3;
      err = `landing dry run: ${report.gaps.length} gap(s) to close before the landing${report.anyFlagged ? ", flagged for the maintainer" : ""}`;
    }
    return { code, out, err };
  }
  if (report.gaps.length) {
    code = 1;
    err = `landing blocked:\n${report.gaps.map((g) => `  ${g}`).join("\n")}`;
  } else if (report.anyFlagged) {
    code = 3;
    err = "flagged for the maintainer";
  }
  return { code, out, err };
}

function sh(cmd) {
  return (args) =>
    execFileSync(cmd, args, {
      encoding: "utf8",
      maxBuffer: 64 * 1024 * 1024,
      stdio: ["ignore", "pipe", "pipe"],
    });
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const { code, out, err } = run(process.argv.slice(2), {
    git: sh("git"),
    gh: sh("gh"),
    readFile: (p) => fs.readFileSync(p, "utf8"),
    // A gate run's `gate-marks` record (gate-reuse.mjs), downloaded to a temp dir.
    gateRecord: (runId) => {
      const dir = fs.mkdtempSync(path.join(os.tmpdir(), "gate-marks-"));
      try {
        sh("gh")([
          "run",
          "download",
          String(runId),
          "-R",
          repo(),
          "-n",
          ARTIFACT,
          "-D",
          dir,
        ]);
        return JSON.parse(
          fs.readFileSync(path.join(dir, "marks.json"), "utf8"),
        );
      } finally {
        fs.rmSync(dir, { recursive: true, force: true });
      }
    },
    writeFile: (p, t) => fs.writeFileSync(p, t, { mode: 0o600 }),
  });
  if (out) console.log(out);
  if (err) console.error(err);
  process.exit(code);
}
