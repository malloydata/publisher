#!/usr/bin/env node
// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Merge pull requests once the checks and reviews their base branch needs are on
// the head they had when this ran.
//
//   node scripts/release/merge-when-green.mjs [--dry-run] [--interval <seconds>]
//     [--wait-timeout <minutes>] [--base <branch>] [--poller | --poller-dir <dir>] <pr>...
//
// For each PR it:
//   1. pins the head sha now;
//   2. waits while any run of a workflow that reports a required check is
//      queued, in progress or waiting for that head, so a failure left over
//      from an earlier run (a close and reopen, a rerun) is never read while
//      its replacement is still coming. Runs of other workflows (CodeQL's
//      dynamic run, say) are ignored;
//   3. waits until every status check the base branch's rulesets require
//      (`GET /repos/{owner}/{repo}/rules/branches/{branch}`) has reported by
//      name, and each passed or was skipped (the newest run of each
//      check name counts, so a cancelled run a newer run superseded is
//      ignored). A required check that failed is reported, never retried: a
//      flake gets its `ci:flake` issue first, then a rerun, then this again.
//      Into `release/<minor>` the rules require `DCO` only, and no other check
//      starts by itself: see FULL_RUNS below;
//   4. checks the reviews AT THE PINNED HEAD, by where the PR goes
//      (docs/release-process.md):
//      - a PR of ours (opened from this repository by the maintainer's account,
//        which the agents use, or the author App), into `main` or a release
//        branch: the maintainer's approval only when it is breaking (a `!`
//        title, a changeset above `patch`, or a title that cannot be read) or
//        changes an ASK_PATHS file (security-paths.mjs); an edit to a release
//        plan does not count when the review marker says `plan: records-only`.
//        A breaking change
//        needs none when the PR's body links the maintainer's approval of its
//        design, in the comment the review marker's `design:` names
//        (designApproved). Into `main` it also needs the independent
//        `review` marker at the head, and on a security path, unless the
//        maintainer approved that head, the `security-review` one. Those two
//        markers, and any marker's `plan:` and `design:`, count only in an unedited
//        comment from the maintainer's account or the reviewer App;
//      - anyone else's PR into a release branch: always the maintainer's approval;
//      - anyone else's PR into `main`: if a changed file matches a
//        `.github/CODEOWNERS` pattern (gitignore-style globs, the last match
//        wins), the owner's approval: an APPROVED review whose commit is the
//        head, or a PR comment by the owner whose first line is exactly
//        "Maintainer review (YYYY-MM-DD): approved at head <the full 40-character sha>",
//        for example "Maintainer review (2026-12-20): approved at head a1b2c3d4e5f60718293a4b5c6d7e8f9012345678". The comment
//        form exists because agents open PRs from the owner's account and GitHub
//        takes no review from a PR's author;
//      - any PR into `main`, when its diff is platform-sensitive (this runs
//        scripts/ci/cross-platform-match.mjs on it; a diff it cannot read is
//        refused) or a person added the PLATFORM_LABEL, PLATFORM_CHECK passed AT
//        THE PINNED HEAD. The label is display only: one the workflow failed to
//        write, or a person removed, skips nothing. The suite runs once per
//        flagged PR, on its reviewed head: with the review marker for the pinned
//        head present (newestMarker, full sha) and no run there, it dispatches
//        PLATFORM_WORKFLOW on the PR's branch at the pin, beside the head's
//        Linux CI (without the marker, once the merge needs it), and waits, timed out `--wait-timeout` after the dispatch if
//        no run starts. A push voids the review and so the run; a pass at an
//        older head counts for nothing;
//      - into `release/<minor>`: the independent reviewer's
//        marker, review-tier.mjs --run's result block,
//        `<!-- review: pass @<full sha> tier: <tier> checks: drift=pass,typecheck=pass,lint=pass,spec:<path>=pass -->`,
//        whose tier is not below what review-tier.mjs computes from the diff
//        and whose checks are exactly the ones it derives at that sha, each
//        passed (a spec file that ran no test is `skipped`: named, not held), run by the REVIEWER on a scratch worktree of that head (an
//        author's own run counts for nothing: every agent pushes as the
//        maintainer; a low-tier PR merges on the block alone); and when a changed
//        file is on the SECURITY_PATHS list (security-paths.mjs) an agent
//        security review marker, `<!-- security-review: pass @<full sha> -->`, each
//        in a comment by a member with write access naming the head by its
//        full 40-character sha (a prefix reads as a fail), not hidden. The newest marker of a kind naming the head
//        decides, so a later `fail` voids an earlier `pass`, and a marker that
//        is not exactly a pass reads as a fail. And the branch is not red: a
//        red branch (branch-watch.mjs) holds every PR but a clean sync merge
//        or one labelled FIX_LABEL, until it is green again. A head behind
//        the branch merges behind unless the commits it lacks touch a file
//        it touches, a lockfile or a security path, or cannot all be read
//        (behindRefusal); a shared file under docs/ (*.md) that neither side
//        renames refuses only when GitHub does not report the PR MERGEABLE.
//        A sync merge must sit on the tip. A sync merge is
//        compared with a clean merge of its parents (syncMergeExtra): equal,
//        it carries no tier; any difference is tiered and checked as above.
//        And the full Linux build and the connection integration tests
//        (FULL_RUNS) passed on the pinned head, in runs dispatched on its
//        branch: GitHub does not list those among the PR's checks, so they are
//        read by workflow and commit (fullRuns). A failed or cancelled
//        one refuses; a missing one, or one of another commit, refuses after
//        UNLISTED_LOOKS rounds; an unfinished one is waited for. Only a documentation-only PR (scripts/ci/docs-only.mjs)
//        needs none; a sync merge needs them too;
//      - this repository's `release/<major>.<minor>` into `main`, the landing:
//        main's required checks, every check on the branch's tip passed
//        (its push run, the security scans and the release gates' GATE_CHECKS
//        among them, the gates read from the runs of release-gates.yml on that
//        commit, gateJobs; no Mac job counts, and those of the final code
//        that have not passed are named, unavailable-macs.mjs), the minor's upgrade guide assembled and current in the
//        pinned commit's own tree (from 0.30, upgrade-guide.mjs), and an
//        APPROVED review at the head by a member with write access who
//        wrote, or co-authored, no commit on the branch, or, logged as an
//        exception in docs/process-decisions/exceptions/<pr>.md on main, the maintainer's
//        approval at the head with the independent review marker. A patch
//        line (`release/<x.y.z>`, z above 0) needs no exception file, and is
//        refused, whoever approves, when a commit on it has a breaking title or
//        a changeset it adds or changes is above `patch`, or when it fails the
//        patch gate or has more than five fixes and its ledger does not quote
//        the maintainer's yes to that (patch-landing.mjs). An edited or hidden
//        approval comment counts for nothing, here and for a code-owned path;
//   5. runs `gh pr merge <n> --<method> --admin --match-head-commit <sha>`:
//      `--squash` for a PR, its subject the title checked above, `--merge` for a sync merge (a `sync/<minor>-<sha10>`
//      branch whose head is a merge of that main commit into
//      `release/<minor>`: isSyncMerge, realSyncMerge) and
//      LANDING_METHOD for the landing;
//   6. into a release branch, reads what landed: it must be the clean merge of
//      the pinned head onto the branch's tip read before the decision, straight
//      after that tip (landedAt). If not, it says so, merges nothing more and
//      exits 1.
//
// This script, and merge-group.mjs through it, is the only way a PR is merged.
//
// With PUBLISHER_AGENT_IDENTITY=apps, a review marker counts only from the
// reviewer App's bot or a maintainer by user id (identities.mjs).
//
// A head that moved since pinning is refused, never merged, and a PR found
// merged at another head than the pin is reported as a failure. A GitHub outage
// (a DNS failure, a refused connection, a 5xx, a rate limit) is waited out with
// backoff, never read as a decision, for no longer than `--wait-timeout`. A required check that has not reported or stays pending,
// or a relevant run still queued, after `--wait-timeout` minutes (default 90) ends the run
// with exit 2, naming what is still pending. `--dry-run` prints each decision once and merges nothing.
// `--base` names the branch the PRs target (default `main`); a PR into another
// branch is refused. There is no other merge logic: no labels, no release steps.
// merge-group.mjs lands PRs tested together, each decided by decide() here.
//
// `--poller` (or `--poller-dir <dir>`) waits on the shared PR poller's state
// (pr-poller.mjs) instead of reading GitHub every round; every decision it acts
// on is still made from GitHub, and with no poller running it reads GitHub as
// without the flag (mergeWhenGreen).

import { spawnSync } from "node:child_process";
import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { branchApi, branchState as readBranchState, FIX_LABEL, IGNORED, isMac, windowsPassed } from "./branch-watch.mjs";
import {
  checksVerdict,
  ghRun,
  isGitTransient,
  isTransient,
  newestPerRun,
  requiredCheckNames,
  TransientError,
} from "./required-checks.mjs";
import {
  acceptable,
  below,
  cannotSkip,
  computeTier,
  deriveChecks,
  gitRepo,
  ranNoTest,
} from "./review-tier.mjs";
import { parseChangeset } from "./changesets.mjs";
import { appsOn, IDENTITIES, isAppBot, isMaintainer, prComments } from "./identities.mjs";
import {
  bucketOf,
  designApprovalLinks,
  designStatement,
  exceptionLogged,
  exceptionPath,
  hasLabel,
  maintainerMarker,
  maintainerSaid,
  maintainerStatement,
  PLAN_RECORDS_ONLY,
  PLATFORM_CHECK,
  PLATFORM_LABEL,
  platformAtHead,
  markerAtHead,
  MEMBERS,
  newestMarker,
  releaseMinor,
  syncBranch,
} from "./markers.mjs";
import {
  defaultDir as pollerDir,
  register as registerWatch,
  snapshot as pollerSnapshot,
  unregister as unregisterWatch,
} from "./pr-poller.mjs";
import { ALL_SECURITY_PATHS as SECURITY_PATHS, ASK_PATHS } from "./security-paths.mjs";
import { parseTitle } from "./titles.mjs";
import { GATE_PREFIX, macNames, macsNotPassed, macsToSkip, macTests, NOTE, ROLLUP } from "./unavailable-macs.mjs";
import { checkPatch } from "./patch-landing.mjs";
import { check as checkUpgradeGuide, gitTree } from "./upgrade-guide.mjs";
import { isDocsOnly } from "../ci/docs-only.mjs";
import { fromPullRequestFiles, match as platformRuleMatch } from "../ci/cross-platform-match.mjs";

export { checksVerdict, ghRun, isTransient, requiredCheckNames, TransientError };

const CODEOWNERS = new URL("../../.github/CODEOWNERS", import.meta.url);

/** Workflow-run statuses that mean a run for the head has not finished. */
const LIVE_RUN = new Set(["queued", "in_progress", "waiting", "requested", "pending"]);

/** The live statuses that mean a run has not started; these are timed out. */
const NOT_STARTED = new Set(["queued", "waiting", "requested", "pending"]);

/** The longest wait between rounds while GitHub is unreachable, in seconds. */
const MAX_BACKOFF = 900;

/**
 * How `release/<minor>` lands on `main`: a merge commit, so each PR's squash
 * keeps its title, number and revertable diff on main's history, and bisect
 * reaches it (docs/release-process.md, section 3).
 */
export const LANDING_METHOD = "merge";

/** GitHub lists at most this many commits, and this many files, of a pull request. */
const PR_COMMIT_LIMIT = 250;
const PR_FILE_LIMIT = 3000;

/** Repository permissions that may approve a landing or post a review marker. */
const WRITERS = new Set(["admin", "maintain", "write"]);

/**
 * The checks every PR into a release branch runs locally (review-tier.mjs
 * adds the specs its diff needs): `bun run test:drift`, the typecheck, lint.
 */
export const LOCAL_CHECKS = ["drift", "typecheck", "lint"];

/** The one CI check a PR into a release branch needs: the DCO App's. */
export const DCO_CHECK = "DCO";

/**
 * The full Linux build and the connection integration tests, which a PR into a
 * release branch needs on its head, or its group on the combined version.
 */
export const FULL_RUNS = ["build.yml", "connection-integration-tests.yml"];

/** How often what landed is looked for, and the wait between, in milliseconds. */
const LOOKS = 6;
const LOOK_WAIT = 5000;

/** How many rounds a full run may be missing before it is refused: a run dispatched a moment ago is not listed at once. */
const UNLISTED_LOOKS = 3;

/** The macOS and Windows roll-up and its label are markers.mjs's. */
export { PLATFORM_CHECK, PLATFORM_LABEL };

/** The workflow that runs PLATFORM_CHECK, dispatched on a flagged PR's branch. */
export const PLATFORM_WORKFLOW = "cross-platform-nightly.yml";

/**
 * The release gates' roll-ups a landing needs on the branch's tip: a dispatch
 * of release-gates.yml on the branch, whose run the gates on the landing merge
 * commit reuse, since it has the tip's tree (gate-reuse.mjs).
 */
export const GATE_CHECKS = [
  "Gate (Windows) / Platform: (Windows)",
  "Gate (main thread) / main-thread regression",
  "Gate (upgrade) / upgrade test",
];

/**
 * The security scans. They run on each push to a release branch, not on its
 * PRs, so a landing sees them among the tip's checks. The image scan is one
 * check per platform of image-scan.yml (a spec compares them). A run skipped as
 * a whole, as on a draft, reports it once instead, its name still holding
 * `${{ matrix.platform }}`: no scan, so it is not one of these.
 */
export const SECURITY_CHECKS = [
  "Trivy filesystem scan (vulnerabilities)",
  "Trivy config scan (Dockerfiles)",
  "Trivy secret scan",
  "Trivy image scan (built from source, linux/amd64)",
  "Trivy image scan (built from source, linux/arm64)",
  "CodeQL",
];

// ---- CODEOWNERS ------------------------------------------------------------

/** Rules in file order: `{ pattern, owners }`. Comments and blanks are dropped. */
export function parseCodeowners(text) {
  const rules = [];
  for (const raw of text.split(/\r?\n/)) {
    const line = raw.replace(/(^|\s)#.*$/, "").trim();
    if (!line) continue;
    const [pattern, ...owners] = line.split(/\s+/);
    rules.push({ pattern, owners, regex: patternToRegex(pattern) });
  }
  return rules;
}

/**
 * A gitignore-style pattern as a regex over a repo-relative path. A pattern
 * with no inner slash matches at any depth; a leading slash anchors it at the
 * root; a trailing slash means a directory. Whatever the pattern names, a path
 * under it matches too.
 */
export function patternToRegex(pattern) {
  let p = pattern;
  const dirOnly = p.endsWith("/");
  if (dirOnly) p = p.slice(0, -1);
  const anchored = p.startsWith("/") || p.includes("/");
  if (p.startsWith("/")) p = p.slice(1);
  let body = "";
  for (let i = 0; i < p.length; i++) {
    const c = p[i];
    if (c === "*") {
      if (p[i + 1] === "*") {
        i++;
        if (p[i + 1] === "/") {
          i++;
          body += "(?:.*/)?";
        } else {
          body += ".*";
        }
      } else {
        body += "[^/]*";
      }
    } else if (c === "?") {
      body += "[^/]";
    } else {
      body += c.replace(/[.+^${}()|[\]\\]/g, "\\$&");
    }
  }
  const prefix = anchored ? "^" : "^(?:.*/)?";
  return new RegExp(`${prefix}${body}(?:/.*)?$`);
}

/** The last rule that matches `file`, or null. A rule with no owners unowns it. */
export function ownersOf(rules, file) {
  let hit = null;
  for (const rule of rules) if (rule.regex.test(file)) hit = rule;
  return hit && hit.owners.length ? hit.owners : null;
}

/** The files that are owned, each with its owners. */
export function ownedFiles(rules, files) {
  const out = [];
  for (const file of files) {
    const owners = ownersOf(rules, file);
    if (owners) out.push({ file, owners });
  }
  return out;
}

/** The changed files on the SECURITY_PATHS list. */
export function securityFiles(files, patterns = SECURITY_PATHS) {
  const res = patterns.map(patternToRegex);
  return files.filter((f) => res.some((re) => re.test(f)));
}

// ---- Approval --------------------------------------------------------------

const login = (s) => String(s ?? "").replace(/^@/, "").toLowerCase();

/**
 * Whether `owners` approved `head`: an APPROVED review on that commit, or a
 * comment whose first line is exactly
 * "Maintainer review (YYYY-MM-DD): approved at head <the full head sha>".
 * Team owners (`@org/team`) cannot be checked here and never count.
 */
export function approvedAtHead({ owners, head, reviews, comments, env = process.env }) {
  if (!owners.length) return null;
  const people = new Set(
    owners.filter((o) => !o.includes("/")).map(login),
  );
  // Each person's latest decisive review counts: a later CHANGES_REQUESTED voids an earlier approval.
  const latest = new Map();
  for (const r of reviews ?? []) {
    if (r.state === "COMMENTED" || r.state === "PENDING") continue;
    latest.set(login(r.author?.login), r);
  }
  const review = [...latest].some(
    ([who, r]) => people.has(who) && r.state === "APPROVED" && r.commit?.oid === head,
  );
  if (review) return "review";
  // The comment grammar, and who may post it with the agent Apps on, are markers.mjs's.
  const comment = (comments ?? []).some((c) => maintainerSaid({ comment: c, head, people, env }));
  return comment ? "comment" : null;
}

export { exceptionLogged, exceptionPath, markerAtHead, newestMarker };

/** How an approval of `pinned` is written, for a refusal's text. */
const approvalForm = (pinned) =>
  `approval at ${pinned.slice(0, 10)} (a review on that commit, or a comment whose first line is ` +
  `"Maintainer review (YYYY-MM-DD): approved at head ${pinned}")`;

// ---- What the maintainer is asked about --------------------------------------

/**
 * The PR's `{ title, body, ours }`. It is ours when it is from a branch of this
 * repository, opened by a maintainer's account (which the agents use) or the
 * author App; anything else is a contributor's or a colleague's.
 */
function readPull(gh, pr, { isCrossRepository }) {
  const { title, body, author } = view(gh, pr, "title,body,author");
  const who = login(author?.login).replace(/^app\//, ""); // `gh pr view` names an App `app/<slug>`
  const ours = author?.is_bot
    ? isAppBot({ login: who, is_bot: true }, "author")
    : IDENTITIES.maintainers.some((m) => login(m.login) === who);
  return { title, body, ours: isCrossRepository === false && ours };
}

const inPlans = (file) => file.startsWith("docs/plans/");

/**
 * Why a PR of ours is asked about: `{ breaking, paths }`, both empty when it is
 * not. `breaking` holds a title with `!`, a changeset above `patch`, and what
 * cannot be read as either; `paths` the changed files on ASK_PATHS. With
 * `recordsOnly`, the reviewer's word that the plan edits record what was already
 * decided, a plan changed where it is does not count; one added, removed or
 * renamed still does.
 */
export function askReasons({ title, changes, tree, recordsOnly = false }) {
  const unread = parseTitle(String(title ?? "")) ? [] : [`the title "${title}", which does not say whether it is breaking`];
  return {
    breaking: [...unread, ...abovePatch({ messages: [String(title ?? "")], changes, tree })],
    paths: securityFiles([...new Set(
      changes.filter((c) => !(recordsOnly && c.status === "modified" && inPlans(c.file))).flatMap(rowPaths),
    )], ASK_PATHS),
  };
}

const DESIGN_COMMENT = `query($id: ID!) {
  node(id: $id) { ... on IssueComment {
    body isMinimized lastEditedAt editor { login }
    author { __typename login ... on User { databaseId } }
    issue { number }
    pullRequest { number merged baseRefName headRefOid files(first: 100) { nodes { path } } }
  } }
}`;

/**
 * Whether every design approval the PR's body links holds, and there is one:
 * a comment never edited or hidden, by a maintainer by user id, that is either
 * a design approval on an issue, or, on a plan's PR merged into main, a design
 * approval or the maintainer's approval of the head that merged. Whether the PR
 * is what was approved is the independent reviewer's to say: the review marker
 * names the same comments (`accepted`), so a link added or changed later never counts.
 */
function designApproved(gh, body, accepted = []) {
  const links = designApprovalLinks(body);
  const same = (a, b) => [...new Set(a)].sort().join() === [...new Set(b)].sort().join();
  return links.length > 0 && same(links.map((l) => l?.comment), accepted) && links.every((link) => {
    if (!link) return false;
    const id = ghCall(gh, ["api", `repos/{owner}/{repo}/issues/comments/${link.comment}`, "--jq", ".node_id"]);
    if (id.status !== 0) return false;
    const c = ghJson(gh, ["api", "graphql", "-f", `id=${id.stdout.trim()}`, "-f", `query=${DESIGN_COMMENT}`, "--jq", ".data.node"]);
    if (!c || c.isMinimized || c.lastEditedAt || c.editor || !isMaintainer(c.author)) return false;
    const plan = c.pullRequest;
    if ((plan ?? c.issue)?.number !== link.number) return false;
    if (!plan) return designStatement(c.body) !== null;
    return plan.merged && plan.baseRefName === "main" &&
      (plan.files?.nodes ?? []).some((f) => inPlans(f.path)) &&
      (designStatement(c.body) !== null || maintainerStatement(c.body)?.sha === plan.headRefOid);
  });
}

/**
 * Whether a PR waits for the maintainer: `{ approved, hold }`, `hold` the
 * reason or null. One that is not ours always does. An approval at the head answers everything; a design
 * approval answers a breaking change, never a changed path.
 */
function maintainerAsk({ gh, rules, pr, pinned, pull, changes, comments, env, tree }) {
  const marker = maintainerMarker({ kind: "review", head: pinned, comments, canWrite: writeAccess(gh), env });
  const recordsOnly = marker?.verdict === "pass" && marker.plan === PLAN_RECORDS_ONLY;
  const ask = askReasons({ title: pull.title, changes, tree, recordsOnly });
  const { reviews } = view(gh, pr, "reviews,comments");
  const owners = ownersOf(rules, ".github/CODEOWNERS") ?? [];
  const approved = Boolean(approvedAtHead({ owners, head: pinned, reviews, comments, env }));
  if (approved || (pull.ours && !ask.breaking.length && !ask.paths.length)) return { approved, hold: null };
  const byDesign = pull.ours && !ask.paths.length;
  const accepted = marker?.verdict === "pass" ? marker.design : [];
  if (byDesign && designApproved(gh, pull.body, accepted)) return { approved, hold: null };
  const what = [
    pull.ours ? "" : "a PR that is not ours",
    ask.breaking.length ? `a breaking change (${ask.breaking.join("; ")})` : "",
    ask.paths.length ? `changed paths (${ask.paths.slice(0, 3).join(", ")}${ask.paths.length > 3 ? ", ..." : ""})` : "",
  ].filter(Boolean).join(" and ");
  return {
    approved,
    hold:
      `asks the maintainer about ${what}: needs their ${approvalForm(pinned)}` +
      (byDesign ? `, or a "Design approved: <link to their comment>" line in the PR body that holds, with that comment's id as the review marker's "design:"` : "") +
      (pull.ours && !recordsOnly && ask.paths.some(inPlans) ? `, or, for the plan, a review marker that says "plan: ${PLAN_RECORDS_ONLY}"` : "") +
      "; not merged",
  };
}

/**
 * How a marker's checks differ from the derived list: `{ missing, extra,
 * failed }`, each a list of check names; all empty when they match. A spec that
 * ran no test (`skipped`) is not a failure: noTestNote names it.
 */
export function checksDiff(marker, wanted = LOCAL_CHECKS) {
  const results = marker?.results ?? {};
  const have = Object.keys(results);
  return {
    missing: wanted.filter((c) => !(c in results)),
    extra: have.filter((c) => !wanted.includes(c)),
    failed: have.filter((c) => !acceptable(c, results[c])),
  };
}

/** The specs a marker says ran no test, for the line a merge prints; "" for none. */
export function noTestNote(marker) {
  const specs = Object.entries(marker?.results ?? {}).filter(([c, r]) => ranNoTest(c, r));
  return specs.length ? `; ran no test: ${specs.map(([c]) => c.slice("spec:".length)).join(", ")}` : "";
}

/** What a merge needs when a marker says specs ran no test that cannot have (cannotSkip). */
export const noSkipReason = (specs) =>
  `a run of ${specs.join(", ")}, which the marker says ran no test, though it holds one and nothing in it can skip`;

/** The tree at a pinned sha, fetched into the clone this runs in on first read. */
function defaultRepoAt(sha) {
  let repo = null;
  const at = () => {
    if (!repo) {
      const f = spawnSync("git", ["fetch", "-q", "origin", sha], { encoding: "utf8" });
      if (f.status !== 0) {
        throw new Error(
          `could not fetch ${sha.slice(0, 10)} to derive its local checks (${(f.stderr ?? "").trim() || `git exited ${f.status}`}); refused`,
        );
      }
      repo = gitRepo(sha);
    }
    return repo;
  };
  // Every method, with every argument: one left out would derive another list than --run did.
  return Object.fromEntries(Object.keys(gitRepo(sha)).map((name) => [name, (...args) => at()[name](...args)]));
}
export { defaultRepoAt };

/**
 * The members who approved `head` by a review and are not in `authors`: each
 * person's latest decisive review counts, as in approvedAtHead.
 */
export function nonAuthorApprovers({ head, reviews, authors, canWrite = () => true }) {
  const latest = new Map();
  for (const r of reviews ?? []) {
    if (r.state === "COMMENTED" || r.state === "PENDING") continue;
    latest.set(login(r.author?.login), r);
  }
  const wrote = new Set([...authors].map(login));
  return [...latest]
    .filter(([who, r]) =>
      who && !wrote.has(who) && MEMBERS.has(r.authorAssociation) &&
      r.state === "APPROVED" && r.commit?.oid === head && canWrite(who))
    .map(([who]) => who);
}

const isReleaseBranch = (ref) => releaseMinor(ref) !== null;

/**
 * A sync of main into a release branch, by its name: this repository's
 * `sync/<minor>-<main sha10>` (markers.mjs, SYNC_BRANCH) into
 * `release/<minor>`, the same minor. The name alone exempts nothing:
 * realSyncMerge checks the head.
 */
export function isSyncMerge({ baseRefName, headRefName, isCrossRepository }) {
  const sync = syncBranch(headRefName);
  return isCrossRepository === false && sync !== null && sync.minor === releaseMinor(baseRefName);
}

/**
 * Whether a sync PR (isSyncMerge) has the shape of a merge of main: its head
 * is a merge commit with exactly two parents, the first on the release branch
 * and the second the main commit its name carries, on `main`. Returns
 * `{ first, second }`, or null. An extra commit on top, or any other shape,
 * is reviewed at its tier like any PR and squashed. The shape says nothing of
 * the tree: decideIntoRelease compares it with a clean merge (syncMergeExtra).
 */
export function realSyncMerge(gh, { baseRefName, headRefName, headRefOid }) {
  const sync = syncBranch(headRefName);
  if (!sync) return null;
  const parents = ghCall(gh, [
    "api", `repos/{owner}/{repo}/commits/${headRefOid}`, "--jq", "[.parents[].sha] | join(\" \")",
  ]);
  if (parents.status !== 0) return null;
  const [first, second, ...more] = parents.stdout.trim().split(/\s+/).filter(Boolean);
  if (!first || !second || more.length || !second.startsWith(sync.sha)) return null;
  // `compare/<sha>...<branch>` is "ahead" or "identical" when the sha is on the branch.
  const on = (sha, branch) => {
    const r = ghCall(gh, [
      "api", `repos/{owner}/{repo}/compare/${sha}...${encodeURIComponent(branch)}`, "--jq", ".status",
    ]);
    return r.status === 0 && ["ahead", "identical"].includes(r.stdout.trim());
  };
  return on(first, baseRefName) && on(second, "main") ? { first, second } : null;
}

/**
 * What a sync merge's head changes beyond a clean merge of its two parents:
 * `git merge-tree --write-tree first second` against the head's tree, as
 * review-tier.mjs reads a diff (`{ file, status, patch, previous }`). Empty
 * when the head is exactly the clean merge. A conflicted merge's tree holds
 * the conflict markers, so its resolutions are the difference. `git` runs one
 * git command and returns spawnSync's result.
 */
export function syncMergeExtra({ first, second, head, git }) {
  const run = (args, ok = [0]) => {
    const r = git(args);
    if (!ok.includes(r.status)) {
      throw new Error(`git ${args[0]} exited ${r.status}: ${(r.stderr ?? "").trim().split("\n").pop()}`);
    }
    return r.stdout ?? "";
  };
  // Exit 1 is a conflicted merge; its tree (the first line) still holds the markers.
  const clean = run(["merge-tree", "--write-tree", "--no-messages", first, second], [0, 1]).split("\n")[0].trim();
  const tree = run(["rev-parse", `${head}^{tree}`]).trim();
  if (clean === tree) return [];
  const STATUS = { A: "added", D: "removed", M: "modified", R: "renamed", T: "modified", C: "added" };
  const fields = run(["diff", "--find-renames", "--name-status", "-z", clean, tree]).split("\0").filter((x) => x !== "");
  const out = [];
  for (let i = 0; i < fields.length; ) {
    const code = fields[i++];
    const renamed = /^[RC]/.test(code);
    const previous = renamed ? fields[i++] : undefined;
    const file = fields[i++];
    const paths = previous ? [previous, file] : [file];
    const text = run(["diff", "--find-renames", clean, tree, "--", ...paths]);
    const at = text.indexOf("\n@@");
    const patch = at < 0 ? null : text.slice(at + 1);
    out.push({
      file, status: STATUS[code[0]] ?? "modified", patch, previous,
      ...(patch == null && code[0] !== "D" && !renamed ? { noPatch: true } : {}),
    });
  }
  return out;
}

/** syncMergeExtra in the clone this runs in, the head fetched first (its parents come with it). */
function defaultMergeExtra({ first, second, head }) {
  const git = (args) => spawnSync("git", args, { encoding: "utf8", maxBuffer: 256 * 1024 * 1024 });
  const f = git(["fetch", "-q", "origin", head]);
  if (f.status !== 0) {
    throw new Error(`could not fetch ${head.slice(0, 10)} (${(f.stderr ?? "").trim() || `git exited ${f.status}`})`);
  }
  return syncMergeExtra({ first, second, head, git });
}

/** The files of a landing's pinned commit, fetched into the clone this runs in. */
function defaultLandingTree(sha) {
  const git = (args) => {
    const r = spawnSync("git", args, { encoding: "utf8", maxBuffer: 256 * 1024 * 1024 });
    if (r.status !== 0) {
      throw new Error(`git ${args[0]} at ${sha.slice(0, 10)}: ${(r.stderr ?? "").trim() || `exited ${r.status}`}; refused`);
    }
    return r.stdout;
  };
  git(["fetch", "-q", "origin", sha]);
  return gitTree(sha, git);
}

/** The landing: this repository's `release/<minor>` into `main`. */
export function isLanding({ baseRefName, headRefName, isCrossRepository }) {
  return isCrossRepository === false && baseRefName === "main" && isReleaseBranch(headRefName);
}

/**
 * The logins a commit message credits as co-authors, from GitHub noreply
 * addresses (`<id>+<login>@users.noreply.github.com`), and whether any
 * co-author is one no login can be read from. Claude's own address is no
 * person's.
 */
export function coAuthors(message) {
  const logins = [];
  let unknown = false;
  for (const m of String(message ?? "").matchAll(/^co-authored-by:\s*(.*?)\s*<([^>]+)>\s*$/gim)) {
    const email = m[2].toLowerCase();
    if (email === "noreply@anthropic.com") continue;
    const gh = email.match(/^(?:\d+\+)?([a-z0-9-]+)@users\.noreply\.github\.com$/);
    if (gh) logins.push(gh[1]);
    else unknown = true;
  }
  return { logins, unknown };
}

/** The SECURITY_CHECKS state among all of a PR's checks: "pass", "fail" or "pending", with names. */
export function securityChecksVerdict(checks, names = SECURITY_CHECKS) {
  const missing = [];
  const matched = [];
  for (const name of names) {
    const hit = (checks ?? []).filter((c) => c.name === name);
    if (hit.length === 0) missing.push(name);
    matched.push(...hit);
  }
  const v = checksVerdict(matched);
  if (v.state === "fail") return v;
  // A skipped scan is no pass: the newest run of each must have passed.
  const newest = new Map();
  for (const c of matched) {
    const seen = newest.get(c.name);
    // As in checksVerdict: no real start time (absent or GitHub's zero) is the newest.
    const t = (x) => (!x.startedAt || x.startedAt.startsWith("0001") ? "9999" : x.startedAt);
    if (!seen || t(c) >= t(seen)) newest.set(c.name, c);
  }
  const skipped = [...newest.values()].filter((c) => c.bucket === "skipping").map((c) => `${c.name} (skipped)`);
  if (missing.length || skipped.length || v.state === "pending") {
    return { state: "pending", names: [...missing.map((n) => `${n} (not reported)`), ...skipped, ...v.names] };
  }
  return v;
}

/** A cached check that a login has write access to the repository. */
export function writeAccess(gh) {
  const cache = new Map();
  return (who) => {
    if (!who) return false;
    if (!cache.has(who)) {
      const r = ghCall(gh, ["api", `repos/{owner}/{repo}/collaborators/${who}/permission`, "--jq", ".permission"]);
      cache.set(who, r.status === 0 && WRITERS.has(r.stdout.trim()));
    }
    return cache.get(who);
  };
}

/**
 * The comments a PR's markers are read from. With the agent Apps on
 * (PUBLISHER_AGENT_IDENTITY=apps), read with the author types and ids that
 * markers.mjs's author check needs.
 */
export function markerSource(gh, pr, env) {
  if (!appsOn(env)) return view(gh, pr, "comments").comments;
  return prComments((args) => ghCall(gh, args), pr);
}

// ---- gh --------------------------------------------------------------------

/** Run `gh`, throwing TransientError for an outage. */
export function ghCall(gh, args) {
  const r = gh(args);
  if (isTransient(r)) {
    throw new TransientError(`gh ${args.slice(0, 2).join(" ")}: ${r.stderr.trim().split("\n").pop()}`);
  }
  return r;
}

function ghJson(gh, args, { okStatuses = [0] } = {}) {
  const r = ghCall(gh, args);
  if (!okStatuses.includes(r.status) && !r.stdout) {
    throw new Error(`gh ${args.join(" ")} exited ${r.status}: ${r.stderr}`.trim());
  }
  try {
    return JSON.parse(r.stdout || "null");
  } catch {
    throw new Error(`gh ${args.join(" ")}: ${r.stderr || r.stdout}`.trim());
  }
}

export const view = (gh, pr, fields) =>
  ghJson(gh, ["pr", "view", String(pr), "--json", fields]);

/** `gh`'s output; a failure throws. */
export function ghOut(gh, args) {
  const r = ghCall(gh, args);
  if (r.status !== 0) throw new Error(`gh ${args.slice(0, 2).join(" ")}: ${(r.stderr || r.stdout).trim()}`);
  return r.stdout.trim();
}

/** The commit a branch is at. */
export const tipOf = (gh, branch) =>
  ghOut(gh, ["api", `repos/{owner}/{repo}/git/ref/heads/${branch}`, "--jq", ".object.sha"]);

// ---- The full runs, and what landed ----------------------------------------

/** The commands that start the full runs on a branch. */
export const dispatchFullRuns = (ref) => FULL_RUNS.map((w) => `gh workflow run ${w} --ref ${ref}`).join(" && ");

/** Whether changed files, as `{ file, status }`, are documentation only, which needs no full runs. */
export const docsOnly = (changes) =>
  isDocsOnly(changes.map(({ file, status }) => `${{ added: "A", modified: "M" }[status] ?? "other"}\t${file}`).join("\n"));

/**
 * What keeps the FULL_RUNS of one version from counting: null when the newest
 * dispatched run of each passed, else `{ action, why }`, "wait" for a run still
 * going and "skip" for one that is missing or did not pass. `query` narrows
 * GitHub's list of runs and `of` decides which of them tested the version. Only
 * dispatched runs count: a pull request's own run tests another merge. `unlisted`
 * says that nothing but a missing run is wrong: GitHub may not list it yet.
 */
export function fullRuns({ gh, query, of, version, ref }) {
  const missing = [];
  const failed = [];
  const going = [];
  for (const workflow of FULL_RUNS) {
    const runs = ghOut(gh, [
      "api", `repos/{owner}/{repo}/actions/workflows/${workflow}/runs?event=workflow_dispatch&${query}&per_page=100`,
      "--jq", ".workflow_runs[] | {id, event, sha: .head_sha, tree: .head_commit.tree_id, status, conclusion, url: .html_url} | tojson",
    ]).split("\n").filter(Boolean).map((l) => JSON.parse(l));
    const run = runs.filter((r) => r.event === "workflow_dispatch" && of(r)).sort((a, b) => b.id - a.id)[0];
    if (!run) missing.push(workflow);
    else if (run.status !== "completed") going.push(`${workflow} (${run.url})`);
    else if (run.conclusion !== "success") failed.push(`${workflow}: ${run.conclusion} (${run.url})`);
  }
  if (!missing.length && !failed.length && !going.length) return null;
  const why = [
    failed.length && `did not pass on ${version}: ${failed.join("; ")}. Not retried: if it is a flake, record it on its ci:flake issue first, then run it again`,
    missing.length && `no dispatched run on ${version} of ${missing.join(" and ")}; a run of another commit does not count. Start them: ${dispatchFullRuns(ref)}`,
    going.length && `not finished on ${version}: ${going.join("; ")}`,
  ].filter(Boolean).join("; ");
  return { action: failed.length || missing.length ? "skip" : "wait", unlisted: missing.length > 0 && !failed.length, why: `the full Linux build and connection tests: ${why}` };
}

/**
 * Runs git and returns its output; a status not in `ok` throws, a network
 * failure as the outage it is.
 * @param {string[]} args
 * @param {{ ok?: number[], cwd?: string, env?: object, input?: string }} [options]
 */
export function defaultGit(args, { ok = [0], ...opts } = {}) {
  const r = spawnSync("git", args, { encoding: "utf8", maxBuffer: 256 * 1024 * 1024, ...opts });
  if (!ok.includes(r.status) && isGitTransient(r)) throw new TransientError(`git ${args[0]}: ${r.stderr.trim().split("\n").pop()}`);
  if (!ok.includes(r.status)) throw new Error(`git ${args[0]}: ${(r.stderr ?? "").trim() || `exited ${r.status}`}`);
  return r.stdout;
}

/** The merge of `head` onto `onto`, as GitHub makes it: `{ tree, conflicts }`, the conflicting files. */
export function mergeTree({ onto, head, git = defaultGit }) {
  // Exit 1 is a conflict: the tree, then the files.
  const [tree, ...conflicts] = git([
    "-c", "merge.renames=true", "-c", "merge.directoryRenames=conflict",
    "merge-tree", "--write-tree", "--name-only", "--no-messages", onto, head,
  ], { ok: [0, 1] }).split("\n").filter(Boolean);
  return { tree, conflicts };
}

/** The tree `head` gives on the branch's tip, both fetched into the clone this runs in; a conflict throws. */
function defaultLandsAs({ tip, head }) {
  defaultGit(["fetch", "-q", "origin", tip, head]);
  const { tree, conflicts } = mergeTree({ onto: tip, head });
  if (conflicts.length) throw new Error(`it conflicts with the branch in ${conflicts.join(", ")}`);
  return tree;
}

/**
 * Where a PR landed: null while it has not, else `{ sha, problem }`. The
 * problem says how the branch's commit is not the `step` that was tested,
 * `{ pr, head, tree, method }`: another branch or head, a commit in between, or
 * another tree.
 */
export function landedAt({ gh, branch, step, tip }) {
  const now = view(gh, step.pr, "state,headRefOid,baseRefName,mergeCommit");
  if (now.state !== "MERGED" || !now.mergeCommit?.oid) return null;
  const sha = now.mergeCommit.oid;
  const [tree, ...parents] = ghOut(gh, [
    "api", `repos/{owner}/{repo}/git/commits/${sha}`, "--jq", '[.tree.sha, .parents[].sha] | join(" ")',
  ]).split(" ");
  const short = (s) => String(s).slice(0, 10);
  const wrong = [
    now.baseRefName !== branch && `into ${now.baseRefName}`,
    now.headRefOid !== step.head && `at head ${short(now.headRefOid)}, not the tested ${short(step.head)}`,
    parents.join() !== (step.method === "merge" ? [tip, step.head] : [tip]).join() && `on ${parents.map(short).join(", ")}, not straight after ${short(tip)}`,
    tree !== step.tree && `with the tree ${short(tree)}, not the tested ${short(step.tree)}`,
  ].filter(Boolean);
  return { sha, problem: wrong.length ? `#${step.pr} landed as ${short(sha)} ${wrong.join(", ")}` : null };
}

/** landedAt, looked for again while GitHub does not show it; null when it never does. */
export async function lookLanded({ sleep, ...at }) {
  for (let i = 0; i < LOOKS; i++) {
    if (i) await sleep(LOOK_WAIT);
    try {
      const landed = landedAt(at);
      if (landed) return landed;
    } catch {
      // Unreadable is not landed and not refused: look again, then stop.
    }
  }
  return null;
}

/**
 * The runs for `sha` of the workflows that report a required check, that have
 * not finished: `{ name, status, createdAt }`. A workflow counts when one of its
 * runs for this commit holds a check run with a required name. Before any has
 * reported, every workflow on disk counts, and dynamic ones (CodeQL's default
 * setup) never do.
 */
export function liveRuns(gh, sha, required) {
  const checkRuns = gh([
    "api", "--paginate", `repos/{owner}/{repo}/commits/${sha}/check-runs?per_page=100`,
    "--jq", '.check_runs[] | [.name, (.check_suite.id | tostring)] | @tsv',
  ]);
  const runs = gh([
    "api", "--paginate", `repos/{owner}/{repo}/actions/runs?head_sha=${sha}&per_page=100`,
    "--jq", '.workflow_runs[] | [.name, .path, .status, .created_at, (.check_suite_id | tostring)] | @tsv',
  ]);
  for (const r of [checkRuns, runs]) {
    if (isTransient(r)) throw new TransientError(`runs for ${sha.slice(0, 10)}: ${r.stderr.trim().split("\n").pop()}`);
    if (r.status !== 0) throw new Error(`could not list the runs for ${sha.slice(0, 10)}: ${r.stderr.trim()}`);
  }
  const rows = (out) => out.split(/\r?\n/).filter(Boolean).map((l) => l.split("\t"));
  return liveFrom({
    checkRuns: rows(checkRuns.stdout),
    runs: rows(runs.stdout).map(([name, path, status, createdAt, suite]) => ({ name, path, status, createdAt, suite })),
  }, required);
}

/**
 * liveRuns from what it reads: `checkRuns` as `[name, check suite id]` rows
 * and `runs` as `{ name, path, status, createdAt, suite }`, from the REST API
 * or from the PR poller's state (pr-poller.mjs), which reads the same.
 */
export function liveFrom({ checkRuns, runs }, required) {
  const want = new Set(required);
  const requiredSuites = new Set(checkRuns.filter(([name]) => want.has(name)).map(([, suite]) => suite));
  const all = runs;
  const paths = new Set(all.filter((r) => requiredSuites.has(r.suite)).map((r) => r.path));
  const counts = (r) => (paths.size ? paths.has(r.path) : !r.path.startsWith("dynamic/"));
  return all
    .filter((r) => counts(r) && LIVE_RUN.has(String(r.status).toLowerCase()))
    .map(({ name, status, createdAt }) => ({ name, status, createdAt }));
}

const names = (runs) => [...new Set(runs.map((r) => r.name))].join("; ");

// ---- Decision --------------------------------------------------------------

/**
 * One PR's decision at its pinned head: `{ action, why }` where action is
 * "merge", "merged" (it already was, at the pin), "wait", "timeout" or "skip".
 * `since` is when waiting began and `now` the time, in milliseconds;
 * `waitTimeout` is in seconds. `group` (merge-group.mjs) is `{ base }`, the
 * commit a group of PRs was tested on: see decideIntoRelease.
 */
export function decide({
  gh, rules, pr, pinned, base = "main", required,
  since = Date.now(), now: clock = Date.now(), waitTimeout = 5400,
  branchState = defaultBranchState(gh), repoAt = defaultRepoAt, env = process.env, mergeExtra = defaultMergeExtra,
  platformMatch = defaultPlatformMatch, landingTree = defaultLandingTree, patchCheck = checkPatch,
  snap = null, derived = new Map(), group = null,
}) {
  // With the poller's entry (`snap`), the PR, its runs and its checks are read
  // from it, and a PR whose checks pass is "ready": the caller decides it again
  // from GitHub, so the poller only ever decides to keep waiting.
  const now = snap ?? view(gh, pr, "state,headRefOid,baseRefName,headRefName,isCrossRepository,mergeable");
  if (now.state === "MERGED" && now.baseRefName !== base) {
    return { action: "skip", why: `was merged into ${now.baseRefName}, not ${base}` };
  }
  if (now.state === "MERGED") {
    if (now.headRefOid === pinned) return { action: "merged", why: `merged at ${pinned.slice(0, 10)}` };
    return {
      action: "skip",
      why: `was merged at ${String(now.headRefOid).slice(0, 10)}, not the pinned ${pinned.slice(0, 10)}`,
    };
  }
  if (now.state !== "OPEN") return { action: "skip", why: `is ${now.state}` };
  if (now.headRefOid !== pinned) {
    return {
      action: "skip",
      why: `head moved from ${pinned.slice(0, 10)} to ${now.headRefOid.slice(0, 10)}; refused`,
    };
  }
  if (now.baseRefName !== base) {
    return { action: "skip", why: `targets ${now.baseRefName}, not ${base}; refused` };
  }
  // A run still going for this head may replace a failed check: read nothing until it ends.
  const limit = waitTimeout * 1000;
  const live = snap ? liveFrom(snap, required) : liveRuns(gh, pinned, required);
  if (live.length) {
    const stuck = live.filter((r) => NOT_STARTED.has(r.status) && clock - Date.parse(r.createdAt) > limit);
    if (stuck.length) {
      return { action: "timeout", why: `runs queued over ${waitTimeout / 60} minutes: ${names(stuck)}` };
    }
    return { action: "wait", why: `workflow runs not finished: ${names(live)}` };
  }
  // `gh pr checks --required` keeps the contexts GitHub marks required for the PR; so does the poller's `required`.
  const checks = snap
    ? snap.checks.filter((c) => c.required)
    : ghJson(gh, [
      "pr", "checks", String(pr), "--required",
      "--json", "name,bucket,state,startedAt,workflow",
    ], { okStatuses: [0, 1, 8] });
  const v = checksVerdict(checks ?? [], required);
  if (v.state === "fail") {
    return {
      action: "skip",
      why:
        `required check failed: ${v.names.join("; ")}. Not retried: if it is a flake, ` +
        "record it on its ci:flake issue first, then rerun the failed jobs and run this again",
    };
  }
  if (v.state === "pending") {
    // No run for the head is going (checked above), so nothing will move a
    // check that is missing or stuck pending, such as a hung DCO status.
    if (clock - since > limit) {
      return {
        action: "timeout",
        why: `required checks still pending after ${waitTimeout / 60} minutes with no run going: ${v.names.join("; ") || "none reported"}`,
      };
    }
    const why = v.names.length ? `required checks pending: ${v.names.join("; ")}` : "no required checks reported yet";
    return { action: "wait", why };
  }
  if (snap) return { action: "ready", why: "the poller reads the required checks as passed" };
  // Every changed path, and a rename's old path too, so moving a file out of an owned path is caught.
  const listed = ghCall(gh, [
    "api", "--paginate", `repos/{owner}/{repo}/pulls/${pr}/files`,
    "--jq", `.[] | ${FILE_ROW}`,
  ]);
  if (listed.status !== 0 || !listed.stdout.trim()) {
    return { action: "skip", why: `could not list changed files (gh exited ${listed.status}); refused` };
  }
  const rows = listed.stdout.split("\n").filter(Boolean);
  if (rows.length >= PR_FILE_LIMIT) {
    return { action: "skip", why: `${rows.length} changed files, at GitHub's listing limit, so not every one can be read; refused` };
  }
  const changes = rows.map(fileRow);
  const files = changes.flatMap(rowPaths);
  // Into a release branch its rules require DCO only; the reviews are the reviewer's markers.
  if (isReleaseBranch(now.baseRefName)) {
    return decideIntoRelease({ gh, rules, pr, pinned, now, files, changes, branchState, clock, repoAt, env, mergeExtra, derived, group });
  }
  if (isLanding(now)) return decideLanding({ gh, rules, pr, pinned, now, changes, env, landingTree, patchCheck });
  const pull = readPull(gh, pr, now);
  const owned = pull.ours ? [] : ownedFiles(rules, files);
  let approved = owned.length ? "; owner approved this head" : "";
  if (pull.ours) {
    // The independent review stands in for the owner's, except on what the maintainer is asked about,
    // so its markers count only from the maintainer's account or the reviewer App (maintainerMarker).
    const comments = markerSource(gh, pr, env);
    const canWrite = writeAccess(gh);
    const ask = maintainerAsk({ gh, rules, pr, pinned, pull, changes, comments, env, tree: repoAt(pinned) });
    const passed = (kind) => maintainerMarker({ kind, head: pinned, comments, canWrite, env })?.verdict === "pass";
    const secure = securityFiles(files);
    const missing = [
      ...(passed("review") ? [] : [`the independent review's marker "<!-- review: pass @${pinned} -->"`]),
      ...(!secure.length || ask.approved || passed("security-review") ? [] : [
        `an agent security review marker "<!-- security-review: pass @${pinned} -->" (security paths: ${secure.slice(0, 3).join(", ")}${secure.length > 3 ? ", ..." : ""})`,
      ]),
    ];
    if (missing.length) return { action: "skip", why: `needs ${missing.join(" and ")}, in an unedited comment from the maintainer's account; not merged` };
    if (ask.hold) return { action: "skip", why: ask.hold };
    approved = `; reviewed at this head${ask.approved ? " and approved by the maintainer" : ""}`;
  }
  if (owned.length) {
    const owners = [...new Set(owned.flatMap((o) => o.owners))];
    const { reviews } = view(gh, pr, "reviews,comments");
    const comments = markerSource(gh, pr, env);
    // Each owned file needs one of its own owners.
    const unapproved = owned.filter(
      (o) => !approvedAtHead({ owners: o.owners, head: pinned, reviews, comments, env }),
    );
    if (unapproved.length) {
      const shown = unapproved.slice(0, 3).map((o) => o.file).join(", ");
      return {
        action: "skip",
        why:
          `touches code-owned paths (${shown}${unapproved.length > 3 ? ", ..." : ""}): needs ${owners.join(" or ")}'s ` +
          `${approvalForm(pinned)}; not merged`,
      };
    }
  }
  // The matcher decides, on the diff itself, not the label: a label the
  // workflow failed to write, or a person removed, skips nothing. A label a
  // person added asks for the run too. A matcher that cannot run refuses.
  let why;
  try {
    why = platformReason({ gh, pr, platformMatch });
  } catch (e) {
    if (e instanceof TransientError) throw e;
    return { action: "skip", why: `could not run the cross-platform matcher on the PR's diff (${e.message}); refused` };
  }
  if (why) {
    const p = platformDecision({ gh, pinned, now, why });
    if (p && !p.macs) return p;
    return {
      action: "merge", method: "squash", title: pull.title,
      why: `required checks pass${approved}; ${p ? "Windows" : "macOS and Windows"} passed at ${pinned.slice(0, 10)}${macNote(p?.macs)}`,
    };
  }
  return { action: "merge", method: "squash", title: pull.title, why: "required checks pass" + approved };
}

/**
 * Why a PR into main needs the macOS and Windows run, or null: its diff
 * matches the rule, or a person labelled it. Throws when the matcher cannot run.
 */
function platformReason({ gh, pr, platformMatch }) {
  const flagged = platformMatch({ gh, pr });
  if (flagged.match) {
    return `the diff is platform-sensitive (${flagged.reasons.map((r) => `${r.rule} in ${r.file}`).slice(0, 2).join("; ")})`;
  }
  const { labels } = view(gh, pr, "labels");
  return hasLabel(labels, PLATFORM_LABEL) ? `labelled ${PLATFORM_LABEL}` : null;
}

/**
 * The platform run to dispatch at the pin, or null: a flagged PR into main
 * still open at the pinned head, reviewed there, with no run there. The
 * review is the independent reviewer's marker: the newest `review` marker
 * naming the head passes, and one names the full sha. So the suite starts
 * once the head is reviewed, beside its Linux CI, and never spends a macOS
 * slot on an unreviewed head. Anything unreadable here is left to decide(),
 * which refuses on it; without a marker the run is dispatched when the merge
 * needs it, after Linux.
 */
function platformAtPin({ gh, pr, pinned, base, platformMatch, env }) {
  try {
    const now = view(gh, pr, "state,headRefOid,baseRefName,headRefName,isCrossRepository");
    if (now.state !== "OPEN" || now.headRefOid !== pinned || now.baseRefName !== base) return null;
    if (isReleaseBranch(now.baseRefName) || isLanding(now)) return null;
    const why = platformReason({ gh, pr, platformMatch });
    if (!why || !reviewedAt({ gh, pr, pinned, env })) return null;
    return platformDecision({ gh, pinned, now, why })?.dispatch ?? null;
  } catch {
    return null;
  }
}

/** Whether the independent reviewer's newest `review` marker naming `pinned` passes, one naming it in full. */
function reviewedAt({ gh, pr, pinned, env }) {
  const comments = markerSource(gh, pr, env);
  const canWrite = writeAccess(gh);
  const passes = (list) => newestMarker({ kind: "review", head: pinned, comments: list, canWrite, env })?.verdict === "pass";
  // The full sha, as markers name it (#2959): a pass among the comments that
  // name it in full, and nothing newer voiding it.
  const full = (comments ?? []).filter((c) => String(c.body ?? "").includes(`@${pinned}`));
  return passes(comments) && passes(full);
}

/**
 * Whether a PR's diff is platform-sensitive, by scripts/ci/cross-platform-match.mjs's
 * rule over GitHub's file list with its patches. decide() reads it after
 * pinning; the merge's --match-head-commit refuses a head that moved since.
 * Throws when the diff cannot be read, so the merge is refused.
 */
function defaultPlatformMatch({ gh, pr }) {
  const listed = ghCall(gh, [
    "api", "--paginate", `repos/{owner}/{repo}/pulls/${pr}/files`,
    "--jq", ".[] | {filename, previous_filename, patch, changes} | tojson",
  ]);
  if (listed.status !== 0) throw new Error(`gh exited ${listed.status} listing its files`);
  const entries = listed.stdout.split("\n").filter(Boolean).map((l) => JSON.parse(l));
  if (!entries.length) throw new Error("GitHub listed no changed files");
  // GitHub lists at most PR_FILE_LIMIT files: a list cut short could hide a
  // match, so it counts as one (fails closed).
  const { changedFiles } = view(gh, pr, "changedFiles");
  if (entries.length >= PR_FILE_LIMIT || !(changedFiles <= entries.length)) {
    return {
      match: true,
      reasons: [{ rule: "file list cut short", file: `${entries.length} of ${changedFiles} files listed` }],
    };
  }
  return platformRuleMatch(fromPullRequestFiles(entries));
}

/** The job-name prefix of the macOS and Windows suite on a pull request. */
const PLATFORM_PREFIX = PLATFORM_CHECK.slice(0, -ROLLUP.length);

/** What a decision on a pull request into main says of the Macs it went ahead without. */
const macNote = (macs) => (macs?.length ? `; ${NOTE}, so not run: ${macNames(macs)}` : "");

/**
 * The Mac jobs that GitHub gave no machine at `sha`, a pull request's head, in
 * the newest run there; one that failed the last time it ran, on `sha` or before
 * it, leaves none (macsToSkip, which `branch` is for). Throws when they cannot
 * be read.
 */
function macsUnavailableAt({ gh, sha, branch }) {
  const prefix = PLATFORM_PREFIX;
  const read = (args) => {
    const r = ghCall(gh, args);
    if (r.status !== 0) throw new Error(`could not read the ${prefix}jobs at ${sha.slice(0, 10)}: ${r.stderr.trim()}`);
    return r.stdout;
  };
  const urls = read([
    "api", "--paginate", `repos/{owner}/{repo}/commits/${sha}/check-runs?filter=all&per_page=100`,
    "--jq", `.check_runs[] | select(.name | startswith(${JSON.stringify(prefix)})) | .details_url // ""`,
  ]);
  const runs = [...urls.matchAll(/\/actions\/runs\/(\d+)\/job\//g)].map((m) => Number(m[1]));
  return runs.length ? macsToSkip({ run: Math.max(...runs), sha, prefix, branch, gh: read }) : [];
}

/**
 * A flagged PR into main at its pinned head: null when PLATFORM_CHECK passed
 * on that commit, `{ macs }` when all it lacks is Macs that never ran, else the
 * decision. Only that commit's runs are read, so a pass at an older head never
 * counts.
 */
function platformDecision({ gh, pinned, now, why: flagged }) {
  const short = pinned.slice(0, 10);
  const r = ghCall(gh, [
    "api", `repos/{owner}/{repo}/commits/${pinned}/check-runs?check_name=${encodeURIComponent(PLATFORM_CHECK)}&filter=all&per_page=100`,
    "--jq", '.check_runs[] | [(.id | tostring), .status, (.conclusion // ""), (.started_at // "")] | @tsv',
  ]);
  if (r.status !== 0) throw new Error(`could not read ${PLATFORM_CHECK} at ${short}: ${r.stderr.trim()}`);
  const rows = r.stdout.split(/\r?\n/).filter(Boolean).map((l) => {
    const [id, status, conclusion, startedAt] = l.split("\t");
    return { id, status, conclusion, startedAt };
  });
  // The shared status logic, on this commit only (markers.mjs).
  const v = platformAtHead(rows);
  if (v === "pass") return null;
  const macs = macsUnavailableAt({ gh, sha: pinned, branch: now.headRefName });
  if (macs.length) return { macs };
  if (v === "fail") {
    return {
      action: "skip",
      why: `${flagged}: ${PLATFORM_CHECK} failed at ${short}. Not retried: record a flake on its ci:flake issue first, then rerun the failed jobs and run this again`,
    };
  }
  if (v === "pending") {
    // Queued and never started: timed out like a required check's queued run (mergeWhenGreen).
    const live = rows.filter((x) => x.status !== "completed");
    if (live.length && live.every((x) => x.status !== "in_progress")) {
      const queuedAt = Math.min(...live.map((x) => Date.parse(x.startedAt)).filter(Number.isFinite));
      return { action: "wait", platform: true, queuedAt, why: `${flagged}: ${PLATFORM_CHECK} queued at ${short}` };
    }
    return { action: "wait", platform: true, why: `${flagged}: ${PLATFORM_CHECK} running at ${short}` };
  }
  if (now.isCrossRepository) {
    return {
      action: "skip",
      why: `${flagged}: no ${PLATFORM_CHECK} at ${short}, and a fork's branch cannot be dispatched; push the head to a branch here and dispatch ${PLATFORM_WORKFLOW} on it`,
    };
  }
  return {
    action: "wait",
    platform: true,
    why: `${flagged}: no ${PLATFORM_CHECK} at ${short} yet`,
    dispatch: { workflow: PLATFORM_WORKFLOW, ref: now.headRefName },
  };
}

/** The branch watcher's state of a release branch, read through `gh`. */
function defaultBranchState(gh) {
  const api = branchApi((args) => {
    const r = ghCall(gh, args);
    if (r.status !== 0) throw new Error(`gh ${args.join(" ")} exited ${r.status}: ${r.stderr ?? ""}`.trim());
    return r.stdout;
  });
  return (branch, now) => readBranchState({ branch, api, now });
}

/**
 * A PR into release/<minor>: DCO, the independent reviewer's marker with its
 * clean local run, the full runs at its head (fullRuns), and a branch that is
 * not red; the maintainer's approval only for a PR of ours they are asked about
 * (maintainerAsk).
 *
 * In a `group` one thing differs: the derived checks and the full runs ran
 * once, on the combined version, and merge-group.mjs holds them to it. So the PR's own marker
 * may name no checks; one that names any is held to all of them, as outside a
 * group. And what the head lacks is read against the commit the group was tested on, not the
 * branch, which by then holds the group's earlier PRs.
 */
function decideIntoRelease({ gh, rules, pr, pinned, now, files, changes, branchState, clock, repoAt, env, mergeExtra, derived = new Map(), group = null }) {
  if (group && isSyncMerge(now)) return { action: "skip", why: "a sync merge lands as a merge commit, never in a group; refused" };
  const base = group?.base ?? now.baseRefName;
  // The reviewer's checks ran on the head's tree; a squash onto a base tip the
  // head lacks lands another tree. `behind_by` counts the base's commits the
  // head lacks. A sync merge must sit on the tip; any other PR is refused only
  // when what it lacks could change what it was checked against (behindRefusal).
  const behind = ghCall(gh, [
    "api", `repos/{owner}/{repo}/compare/${encodeURIComponent(base)}...${pinned}`, "--jq", ".behind_by",
  ]);
  if (behind.status !== 0) {
    return { action: "skip", why: `could not compare the head with ${now.baseRefName} (gh exited ${behind.status}); refused` };
  }
  const lacking = Number(behind.stdout.trim());
  const rebase = (why) => ({
    action: "skip",
    why: `rebase onto ${now.baseRefName}: the head lacks ${Number.isInteger(lacking) ? lacking : "some"} of its commits, ` +
      `and ${why}, so the marker's checks ran on a tree other than the one that would land; review the rebased head`,
  });
  if (!Number.isInteger(lacking)) return rebase("the compare answered no count");
  if (lacking > 0 && isSyncMerge(now)) return rebase("a sync merge must merge onto the branch's tip");
  const comments = markerSource(gh, pr, env);
  const canWrite = writeAccess(gh);
  const missing = [];
  const shape = isSyncMerge(now) ? realSyncMerge(gh, now) : null;
  // A sync merge keeps its second parent, so it merges as a merge commit. Its
  // head is compared with a clean merge of its parents: equal, it carries no
  // tier; any difference (a conflict resolution, or a change of its own) is
  // tiered, security-reviewed and held on a red branch like any PR.
  let extra = [];
  if (shape) {
    try {
      extra = mergeExtra({ ...shape, head: pinned });
    } catch (e) {
      return { action: "skip", why: `could not compare the sync merge with a clean merge of its parents (${e.message}); refused` };
    }
  }
  const sync = Boolean(shape);
  const cleanSync = sync && !extra.length;
  // The review depth the diff needs (review-tier.mjs).
  // Derived once per head for the run: the diff at a sha does not change.
  let tier = null;
  let wanted = LOCAL_CHECKS;
  const key = `${pr}@${pinned}${sync ? ":sync" : ""}`;
  if (derived.has(key)) {
    ({ tier, wanted } = derived.get(key));
  } else if (sync && !cleanSync) {
    tier = computeTier(extra);
    wanted = deriveChecks(extra, repoAt(pinned));
    derived.set(key, { tier, wanted });
  } else if (!sync) {
    const listed = ghCall(gh, [
      "api", "--paginate", `repos/{owner}/{repo}/pulls/${pr}/files`,
      "--jq", ".[] | {file: .filename, status, patch, previous: .previous_filename} | tojson",
    ]);
    if (listed.status !== 0) {
      return { action: "skip", why: `could not read the PR's diff for its review tier (gh exited ${listed.status}); refused` };
    }
    const diff = listed.stdout.split("\n").filter(Boolean).map((l) => JSON.parse(l));
    // GitHub omits `patch` for a large or binary file: such a file is read as high tier.
    const parsed = diff.map((f) => ({
      ...f,
      previous: f.previous ?? undefined,
      ...(f.patch == null && f.status !== "removed" ? { noPatch: true } : {}),
    }));
    tier = computeTier(parsed);
    wanted = deriveChecks(parsed, repoAt(pinned));
    derived.set(key, { tier, wanted });
  }
  if (lacking > 0) {
    // A group was merged with git before it was tested, so it is known not to conflict.
    const why = behindRefusal({ gh, pinned, base, changes, mergeable: group ? "MERGEABLE" : now.mergeable });
    if (why) return rebase(why);
  }
  // With the agent Apps on, the block counts only from the reviewer identity (markerSource).
  const review = newestMarker({ kind: "review", head: pinned, comments, canWrite, env });
  const want =
    group
      ? `"<!-- review: pass @${pinned} tier: ${tier.tier} -->"`
      : `"<!-- review: pass @${pinned}${tier ? ` tier: ${tier.tier}` : ""} checks: ${wanted.map((c) => `${c}=pass`).join(",")} -->"` +
        ` (review-tier.mjs --run's result block${tier?.tier === "low" ? "; no agent review" : ""})`;
  const unnamed = group && !Object.keys(review?.results ?? {}).length;
  const diffs = checksDiff(review, unnamed ? [] : wanted);
  if (review?.verdict !== "pass") {
    missing.push(`the marker ${want}${review?.why ? ` (${review.why})` : ""}`);
  } else if (tier && !review.tier) {
    missing.push(`a tier in the review marker (${tier.tier}: ${tier.reasons.slice(0, 3).join("; ")}); the form is ${want}`);
  } else if (tier && below(review.tier, tier.tier)) {
    missing.push(
      `a ${tier.tier}-tier review: the marker claims ${review.tier}, the diff needs ${tier.tier} (${tier.reasons.slice(0, 3).join("; ")})`,
    );
  } else if (diffs.missing.length || diffs.extra.length || diffs.failed.length) {
    const why = [
      diffs.missing.length ? `lacks ${diffs.missing.join(", ")}` : "",
      diffs.extra.length ? `lists ${diffs.extra.join(", ")}, which the diff does not derive` : "",
      diffs.failed.length ? `records ${diffs.failed.join(", ")} as not passed` : "",
    ].filter(Boolean).join("; ");
    missing.push(`a result block matching the checks derived at this sha (the marker ${why}); the form is ${want}`);
  }
  const claimed = cannotSkip(review?.results, repoAt(pinned));
  if (claimed.length) missing.push(noSkipReason(claimed));
  // A sync merge's difference from a clean merge can undo a file to its base
  // state, which the PR's own file list no longer shows.
  const secure = securityFiles([...new Set([...files, ...extra.flatMap((f) => [f.file, f.previous].filter(Boolean))])]);
  const high = tier?.tier === "high" || (review?.tier === "high");
  const security = newestMarker({ kind: "security-review", head: pinned, comments, canWrite, env });
  if ((secure.length || high) && security?.verdict !== "pass") {
    const shown = secure.length
      ? `security paths: ${secure.slice(0, 3).join(", ")}${secure.length > 3 ? ", ..." : ""}`
      : "a high-tier change";
    missing.push(
      `an agent security review marker "<!-- security-review: pass @${pinned} -->" (${shown}${security?.why ? `; ${security.why}` : ""})`,
    );
  }
  if (missing.length) {
    return {
      action: "skip",
      why: `into ${now.baseRefName}: needs ${missing.join(" and ")} from a member with write access; not merged`,
    };
  }
  // A clean sync brings only what `main` already took; any other is asked about for its own difference.
  const pull = cleanSync ? null : readPull(gh, pr, now);
  if (pull) {
    const ask = maintainerAsk({ gh, rules, pr, pinned, pull, changes: sync ? extra : changes, comments, env, tree: repoAt(pinned) });
    if (ask.hold) return { action: "skip", why: `into ${now.baseRefName}: ${ask.hold}` };
  }
  const noRuns = !sync && docsOnly(changes);
  const untested = group || noRuns ? null : fullRuns({
    gh, query: `head_sha=${pinned}`, of: (r) => r.sha === pinned, version: `the head ${pinned.slice(0, 10)}`,
    ref: now.isCrossRepository ? "<a branch here, pushed at the reviewed head of this fork's PR>" : now.headRefName,
  });
  if (untested) return { ...untested, why: `into ${now.baseRefName}: ${untested.why}` };
  if (!cleanSync) {
    const b = branchState(now.baseRefName, clock);
    // A branch-fix PR does not merge through it either: telling whether one
    // fixes or reruns the held suite is not worth the machinery, and the hold
    // clears by dispatching the suite on the branch (the line says how).
    if (b.state === "pending" && b.held) {
      return {
        action: "wait",
        why: `${now.baseRefName}: merges held: ${b.held.join("; ")}`,
      };
    }
    if (b.state === "red") {
      const { labels } = view(gh, pr, "labels");
      if (!(labels ?? []).some((l) => l.name === FIX_LABEL)) {
        return {
          action: "wait",
          why:
            `${now.baseRefName} is red since ${b.redAt ?? b.redSince} (broken by ` +
            `${b.culprit ? (b.culprit.pr ? `#${b.culprit.pr}` : String(b.culprit.sha).slice(0, 10)) : "a merge still being bisected"}): merges held until it is green, ` +
            `except a clean sync merge or a PR labelled ${FIX_LABEL}`,
        };
      }
    }
  }
  return {
    action: "merge",
    method: sync ? "merge" : "squash",
    title: pull?.title,
    why: `required checks (${DCO_CHECK})${group ? "" : noRuns ? ", documentation only," : " and the full runs at this head"} pass; ${cleanSync ? "clean sync merge, " : `${sync ? "sync merge, its difference from a clean merge at " : ""}${tier.tier} tier, `}${group ? "reviewed at this head" : "reviewed with a clean local run at this head"}` +
      (secure.length ? "; security review passed" : "") + noTestNote(review),
    note: noTestNote(review),
  };
}

const DOCS_MARKDOWN = /^docs\/.*\.md$/;

/** The jq that prints a file of GitHub's listings as a line fileRow reads. */
const FILE_ROW = '[.filename, (.previous_filename // ""), (.status // "")] | @tsv';

function fileRow(line) {
  const [file, previous = "", status = ""] = line.split("\t");
  return { file, previous, status };
}

const rowPaths = ({ file, previous }) => [file, previous].filter(Boolean);

/**
 * The paths a side changed where they are. A path it renames is not one, nor
 * is one it removes, since a rename GitHub did not pair lists as a removal.
 * None are when a file has no status, or a rename no old name.
 */
function inPlace(rows) {
  if (rows.some((r) => !r.status || (r.status === "renamed" && !r.previous))) return new Set();
  const renamed = new Set(rows.filter((r) => r.previous).flatMap(rowPaths));
  return new Set(rows.filter((r) => ["modified", "added"].includes(r.status) && !renamed.has(r.file)).map((r) => r.file));
}

const isLockfile = (f) => /(?:^|\/)(?:bun\.lock|package-lock\.json|package\.json)$/.test(f);

/**
 * Why a PR whose head is behind its release branch may not merge behind, or
 * null when it may: the commits it lacks (`compare/<head>...<base>`) touch a
 * file it touches, a lockfile or a security path. A shared file under docs/
 * (`*.md`) that is not a security path, and that neither side renames,
 * refuses only when `mergeable`, the PR's GitHub merge state, is not
 * MERGEABLE (CONFLICTING or UNKNOWN). A merge follows a rename, so an edit to
 * a renamed page can land in a file outside docs/. `changes` is the PR's own
 * files, as fileRow reads them. A compare that cannot be read, or that lists
 * GitHub's maximum of 300 files, is a refusal. A lacked commit elsewhere in
 * its package, or a high-tier PR, merges behind: the branch's push CI and the
 * watcher catch a combination that breaks, and the fix goes forward
 * (docs/process-decisions.md, 2026-12-22).
 */
export function behindRefusal({ gh, pinned, base, changes, mergeable }) {
  const r = ghCall(gh, [
    "api", `repos/{owner}/{repo}/compare/${pinned}...${encodeURIComponent(base)}`,
    "--jq", `(.files | length | tostring), (.files[] | ${FILE_ROW})`,
  ]);
  if (r.status !== 0) return `the files it lacks could not be read (gh exited ${r.status})`;
  const [count, ...rows] = r.stdout.split("\n").filter(Boolean);
  if (!/^\d+$/.test(count ?? "") || Number(count) >= 300) return "the files it lacks could not all be read";
  const reasons = [];
  const theirs = rows.map(fileRow);
  const lacked = theirs.flatMap(rowPaths);
  const mine = new Set(changes.flatMap(rowPaths));
  const same = lacked.filter((f) => mine.has(f));
  const name = (list) => `${list.slice(0, 3).join(", ")}${list.length > 3 ? ", ..." : ""}`;
  // A security path under docs/ is refused below, whatever GitHub's merge state.
  const [minePlaced, theirsPlaced] = [inPlace(changes), inPlace(theirs)];
  const docs = same.filter((f) => DOCS_MARKDOWN.test(f) && minePlaced.has(f) && theirsPlaced.has(f));
  const rest = same.filter((f) => !docs.includes(f));
  if (rest.length) reasons.push(`those commits touch files it touches (${name(rest)})`);
  if (docs.length && mergeable !== "MERGEABLE") {
    reasons.push(`those commits touch docs it touches (${name(docs)}) and GitHub reports the PR ${mergeable ?? "UNKNOWN"}, not MERGEABLE`);
  }
  const locks = lacked.filter(isLockfile);
  if (locks.length) reasons.push(`those commits touch a lockfile (${name(locks)})`);
  const secure = securityFiles(lacked);
  if (secure.length) reasons.push(`those commits touch a security path (${name(secure)})`);
  return reasons.length ? reasons.join("; ") : null;
}

/**
 * Every check on a landing's head, the release branch's tip, passed, and the
 * release gates' roll-ups (GATE_CHECKS) are among them, none skipped. Checks the branch
 * watcher ignores are left out.
 */
export function tipVerdict(checks) {
  const kept = (checks ?? []).filter((c) => !IGNORED.some((re) => re.test(c.name)));
  const v = checksVerdict(kept);
  if (v.state === "fail") return v;
  const scans = securityChecksVerdict(kept);
  const newest = newestPerRun(kept);
  const gates = GATE_CHECKS.filter((n) => !newest.some((c) => c.name === n && c.bucket !== "skipping")).map((n) => `${n} (not reported)`);
  const missing = [...gates, ...(scans.state === "pending" ? scans.names : [])];
  if (v.state === "pending" || missing.length) return { state: "pending", names: [...missing, ...v.names] };
  return v;
}

/** The release gates' jobs that call a gate's workflow; a gate's own jobs are named `<caller> / <job>`. */
const GATE_CALLERS = GATE_CHECKS.map((n) => n.split(" / ")[0]);
const isGateJob = (name) =>
  name.startsWith(GATE_PREFIX) || GATE_CALLERS.some((caller) => name.startsWith(`${caller} / `));

/** Whether a check is a Mac job, or a roll-up that a Mac job can fail. The Windows jobs under it count by themselves. */
const waitsOnMac = (name) => isMac(name) || name.endsWith(` / ${ROLLUP}`);

/**
 * A gate run's jobs, in the shape of a run whose platform gate is Windows only.
 * On a release branch whose release-gates.yml still runs the Macs in that gate
 * (GATE_PREFIX), its Windows jobs decide, all of them: the roll-up is theirs,
 * passed once each of them did, and until then missing.
 */
function windowsGate(jobs) {
  const windows = jobs
    .filter((j) => j.name.startsWith(GATE_PREFIX) && !waitsOnMac(j.name))
    .map((j) => ({ ...j, name: `${GATE_CALLERS[0]} / ${j.name.slice(GATE_PREFIX.length)}` }));
  const startedAt = windows.map((j) => j.startedAt ?? "").sort().at(-1);
  return [
    ...jobs.filter((j) => !j.name.startsWith(GATE_PREFIX)),
    ...windows,
    ...(windowsPassed(jobs, GATE_PREFIX) ? [{ name: GATE_CHECKS[0], status: "completed", conclusion: "success", startedAt }] : []),
  ];
}

/**
 * The release gates' jobs on `sha`, the tip of `branch`, as checks, each with
 * the `run` it is of. `gh pr checks` never lists them, since a dispatched run
 * belongs to no pull request. They are read from the runs of release-gates.yml
 * itself, so a check of the same name from another workflow or App counts for
 * nothing.
 *
 * Every run on `sha` gives its jobs, and tipVerdict takes the one of each name
 * that started last. A run's own start does not say which that is: re-running
 * one job moves it, and leaves the other jobs with their old times and
 * results. A run with no roll-up of a gate yet gives a pending one: the newest
 * of all until the run ends, as it may be queued behind a run whose jobs start
 * after it was dispatched.
 *
 * A gate that a run reused has no job in it. The run it was reused from, of a
 * commit with the same tree, gives its jobs instead: the one that the roll-up
 * posted on `sha` names (release-gates.yml), so gate-reuse.mjs's own checks were
 * made. Its summary names the run; GitHub replaces the `details_url` of a check
 * that a workflow posts with the check's own page. With no such roll-up the gate was skipped for another reason, as in a
 * run cancelled early, and is pending. Throws when anything cannot be read.
 *
 * The platform gate's roll-up also carries `macs()`, which says what the Mac
 * tests of the same code have not passed (macTests).
 */
function gateJobs({ gh, sha, branch }) {
  const read = (args) => {
    const r = ghCall(gh, args);
    if (r.status !== 0) throw new Error(`gh exited ${r.status}: ${r.stderr.trim()}`);
    return r.stdout.split("\n").filter(Boolean);
  };
  const runs = read([
    "api", `repos/{owner}/{repo}/actions/workflows/release-gates.yml/runs?event=workflow_dispatch&branch=${encodeURIComponent(branch)}&per_page=100`,
    "--jq", ".workflow_runs[] | {id, sha: .head_sha, title: .display_title, at: .run_started_at, status} | tojson",
  ])
    .map((l) => JSON.parse(l))
    // The run's name says which commit it tested.
    .filter((r) => r.title === `Release gates on ${r.sha}`);
  const jobs = new Map();
  const listed = ({ id }) => {
    if (!jobs.has(id)) {
      jobs.set(id, read([
        "api", "--paginate", `repos/{owner}/{repo}/actions/runs/${id}/jobs?filter=latest&per_page=100`,
        "--jq", ".jobs[] | {name, status, conclusion, startedAt: .started_at} | tojson",
      ]).map((l) => JSON.parse(l)));
    }
    return jobs.get(id);
  };
  const jobsOf = (r) => windowsGate(listed(r));
  const macs = (r) => () => {
    const own = listed(r).filter((j) => j.name.startsWith(GATE_PREFIX));
    return own.length ? macsNotPassed(own) : macTests({ gh: (args) => read(args).join("\n"), sha: r.sha }).note;
  };
  const treeOf = (commit) => {
    const [tree = ""] = read(["api", `repos/{owner}/{repo}/git/commits/${commit}`, "--jq", ".tree.sha"]);
    if (!/^[0-9a-f]{40}$/.test(tree)) throw new Error(`no tree read for ${commit.slice(0, 10)}`);
    return tree;
  };
  const reusedFrom = (rollup) => {
    const posted = read([
      "api", "--paginate", `repos/{owner}/{repo}/commits/${sha}/check-runs?check_name=${encodeURIComponent(rollup)}&filter=all&per_page=100`,
      "--jq", '.check_runs[] | select(.app.slug == "github-actions" and .output.title == "Reused: same tree") | {id, said: .output.summary} | tojson',
    ]).map((l) => JSON.parse(l)).sort((a, b) => a.id - b.id);
    const id = Number(/^Passed in \S+\/actions\/runs\/(\d+),/.exec(posted.at(-1)?.said ?? "")?.[1]);
    return runs.find((r) => r.id === id && (r.sha === sha || treeOf(r.sha) === treeOf(sha)));
  };
  return GATE_CHECKS.flatMap((rollup) => {
    const caller = rollup.split(" / ")[0];
    const from = new Set();
    for (const r of runs.filter((x) => x.sha === sha)) {
      const skipped = jobsOf(r).some((j) => j.name === caller && j.conclusion === "skipped");
      from.add((skipped && reusedFrom(rollup)) || r);
    }
    return [...from].flatMap((r) => {
      const own = jobsOf(r).filter((j) => j.name.startsWith(`${caller} / `))
        .map((j) => ({ name: j.name, bucket: bucketOf(j) ?? "skipping", startedAt: j.startedAt ?? "" }));
      if (!own.some((c) => c.name === rollup)) own.push({ name: rollup, bucket: "pending", startedAt: r.status === "completed" ? r.at : "" });
      return own.map((c) => ({
        ...c, workflow: "Release gates", run: r.id, ...(c.name === GATE_CHECKS[0] ? { macs: macs(r) } : {}),
      }));
    });
  });
}

/** A patch line's version, `x.y.z` with z above 0: `x.y.0` is a minor. */
const PATCH_LINE = /^\d+\.\d+\.[1-9]\d*$/;

/**
 * What a patch line's branch carries that a patch may not: commits whose title
 * is breaking and changesets above `patch`, the two things that make a release
 * a minor (next-release.mjs). The branch's name is only a claim. A changeset
 * that cannot be read counts, so it is never taken as a patch.
 */
function abovePatch({ messages, changes, tree }) {
  const titles = messages
    .map((m) => m.split("\n")[0].trim())
    .filter((title) => parseTitle(title)?.breaking);
  const changesets = changes
    .filter(({ file, status }) =>
      status !== "removed" && /^\.changeset\/[^/]+\.md$/.test(file) && !/\/readme\.md$/i.test(file))
    .flatMap(({ file }) => {
      try {
        const above = parseChangeset(tree.read(file), file).releases.find((r) => r.level !== "patch");
        return above ? [`${file} (${above.level})`] : [];
      } catch {
        return [`${file} (unreadable)`];
      }
    });
  return [...titles, ...changesets];
}

/**
 * release/<minor> into main: approved at the head by a member who wrote no
 * commit on the branch, or the maintainer's approval with the independent
 * review marker, logged as an exception, docs/process-decisions/exceptions/<pr>.md, on main.
 * A patch (PATCH_LINE) needs that approval and marker only: its one approval is
 * the landing's (docs/release-process.md, "The patch flow"). One that carries
 * more than patches (abovePatch), or that checkPatch finds over a patch's
 * limits, is refused, whoever approved it.
 */
function decideLanding({ gh, rules, pr, pinned, now, changes, env, landingTree, patchCheck }) {
  const short = pinned.slice(0, 10);
  // Read from the commit, not from its checks: the PR's run fails without the
  // guide, but the branch's push run at the same commit passes, and only the
  // newer of the two counts.
  const tree = landingTree(pinned);
  const guide = checkUpgradeGuide(tree, now.headRefName).problems;
  if (guide.length) {
    return { action: "skip", why: `landing ${now.headRefName}: the upgrade guide at ${short} is not ready: ${guide.join("; ")}; not merged` };
  }
  const reported = ghJson(gh, [
    "pr", "checks", String(pr), "--json", "name,bucket,state,startedAt,workflow",
  ], { okStatuses: [0, 1, 8] });
  let gates;
  try {
    gates = gateJobs({ gh, sha: pinned, branch: now.headRefName });
  } catch (e) {
    if (e instanceof TransientError) throw e;
    return { action: "wait", why: `${now.headRefName} at ${short}: the release gates could not be read (${e.message})` };
  }
  // No Mac holds a landing (docs/release-process.md, "Mac failures that do not hold a release").
  const all = [...(reported ?? []).filter((c) => !isGateJob(c.name) && !waitsOnMac(c.name)), ...gates];
  const tip = tipVerdict(all);
  const macs = () => {
    try {
      return newestPerRun(all).find((c) => c.name === GATE_CHECKS[0]).macs();
    } catch (e) {
      if (e instanceof TransientError) throw e;
      return `Macs not read (${e.message})`;
    }
  };
  const green = () => {
    const note = macs();
    return `required checks pass, ${now.headRefName} green at its tip${note ? `; ${note}` : ""}`;
  };
  if (tip.state === "fail") {
    return { action: "skip", why: `${now.headRefName} is not green at ${short}: ${tip.names.join("; ")} failed` };
  }
  if (tip.state === "pending") {
    return {
      action: "wait",
      why: `${now.headRefName} at ${short} waits on ${tip.names.join("; ")}` +
        (tip.names.some((n) => GATE_CHECKS.some((g) => n.startsWith(g)))
          ? ` (dispatch them: gh workflow run release-gates.yml --ref ${now.headRefName})`
          : ""),
    };
  }
  const listed = ghCall(gh, [
    "api", "--paginate", `repos/{owner}/{repo}/pulls/${pr}/commits`,
    // One JSON object per commit, decoded once: a message carries newlines.
    "--jq", '.[] | {a: (.author.login // ""), c: (.committer.login // ""), m: (.commit.message // "")} | tojson',
  ]);
  if (listed.status !== 0) {
    return { action: "skip", why: `could not list the branch's commits (gh exited ${listed.status}); refused` };
  }
  let rows;
  try {
    rows = listed.stdout.split("\n").filter(Boolean).map((l) => {
      const r = JSON.parse(l);
      return [r.a, r.c, r.m];
    });
  } catch {
    return { action: "skip", why: "could not read the branch's commits; refused" };
  }
  if (rows.length >= PR_COMMIT_LIMIT) {
    return {
      action: "skip",
      why: `the branch has ${rows.length} commits, at GitHub's listing limit, so its authors cannot all be read; refused`,
    };
  }
  const patch = PATCH_LINE.test(releaseMinor(now.headRefName) ?? "");
  if (patch) {
    const above = abovePatch({ messages: rows.map(([, , m]) => String(m ?? "")), changes, tree });
    if (above.length) {
      return {
        action: "skip",
        why: `landing ${now.headRefName}: not a patch, whatever its name: it carries ${above.join("; ")}; land it as a minor. Not merged`,
      };
    }
    const version = releaseMinor(now.headRefName);
    const problems = patchCheck({ gh, version, head: pinned });
    if (problems.length) return { action: "skip", why: `landing ${now.headRefName}: ${problems.join("; ")}; not merged` };
  }
  if (rows.some(([author]) => !author)) {
    return { action: "skip", why: "a commit on the branch has no GitHub author, so the approver cannot be shown not to have written it; refused" };
  }
  const authors = new Set(
    rows.flatMap(([a, c]) => [a, c]).filter((who) => who && who !== "web-flow"),
  );
  let unattributed = false;
  for (const [, , message] of rows) {
    const text = String(message ?? "");
    const co = coAuthors(text);
    for (const who of co.logins) authors.add(who);
    unattributed ||= co.unknown;
  }
  const { reviews, comments } = view(gh, pr, "reviews,comments");
  const canWrite = writeAccess(gh);
  // A co-author no login can be read from may be the approver: only the
  // exception path is open then.
  const approvers = unattributed ? [] : nonAuthorApprovers({ head: pinned, reviews, authors, canWrite });
  if (approvers.length) {
    return {
      action: "merge", method: LANDING_METHOD, landing: true,
      why: `${green()}; landing approved at ${short} by ${approvers.join(", ")}, who wrote no commit on ${now.headRefName}`,
    };
  }
  const maintainers = ownersOf(rules, ".github/CODEOWNERS") ?? [];
  const marks = markerSource(gh, pr, env);
  const maintainer = approvedAtHead({ owners: maintainers, head: pinned, reviews, comments: marks, env });
  const marker = newestMarker({ kind: "review", head: pinned, comments: marks, canWrite, env });
  const reviewed = marker?.verdict === "pass";
  let logged = false;
  if (maintainer && reviewed && !patch) {
    const doc = ghCall(gh, [
      "api", "-H", "Accept: application/vnd.github.raw",
      `repos/{owner}/{repo}/contents/${exceptionPath(pr)}?ref=main`,
    ]);
    logged = doc.status === 0 && exceptionLogged(doc.stdout, pr);
  }
  if (maintainer && reviewed && (patch || logged)) {
    return {
      action: "merge", method: LANDING_METHOD, landing: true,
      why: `${green()}; maintainer approved at ${short} with the independent review, ` +
        (patch ? "a patch needs no exception file" : `exception logged in ${exceptionPath(pr)}`),
    };
  }
  return {
    action: "skip",
    why:
      `landing ${now.headRefName}: needs an approving review at ${short} by a member with write access who wrote ` +
      `no commit on it (authors: ${[...authors].join(", ") || "none"}` +
      `${unattributed ? "; a co-author with no GitHub login, so none counts" : ""}), or the maintainer's approval at ${short} with ` +
      `"<!-- review: pass @${pinned} -->"${patch ? "" : ` and the exception ${exceptionPath(pr)} on main`}` +
      ` (maintainer approval: ${maintainer ? "yes" : "no"}, review marker: ${reviewed ? "yes" : marker?.why ?? "no"}${patch ? "" : `, logged: ${logged ? "yes" : "no"}`}); not merged`,
  };
}

/**
 * Why a decision's merge method is refused, or null: into `main`, only a
 * release-branch landing is a merge commit; every other PR is a squash.
 */
export function methodRefused(base, d) {
  if (base !== "main" || (d.method ?? "squash") === "squash") return null;
  if (d.landing) return null;
  return `a --${d.method} into main is only for a release branch's landing; refused`;
}

/**
 * The one command a PR is merged with. A squash lands under the title that was
 * checked: GitHub's default for a PR of one commit is that commit's.
 */
export function mergeArgs({ pr, head, method = "squash", title }) {
  const subject = method === "squash" ? ["--subject", `${title} (#${pr})`] : [];
  return ["pr", "merge", String(pr), `--${method}`, "--admin", ...subject, "--match-head-commit", head];
}

/** The repository's CODEOWNERS rules. */
export const ownerRules = () => parseCodeowners(readFileSync(CODEOWNERS, "utf8"));

/** A release branch: `release/<minor>`. */
export const isReleaseBase = (base) => /^release\/[^/]+$/.test(base);

export function parseArgs(argv, env = process.env) {
  const out = { dryRun: false, interval: 120, waitTimeout: 5400, base: "main", poller: null, prs: [] };
  for (let i = 0; i < argv.length; i++) {
    const a = argv[i];
    if (a === "--dry-run") out.dryRun = true;
    else if (a === "--interval") {
      out.interval = Number(argv[++i]);
      if (!(out.interval > 0)) throw new Error("--interval needs a positive number of seconds");
    }
    else if (a === "--wait-timeout") {
      out.waitTimeout = Number(argv[++i]) * 60;
      if (!(out.waitTimeout > 0)) throw new Error("--wait-timeout needs a positive number of minutes");
    }
    else if (a === "--base") {
      out.base = argv[++i];
      if (!out.base || !(out.base === "main" || isReleaseBase(out.base))) {
        throw new Error(`--base takes main or release/<minor>, not ${out.base ?? "nothing"}`);
      }
    }
    else if (a === "--poller") out.poller = { dir: out.poller?.dir ?? pollerDir(env) };
    else if (a === "--poller-dir") {
      const dir = argv[++i];
      if (!dir) throw new Error("--poller-dir needs a directory");
      out.poller = { dir };
    }
    else if (/^\d+$/.test(a)) {
      if (!out.prs.includes(Number(a))) out.prs.push(Number(a));
    }
    else throw new Error(`unknown argument: ${a}`);
  }
  if (!out.prs.length) throw new Error("usage: merge-when-green.mjs [--dry-run] [--interval <s>] [--wait-timeout <min>] [--base <branch>] [--poller | --poller-dir <dir>] <pr>...");
  return out;
}

/**
 * Retry `fn` while GitHub is unreachable, sleeping `interval` doubled each time
 * up to MAX_BACKOFF. Any other error is thrown.
 */
async function untilReachable(fn, { log, sleep, interval, what, expired = () => false }) {
  for (let outages = 0; ; outages++) {
    try {
      return fn();
    } catch (e) {
      if (!(e instanceof TransientError)) throw e;
      if (expired()) throw new OutageTimeout(`${what}: GitHub unreachable past the wait timeout (${e.message})`);
      const wait = backoff(interval, outages + 1);
      log(`${what}: GitHub unreachable (${e.message}); retrying in ${wait}s`);
      await sleep(wait * 1000);
    }
  }
}

/** An outage that outlasted --wait-timeout. */
class OutageTimeout extends Error {}

const backoff = (interval, outages) =>
  outages ? Math.min(Math.max(interval, 1) * 2 ** outages, Math.max(MAX_BACKOFF, interval)) : interval;

/**
 * Pin, wait, decide and merge. Returns `{ merged, held, timedOut }` PR lists,
 * and `mismatched`, a PR that landed as something else than what was tested:
 * it stops the run, and the rest are held;
 * `log` receives each line. `waitTimeout` is in seconds; `now` gives the time in
 * milliseconds.
 *
 * With `poller` (`{ dir }`, pr-poller.mjs), each PR is registered with the
 * poller after pinning and unregistered when it settles. A round reads the
 * poller's state for each PR; while that state says the PR must wait, it waits
 * on it, at no GitHub call, with the rules read at the start. A PR the state
 * says is anything but waiting (ready, failed, moved, merged, timed out), or
 * that the state cannot answer for (no poller, a stale state, a read cut
 * short), is decided as without a poller: the rules read again, then every
 * read from GitHub.
 */
export async function mergeWhenGreen({
  prs, dryRun = false, gh = ghRun, rules, log = console.log,
  sleep = (ms) => new Promise((r) => setTimeout(r, ms)), interval = 120, base = "main",
  waitTimeout = 5400, now = Date.now,
  branchState = defaultBranchState(gh), repoAt = defaultRepoAt, env = process.env, mergeExtra = defaultMergeExtra,
  platformMatch = defaultPlatformMatch, landingTree = defaultLandingTree, patchCheck = checkPatch, landsAs = defaultLandsAs,
  poller = null,
}) {
  // A dry run decides each PR once, from GitHub: it never waits, so it never waits on the poller.
  if (dryRun) poller = null;
  const since = now();
  // An outage is waited out, but no longer than --wait-timeout.
  const retry = { log, sleep, interval, expired: () => now() - since >= waitTimeout * 1000 };
  // Into release/* the rules require DCO only; the reviewer's markers do the rest.
  // Read again on every round that decides from GitHub, so a check the rules start requiring during the
  // wait is waited for, not merged past. A round that only waits on the poller's state keeps the last read.
  const noneRequired = `the rules on ${base} require no status checks; refusing to merge on none`;
  const readRequired = () => untilReachable(() => requiredCheckNames(base, gh), { ...retry, what: `rules for ${base}` });
  let required = await readRequired();
  if (!required.length) throw new Error(noneRequired);
  const pinned = new Map();
  for (const pr of prs) {
    pinned.set(pr, await untilReachable(() => view(gh, pr, "headRefOid").headRefOid, { ...retry, what: `${pr} pin` }));
  }
  log(`pinned: ${prs.map((p) => `${p}=${pinned.get(p).slice(0, 10)}`).join(" ")}`);
  // Only an accepted registration is removed: a directory the poller refuses
  // (another user's, say) registers nothing, and removing from it can fail.
  const registered = new Set();
  if (poller) {
    for (const pr of prs) if (registerWatch(poller.dir, { pr, head: pinned.get(pr), base })) registered.add(pr);
  }
  /** Remove `pr`'s registration; a failure is logged, never thrown past a merge. */
  const settle = (pr) => {
    if (!registered.delete(pr)) return;
    try {
      unregisterWatch(poller.dir, { pr });
    } catch (e) {
      log(`${pr}: could not unregister from the poller (${e.message})`);
    }
  };
  try {
    return await rounds();
  } finally {
    for (const pr of prs) settle(pr);
  }

  async function rounds() {
    const result = { merged: [], held: [], timedOut: [], mismatched: [] };
    // What each merge into a release branch was sent to leave there, and the tip it was sent on.
    const sent = new Map();
    /** Whether `pr` landed as something else than what was sent. If so the run ends: the rest are held. */
    const landedWrong = async (pr) => {
      if (!sent.has(pr)) return false;
      const { step, tip } = sent.get(pr);
      const at = await lookLanded({ gh, branch: base, step, tip, sleep });
      const problem = at ? at.problem : `#${pr} was merged, and the commit it landed as could not be read`;
      if (!problem) return false;
      log(`${pr} MERGED, and not as tested: ${problem}. Nothing more is merged; compare ${base} with what was tested`);
      result.mismatched.push(pr);
      const settled = new Set(Object.values(result).flat());
      result.held.push(...prs.filter((p) => !settled.has(p)));
      return true;
    };
    // When each PR's platform run was dispatched, and when its first dispatch
    // was tried, in milliseconds: a dispatch that never succeeds still times out.
    const dispatched = new Map();
    const attempted = new Map();
    // How many rounds each PR's full runs were missing.
    const unlisted = new Map();
    // A flagged PR's platform run starts at the pin, beside its Linux CI.
    for (const pr of dryRun ? [] : prs) {
      const d = platformAtPin({ gh, pr, pinned: pinned.get(pr), base, platformMatch, env });
      if (!d) continue;
      attempted.set(pr, now());
      const w = gh(["workflow", "run", d.workflow, "--ref", d.ref]);
      if (w.status === 0) {
        dispatched.set(pr, now());
        log(`${pr}: dispatched ${d.workflow} on ${d.ref} at the pin`);
      }
    }
    // The branch's state is read once a round, not once per PR, and again after
    // a merge: each read walks the branch's commits and each watched suite's runs.
    const read = new Map();
    const roundState = (branch, clock) => {
      if (!read.has(branch)) read.set(branch, branchState(branch, clock));
      return read.get(branch);
    };
    // The tier and checks derived from a PR's diff, once per head for the run.
    const derived = new Map();
    const unavailable = new Map();
    /** Why the poller's state says `pr` waits, or null: decide it from GitHub. */
    const pollerWait = (pr) => {
      const s = pollerSnapshot(poller.dir, pr, { now: now() });
      if (!s.entry) {
        if (unavailable.get(pr) !== s.why) log(`${pr}: poller state unavailable (${s.why}); reading GitHub`);
        unavailable.set(pr, s.why);
        return null;
      }
      unavailable.delete(pr);
      try {
        const d = decide({
          gh, rules, pr, pinned: pinned.get(pr), base, required, since, now: now(), waitTimeout, branchState: roundState, repoAt, env,
          mergeExtra, snap: s.entry, platformMatch, landingTree, patchCheck,
        });
        return d.action === "wait" && !d.platform ? d.why : null;
      } catch {
        return null;
      }
    };
    let pending = [...prs];
    let outages = 0;
    for (let round = 0; pending.length; round++) {
      read.clear();
      const next = [];
      let direct = pending;
      if (poller) {
        direct = [];
        for (const pr of pending) {
          const why = pollerWait(pr);
          if (why === null) direct.push(pr);
          else {
            log(`${pr} waiting: ${why} (poller)`);
            next.push(pr);
          }
        }
      }
      if (round && direct.length) {
        // A failed re-read stops the run, and keeps what it already merged.
        let stop = null;
        try {
          required = await readRequired();
          if (!required.length) stop = { why: noneRequired, into: result.held };
        } catch (e) {
          stop = { why: e.message, into: e instanceof OutageTimeout ? result.timedOut : result.held };
        }
        if (stop) {
          for (const pr of pending) log(`${pr} ${stop.into === result.timedOut ? "timed out" : "skipped"}: ${stop.why}`);
          stop.into.push(...pending);
          break;
        }
      }
      let unreachable = false;
      for (const pr of direct) {
        let d;
        let step = null;
        try {
          // Read before the decision, so a push to the branch during it shows in what landed.
          const tip = isReleaseBase(base) ? tipOf(gh, base) : null;
          d = decide({
            gh, rules, pr, pinned: pinned.get(pr), base, required, since, now: now(), waitTimeout, branchState: roundState, repoAt, env,
            mergeExtra, derived, platformMatch, landingTree, patchCheck,
          });
          if (tip && d.action === "merge") {
            const head = pinned.get(pr);
            step = { tip, step: { pr, head, method: d.method, tree: landsAs({ tip, head }) } };
          }
        } catch (e) {
          if (e instanceof TransientError) {
            log(`${pr} waiting: GitHub unreachable (${e.message})`);
            unreachable = true;
            next.push(pr);
            continue;
          }
          d = { action: "skip", why: `error: ${e.message}` };
        }
        if (d.unlisted && !dryRun) {
          unlisted.set(pr, (unlisted.get(pr) ?? 0) + 1);
          if (unlisted.get(pr) < UNLISTED_LOOKS) d = { ...d, action: "wait" };
        }
        const refused = d.action === "merge" ? methodRefused(base, d) : null;
        if (refused) d = { action: "skip", why: refused };
        if (d.action === "merged") {
          if (await landedWrong(pr)) return result;
          log(`${pr} MERGED at ${pinned.get(pr).slice(0, 10)}`);
          result.merged.push(pr);
          continue;
        }
        if (d.action === "timeout") {
          log(`${pr} timed out: ${d.why}`);
          result.timedOut.push(pr);
          continue;
        }
        if (d.action === "wait" && d.dispatch && !dryRun && !dispatched.has(pr)) {
          // Once per PR: the run's check takes a while to appear on the head.
          if (!attempted.has(pr)) attempted.set(pr, now());
          const w = gh(["workflow", "run", d.dispatch.workflow, "--ref", d.dispatch.ref]);
          if (w.status === 0) {
            dispatched.set(pr, now());
            d = { ...d, why: `${d.why}; dispatched ${d.dispatch.workflow} on ${d.dispatch.ref}` };
          } else if (isTransient(w)) {
            unreachable = true;
          } else {
            d = { action: "skip", why: `${d.why}; dispatching ${d.dispatch.workflow} failed: ${(w.stderr || w.stdout).trim().split("\n").pop()}` };
          }
        }
        // Timed from the dispatch (or its first try, when none succeeded), and only while no run has started: a run in
        // progress is waited for, as liveRuns waits for a required check's run.
        // A queued run that never starts is timed from the later of its queueing
        // and the dispatch, the same limit.
        const queuedSince = d.queuedAt === undefined
          ? []
          : [dispatched.get(pr), d.queuedAt].filter(Number.isFinite);
        const platformSince = d.dispatch
          ? (dispatched.get(pr) ?? attempted.get(pr))
          : queuedSince.length ? Math.max(...queuedSince) : undefined;
        if (d.action === "wait" && platformSince !== undefined && now() - platformSince > waitTimeout * 1000) {
          d = { action: "timeout", why: `${d.why}, ${waitTimeout / 60} minutes after ${d.dispatch ? "the dispatch" : "it was queued"}` };
          log(`${pr} timed out: ${d.why}`);
          result.timedOut.push(pr);
          continue;
        }
        if (d.action === "wait" && !dryRun) {
          log(`${pr} waiting: ${d.why}`);
          next.push(pr);
          continue;
        }
        if (d.action === "wait") {
          log(`${pr} would wait: ${d.why}`);
          result.held.push(pr);
        } else if (d.action === "skip") {
          log(`${pr} skipped: ${d.why}`);
          result.held.push(pr);
        } else if (dryRun) {
          log(`${pr} would merge (--${d.method ?? "squash"}) at ${pinned.get(pr).slice(0, 10)}: ${d.why}`);
        } else {
          if (step) sent.set(pr, step);
          const m = gh(mergeArgs({ pr, head: pinned.get(pr), method: d.method, title: d.title }));
          if (m.status === 0 && (await landedWrong(pr))) return result;
          if (m.status === 0) {
            log(`${pr} MERGED at ${pinned.get(pr).slice(0, 10)}${d.note ?? ""}`);
            result.merged.push(pr);
            // A merge moves its branch: the next PR this round reads it again.
            read.clear();
          } else if (isTransient(m)) {
            // The merge may have landed; the next round reads the PR's state and checks its head against the pin.
            log(`${pr} merge unanswered, GitHub unreachable: ${m.stderr.trim().split("\n").pop()}`);
            unreachable = true;
            next.push(pr);
          } else {
            log(`${pr} merge refused: ${(m.stderr || m.stdout).trim().split("\n").pop()}`);
            result.held.push(pr);
          }
        }
      }
      for (const pr of pending) if (!next.includes(pr)) settle(pr);
      pending = next;
      outages = unreachable ? outages + 1 : 0;
      if (pending.length) await sleep(backoff(interval, outages) * 1000);
    }
    return result;
  }
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  try {
    const args = parseArgs(process.argv.slice(2));
    const r = await mergeWhenGreen({ ...args, rules: ownerRules() });
    process.exit(r.mismatched.length ? 1 : r.timedOut.length ? 2 : r.held.length ? 1 : 0);
  } catch (e) {
    console.error(e.message);
    process.exit(2);
  }
}
