#!/usr/bin/env node
// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Test up to five reviewed pull requests once, together, and land exactly the
// version that was tested (docs/release-process.md, "Groups tested once").
//
//   node scripts/release/merge-group.mjs --base <branch> <pr>...
//   node scripts/release/merge-group.mjs --base <branch> --run <pr>...
//   node scripts/release/merge-group.mjs --base <branch> --merge [--dry-run] <pr>...
//
// The PRs are given in landing order. The base is one of GROUP_BASES.
//
// 1. With no mode it makes the combined version: from the branch's tip, one
//    squash commit per PR, in order, with the title and message a single merge
//    gives. The same tip and heads always give the same commits. A conflict
//    stops it. It prints the last commit, to check out in a scratch worktree,
//    and the checks the group needs.
// 2. --run, in that worktree, runs those checks once and prints the group's
//    marker (markers.mjs, formatGroupMarkers): the tip, the PRs and their heads
//    in order, the tree and the results. It is posted on the group's last PR.
//    When more than one PR of the group changes a security path, the same or
//    not, each security review saw its own part: a security-review marker
//    naming the combined version's tree goes beside it.
// 3. --merge makes the combined version again from what the marker names, and
//    lands nothing unless the PRs, heads, tree and checks are the same, every
//    check passed, and the branch is still at that tip. Then each PR goes
//    through merge-when-green.mjs's own decision, with its reviews, approvals
//    and required checks at its head, and is squashed by the same command. After
//    each one the branch must be one commit further, with that step's tree, or
//    nothing more merges; so the last one leaves the tested tree.
//
// It never waits: what is not ready stops it (exit 1), and it says what landed.
// The same command run again checks the PRs that landed against their steps and
// goes on with the rest. GitHub has no merge that names the base's expected
// commit, so a push to the branch between the last look and the merge is seen
// after that merge, not before it.

import { spawnSync } from "node:child_process";
import process from "node:process";
import { fileURLToPath } from "node:url";
import { formatGroupMarker, formatGroupMarkers, formatMarker, newestGroupMarker, newestMarker } from "./markers.mjs";
import {
  checksDiff,
  decide,
  ghCall,
  ghRun,
  markerSource,
  mergeArgs,
  noSkipReason,
  noTestNote,
  ownerRules,
  securityFiles,
  view,
  writeAccess,
} from "./merge-when-green.mjs";
import { checksVerdict, requiredCheckNames } from "./required-checks.mjs";
import {
  acceptable,
  cannotSkip,
  deriveChecks,
  filesFromGit,
  gitRepo,
  missingBuild,
  NEXT_PART,
  noTestLine,
  runChecks,
} from "./review-tier.mjs";
import { ALL_SECURITY_PATHS } from "./security-paths.mjs";

/** The branches a group may land on. The maintainer adds each one. */
export const GROUP_BASES = ["release/0.31", "release/0.32"];

/** The most PRs in one group. */
export const GROUP_LIMIT = 5;

/** How often a merge GitHub took is looked for, and the wait between, in milliseconds. */
const LOOKS = 6;
const LOOK_WAIT = 5000;

const short = (sha) => String(sha).slice(0, 10);
const list = (prs) => prs.map((p) => `#${p.pr}`).join(", ") || "none";

export function parseArgs(argv) {
  const out = { base: "", mode: "prepare", dryRun: false, prs: /** @type {number[]} */ ([]) };
  for (let i = 0; i < argv.length; i++) {
    const a = argv[i];
    if (a === "--base") out.base = argv[++i] ?? "";
    else if ((a === "--run" || a === "--merge") && out.mode === "prepare") out.mode = a.slice(2);
    else if (a === "--dry-run") out.dryRun = true;
    else if (/^[1-9]\d*$/.test(a)) out.prs.push(Number(a));
    else throw new Error(`unknown argument: ${a}`);
  }
  if (!GROUP_BASES.includes(out.base)) {
    throw new Error(`a group lands only on ${GROUP_BASES.join(", ")}, not ${out.base || "a branch left unnamed (--base)"}`);
  }
  if (!out.prs.length || out.prs.length > GROUP_LIMIT) throw new Error(`name 1 to ${GROUP_LIMIT} pull requests, in landing order`);
  if (new Set(out.prs).size !== out.prs.length) throw new Error("a pull request is named twice");
  if (out.dryRun && out.mode !== "merge") throw new Error("--dry-run goes with --merge");
  return out;
}

/**
 * Runs git and returns its output; a status not in `ok` throws.
 * @param {string[]} args
 * @param {{ ok?: number[], cwd?: string, env?: object, input?: string }} [options]
 */
export function defaultGit(args, { ok = [0], ...opts } = {}) {
  const r = spawnSync("git", args, { encoding: "utf8", maxBuffer: 256 * 1024 * 1024, ...opts });
  if (!ok.includes(r.status)) throw new Error(`git ${args[0]}: ${(r.stderr ?? "").trim() || `exited ${r.status}`}`);
  return r.stdout;
}

const PULL = `query($owner: String!, $repo: String!, $number: Int!) {
  repository(owner: $owner, name: $repo) { pullRequest(number: $number) {
    headRefOid title viewerMergeBodyText(mergeType: SQUASH)
  } }
}`;

function ghOut(gh, args) {
  const r = ghCall(gh, args);
  if (r.status !== 0) throw new Error(`gh ${args.slice(0, 2).join(" ")}: ${(r.stderr || r.stdout).trim()}`);
  return r.stdout.trim();
}

/** Each PR as it stands: `{ pr, head, message }`, the message being a single squash's. */
function readPulls(gh, prs) {
  return prs.map((pr) => {
    const p = JSON.parse(ghOut(gh, [
      "api", "graphql", "-F", "owner={owner}", "-F", "repo={repo}", "-F", `number=${pr}`,
      "-f", `query=${PULL}`, "--jq", ".data.repository.pullRequest",
    ]));
    return { pr, head: p.headRefOid, message: `${p.title} (#${pr})\n\n${p.viewerMergeBodyText ?? ""}\n` };
  });
}

const tipOf = (gh, branch) =>
  ghOut(gh, ["api", `repos/{owner}/{repo}/git/ref/heads/${branch}`, "--jq", ".object.sha"]);

/**
 * The combined version: from `base`, each PR as one squash commit, in order.
 * Returns the PRs with their step's `from`, `commit` and `tree`. The author,
 * dates and merge settings are fixed, so the same input gives the same commits.
 */
export function combine({ base, pulls, git = defaultGit }) {
  git(["fetch", "-q", "origin", base, ...pulls.map((p) => p.head)]);
  const date = `${git(["show", "-s", "--format=%ct", base]).trim()} +0000`;
  const env = { ...process.env };
  for (const who of ["AUTHOR", "COMMITTER"]) {
    Object.assign(env, { [`GIT_${who}_NAME`]: "merge-group", [`GIT_${who}_EMAIL`]: "merge-group@localhost", [`GIT_${who}_DATE`]: date });
  }
  let from = base;
  return pulls.map((p) => {
    // Exit 1 is a conflict: the tree, then the files.
    const [tree, ...conflicts] = git([
      "-c", "merge.renames=true", "-c", "merge.directoryRenames=conflict",
      "merge-tree", "--write-tree", "--name-only", "--no-messages", from, p.head,
    ], { ok: [0, 1] }).split("\n").filter(Boolean);
    if (conflicts.length) throw new Error(`#${p.pr} conflicts with what lands before it, in ${conflicts.join(", ")}`);
    if (tree === git(["rev-parse", `${from}^{tree}`]).trim()) throw new Error(`#${p.pr} changes nothing on top of ${short(from)}: it may have landed already`);
    const commit = git(["commit-tree", tree, "-p", from, "-F", "-"], { env, input: p.message }).trim();
    const step = { ...p, from, commit, tree };
    from = commit;
    return step;
  });
}

/**
 * The checks the group needs: what each PR's own step derives, read on the
 * combined version. A spec a later PR removed is not there to run.
 */
export function groupChecks(steps, git = defaultGit) {
  const repo = gitRepo(steps.at(-1).commit, git);
  const files = steps.flatMap((s) => filesFromGit(`${s.from}..${s.commit}`, git));
  return deriveChecks(files, repo).filter((c) => !c.startsWith("spec:") || repo.exists(c.slice("spec:".length)));
}

/** The steps whose PRs change a security path, the same or not, when there are more than one; else none. */
export function securitySteps(steps, git = defaultGit) {
  const secure = steps.filter((s) => {
    const files = git(["diff", "--no-renames", "--name-only", "-z", s.from, s.commit]).split("\0").filter(Boolean);
    return securityFiles(files, ALL_SECURITY_PATHS).length > 0;
  });
  return secure.length > 1 ? secure : [];
}

/** What the group needs for `secure`, its securitySteps. */
const securityLook = (secure, tree) =>
  `${secure.map((s) => `#${s.pr}`).join(", ")} each change a security path: the group needs one security review of the combined version, ` +
  `"${formatMarker({ kind: "security-review", sha: tree })}", which names its tree, beside the group's marker`;

/** Why the current directory is not the clean combined version, or null. */
function notCheckedOut(last, git) {
  if (git(["rev-parse", "HEAD"]).trim() !== last.commit) {
    return `HEAD is not the combined version; run: git checkout --detach ${last.commit}`;
  }
  const changed = git(["status", "--porcelain"]).trim();
  return changed ? `the worktree has files the combined version does not:\n${changed}` : null;
}

/** Runs the group's checks here, on the combined version, and returns its marker's fields. */
export function runGroup({ branch, base, steps, git = defaultGit, run }) {
  const last = steps.at(-1);
  const before = notCheckedOut(last, git);
  if (before) throw new Error(before);
  const results = runChecks(groupChecks(steps, git), run);
  // A check that rewrote a tracked file left the later ones another tree.
  const after = git(["status", "--porcelain", "--untracked-files=no"]).trim();
  if (after) throw new Error(`a check changed tracked files, so the results are not the combined version's:\n${after}`);
  return {
    verdict: results.every((r) => acceptable(r.check, r.result)) ? "pass" : "fail",
    branch, base, tree: last.tree,
    prs: steps.map(({ pr, head }) => ({ pr, head })),
    results: Object.fromEntries(results.map((r) => [r.check, r.result])),
  };
}

/** Why the marker is not a passing one for these PRs at these heads, or null. */
function markerProblem(marker, { branch, pulls }) {
  if (!marker) return `no group-checks marker on #${pulls.at(-1).pr}, the group's last PR`;
  if (marker.why) return `no group-checks marker that counts on #${pulls.at(-1).pr}: ${marker.why}`;
  if (marker.verdict !== "pass") return "the group's checks did not pass";
  if (marker.branch !== branch) return `the group was tested for ${marker.branch}, not ${branch}`;
  const named = (prs) => prs.map((p) => `#${p.pr}@${p.head}`).join(", ");
  if (named(marker.prs) !== named(pulls)) return `the group was tested as ${named(marker.prs)}, and now is ${named(pulls)}`;
  return null;
}

/** Why the marker's tree or checks are not the combined version's, or null. */
function resultsProblem(marker, steps, git) {
  const { tree } = steps.at(-1);
  if (tree !== marker.tree) return `the tested tree is ${short(marker.tree)}, and the combined version's is ${short(tree)}`;
  const { missing, extra, failed } = checksDiff(marker, groupChecks(steps, git));
  const parts = [["lacks", missing], ["lists, though the group does not derive them,", extra], ["records as not passed", failed]];
  const wrong = parts.filter(([, c]) => c.length).map(([what, c]) => `${what} ${c.join(", ")}`);
  if (wrong.length) return `the marker ${wrong.join("; ")}`;
  const claimed = cannotSkip(marker.results, gitRepo(steps.at(-1).commit, git));
  return claimed.length ? `the group needs ${noSkipReason(claimed)}` : null;
}

/**
 * Where a PR landed: null while it has not, else `{ sha, problem }`. The
 * problem says how the branch's commit is not the step that was tested: another
 * branch or head, a commit in between, or another tree.
 */
function landedAt({ gh, branch, step, tip }) {
  const now = view(gh, step.pr, "state,headRefOid,baseRefName,mergeCommit");
  if (now.state !== "MERGED" || !now.mergeCommit?.oid) return null;
  const sha = now.mergeCommit.oid;
  const [tree, ...parents] = ghOut(gh, [
    "api", `repos/{owner}/{repo}/git/commits/${sha}`, "--jq", '[.tree.sha, .parents[].sha] | join(" ")',
  ]).split(" ");
  const wrong = [
    now.baseRefName !== branch && `into ${now.baseRefName}`,
    now.headRefOid !== step.head && `at head ${short(now.headRefOid)}, not the tested ${short(step.head)}`,
    parents.join() !== tip && `on ${parents.map(short).join(", ")}, not straight after ${short(tip)}`,
    tree !== step.tree && `with the tree ${short(tree)}, not the tested ${short(step.tree)}`,
  ].filter(Boolean);
  return { sha, problem: wrong.length ? `#${step.pr} landed as ${short(sha)} ${wrong.join(", ")}` : null };
}

/**
 * What a single merge leaves to GitHub, or does not hold on, and a group must
 * know before its first PR lands: a draft, or any failed check. Null for neither.
 */
function unready(gh, pr) {
  if (view(gh, pr, "isDraft").isDraft) return "is a draft";
  const r = ghCall(gh, ["pr", "checks", String(pr), "--json", "name,bucket,state,startedAt,workflow"]);
  if (!r.stdout) throw new Error(`could not read the checks of #${pr}: ${r.stderr.trim()}`);
  const v = checksVerdict(JSON.parse(r.stdout));
  return v.state === "fail" ? `has a failed check: ${v.names.join("; ")}` : null;
}

/**
 * Lands a tested group. Returns `{ landed, left, why }`, the PR numbers and,
 * when it stopped, the reason. `log` receives each line.
 */
export async function mergeGroup({
  branch, prs, dryRun = false, gh = ghRun, git = defaultGit, rules, log = console.log,
  sleep = (ms) => new Promise((r) => setTimeout(r, ms)), env = process.env, branchState, repoAt,
}) {
  const landed = [];
  let left = prs.map((pr) => ({ pr }));
  try {
    const why = await land();
    if (why) return stopped(why);
  } catch (e) {
    return stopped(e.message);
  }
  if (!dryRun) log(`all landed on ${branch}, which had the tested tree after the last: ${list(landed)}`);
  return { landed: landed.map((s) => s.pr), left: left.map((s) => s.pr), why: null };

  function stopped(why) {
    log(`stopped: ${why}`);
    log(`landed: ${landed.map((s) => `#${s.pr} as ${short(s.sha)}`).join(", ") || "none"}; not landed: ${list(left)}`);
    if (landed.length && left.length) {
      log("Run the same command again to go on. If the rest cannot land as tested, make a new group of them on the branch's new tip.");
    }
    return { landed: landed.map((s) => s.pr), left: left.map((s) => s.pr), why };
  }

  async function land() {
    const pulls = readPulls(gh, prs);
    const canWrite = writeAccess(gh);
    const read = () => ({ comments: markerSource(gh, prs.at(-1), env), canWrite, env });
    const marker = newestGroupMarker(read());
    const wrong = markerProblem(marker, { branch, pulls });
    if (wrong) return wrong;
    left = combine({ base: marker.base, pulls, git });
    const untested = resultsProblem(marker, left, git);
    if (untested) return untested;
    const secure = securitySteps(left, git);
    // Read again before each merge, as each PR's own markers are: a later fail stops the rest.
    const voided = () => {
      const posted = read();
      const newest = newestGroupMarker(posted);
      if (!newest || newest.why || formatGroupMarker(newest) !== formatGroupMarker(marker)) {
        return `the group's marker on #${prs.at(-1)} is no longer the newest one`;
      }
      const looked = !secure.length || newestMarker({ ...posted, kind: "security-review", head: marker.tree })?.verdict === "pass";
      return looked ? null : securityLook(secure, marker.tree);
    };
    const unlooked = voided();
    if (unlooked) return unlooked;

    // An earlier run may have landed the first of them: each must be its tested step.
    let tip = marker.base;
    const take = (at) => {
      landed.push({ ...left[0], sha: at.sha });
      left = left.slice(1);
      tip = at.sha;
      return at.problem;
    };
    while (left.length) {
      const at = landedAt({ gh, branch, step: left[0], tip });
      if (!at) break;
      const problem = take(at);
      if (problem) return problem;
    }

    const required = requiredCheckNames(branch, gh);
    if (left.length && !required.length) return `the rules on ${branch} require no status checks; refusing to merge on none`;
    const derived = new Map();
    const decision = (step) => {
      const d = decide({
        gh, rules, pr: step.pr, pinned: step.head, base: branch, required, env, derived, group: { base: marker.base },
        ...(branchState ? { branchState } : {}), ...(repoAt ? { repoAt } : {}),
      });
      const why = d.action === "merge" ? unready(gh, step.pr) : d.why;
      return why ? { action: "hold", why: `#${step.pr} ${why}` } : d;
    };
    const moved = () => {
      const at = tipOf(gh, branch);
      return at === tip ? null : `${branch} is at ${short(at)}, not ${short(tip)}, so what would land is not what was tested`;
    };
    if (left.length) {
      const why = moved();
      if (why) return why;
    }
    // Every PR is ready before the first one lands.
    const held = [];
    for (const step of left) {
      const d = decision(step);
      if (d.action !== "merge") held.push(d.why);
      else if (dryRun) log(`#${step.pr} would merge at ${short(step.head)}: ${d.why}`);
    }
    if (held.length) return held.join("\n");
    if (noTestNote(marker)) log(`the group's checks${noTestNote(marker).slice(1)}`);
    if (dryRun) return null;

    while (left.length) {
      const [step] = left;
      const d = decision(step);
      if (d.action !== "merge") return d.why;
      const why = voided() ?? moved();
      if (why) return why;
      const m = gh(mergeArgs({ pr: step.pr, head: step.head, title: d.title }));
      // The answer is no proof either way: a lost one may have merged.
      const at = await look(step, tip);
      if (!at) {
        const said = m.status === 0 ? "GitHub took it" : (m.stderr || m.stdout).trim().split("\n").pop();
        return `the merge of #${step.pr} was sent and is not seen on ${branch} (${said})`;
      }
      const problem = take(at);
      if (problem) return problem;
      log(`#${step.pr} landed as ${short(at.sha)}, with its tested tree`);
    }
    return null;
  }

  async function look(step, tip) {
    for (let i = 0; i < LOOKS; i++) {
      if (i) await sleep(LOOK_WAIT);
      try {
        const at = landedAt({ gh, branch, step, tip });
        if (at) return at;
      } catch {
        // Unreadable is not landed and not refused: look again, then stop.
      }
    }
    return null;
  }
}

async function main(argv) {
  const { base: branch, mode, dryRun, prs } = parseArgs(argv);
  if (mode === "merge") return (await mergeGroup({ branch, prs, dryRun, rules: ownerRules() })).why ? 1 : 0;
  const base = tipOf(ghRun, branch);
  const steps = combine({ base, pulls: readPulls(ghRun, prs) });
  if (mode === "run") {
    const unbuilt = missingBuild();
    if (unbuilt) throw new Error(unbuilt);
    const marker = runGroup({ branch, base, steps });
    const skipped = noTestLine(Object.entries(marker.results).map(([check, result]) => ({ check, result })));
    if (skipped) console.log(`${skipped}\n`);
    console.log(formatGroupMarkers(marker).join(NEXT_PART));
    return marker.verdict === "pass" ? 0 : 1;
  }
  console.log(`${branch} at ${base}`);
  for (const s of steps) console.log(`#${s.pr} at ${s.head}: commit ${s.commit}, tree ${s.tree}`);
  console.log(`checks: ${groupChecks(steps).join(", ")}`);
  const secure = securitySteps(steps);
  if (secure.length) console.log(securityLook(secure, steps.at(-1).tree));
  console.log(`next, in a scratch worktree: git checkout --detach ${steps.at(-1).commit}, build it, and run this again with --run`);
  return 0;
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  try {
    process.exitCode = await main(process.argv.slice(2));
  } catch (e) {
    console.error(e.message);
    process.exitCode = 2;
  }
}
