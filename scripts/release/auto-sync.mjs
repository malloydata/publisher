#!/usr/bin/env node
// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Syncs `main` into every open release branch on each push to `main`, through
// one sync PR per branch (.github/workflows/sync-release-branches.yml;
// docs/release-process.md, "Stay in step with main"). Each step is one job of
// that workflow, so the step that runs repository code holds no token that can
// write, and the steps that write run no repository code but this file:
//
//   auto-sync.mjs plan    --main <sha> --out <file>    which branches lack main, and each one's tip
//   auto-sync.mjs check   --in <file> --branch <b>     one branch's merge, made locally; drift, typecheck and
//                                                      lint on its tree; exits 1 unless it is clean and passes
//   auto-sync.mjs verdict --in <file> --out <file>     each merge made again, and each check job's conclusion
//                                                      (from the newest attempt that ran it)
//   auto-sync.mjs publish --in <file> --out <file>     the sync PRs, or one issue per branch that does not merge
//   auto-sync.mjs attest  --in <file>                  SYNC_CONTEXT on each published head (the CI evidence App)
//
// A branch is skipped when `main` is already in it, or once it has landed
// (landedReason): its landing PR into main is open or merged, its tag is
// released, or its ledger is closed. A clean merge is made with
// `git merge-tree --write-tree` and `git commit-tree`; publish makes the same
// merge on GitHub (the merges API, onto a `sync/<minor>-<main sha10>` branch
// cut at the release branch's tip that was checked) and refuses a head whose
// tree differs from the one checked. The PR it opens replaces any older sync
// PR into the branch, which it closes.
//
// The check job runs the merged tree's code (its install, its builds), so
// nothing it writes is read back: the verdict job, which installs nothing,
// makes each merge again (the same tree) and takes each branch's checks from
// the conclusion GitHub records for its check job (checkJobName).
//
// A merge that conflicts, or whose checks fail, pushes nothing: publish opens
// one issue for the branch (or updates the one open), and closes it once a
// later sync of the branch is clean.
//
// The PR merges itself: the workflow's last job runs merge-when-green.mjs,
// which takes a clean sync merge with SYNC_CONTEXT from EVIDENCE_BOT at its
// head in place of the reviewer's local-checks block, and never holds one on a
// red branch, so a fix on main reaches a red branch without anyone, except
// when the sync brings a security path: that one waits for the security
// review, as any change to a security path does.
//
// gh calls read GH_TOKEN; issue calls read ISSUES_TOKEN when it is set.

import { spawnSync } from "node:child_process";
import { readFileSync, writeFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { RELEASE_BRANCH, releaseMinor, syncBranch, syncBranchName } from "./markers.mjs";

/** The commit status a clean sync's checks leave on its head. */
export const SYNC_CONTEXT = "publisher/sync-checks";

/** The one identity whose SYNC_CONTEXT counts: the CI evidence App, which only main's workflows reach. */
export const EVIDENCE_BOT = "malloy-publisher-ci-evidence[bot]";

/** The checks a clean sync runs on its merged tree: the always-checks of review-tier.mjs. */
export const SYNC_CHECKS = [
  ["install", "scripts/ci-install-with-retry.sh", ["bun", "install", "--frozen-lockfile"]],
  ["generate", "bun", ["run", "generate-api-types"]],
  ["build:sdk", "bun", ["run", "build:sdk"]],
  ["drift", "bun", ["run", "test:drift"]],
  ["typecheck", "bun", ["run", "typecheck"]],
  ["lint", "bun", ["run", "lint"]],
];

/** The hidden line that finds a branch's sync issue. */
export const issueMarker = (branch) => `<!-- auto-sync: ${branch} -->`;

/** A sync PR's title. */
export const prTitle = (minor, main) =>
  `chore(release): merge main (${String(main).slice(0, 10)}) into release/${minor}`;

const short = (sha) => String(sha ?? "").slice(0, 10);

/** `gh` returning stdout; throws on a non-zero exit. */
function call(gh, args) {
  const r = gh(args);
  if (r.status !== 0) throw new Error(`gh ${args.slice(0, 3).join(" ")} exited ${r.status}: ${(r.stderr ?? "").trim()}`);
  return r.stdout ?? "";
}

/** `git` returning stdout; `ok` lists the exit codes that are answers. */
function gitOut(git, args, ok = [0]) {
  const r = git(args);
  if (!ok.includes(r.status)) {
    throw new Error(`git ${args[0]} exited ${r.status}: ${(r.stderr ?? "").trim().split("\n").pop()}`);
  }
  return r;
}

// ---- plan --------------------------------------------------------------------

/** Every release branch of the repository, by name. */
export function releaseBranches(gh) {
  return call(gh, ["api", "--paginate", "repos/{owner}/{repo}/branches?per_page=100", "--jq", ".[].name"])
    .split(/\r?\n/)
    .filter((b) => RELEASE_BRANCH.test(b))
    .sort();
}

/** The version a release branch ships: `0.29` ships 0.29.0, a patch line `0.28.6` ships 0.28.6. */
export const releaseVersion = (minor) => (/^\d+\.\d+$/.test(minor) ? `${minor}.0` : minor);

/**
 * Why a release branch has landed, or null: its landing PR into main is open
 * or merged; the tag `v<version>` exists (released); or its ledger
 * (`ledger.json` on `release-state/<version without dots>`) has steps and
 * every one is done (closed). A branch with no ledger, or one that cannot be
 * read, is judged by the other two.
 */
export function landedReason(gh, branch) {
  const landing = JSON.parse(
    call(gh, ["pr", "list", "--base", "main", "--head", branch, "--state", "all", "--json", "number,state"]) || "[]",
  ).filter((p) => p.state === "OPEN" || p.state === "MERGED");
  const open = landing.find((p) => p.state === "OPEN");
  if (open) return `its landing PR #${open.number} is open`;
  if (landing.length) return `its landing PR #${landing[0].number} has merged`;
  const version = releaseVersion(releaseMinor(branch));
  if (gh(["api", `repos/{owner}/{repo}/git/ref/tags/v${version}`, "--jq", ".ref"]).status === 0) {
    return `v${version} is released`;
  }
  const ledger = gh(["api", `repos/{owner}/{repo}/contents/ledger.json?ref=release-state/${version.replaceAll(".", "")}`, "--jq", ".content"]);
  if (ledger.status === 0) {
    try {
      const steps = JSON.parse(Buffer.from(ledger.stdout.trim(), "base64").toString("utf8")).steps ?? [];
      if (steps.length && steps.every((st) => st.status === "done")) return `its ledger (release-state/${version.replaceAll(".", "")}) is closed: every step is done`;
    } catch {
      // An unreadable ledger closes nothing.
    }
  }
  return null;
}

/** Why a branch takes no sync now, or null: it has landed (landedReason), or main is already in it. */
export function skipReason(gh, branch, main) {
  const landed = landedReason(gh, branch);
  if (landed) return landed;
  const ahead = Number(
    call(gh, ["api", `repos/{owner}/{repo}/compare/${encodeURIComponent(branch)}...${main}`, "--jq", ".ahead_by"]).trim(),
  );
  if (!Number.isInteger(ahead)) throw new Error(`could not compare ${branch} with ${short(main)}`);
  return ahead === 0 ? `main at ${short(main)} is already in it` : null;
}

/**
 * The merge of `main` into the branch's tip at `release`, made locally:
 * `{ outcome: "clean", tree, head }` (head a commit with parents release and
 * main) or `{ outcome: "conflict", files }`.
 */
export function mergeLocally({ git, release, main, message }) {
  const r = gitOut(git, ["merge-tree", "--write-tree", "--name-only", release, main], [0, 1]);
  const [tree, ...rest] = String(r.stdout ?? "").split("\n");
  if (r.status === 1) {
    // After the tree: the conflicted files, then a blank line and the messages.
    const files = [];
    for (const line of rest) {
      if (!line.trim()) break;
      files.push(line.trim());
    }
    return { outcome: "conflict", files: [...new Set(files)] };
  }
  const head = gitOut(git, ["commit-tree", tree.trim(), "-p", release, "-p", main, "-m", message]).stdout.trim();
  return { outcome: "clean", tree: tree.trim(), head };
}

/** Each branch's entry: skipped with a reason, or the release tip main merges into. */
export function plan({ gh, main }) {
  const out = [];
  for (const branch of releaseBranches(gh)) {
    const minor = releaseMinor(branch);
    const skip = skipReason(gh, branch, main);
    if (skip) {
      out.push({ branch, minor, main, skip });
      continue;
    }
    const release = call(gh, ["api", `repos/{owner}/{repo}/branches/${encodeURIComponent(branch)}`, "--jq", ".commit.sha"]).trim();
    out.push({ branch, minor, main, release });
  }
  return out;
}

// ---- check -------------------------------------------------------------------

/**
 * Merges main into each planned tip locally (mergeLocally), and runs
 * SYNC_CHECKS on each clean merge's tree: `checks` maps each to pass or fail,
 * stopping at the first failure. Runs the merged tree's own code, so its job
 * holds no token that can write, and what it returns is only logged: the
 * verdict comes from its job's conclusion (verdict).
 */
export function check({ entries, git, run }) {
  for (const e of entries) {
    if (e.skip) continue;
    gitOut(git, ["fetch", "-q", "origin", e.release, e.main]);
    Object.assign(e, mergeLocally({ git, release: e.release, main: e.main, message: prTitle(e.minor, e.main) }));
    if (e.outcome !== "clean") continue;
    gitOut(git, ["checkout", "-q", "--detach", "--force", e.head]);
    gitOut(git, ["clean", "-fdxq", "-e", "node_modules"]);
    e.checks = {};
    for (const [name, cmd, args] of SYNC_CHECKS) {
      const ok = run(cmd, args) === 0;
      e.checks[name] = ok ? "pass" : "fail";
      if (!ok) break;
    }
  }
  return entries;
}

/** Whether a clean merge's checks all ran and passed. */
export const checked = (e) =>
  e.outcome === "clean" && SYNC_CHECKS.every(([name]) => e.checks?.[name] === "pass");

/**
 * Each job of this run by name, from the newest attempt that ran it: a re-run
 * of only the verdict job (attempt N) lists only the jobs it re-ran, so a
 * check job is read from the earlier attempt that ran it. `listJobs(n)` lists
 * attempt n's jobs. A job no attempt ran is absent, and verdict reads it as
 * missing, which fails.
 */
export function jobsAcrossAttempts({ attempt, listJobs }) {
  const byName = new Map();
  for (let n = Math.max(1, Math.trunc(attempt) || 1); n >= 1; n--) {
    for (const job of listJobs(n)) if (!byName.has(job.name)) byName.set(job.name, job);
  }
  return [...byName.values()];
}

/** The name of a branch's check job in sync-release-branches.yml. */
export const checkJobName = (branch) => `Check ${branch}`;

/**
 * Each planned branch's verdict, from a job that runs no repository code but
 * this file: the merge made again locally (a conflict and its files, or the
 * clean tree publish verifies), and, for a clean one, its checks from its
 * check job's conclusion in `jobs` (`{ name, conclusion, url }` each): all
 * pass when it succeeded, none otherwise, with the job's `checkJob`.
 */
export function verdict({ entries, git, jobs }) {
  for (const e of entries) {
    if (e.skip) continue;
    gitOut(git, ["fetch", "-q", "origin", e.release, e.main]);
    Object.assign(e, mergeLocally({ git, release: e.release, main: e.main, message: prTitle(e.minor, e.main) }));
    if (e.outcome !== "clean") continue;
    const job = jobs.find((j) => j.name === checkJobName(e.branch));
    e.checkJob = { conclusion: job?.conclusion ?? "missing", url: job?.url ?? "" };
    e.checks = job?.conclusion === "success" ? Object.fromEntries(SYNC_CHECKS.map(([name]) => [name, "pass"])) : {};
  }
  return entries;
}

// ---- publish -----------------------------------------------------------------

/** The open issue a branch's sync failures go to, or null. */
function openIssue(gh, branch) {
  const rows = JSON.parse(
    call(gh, ["issue", "list", "--state", "open", "--search", `"auto-sync: ${branch}" in:body`, "--json", "number,body"]) ||
      "[]",
  );
  return rows.find((r) => String(r.body).includes(issueMarker(branch))) ?? null;
}

/** The body of a branch's sync issue: why main does not merge, and what to do. */
export function issueBody(e) {
  const what = e.error
    ? [`\`main\` at \`${short(e.main)}\` merges cleanly into \`${e.branch}\` and passed its checks, but its sync PR could not be opened: ${e.error}`]
    : e.outcome === "conflict"
      ? [`\`main\` at \`${short(e.main)}\` does not merge cleanly into \`${e.branch}\`. Conflicted files:`, "", ...e.files.map((f) => `- \`${f}\``)]
      : [
          `\`main\` at \`${short(e.main)}\` merges into \`${e.branch}\` without a conflict, but the merged tree fails ` +
            `its checks (${SYNC_CHECKS.map(([name]) => name).join(", ")}): its check job ended ${e.checkJob?.conclusion ?? "without a result"}` +
            `${e.checkJob?.url ? ` (${e.checkJob.url})` : " (see the workflow run)"}. ` +
            "Two changes that each pass may disagree once merged, such as two migrations with one number.",
        ];
  return [
    ...what,
    "",
    "Nothing was pushed. Resolve it in a sync PR by hand (docs/release-process.md, \"Stay in step with main\"): branch " +
      `\`${syncBranchName(e.minor, e.main)}\` from \`${e.branch}\`, merge \`main\`, fix, and open it into \`${e.branch}\`; ` +
      "its difference from a clean merge is reviewed at its tier. This issue closes once a later sync of the branch is clean.",
    "",
    issueMarker(e.branch),
  ].join("\n");
}

/** Opens the branch's sync issue, or updates the one open. */
export function upsertIssue(gh, e) {
  const body = issueBody(e);
  const open = openIssue(gh, e.branch);
  if (open) {
    call(gh, ["issue", "edit", String(open.number), "--body", body]);
    return open.number;
  }
  const url = call(gh, ["issue", "create", "--title", `${e.branch}: main does not sync cleanly`, "--body", body]).trim();
  return Number(url.match(/(\d+)\s*$/)?.[1]);
}

/** Closes the branch's sync issue, if one is open: a sync of it was clean. */
function closeIssue(gh, e, pr) {
  const open = openIssue(gh, e.branch);
  if (open) {
    call(gh, ["issue", "close", String(open.number), "--comment", `\`main\` at \`${short(e.main)}\` syncs cleanly into \`${e.branch}\` again: #${pr}.`]);
  }
}

/** The open sync PRs into a branch: `{ number, headRefName }`. */
function openSyncs(gh, e) {
  return JSON.parse(
    call(gh, ["pr", "list", "--base", e.branch, "--state", "open", "--limit", "100", "--json", "number,headRefName,isCrossRepository"]) ||
      "[]",
  ).filter((p) => !p.isCrossRepository && syncBranch(p.headRefName)?.minor === e.minor);
}

const treeOf = (gh, sha) => call(gh, ["api", `repos/{owner}/{repo}/git/commits/${sha}`, "--jq", ".tree.sha"]).trim();

/**
 * Makes the checked merge on GitHub and opens its PR: the sync branch is cut
 * at the release tip that was checked and main merged into it (the merges
 * API). Returns `{ pr, head }`, or throws with the reason, deleting a branch it
 * created.
 */
export function publishOne(gh, e) {
  const name = syncBranchName(e.minor, e.main);
  const existing = openSyncs(gh, e).find((p) => p.headRefName === name);
  let head;
  if (existing) {
    head = call(gh, ["api", `repos/{owner}/{repo}/git/ref/heads/${name}`, "--jq", ".object.sha"]).trim();
  } else {
    const made = gh(["api", "-X", "POST", "repos/{owner}/{repo}/git/refs", "-f", `ref=refs/heads/${name}`, "-f", `sha=${e.release}`]);
    if (made.status !== 0) throw new Error(`could not create ${name} at ${short(e.release)}: ${(made.stderr ?? "").trim()}`);
    const drop = () => gh(["api", "-X", "DELETE", `repos/{owner}/{repo}/git/refs/heads/${name}`]);
    const merged = gh([
      "api", "-X", "POST", "repos/{owner}/{repo}/merges",
      "-f", `base=${name}`, "-f", `head=${e.main}`, "-f", `commit_message=${prTitle(e.minor, e.main)}`, "--jq", ".sha",
    ]);
    if (merged.status !== 0 || !merged.stdout.trim()) {
      drop();
      throw new Error(`GitHub could not merge ${short(e.main)} into ${name}: ${(merged.stderr ?? "").trim() || "nothing to merge"}`);
    }
    head = merged.stdout.trim();
  }
  const tree = treeOf(gh, head);
  if (tree !== e.tree) {
    if (!existing) gh(["api", "-X", "DELETE", `repos/{owner}/{repo}/git/refs/heads/${name}`]);
    throw new Error(`${name} at ${short(head)} has tree ${short(tree)}, not the checked ${short(e.tree)}; nothing opened`);
  }
  const pr = existing
    ? existing.number
    : Number(
        call(gh, [
          "pr", "create", "--base", e.branch, "--head", name, "--title", prTitle(e.minor, e.main),
          "--body",
          `Merges \`main\` at \`${short(e.main)}\` into \`${e.branch}\`, opened by sync-release-branches.yml on the push to \`main\`.\n\n` +
            `A clean merge: its tree is \`git merge-tree\` of \`${short(e.release)}\` and \`${short(e.main)}\`, on which drift, typecheck and lint passed ` +
            `(\`${SYNC_CONTEXT}\`). \`merge-when-green.mjs\` merges it as a merge commit, also while the branch is red.`,
        ]).trim().match(/(\d+)\s*$/)?.[1],
      );
  for (const old of openSyncs(gh, e)) {
    if (old.headRefName === name) continue;
    call(gh, ["pr", "close", String(old.number), "--delete-branch", "--comment", `Superseded by #${pr}, which merges a newer \`main\`.`]);
  }
  return { pr, head };
}

/** Publishes every entry: a PR for a checked clean merge, an issue for any other. */
export function publish({ entries, gh, issues = gh, log = () => {} }) {
  const out = [];
  for (const e of entries) {
    if (e.skip) {
      log(`${e.branch}: skipped, ${e.skip}`);
      continue;
    }
    if (!checked(e)) {
      const n = upsertIssue(issues, e);
      log(`${e.branch}: ${e.outcome === "conflict" ? "conflicts" : "checks failed"}; nothing pushed; issue #${n}`);
      continue;
    }
    try {
      const { pr, head } = publishOne(gh, e);
      closeIssue(issues, e, pr);
      log(`${e.branch}: #${pr} at ${short(head)}`);
      out.push({ branch: e.branch, pr, head, tree: e.tree });
    } catch (error) {
      const n = upsertIssue(issues, { ...e, error: error.message });
      log(`${e.branch}: ${error.message}; issue #${n}`);
    }
  }
  return out;
}

// ---- attest ------------------------------------------------------------------

/** Posts SYNC_CONTEXT on each published head whose tree is still the one checked. */
export function attest({ published, gh, log = () => {} }) {
  for (const p of published) {
    if (treeOf(gh, p.head) !== p.tree) {
      log(`${p.branch}: #${p.pr} at ${short(p.head)} is not the checked tree; not attested`);
      continue;
    }
    call(gh, [
      "api", "-X", "POST", `repos/{owner}/{repo}/statuses/${p.head}`,
      "-f", "state=success", "-f", `context=${SYNC_CONTEXT}`,
      "-f", `description=drift, typecheck and lint passed on tree ${short(p.tree)}`,
    ]);
    log(`${p.branch}: ${SYNC_CONTEXT} on ${short(p.head)}`);
  }
}

// ---- CLI ---------------------------------------------------------------------

export function parseArgs(argv) {
  const [command, ...rest] = argv;
  const out = { command };
  for (let i = 0; i < rest.length; i++) {
    const a = rest[i];
    if (["--main", "--in", "--out", "--branch"].includes(a)) out[a.slice(2)] = rest[++i];
    else throw new Error(`unknown argument: ${a}`);
  }
  const need = { plan: ["main", "out"], check: ["in", "branch"], verdict: ["in", "out"], publish: ["in", "out"], attest: ["in"] }[command];
  if (!need) throw new Error("usage: auto-sync.mjs plan|check|verdict|publish|attest ...");
  for (const k of need) if (!out[k]) throw new Error(`${command} needs --${k}`);
  if (out.main && !/^[0-9a-f]{40}$/.test(out.main)) throw new Error("--main takes a full sha");
  return out;
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const sh = (cmd, args, env = {}) =>
    spawnSync(cmd, args, { encoding: "utf8", maxBuffer: 256 << 20, env: { ...process.env, ...env } });
  const gh = (args) => sh("gh", args);
  const issues = process.env.ISSUES_TOKEN ? (args) => sh("gh", args, { GH_TOKEN: process.env.ISSUES_TOKEN }) : gh;
  const git = (args) => sh("git", args);
  const log = (l) => console.error(l);
  const read = (f) => JSON.parse(readFileSync(f, "utf8"));
  const write = (f, v) => writeFileSync(f, `${JSON.stringify(v, null, 2)}\n`);
  try {
    const a = parseArgs(process.argv.slice(2));
    if (a.command === "plan") write(a.out, plan({ gh, main: a.main }));
    if (a.command === "check") {
      const run = (cmd, args) => spawnSync(cmd, args, { stdio: "inherit" }).status ?? 1;
      const entries = read(a.in).filter((e) => e.branch === a.branch && !e.skip);
      if (!entries.length) throw new Error(`${a.branch} is not planned`);
      const [e] = check({ entries, git, run });
      log(JSON.stringify({ branch: e.branch, outcome: e.outcome, files: e.files, checks: e.checks }));
      if (!checked(e)) process.exit(1);
    }
    if (a.command === "verdict") {
      const listJobs = (n) =>
        call(gh, [
          "api", "--paginate", `repos/{owner}/{repo}/actions/runs/${process.env.GITHUB_RUN_ID}/attempts/${n}/jobs`,
          "--jq", ".jobs[] | {name, conclusion, url: .html_url} | tojson",
        ]).split("\n").filter(Boolean).map((l) => JSON.parse(l));
      const jobs = jobsAcrossAttempts({ attempt: Number(process.env.GITHUB_RUN_ATTEMPT ?? 1), listJobs });
      write(a.out, verdict({ entries: read(a.in), git, jobs }));
    }
    if (a.command === "publish") write(a.out, publish({ entries: read(a.in), gh, issues, log }));
    if (a.command === "attest") attest({ published: read(a.in), gh, log });
  } catch (e) {
    console.error(e.message);
    process.exit(1);
  }
}
