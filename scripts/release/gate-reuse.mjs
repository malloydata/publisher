#!/usr/bin/env node
// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Gate reuse: a commit whose tree a passing gate run already tested is marked
// from that run instead of running the gates again.
//
//   gate-reuse.mjs find   --sha <sha> [--run <this run id>] [--days 14]
//   gate-reuse.mjs record --sha <sha> --marks <tsv> --out <json>
//
// The gates test files, not commits, so two commits with one git tree get one
// answer. A minor's landing is the case it is for: the release branch's tip is
// gated by a dispatch of release-gates.yml on the branch, and the landing
// merge commit on main has the tip's tree, so the gate run dispatched on it
// finds the tip's run and marks main from it without running the suites
// again.
//
// A run tests one commit: `--sha`, the dispatch's `commit` input or the head
// of its ref. The run's name carries it ("Release gates on <sha>",
// release-gates.yml's run-name), since a run dispatched with `commit` on main
// has main's head as its head commit, not the commit it tested.
//
// Every run's `mark` job records what it decided (`record`) as the
// `gate-marks` artifact: the tree it tested, a hash of the gate workflows it
// ran (those of the run's own checkout, which may be newer than the tested
// commit), and each context's state and description. `find` lists recent
// completed runs of this workflow that tested a commit of the same tree, reads
// their records, and picks, per context, the newest success it may reuse:
//
// - the run must be of `main` or a release branch (`release/<x.y>`), a cheap
//   first filter, and its head commit must be in the tested commit's history
//   (`git merge-base --is-ancestor`): the branch a run reports is whatever its
//   dispatcher named, a tag called release/9.9 or a new release/* branch, and
//   only history the tested commit holds ran reviewed code. A landing's
//   release-branch tip is a parent of the merge commit.
// - the gate workflows and the code that writes and reads the record
//   (RECORD_CODE) at the run's head commit (the code that ran) are hashed
//   here, from git, never taken from the run's record: they must equal this
//   run's, and so must the record's. A head commit this clone cannot read
//   reuses nothing from that run.
// - the record's tree must equal this commit's.
// - a context in BASELINED depends on more than the tree: the upgrade test
//   upgrades from npm's `latest`, which moves with each release. Its mark's
//   description names the baseline ("success from 0.27.3"); it is reused only
//   when that equals npm's `latest` now, and only when the downgrade ran and
//   passed ("; downgrade passed"): a release branch's run may skip it under a
//   rollback floor (`--target`), and main always runs it. A description with
//   no baseline is never reused.
//
// It fails closed: any error, in the lookup as a whole or for one candidate,
// means that run (or every run) is not reused, and the gates run as before.

import { execFileSync } from "node:child_process";
import { createHash } from "node:crypto";
import { mkdtempSync, readFileSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { repo, request } from "./github.mjs";

export const WORKFLOW = ".github/workflows/release-gates.yml";
export const ARTIFACT = "gate-marks";

/** Gates whose result depends on something beside the tree: the npm package
 * whose `latest` the mark's description must name. */
export const BASELINED = { "publisher/upgrade": "@malloy-publisher/server" };

/** The branches whose gate runs may be reused: main and a minor's release branch. */
export const TRUSTED_BRANCH = /^(main|release\/\d+\.\d+)$/;

/** Whether an upgrade mark's description says the downgrade ran and passed. */
export function downgradePassed(description) {
  return /; downgrade passed$/.test(description ?? "");
}

/** How far back to look: at most this many days, runs and records read. */
export const LIMITS = { days: 14, runs: 100, candidates: 5 };

/** The local workflows a workflow calls (`uses: ./.github/workflows/x.yml`). */
export function calledWorkflows(text) {
  return [
    ...text.matchAll(
      /^\s*(?:-\s+)?uses:\s*["']?\.\/(\.github\/workflows\/[\w.-]+\.ya?ml)["']?\s*(?:#.*)?$/gm,
    ),
  ].map((m) => m[1]);
}

/**
 * The code that writes and reads the `gate-marks` record and posts the marks:
 * a run with other code here could have recorded anything, so it is hashed
 * with the workflows.
 */
export const RECORD_CODE = [
  "scripts/release/gate-reuse.mjs",
  "scripts/release/github.mjs",
  "scripts/release/statuses.mjs",
  "scripts/release/unavailable-macs.mjs",
];

/**
 * A hash over the gate workflow, every local workflow it calls, at any depth,
 * and RECORD_CODE; `read(path)` gives a file's text.
 */
export function workflowsHash(read, root = WORKFLOW) {
  const seen = new Map();
  const visit = (file) => {
    if (seen.has(file)) return;
    const text = read(file);
    seen.set(file, text);
    for (const called of calledWorkflows(text)) visit(called);
  };
  visit(root);
  for (const file of RECORD_CODE) seen.set(file, read(file));
  const hash = createHash("sha256");
  for (const file of [...seen.keys()].sort()) {
    hash.update(`${file}\0${seen.get(file)}\0`);
  }
  return hash.digest("hex");
}

/** The baseline version a mark's description names ("success from 0.27.3"). */
export function baselineOf(description) {
  const m = /^success from v?(\d+\.\d+\.\d+(?:[-+][\w.+-]*)?)\b/.exec(
    description ?? "",
  );
  return m ? m[1] : null;
}

/** The commit a run's name says it tested ("Release gates on <sha>"), or
 * null for a name without one (a run from before the gates took a commit). */
export function namedSha(run) {
  const m = /^Release gates on ([0-9a-f]{40})$/.exec(run?.display_title ?? "");
  return m ? m[1] : null;
}

/**
 * The runs worth reading, newest first: completed runs of this repository's
 * gate workflow, on a push or a dispatch, within `days`, that tested a commit
 * whose tree is `tree`, other than this run. `treeOf(sha)` gives a commit's
 * tree, or null when it is unknown; a run that tested its own head commit is
 * read from the run itself.
 */
export function candidateRuns(
  runs,
  { tree, now, days, repoName, runId, treeOf = () => null },
) {
  const since = now - days * 24 * 60 * 60 * 1000;
  // A run tested its head commit unless its name names another.
  const treeOfRun = (run) => {
    const sha = namedSha(run);
    if (!sha || sha === run.head_sha) return run.head_commit?.tree_id;
    return treeOf(sha);
  };
  return runs
    .filter(
      (run) =>
        run.status === "completed" &&
        String(run.id) !== String(runId ?? "") &&
        (run.event === "push" || run.event === "workflow_dispatch") &&
        TRUSTED_BRANCH.test(run.head_branch ?? "") &&
        run.path === WORKFLOW &&
        run.head_repository?.full_name === repoName &&
        Date.parse(run.created_at) >= since &&
        treeOfRun(run) === tree,
    )
    .sort((a, b) => Date.parse(b.created_at) - Date.parse(a.created_at));
}

/**
 * Per context, the mark to reuse, from records newest first. `baselines` maps
 * a BASELINED context to npm's `latest` now (absent when it could not be read).
 * Returns { [context]: { url, description } }.
 */
export function decide(records, { tree, hash, baselines = {} }) {
  const reused = {};
  const settled = new Set();
  for (const record of records) {
    if (record?.tree !== tree || record?.workflowsHash !== hash) continue;
    for (const mark of record.marks ?? []) {
      // The newest record with a verdict settles a context: an older success
      // never outranks a newer failure of the same tree.
      if (settled.has(mark.context)) continue;
      settled.add(mark.context);
      if (mark.state !== "success") continue;
      if (!mark.url) continue;
      if (mark.context in BASELINED) {
        const baseline = baselineOf(mark.description);
        if (!baseline || baseline !== baselines[mark.context]) continue;
        if (!downgradePassed(mark.description)) continue;
      }
      reused[mark.context] = { url: mark.url, description: mark.description };
    }
  }
  return reused;
}

/**
 * The whole lookup, with its reads injected. Any error at all answers {}:
 * nothing is reused and the gates run.
 */
export async function findReusable({
  tree,
  hash,
  runId,
  repoName,
  now = Date.now(),
  limits = LIMITS,
  listRuns,
  readRecord,
  latestOf,
  treeOf,
  hashAt,
  isAncestor,
  log = () => {},
}) {
  try {
    const runs = candidateRuns(await listRuns(limits), {
      tree,
      now,
      days: limits.days,
      repoName,
      runId,
      treeOf,
    }).slice(0, limits.candidates);
    if (!runs.length) return {};
    const records = [];
    for (const run of runs) {
      try {
        // The branch a run reports is whatever its dispatcher named (a tag
        // called release/9.9, a new release/* branch): only a run whose head
        // is in this commit's history ran code that history holds.
        if (!(await isAncestor(run.head_sha))) {
          log(
            `run ${run.id}: not reused (${run.head_sha} is not in this commit's history)`,
          );
          continue;
        }
        // The gate code that ran, hashed here: a run's record is its own word.
        const ran = await hashAt(run.head_sha);
        if (ran !== hash) {
          log(
            `run ${run.id}: not reused (other gate workflows at ${run.head_sha})`,
          );
          continue;
        }
        const record = await readRecord(run);
        if (record?.workflowsHash !== ran) {
          log(
            `run ${run.id}: not reused (its record's hash is not its code's)`,
          );
          continue;
        }
        records.push(record);
      } catch (error) {
        log(`run ${run.id}: not reused (${error.message})`);
      }
    }
    const baselines = {};
    for (const [context, pkg] of Object.entries(BASELINED)) {
      try {
        baselines[context] = await latestOf(pkg);
      } catch (error) {
        log(`${context}: not reused, no npm latest (${error.message})`);
      }
    }
    return decide(records, { tree, hash, baselines });
  } catch (error) {
    log(`nothing reused: ${error.message}`);
    return {};
  }
}

/** The record `mark` writes, from its tab-separated lines. */
export function recordOf(tsv, { tree, hash }) {
  const marks = tsv
    .split("\n")
    .filter(Boolean)
    .map((line) => {
      const [context, state, description, url] = line.split("\t");
      return { context, state, description, url };
    });
  return { tree, workflowsHash: hash, marks };
}

function option(name) {
  const index = process.argv.indexOf(`--${name}`);
  return index === -1 ? undefined : process.argv[index + 1];
}

const git = (...args) =>
  execFileSync("git", args, { encoding: "utf8" }).trimEnd();

/**
 * The tested commit's tree, and the hash of the gate workflows this checkout
 * (the head of the run's ref, the code that runs) holds, never the tested
 * commit's: a run on main tests an older commit with main's gate code.
 */
export function local(sha, { cwd } = {}) {
  const run = (...args) =>
    execFileSync("git", args, { encoding: "utf8", cwd }).trimEnd();
  return {
    tree: run("rev-parse", `${sha}^{tree}`),
    hash: hashOfCommit("HEAD", { cwd }),
  };
}

/** The gate workflows' hash at a commit, from git; throws when the commit
 * cannot be read, which reuses nothing from it. */
export function hashOfCommit(sha, { cwd } = {}) {
  if (!/^([0-9a-f]{40}|HEAD)$/.test(sha ?? ""))
    throw new Error(`no commit "${sha}"`);
  return workflowsHash((file) =>
    execFileSync("git", ["show", `${sha}:${file}`], {
      encoding: "utf8",
      cwd,
      stdio: ["ignore", "pipe", "pipe"],
    }).trimEnd(),
  );
}

/** Whether `sha` is in `of`'s history in the local clone; false for a sha it
 * cannot read, or anything not a full sha. */
export function ancestorOf(sha, of, { cwd } = {}) {
  if (!/^[0-9a-f]{40}$/.test(sha ?? "") || !/^[0-9a-f]{40}$/.test(of ?? ""))
    return false;
  try {
    execFileSync("git", ["merge-base", "--is-ancestor", sha, of], {
      cwd,
      stdio: "ignore",
    });
    return true;
  } catch {
    return false;
  }
}

/** A commit's tree from the local clone (release-gates.yml fetches every
 * branch's history), or null when the clone lacks it. */
function localTree(sha) {
  try {
    return git("rev-parse", "--verify", "--quiet", `${sha}^{tree}`) || null;
  } catch {
    return null;
  }
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const command = process.argv[2];
  const sha = option("sha");
  if (command === "find") {
    let reused = {};
    try {
      const { tree, hash } = local(sha);
      const days = Number(option("days") ?? LIMITS.days);
      reused = await findReusable({
        tree,
        hash,
        runId: option("run"),
        repoName: repo(),
        limits: { ...LIMITS, days },
        log: (line) => console.error(line),
        treeOf: localTree,
        hashAt: async (sha) => hashOfCommit(sha),
        isAncestor: async (head) => ancestorOf(head, sha),
        listRuns: async ({ days, runs }) => {
          const since = new Date(Date.now() - days * 86400000)
            .toISOString()
            .slice(0, 10);
          const page = await request(
            "GET",
            `/repos/${repo()}/actions/workflows/${path.basename(WORKFLOW)}/runs?status=completed&created=%3E%3D${since}&per_page=${runs}`,
          );
          return page.workflow_runs ?? [];
        },
        readRecord: async (run) => {
          const dir = mkdtempSync(path.join(tmpdir(), "gate-marks-"));
          execFileSync(
            "gh",
            [
              "run",
              "download",
              String(run.id),
              "-R",
              repo(),
              "-n",
              ARTIFACT,
              "-D",
              dir,
            ],
            { stdio: ["ignore", "ignore", "pipe"] },
          );
          return JSON.parse(readFileSync(path.join(dir, "marks.json"), "utf8"));
        },
        latestOf: async (pkg) => {
          const response = await fetch(
            `https://registry.npmjs.org/-/package/${pkg.replace("/", "%2f")}/dist-tags`,
          );
          if (!response.ok) throw new Error(`npm ${response.status}`);
          const latest = (await response.json()).latest;
          if (!latest) throw new Error("no latest tag");
          return latest;
        },
      });
    } catch (error) {
      console.error(`nothing reused: ${error.message}`);
      reused = {};
    }
    for (const [context, { url }] of Object.entries(reused)) {
      console.log(`${context}: reused from ${url}`);
    }
    if (!Object.keys(reused).length)
      console.log("no run to reuse; the gates run");
    if (process.env.GITHUB_OUTPUT) {
      writeFileSync(
        process.env.GITHUB_OUTPUT,
        `reused=${JSON.stringify(reused)}\n`,
        {
          flag: "a",
        },
      );
    }
  } else if (command === "record") {
    const record = recordOf(readFileSync(option("marks"), "utf8"), local(sha));
    writeFileSync(option("out"), `${JSON.stringify(record, null, 2)}\n`);
    console.log(
      `recorded ${record.marks.length} marks for tree ${record.tree.slice(0, 7)}`,
    );
  } else {
    console.error(`gate-reuse: unknown command "${command}"`);
    process.exit(1);
  }
}
