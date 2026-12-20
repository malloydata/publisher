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
// answer. The merge train is the case it is for: the full train is gated by a
// workflow_dispatch run of release-gates.yml on its branch, and when the last
// PR of the train lands, main's head has the train's tree, so main's gate run
// finds that run and marks main from it without running the suites again.
//
// Every run's `mark` job records what it decided (`record`) as the
// `gate-marks` artifact: the tree it tested, a hash of the gate workflows, and
// each context's state and description. `find` lists recent completed runs of
// this workflow whose head commit has the same tree, reads their records, and
// picks, per context, the newest success it may reuse:
//
// - the record's tree and workflow hash must equal this commit's. The tree
//   holds the workflows, so equal trees mean the run ran this very workflow
//   (and could not have faked its record); the hash is checked anyway, so a
//   record made by different gate code is never reused.
// - a context in BASELINED depends on more than the tree: the upgrade test
//   upgrades from npm's `latest`, which moves with each release. Its mark's
//   description names the baseline ("success from 0.27.3"); it is reused only
//   when that equals npm's `latest` now. A description with no baseline is
//   never reused.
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
 * A hash over the gate workflow and every local workflow it calls, at any
 * depth; `read(path)` gives a file's text.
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

/**
 * The runs worth reading, newest first: completed runs of this repository's
 * gate workflow, on a push or a dispatch, within `days`, whose head commit has
 * `tree`, other than this run.
 */
export function candidateRuns(runs, { tree, now, days, repoName, runId }) {
  const since = now - days * 24 * 60 * 60 * 1000;
  return runs
    .filter(
      (run) =>
        run.status === "completed" &&
        String(run.id) !== String(runId ?? "") &&
        (run.event === "push" || run.event === "workflow_dispatch") &&
        run.path === WORKFLOW &&
        run.head_repository?.full_name === repoName &&
        run.head_commit?.tree_id === tree &&
        Date.parse(run.created_at) >= since,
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
  log = () => {},
}) {
  try {
    const runs = candidateRuns(await listRuns(limits), {
      tree,
      now,
      days: limits.days,
      repoName,
      runId,
    }).slice(0, limits.candidates);
    if (!runs.length) return {};
    const records = [];
    for (const run of runs) {
      try {
        const record = await readRecord(run);
        if (record) records.push(record);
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

function local(sha) {
  return {
    tree: git("rev-parse", `${sha}^{tree}`),
    hash: workflowsHash((file) => git("show", `${sha}:${file}`)),
  };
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
