#!/usr/bin/env node
// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The merge train: land a minor release's PRs as one tested tree.
//
//   train.mjs build     --base <ref> --prs <n,n,...> --branch train/<v> [--dir <d>]
//   train.mjs build     --resume [--branch train/<v>] [--dir <d>]
//   train.mjs interdiff --step <k> [--branch …] [--dir …]
//   train.mjs verify    [--branch …] [--dir …]
//   train.mjs merge     --dry-run|--execute [--branch …] [--dir …]
//   train.mjs costs     --runs <id,id,...> [--branch …] [--dir …]
//
// The incremental train (RELEASING.md, "Boarding a train one PR at a time"):
//
//   train.mjs add <pr> [--force] [--base <ref>] [--branch train/<v>] [--dir <d>]
//   train.mjs add --resume [--branch …] [--dir …]
//   train.mjs checkpoint [--sha <ref>] [--branch …] [--dir …]
//   train.mjs replay [--execute] [--checkpoint <commit|tree>] [--accept-gates <run-id>] [--main <b>] [--branch …] [--dir …]
//   train.mjs bisect --test "<command>" [--execute] [--good <ref>] [--branch …] [--dir …]
//   train.mjs drop <pr> [--to train/<v>-next] [--to-dir <d>] [--branch …] [--dir …]
//   train.mjs drop --resume|--abort --branch train/<v>-next [--dir …]
//
// `bisect` finds the first commit of the train's first-parent history since
// the last green checkpoint (or --good) whose tree fails `--test`, a shell
// command run at the root of a scratch worktree (it installs and builds what
// it needs; ignored files such as node_modules stay between runs). Each
// commit is named by its boarding. The default is a dry run: it lists the
// candidates and the runs a search takes. --execute runs the test on the tip
// first, then halves the range, assuming the checkpoint passed.
//
// `drop` takes a boarded PR off the train without touching the train: it
// rebuilds the train's first-parent history from its base in a scratch
// worktree, skipping that PR's boardings, re-merging every other boarding and
// main merge with the train's own message, cherry-picking its other commits,
// and carrying each commit's own resolution (rerere, taught by the train's
// merges, repeats the conflicts). It writes the result to a new local branch,
// train/<v>-next by default, with a manifest of its own and no checkpoint,
// verifies it (every kept head in, the dropped one out, and the tree differs
// from the train's only where the dropped PR changed files), and prints the
// push. A conflict the train never had stops it: resolve it in the worktree
// it names, then `drop --resume --branch train/<v>-next`. The train/<v>-next
// branch replaces train/<v> only once its CI is green (docs/release-process.md).
//
// `--accept-gates <run-id>` is the maintainer's waiver of the macOS/Windows
// gate for one replay: it names a release-gates run on the checkpoint whose
// every job passed or was skipped, except jobs of the macOS/Windows gate,
// which may still be running, have failed or been cancelled. It stands in for
// a fully green release-gates run; build.yml must still have passed.
//
// `add` boards one PR: it merges the PR's current head onto the train's tip
// (the checked-out train/<v>; the first `add` opens it at --base) as a merge
// commit whose subject carries `[skip ci]` and whose trailers name the PR and
// head. It refuses a PR whose checks are not all green (unless --force), and
// its latest boarded head; a newer head of a boarded PR boards its delta. rerere
// is on for the train's own git commands (`-c`, never the repository's
// config), so each conflict is resolved once: a
// conflict stops it, resolve and `git add`, then `add --resume`.
// `checkpoint` records a commit (default origin/train/<v>) whose build.yml and
// release-gates.yml runs passed. `replay` rebuilds the squash sequence on
// origin/main in a scratch worktree, one merge per PR in boarding order at
// its latest boarded head, after teaching rerere every resolution the train's
// own merges made, carrying the train's changes outside its conflicted files
// (which rerere does not repeat), and checks its final tree is the
// checkpoint's. It prints
// the plan (the default is a dry run). `--execute` is for the maintainer: it
// lands the replay with `merge`'s mechanics (the same plan, checks and
// squash merges), only from a green checkpoint commit.
//
// `build` merges each PR's head, in order, onto the base: one merge commit per
// PR, whose message ends with `[skip ci]`, then one empty commit without it, so
// the train's own PR runs CI once on the whole train. A conflict stops it: the
// step and its files are printed; resolve, `git add`, `git commit --no-edit`,
// then `build --resume`. The manifest (MANIFEST.json, and MANIFEST.md to read)
// records each step: the PR, the PR head it merged, the train commit, its tree.
//
// `merge` lands the train one PR at a time, each a squash merge of the PR
// whose result must be exactly that step's tree: before a step main's tree
// must be the previous step's, the PR branch is pushed to a commit with the
// step's tree whose parents are main's head and the train commit (so the
// squash merges nothing but that step), and after it main's tree must be the
// step's. It stops at the first mismatch. Every merge but the last carries
// `[skip ci]`; the last one's push runs main's gates, which reuse the train's
// gate run (gate-reuse.mjs) because the trees are equal. It never pushes to
// main and never force-pushes. RELEASING.md ("Minor releases: the merge
// train") is the process around it.
//
// Nothing here depends on the repository beyond git and gh.

import { spawnSync } from "node:child_process";
import {
  existsSync,
  mkdirSync,
  mkdtempSync,
  readFileSync,
  rmSync,
  writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { HOLD, isHeld, issuesPath, nextReleaseIssue } from "./preview.mjs";

export const SKIP_CI = "[skip ci]";
/** rerere for the train's own merges and commits, per command: nothing is
 * written to the repository's config, which its worktrees share. rr-cache
 * stays where git keeps it. */
export const RERERE = [
  "-c",
  "rerere.enabled=true",
  "-c",
  "rerere.autoupdate=true",
];
/** The workflows that must pass on the train's head before anything merges. */
export const GREEN_WORKFLOWS = ["build.yml", "release-gates.yml"];

// ---------------------------------------------------------------- pure parts

/** "12, 13,14" → [12, 13, 14]; a repeat or a non-number is an error. */
export function parsePrs(text) {
  const prs = String(text ?? "")
    .split(",")
    .map((s) => s.trim())
    .filter(Boolean)
    .map((s) => {
      const n = Number(s.replace(/^#/, ""));
      if (!Number.isInteger(n) || n <= 0)
        throw new Error(`not a PR number: ${s}`);
      return n;
    });
  if (!prs.length) throw new Error("--prs names no PR");
  const dup = prs.find((n, i) => prs.indexOf(n) !== i);
  if (dup) throw new Error(`#${dup} is listed twice`);
  return prs;
}

/** Whether a commit message's last non-empty line is `[skip ci]`. */
export function endsWithSkipCi(message) {
  const lines = message.trimEnd().split("\n");
  return lines[lines.length - 1].trim() === SKIP_CI;
}

/** A step's train commit message: it ends with `[skip ci]`. */
export function stepMessage({ branch, step, total, pr, title, prHead }) {
  return [
    `train(${branch}): #${pr} ${title}`,
    "",
    `Step ${step} of ${total}: merges #${pr} at ${prHead}.`,
    "",
    SKIP_CI,
  ].join("\n");
}

/** The train head's message: no `[skip ci]`, so the train PR's CI runs. */
export function headMessage({ branch, steps, base }) {
  return [
    `train(${branch}): ${steps.length} PRs on ${base.sha.slice(0, 12)}`,
    "",
    ...steps.map((s) => `- step ${s.step}: #${s.pr} ${s.title}`),
  ].join("\n");
}

/** The commit a step's PR branch is pushed to, before its squash merge. */
export function wrapMessage({ branch, step, total, pr }) {
  return `train(${branch}): #${pr}, step ${step} of ${total}\n\n${SKIP_CI}`;
}

// A trailer carrying a CI-skip marker would stop CI on the last merge.
const CI_SKIP =
  /\[(?:skip ci|ci skip|no ci|skip actions|actions skip)\]|skip-checks:\s*true/i;
const TRAILER = /^(?:Signed-off-by|Co-authored-by):[ \t]*\S.*$/i;

/** The distinct `Signed-off-by:` and `Co-authored-by:` lines of commit
 * messages, in order of first appearance, compared case-insensitively. */
export function collectTrailers(messages) {
  const seen = new Set();
  const out = [];
  for (const message of messages ?? []) {
    for (const raw of String(message).split("\n")) {
      const line = raw.trim();
      const key = line.toLowerCase();
      if (!TRAILER.test(line) || CI_SKIP.test(line) || seen.has(key)) continue;
      seen.add(key);
      out.push(line);
    }
  }
  return out;
}

/** The squash commit's body: `[skip ci]` on every step but the last, then the
 * PR's trailers (the squash would otherwise drop them) as the last paragraph. */
export function mergeBody({ branch, step, total, tree, trailers = [] }) {
  const lines = [
    `Merged by the merge train ${branch}, step ${step} of ${total} (tree ${tree}).`,
  ];
  if (step < total) lines.push("", SKIP_CI);
  if (trailers.length) lines.push("", ...trailers);
  return lines.join("\n");
}

/** Throws unless two tree hashes are equal. */
export function assertTree(actual, expected, what) {
  if (!actual || actual !== expected) {
    throw new Error(
      `${what}: tree ${actual || "(none)"}, expected ${expected}`,
    );
  }
}

/** The steps whose PR head moved since the build, or whose PR is not open. */
export function moved(steps, current) {
  return steps.flatMap((s) => {
    const now = current.get(s.pr);
    if (!now) return [{ ...s, why: "could not be read" }];
    if (now.state !== "OPEN") return [{ ...s, why: `is ${now.state}` }];
    if (now.headRefOid !== s.prHead) {
      return [
        {
          ...s,
          why: `head moved ${s.prHead.slice(0, 7)} → ${now.headRefOid.slice(0, 7)}`,
        },
      ];
    }
    return [];
  });
}

/** Whether every one of `workflows` has a successful run on `head`. */
export function isGreen(runsByWorkflow, head, workflows = GREEN_WORKFLOWS) {
  const missing = workflows.filter(
    (w) =>
      !(runsByWorkflow[w] ?? []).some(
        (r) => r.headSha === head && r.conclusion === "success",
      ),
  );
  return { green: missing.length === 0, missing };
}

/** The release-gates jobs `--accept-gates` waives: the macOS/Windows gate,
 * and the two bookkeeping jobs that wait on it (`Mark the gates` posts marks
 * only on main, `Next release issue` only rewrites an issue). */
export const WAIVABLE_GATE_JOB =
  /^(?:Gate \(macOS, Windows\) \/|Mark the gates$|Next release issue$)/;

/** The gates `--accept-gates` still requires: each must show a job. */
export const REQUIRED_GATES = [
  /^Gate \(upgrade\)(?: \/|$)/,
  /^Gate \(main thread\)(?: \/|$)/,
];

/** Whether a release-gates run, `{headSha, workflowName, jobs: [{name,
 * status, conclusion}]}`, is accepted for `head` with the macOS/Windows gate
 * waived: every other job completed with success or skipped. */
export function acceptedGates(run, head) {
  const why = [];
  if (run.headSha !== head)
    why.push(
      `run is on ${String(run.headSha).slice(0, 12)}, not ${head.slice(0, 12)}`,
    );
  if (run.workflowName !== "Release gates")
    why.push(`run is ${run.workflowName}, not Release gates`);
  const others = (run.jobs ?? []).filter(
    (j) => !WAIVABLE_GATE_JOB.test(j.name),
  );
  // A gate is a reusable-workflow call whose jobs exist only once it starts,
  // so a run caught early lists none of them: each required gate must show
  // at least one job (a gate the reuse step skipped shows its skipped call).
  for (const gate of REQUIRED_GATES) {
    if (!others.some((j) => gate.test(j.name)))
      why.push(`no ${gate.source} job: the gate has not run`);
  }
  for (const j of others) {
    if (
      j.status !== "completed" ||
      !["success", "skipped"].includes(j.conclusion)
    )
      why.push(`${j.name}: ${j.status} ${j.conclusion ?? ""}`.trim());
  }
  return { accepted: why.length === 0, why };
}

/** A diff with what differs between two places that carry the same change
 * removed: index lines and hunk headers. */
export function normalizeDiff(text) {
  return text
    .split("\n")
    .filter((l) => !l.startsWith("index "))
    .map((l) => (l.startsWith("@@") ? "@@" : l))
    .join("\n");
}

/** The OS a job ran on, from its runner labels. */
export function osOf(labels = []) {
  const text = labels.join(" ").toLowerCase();
  if (text.includes("windows")) return "Windows";
  if (text.includes("macos")) return "macOS";
  if (text.includes("self-hosted") || text.includes("credible")) {
    return "Linux (self-hosted)";
  }
  return "Linux";
}

/** Job-minutes by OS, each job rounded up to a whole minute as billed. */
export function costsOf(jobs) {
  const byOs = {};
  for (const job of jobs) {
    if (!job.started_at || !job.completed_at) continue;
    const ms = Date.parse(job.completed_at) - Date.parse(job.started_at);
    if (!(ms > 0)) continue;
    const os = osOf(job.labels);
    byOs[os] ??= { jobs: 0, minutes: 0 };
    byOs[os].jobs++;
    byOs[os].minutes += Math.ceil(ms / 60000);
  }
  return byOs;
}

/** The plan `merge` runs, as data: what to check and which commands to run. */
export function mergePlan(manifest, { main = "main" } = {}) {
  const total = manifest.steps.length;
  const plan = [];
  let before = manifest.base.tree;
  for (const s of manifest.steps) {
    const wrap = `$WRAP_${s.step}`;
    plan.push(
      { step: s.step, run: ["git", "fetch", "origin", main] },
      {
        step: s.step,
        check: `origin/${main}`,
        tree: before,
        what: `before step ${s.step}`,
      },
      {
        step: s.step,
        capture: "MAIN_HEAD",
        run: ["git", "rev-parse", `origin/${main}`],
      },
      {
        step: s.step,
        capture: `WRAP_${s.step}`,
        run: [
          "git",
          "commit-tree",
          s.tree,
          "-p",
          "$MAIN_HEAD",
          "-p",
          s.commit,
          "-m",
          wrapMessage({
            branch: manifest.branch,
            step: s.step,
            total,
            pr: s.pr,
          }),
        ],
      },
      {
        step: s.step,
        run: ["git", "push", "origin", `${wrap}:refs/heads/${s.headRef}`],
      },
      { step: s.step, waitHead: { pr: s.pr, sha: wrap } },
      {
        step: s.step,
        // GitHub works out mergeability after a push; retried, never twice merged.
        retry: { pr: s.pr },
        run: [
          "gh",
          "pr",
          "merge",
          String(s.pr),
          "--squash",
          "--admin",
          "--match-head-commit",
          wrap,
          "--body",
          mergeBody({
            branch: manifest.branch,
            step: s.step,
            total,
            tree: s.tree,
            trailers: s.trailers,
          }),
        ],
      },
      { step: s.step, run: ["git", "fetch", "origin", main] },
      {
        step: s.step,
        check: `origin/${main}`,
        tree: s.tree,
        what: `after step ${s.step}`,
      },
    );
    before = s.tree;
  }
  plan.push(
    {
      check: `origin/${main}`,
      tree: manifest.headTree,
      what: "the train's head",
    },
    // The last merge's push may change only paths the gates ignore; a
    // dispatch gates main either way, and reuses the train's run.
    {
      warnOnly: true,
      run: ["gh", "workflow", "run", "release-gates.yml", "--ref", main],
    },
  );
  return plan;
}

// ------------------------------------------- the incremental train (add, replay)

/** A boarding's train commit: a merge whose subject carries `[skip ci]`, and
 * whose trailers name the PR and the head it boarded. */
export function boardMessage({ branch, pr, title, sha, delta = false }) {
  return [
    `train(${branch}): board #${pr} ${title} ${SKIP_CI}`,
    "",
    delta
      ? `Boards #${pr} again at ${sha}: the delta from its earlier boarding.`
      : `Boards #${pr} at ${sha}.`,
    "",
    `Train-PR: ${pr}`,
    `Train-PR-Head: ${sha}`,
  ].join("\n");
}

/** A replayed step's commit message; it never reaches main (the squash does). */
export function replayMessage({
  branch,
  step,
  total,
  pr,
  title,
  prHead,
  trailers = [],
}) {
  return [
    `replay(${branch}): #${pr} ${title}`,
    "",
    `Step ${step} of ${total}: #${pr} at ${prHead}.`,
    "",
    SKIP_CI,
    ...(trailers.length ? ["", ...trailers] : []),
  ].join("\n");
}

/** Whether every check on a PR passed (or was skipped); `gh pr checks --json
 * name,bucket`. No checks at all is not green. */
export function checksGreen(checks) {
  const bad = (checks ?? []).filter(
    (c) => c.bucket !== "pass" && c.bucket !== "skipping",
  );
  return {
    green: (checks ?? []).length > 0 && bad.length === 0,
    bad: bad.map((c) => `${c.name} (${c.bucket})`),
  };
}

/** The PRs in boarding order, one entry per PR at its latest boarded head.
 * A train built with `build` boards its steps first, in step order; a PR
 * boarded again keeps its first position and takes the newer head. Each entry
 * has a step's shape, so `moved` and `mergePlan` take it. */
export function boardingOrder(m) {
  const order = [];
  const at = new Map();
  const put = (e) => {
    const i = at.get(e.pr);
    if (i === undefined) {
      at.set(e.pr, order.length);
      order.push({ ...e });
    } else {
      const { trailers, ...rest } = e;
      order[i] = { ...order[i], ...rest };
      if (trailers !== undefined) order[i].trailers = trailers;
    }
  };
  for (const s of m.steps ?? []) {
    put({
      pr: s.pr,
      title: s.title,
      headRef: s.headRef,
      baseRef: s.baseRef,
      crossRepository: s.crossRepository,
      prHead: s.prHead,
      trailers: s.trailers,
    });
  }
  for (const b of m.boardings ?? []) {
    put({
      pr: b.pr,
      title: b.title,
      headRef: b.headRef,
      baseRef: b.baseRef,
      crossRepository: b.crossRepository,
      prHead: b.sha,
      trailers: b.trailers,
    });
  }
  return order.map((e, i) => ({ step: i + 1, ...e }));
}

/** Whether `sha` of PR `pr` is already on the train (as a step or a boarding). */
export function isBoarded(m, pr, sha) {
  return latestBoarded(m, pr) === sha;
}

/** The head a PR was last boarded at, or undefined. */
export function latestBoarded(m, pr) {
  return boardingOrder(m).find((e) => e.pr === pr)?.prHead;
}

/** The files git reports it resolved from rerere's recorded resolutions. */
export function rerereResolved(text) {
  const files = [];
  for (const m of String(text ?? "").matchAll(
    /(?:Staged|Resolved) '(.+?)' using previous resolution/g,
  )) {
    if (!files.includes(m[1])) files.push(m[1]);
  }
  return files;
}

/** Conflicted index entries, `<mode> <oid> <stage>\t<path>` NUL-separated (as
 * `git ls-files -u -z` and `git merge-tree -z` write them): per path, the
 * signature of its conflict's inputs, the same for the same conflict. */
export function conflictStages(entries) {
  const by = new Map();
  for (const entry of entries) {
    const tab = entry.indexOf("\t");
    if (tab < 0) continue;
    const p = entry.slice(tab + 1);
    const [mode, oid, stage] = entry.slice(0, tab).split(" ");
    by.set(p, [...(by.get(p) ?? []), `${stage}:${mode}:${oid}`]);
  }
  return new Map([...by].map(([p, v]) => [p, v.sort().join(" ")]));
}

/** `git merge-tree --write-tree -z` output: the tree it wrote (conflicted
 * files with their markers) and its conflicts' inputs (conflictStages). */
export function parseMergeTree(out) {
  const [tree, ...rest] = String(out).split("\0");
  const end = rest.indexOf("");
  const stages = conflictStages(end < 0 ? rest : rest.slice(0, end));
  return { tree: tree.trim(), conflicted: [...stages.keys()], stages };
}

/** `git diff-tree -r -z --name-status -M` output: one entry per change, a
 * rename or copy naming both of its paths. */
export function parseNameStatus(out) {
  const parts = String(out)
    .split("\0")
    .filter((x) => x !== "");
  const entries = [];
  for (let i = 0; i < parts.length;) {
    const status = parts[i++].trim();
    const paths = /^[RC]/.test(status)
      ? [parts[i++], parts[i++]]
      : [parts[i++]];
    entries.push({ status, paths });
  }
  return entries;
}

/** Where each commit of the train's first-parent history replays (an index
 * into boardingOrder): a PR's first boarding at that PR's step; anything else
 * (a delta boarding, `main` merged in, a commit straight on the train) at the
 * step of the last PR first boarded before it, where the replay holds the PRs
 * the train then held; 0 before any. `history` is [{ commit, parents }],
 * oldest first. */
export function resolutionSteps(history, m) {
  const order = boardingOrder(m);
  const idx = new Map(order.map((s, i) => [s.pr, i]));
  const prOf = new Map();
  for (const s of m.steps ?? []) prOf.set(s.prHead, s.pr);
  for (const b of m.boardings ?? []) prOf.set(b.sha, b.pr);
  const seen = new Set();
  let at = 0;
  return history.map(({ parents }) => {
    const pr = parents.length === 2 ? prOf.get(parents[1]) : undefined;
    if (pr !== undefined && !seen.has(pr)) {
      seen.add(pr);
      at = idx.get(pr);
    }
    return at;
  });
}

/** MANIFEST.md, from the manifest. */
export function renderMarkdown(m) {
  const out = [
    `# Merge train ${m.branch}`,
    "",
    `Base: \`${m.base.ref}\` at \`${m.base.sha}\` (tree \`${m.base.tree}\`).`,
    `Status: **${m.status}**${m.conflict ? `, conflict at step ${m.conflict.step}` : ""}.`,
  ];
  if (m.head) out.push(`Head: \`${m.head}\` (tree \`${m.headTree}\`).`);
  out.push(
    "",
    "| Step | PR | PR head | Train commit | Tree | Resolved |",
    "|---|---|---|---|---|---|",
  );
  for (const s of m.steps) {
    out.push(
      `| ${s.step} | #${s.pr} ${s.title.replace(/\|/g, "\\|")} | \`${s.prHead.slice(0, 12)}\` | ` +
        `\`${s.commit ? s.commit.slice(0, 12) : "—"}\` | \`${s.tree ? s.tree.slice(0, 12) : "—"}\` | ` +
        `${s.resolved ? "yes" : ""} |`,
    );
  }
  if (m.conflict) {
    out.push("", `Conflicted files at step ${m.conflict.step}:`, "");
    for (const f of m.conflict.files) out.push(`- \`${f}\``);
  }
  if (m.boardings?.length) {
    out.push(
      "",
      "## Boardings",
      "",
      `Tip: \`${m.tip ?? "—"}\`.`,
      "",
      "| # | PR | PR head | Boarded at | Train commit | Tree | Resolved |",
      "|---|---|---|---|---|---|---|",
    );
    for (const [i, b] of m.boardings.entries()) {
      const res = b.resolution?.files?.length
        ? `${b.resolution.by}: ${b.resolution.files.map((f) => `\`${f}\``).join(", ")}`
        : "";
      out.push(
        `| ${i + 1} | #${b.pr} ${b.title.replace(/\|/g, "\\|")}${b.delta ? " (delta)" : ""} | ` +
          `\`${b.sha.slice(0, 12)}\` | ${b.boardedAt} | \`${b.commit.slice(0, 12)}\` | ` +
          `\`${b.tree.slice(0, 12)}\` | ${res} |`,
      );
    }
  }
  if (m.pending) {
    out.push(
      "",
      `Boarding #${m.pending.pr} at \`${m.pending.sha.slice(0, 12)}\` stopped on a conflict:`,
      "",
    );
    for (const f of m.pending.files) out.push(`- \`${f}\``);
  }
  if (m.replayed) {
    out.push(
      "",
      "## Last replay",
      "",
      `On \`${m.replayed.main.slice(0, 12)}\`, ending on tree \`${m.replayed.headTree.slice(0, 12)}\`.`,
      "",
      "| Step | PR | PR head | Tree | rerere | As the train resolved | Resolution files carried |",
      "|---|---|---|---|---|---|---|",
    );
    for (const s of m.replayed.steps) {
      out.push(
        `| ${s.step} | #${s.pr} | \`${s.prHead.slice(0, 12)}\` | \`${s.tree.slice(0, 12)}\` | ` +
          `${s.rerere.length} | ${s.byTrain?.length ?? 0} | ${s.resolution.length} |`,
      );
    }
  }
  if (m.checkpoints?.length) {
    out.push(
      "",
      "## Checkpoints",
      "",
      "| Commit | Tree | At |",
      "|---|---|---|",
    );
    for (const c of m.checkpoints) {
      out.push(
        `| \`${c.sha.slice(0, 12)}\` | \`${c.tree.slice(0, 12)}\` | ${c.at} |`,
      );
    }
  }
  if (m.costs?.length) {
    out.push(
      "",
      "## Costs",
      "",
      "| Runs | OS | Jobs | Job-minutes |",
      "|---|---|---|---|",
    );
    for (const c of m.costs) {
      for (const [os, v] of Object.entries(c.byOs)) {
        out.push(`| ${c.runs.join(", ")} | ${os} | ${v.jobs} | ${v.minutes} |`);
      }
    }
  }
  return `${out.join("\n")}\n`;
}

// ------------------------------------------------- bisect and drop: pure parts

/** What one commit of the train's first-parent history is, for a person:
 * the boarding (or build step) it made, a merge of something else (main), or
 * a commit straight on the train. `parents` as `git rev-list --parents`. */
export function describeCommit(m, commit, parents) {
  const b = (m.boardings ?? []).find((x) => x.commit === commit);
  if (b) {
    return {
      pr: b.pr,
      what: `#${b.pr} ${b.title}${b.delta ? " (delta)" : ""} at ${b.sha.slice(0, 12)}`,
    };
  }
  const s = (m.steps ?? []).find((x) => x.commit === commit);
  if (s) return { pr: s.pr, what: `step ${s.step}: #${s.pr} ${s.title}` };
  if (parents.length === 2) {
    return { pr: null, what: `a merge of ${parents[1].slice(0, 12)}` };
  }
  return { pr: null, what: "a commit on the train" };
}

/** The last recorded checkpoint that `isAncestor(sha)` says is on the train. */
export function lastCheckpointOn(m, isAncestor) {
  return [...(m.checkpoints ?? [])].reverse().find((c) => isAncestor(c.sha));
}

/** Binary search for the first failing index of `n` candidates, the one
 * before index 0 passing and the last (n - 1) failing: `passes(i)` tests one.
 * Returns the index and the indices it tested, in order. */
export function firstFailing(n, passes) {
  let lo = -1;
  let hi = n - 1;
  const tested = [];
  while (hi - lo > 1) {
    const mid = Math.floor((lo + hi) / 2);
    tested.push(mid);
    if (passes(mid)) lo = mid;
    else hi = mid;
  }
  return { index: hi, tested };
}

/** The runs a bisect of `n` candidates takes at most: the tip, then the
 * halvings. */
export function bisectRuns(n) {
  return n ? 1 + Math.ceil(Math.log2(n)) : 0;
}

/** The branch a rebuilt train is written to: train/<v>-next. */
export function nextBranch(branch) {
  return `${branch.replace(/-next$/, "")}-next`;
}

/** The train's manifest after a rebuild that dropped `pr`: its boardings and
 * steps without that PR, each moved to the commit `moved` maps its old one
 * to (with that commit's tree), steps renumbered, no checkpoint (none
 * tested this tree), and where it came from. */
export function droppedManifest(m, { branch, pr, moved, tip, tipTree, at }) {
  const move = (x) => {
    const to = moved.get(x.commit);
    return to ? { ...x, commit: to.commit, tree: to.tree } : x;
  };
  const out = {
    ...m,
    branch,
    status: m.status === "built" ? "built" : "boarding",
    steps: (m.steps ?? [])
      .filter((s) => s.pr !== pr)
      .map(move)
      .map((s, i) => ({ ...s, step: i + 1 })),
    boardings: (m.boardings ?? []).filter((b) => b.pr !== pr).map(move),
    checkpoints: [],
    tip,
    rebuiltFrom: { branch: m.branch, tip: m.tip ?? m.head, dropped: pr, at },
  };
  if (m.head) {
    out.head = tip;
    out.headTree = tipTree;
  }
  for (const k of ["replayed", "replayWorktree", "conflict", "pending", "landed", "rebuild"]) {
    delete out[k];
  }
  return out;
}

// ---------------------------------------------------------------- the effects

/** Runs a command; returns trimmed stdout. Throws unless `allowFail`. */
export function defaultSh(cmd, args, { allowFail = false } = {}) {
  const r = spawnSync(cmd, args, { encoding: "utf8", maxBuffer: 64 << 20 });
  if (r.error) throw r.error;
  if (r.status !== 0 && !allowFail) {
    throw new Error(`${cmd} ${args.join(" ")}: exit ${r.status}\n${r.stderr}`);
  }
  return {
    status: r.status,
    out: (r.stdout ?? "").trimEnd(),
    err: r.stderr ?? "",
  };
}

/** Runs a test command through the shell in `cwd`, its output shown; returns
 * its exit status. */
export function defaultRun(command, { cwd }) {
  const r = spawnSync("sh", ["-c", command], { cwd, stdio: "inherit" });
  if (r.error) throw r.error;
  return r.status ?? 1;
}

function inProgressIn(t, wt, ref) {
  return (
    t.sh("git", ["-C", wt, "rev-parse", "--verify", "--quiet", ref], {
      allowFail: true,
    }).status === 0
  );
}

export class Train {
  constructor({
    sh = defaultSh,
    log = console.log,
    dir,
    branch,
    sleep,
    run = defaultRun,
  } = {}) {
    this.sh = sh;
    this.run = run;
    this.log = log;
    this.sleep = sleep ?? ((ms) => new Promise((r) => setTimeout(r, ms)));
    this.branch = branch ?? this.git("rev-parse", "--abbrev-ref", "HEAD");
    this.dir =
      dir ??
      path.join(
        path.resolve(this.git("rev-parse", "--git-common-dir")),
        "train",
        this.branch.replace(/[^\w.-]+/g, "-"),
      );
  }

  git(...args) {
    return this.sh("git", args).out;
  }

  get file() {
    return path.join(this.dir, "MANIFEST.json");
  }

  load() {
    return JSON.parse(readFileSync(this.file, "utf8"));
  }

  save(m) {
    mkdirSync(this.dir, { recursive: true });
    writeFileSync(this.file, `${JSON.stringify(m, null, 2)}\n`);
    writeFileSync(path.join(this.dir, "MANIFEST.md"), renderMarkdown(m));
  }

  pr(n) {
    return JSON.parse(
      this.sh("gh", [
        "pr",
        "view",
        String(n),
        "--json",
        "number,title,state,headRefName,headRefOid,baseRefName,isCrossRepository",
      ]).out,
    );
  }

  /** The PR's distinct Signed-off-by and Co-authored-by lines, from the
   * commit messages GitHub holds for it. */
  trailers(n) {
    const out = this.sh("gh", [
      "api",
      "--paginate",
      `repos/{owner}/{repo}/pulls/${n}/commits`,
      "--jq",
      ".[] | .commit.message | @json",
    ]).out;
    return collectTrailers(
      out
        .split("\n")
        .filter(Boolean)
        .map((l) => JSON.parse(l)),
    );
  }

  /** A manifest written before trailers were recorded: read them now, so the
   * squash does not drop them. */
  withTrailers(m) {
    return {
      ...m,
      steps: m.steps.map((s) =>
        s.trailers === undefined ? { ...s, trailers: this.trailers(s.pr) } : s,
      ),
    };
  }

  build({ base, prs }) {
    if (!/^train\//.test(this.branch)) {
      throw new Error(
        `--branch must name a train/ branch (got ${this.branch})`,
      );
    }
    if (this.git("status", "--porcelain", "--untracked-files=no")) {
      throw new Error("the worktree has changes; build needs a clean one");
    }
    this.git("fetch", "--quiet", "origin");
    const baseSha = this.git("rev-parse", `${base}^{commit}`);
    const steps = prs.map((n, i) => {
      const p = this.pr(n);
      if (p.state !== "OPEN") throw new Error(`#${n} is ${p.state}`);
      this.git("fetch", "--quiet", "origin", `pull/${n}/head`);
      const fetched = this.git("rev-parse", "FETCH_HEAD");
      if (fetched !== p.headRefOid) {
        throw new Error(
          `#${n} moved while building (${fetched} ≠ ${p.headRefOid}); run build again`,
        );
      }
      return {
        step: i + 1,
        pr: n,
        title: p.title,
        headRef: p.headRefName,
        baseRef: p.baseRefName,
        crossRepository: p.isCrossRepository,
        prHead: p.headRefOid,
        trailers: this.trailers(n),
        commit: null,
        tree: null,
        resolved: false,
      };
    });
    const m = {
      version: 1,
      branch: this.branch,
      base: {
        ref: base,
        sha: baseSha,
        tree: this.git("rev-parse", `${baseSha}^{tree}`),
      },
      status: "building",
      steps,
    };
    this.git("checkout", "-B", this.branch, baseSha);
    this.save(m);
    return this.advance(m);
  }

  resume() {
    const m = this.load();
    if (m.status !== "conflict")
      throw new Error(`nothing to resume: the train is ${m.status}`);
    const s = m.steps[m.conflict.step - 1];
    const prev = s.step === 1 ? m.base.sha : m.steps[s.step - 2].commit;
    if (this.git("diff", "--name-only", "--diff-filter=U")) {
      throw new Error(
        "files are still unmerged; resolve and commit them first",
      );
    }
    const [head, ...parents] = this.git(
      "rev-list",
      "--parents",
      "-n",
      "1",
      "HEAD",
    ).split(" ");
    if (
      parents.length !== 2 ||
      parents[0] !== prev ||
      parents[1] !== s.prHead
    ) {
      throw new Error(
        `HEAD is not step ${s.step}'s merge (want parents ${prev.slice(0, 7)} and ` +
          `${s.prHead.slice(0, 7)}); commit the resolution with git commit --no-edit`,
      );
    }
    // The message is the train's, whatever the editor left.
    this.git(
      ...RERERE,
      "commit",
      "--amend",
      "--quiet",
      "-m",
      stepMessage({ ...s, branch: m.branch, total: m.steps.length }),
    );
    s.commit = this.git("rev-parse", "HEAD");
    s.tree = this.git("rev-parse", "HEAD^{tree}");
    s.resolved = true;
    this.log(
      `step ${s.step} (#${s.pr}) resolved as ${s.commit.slice(0, 12)} (from ${head.slice(0, 12)})`,
    );
    delete m.conflict;
    m.status = "building";
    return this.advance(m);
  }

  advance(m) {
    const total = m.steps.length;
    for (const s of m.steps) {
      if (s.commit) continue;
      const message = stepMessage({ ...s, branch: m.branch, total });
      const r = this.sh(
        "git",
        [...RERERE, "merge", "--no-ff", "--no-edit", "-m", message, s.prHead],
        {
          allowFail: true,
        },
      );
      if (r.status !== 0) {
        const files = this.git("diff", "--name-only", "--diff-filter=U")
          .split("\n")
          .filter(Boolean);
        if (!files.length)
          throw new Error(
            `step ${s.step} (#${s.pr}): git merge failed\n${r.err}`,
          );
        m.status = "conflict";
        m.conflict = { step: s.step, files };
        this.save(m);
        this.log(
          [
            `CONFLICT at step ${s.step} of ${total}: #${s.pr} ${s.title}`,
            ...files.map((f) => `  ${f}`),
            "Resolve them, `git add` them, `git commit --no-edit`, then:",
            `  node scripts/release/train.mjs build --resume --branch ${m.branch}`,
          ].join("\n"),
        );
        return { status: "conflict", step: s.step, files };
      }
      s.commit = this.git("rev-parse", "HEAD");
      s.tree = this.git("rev-parse", "HEAD^{tree}");
      if (
        s.commit === (s.step === 1 ? m.base.sha : m.steps[s.step - 2].commit)
      ) {
        throw new Error(`#${s.pr} adds nothing to the train (already merged?)`);
      }
      this.save(m);
      this.log(
        `step ${s.step}: #${s.pr} → ${s.commit.slice(0, 12)} tree ${s.tree.slice(0, 12)}`,
      );
    }
    this.git("commit", "--allow-empty", "--quiet", "-s", "-m", headMessage(m));
    m.head = this.git("rev-parse", "HEAD");
    m.headTree = this.git("rev-parse", "HEAD^{tree}");
    assertTree(m.headTree, m.steps[total - 1].tree, "the train's head");
    m.status = "built";
    this.save(m);
    this.log(
      [
        `built ${m.branch}: ${total} steps, head ${m.head.slice(0, 12)}, tree ${m.headTree.slice(0, 12)}`,
        `manifest: ${this.file}`,
        "next:",
        `  git push origin HEAD:refs/heads/${m.branch}`,
        `  gh pr create --draft --base main --head ${m.branch} --title "train: ${m.branch}" --body-file ${path.join(this.dir, "MANIFEST.md")}   # Linux CI`,
        `  gh workflow run release-gates.yml --ref ${m.branch}   # the gates, once`,
      ].join("\n"),
    );
    return { status: "built", head: m.head };
  }

  interdiff(k) {
    const m = this.load();
    const s = m.steps[k - 1];
    if (!s?.commit) throw new Error(`step ${k} is not built`);
    const prev = k === 1 ? m.base.sha : m.steps[k - 2].commit;
    const mb = this.git("merge-base", m.base.sha, s.prHead);
    const own = normalizeDiff(
      this.sh("git", ["diff", "-U0", "--no-color", mb, s.prHead]).out,
    );
    const step = normalizeDiff(
      this.sh("git", ["diff", "-U0", "--no-color", prev, s.commit]).out,
    );
    if (own === step) {
      this.log(`step ${k}'s diff is #${s.pr}'s own diff`);
      return "";
    }
    mkdirSync(this.dir, { recursive: true });
    const a = path.join(this.dir, `step-${k}.pr.diff`);
    const b = path.join(this.dir, `step-${k}.train.diff`);
    writeFileSync(a, `${own}\n`);
    writeFileSync(b, `${step}\n`);
    const out = this.sh("git", ["diff", "--no-index", "--no-color", a, b], {
      allowFail: true,
    }).out;
    this.log(
      `step ${k} (#${s.pr}): - the PR's own diff, + the train's step\n${out}`,
    );
    return out;
  }

  verify() {
    const m = this.load();
    const steps = boardingOrder(m);
    const current = new Map();
    for (const s of steps) {
      try {
        current.set(s.pr, this.pr(s.pr));
      } catch {
        // reported as unreadable
      }
    }
    const bad = moved(steps, current);
    for (const s of bad) this.log(`step ${s.step}: #${s.pr} ${s.why}`);
    if (!bad.length) this.log(`all ${steps.length} PR heads are as built`);
    return bad;
  }

  green(m) {
    const runs = {};
    for (const w of GREEN_WORKFLOWS) {
      runs[w] = JSON.parse(
        this.sh("gh", [
          "run",
          "list",
          "--workflow",
          w,
          "--branch",
          m.branch,
          "--limit",
          "50",
          "--json",
          "headSha,conclusion,databaseId",
        ]).out,
      );
    }
    return isGreen(runs, m.head);
  }

  async merge({ execute, main = "main" }) {
    const m = this.load();
    if (m.status !== "built")
      throw new Error(`the train is ${m.status}, not built`);
    const plan = mergePlan(this.withTrailers(m), { main });
    if (!execute) {
      this.log(`# dry run: ${m.steps.length} steps; nothing is run`);
      this.log(HOLD_LINE);
      this.log(
        "node scripts/release/train.mjs verify   # every PR head as built",
      );
      this.log(
        `# require a successful ${GREEN_WORKFLOWS.join(" and ")} run on ${m.head}`,
      );
      for (const a of plan) this.log(describe(a));
      return { status: "dry-run", plan };
    }
    this.requireHold();
    const cross = m.steps.filter(
      (s) => s.crossRepository || s.baseRef !== main,
    );
    if (cross.length) {
      throw new Error(
        `cannot merge ${cross.map((s) => `#${s.pr}`).join(", ")}: from a fork, or not based on ${main}`,
      );
    }
    if (this.verify().length)
      throw new Error("a PR moved since the build; rebuild the train");
    const { green, missing } = this.green(m);
    if (!green)
      throw new Error(
        `the train's head ${m.head.slice(0, 12)} has no passing ${missing.join(", ")} run`,
      );
    await this.runPlan(plan);
    this.log(
      `merged ${m.steps.length} PRs; ${main}'s tree is the train's ${m.headTree.slice(0, 12)}`,
    );
    return { status: "merged" };
  }

  /** Throws unless releases are held: `hold-release` on the Next release
   * issue, found as preview.mjs (and release.yml through it) finds it. */
  requireHold() {
    const r = this.sh("gh", ["api", issuesPath("{owner}/{repo}").slice(1)], {
      allowFail: true,
    });
    if (r.status !== 0) {
      throw new Error(`cannot read the Next release issue: ${r.err.trim()}`);
    }
    const why = holdRefusal(nextReleaseIssue(JSON.parse(r.out || "[]")));
    if (why) throw new Error(why);
  }

  /** Runs a `mergePlan`: checks, the head wait, and commands, in order; the
   * first failed check or command stops it. */
  async runPlan(plan) {
    const vars = {};
    const sub = (arg) =>
      arg.replace(/\$([A-Z_0-9]+)/g, (_, v) => vars[v] ?? `$${v}`);
    for (const a of plan) {
      this.log(describe(a));
      if (a.check) {
        assertTree(this.git("rev-parse", `${a.check}^{tree}`), a.tree, a.what);
      } else if (a.waitHead) {
        const want = sub(a.waitHead.sha);
        let seen = "";
        for (let i = 0; i < 30 && seen !== want; i++) {
          if (i) await this.sleep(2000);
          seen = this.pr(a.waitHead.pr).headRefOid;
        }
        if (seen !== want)
          throw new Error(`#${a.waitHead.pr}'s head did not become ${want}`);
      } else {
        const [cmd, ...args] = a.run.map(sub);
        let r = this.sh(cmd, args, {
          allowFail: Boolean(a.retry || a.warnOnly),
        });
        if (a.warnOnly && r.status !== 0) {
          this.log(
            `warning: ${cmd} ${args.join(" ")} failed; run it by hand\n${r.err}`,
          );
        }
        for (let i = 1; a.retry && r.status !== 0; i++) {
          if (this.pr(a.retry.pr).state === "MERGED") break;
          if (i === 5)
            throw new Error(`${cmd} ${args[0]} ${args[1]}: ${r.err}`);
          await this.sleep(5000);
          r = this.sh(cmd, args, { allowFail: true });
        }
        if (a.capture) vars[a.capture] = r.out;
      }
    }
  }

  // ------------------------------------------- the incremental train

  exists() {
    return existsSync(this.file);
  }

  /** Opens a train at `base` for its first boarding: a manifest with no steps. */
  open(base) {
    if (!/^train\//.test(this.branch)) {
      throw new Error(
        `--branch must name a train/ branch (got ${this.branch})`,
      );
    }
    const local = this.sh(
      "git",
      ["rev-parse", "--verify", "--quiet", `refs/heads/${this.branch}`],
      { allowFail: true },
    );
    if (local.status === 0) {
      throw new Error(
        `${this.branch} exists but ${this.file} does not; pass --dir to its manifest`,
      );
    }
    this.git("fetch", "--quiet", "origin");
    const sha = this.git("rev-parse", `${base}^{commit}`);
    this.git("checkout", "-q", "-b", this.branch, sha);
    const m = {
      version: 1,
      branch: this.branch,
      base: { ref: base, sha, tree: this.git("rev-parse", `${sha}^{tree}`) },
      status: "boarding",
      steps: [],
      boardings: [],
      checkpoints: [],
      tip: sha,
    };
    this.save(m);
    this.log(`opened ${this.branch} at ${base} (${sha.slice(0, 12)})`);
    return m;
  }

  /** The PR's checks, all green or the reasons not. */
  checks(n) {
    const r = this.sh(
      "gh",
      ["pr", "checks", String(n), "--json", "name,bucket"],
      { allowFail: true },
    );
    try {
      return checksGreen(JSON.parse(r.out || "[]"));
    } catch {
      return { green: false, bad: [`gh pr checks: ${r.err.trim() || r.out}`] };
    }
  }

  /** `add <pr>`: merges the PR's current head onto the train's tip. */
  add({ pr: n, force = false, base = "origin/main", now = () => new Date() }) {
    const pending = this.exists() && this.load().pending;
    if (pending) {
      throw new Error(
        `boarding #${pending.pr} stopped on a conflict; finish it with add --resume`,
      );
    }
    if (this.git("status", "--porcelain", "--untracked-files=no")) {
      throw new Error("the worktree has changes; add needs a clean one");
    }
    const m = this.exists() ? this.load() : this.open(base);
    if (m.status !== "boarding" && m.status !== "built") {
      throw new Error(`cannot board a train that is ${m.status}`);
    }
    if (this.git("rev-parse", "--abbrev-ref", "HEAD") !== m.branch) {
      throw new Error(`check out ${m.branch} first`);
    }
    const tip = m.tip ?? m.head;
    const head = this.git("rev-parse", "HEAD");
    if (
      head !== tip &&
      this.sh("git", ["merge-base", "--is-ancestor", tip, "HEAD"], {
        allowFail: true,
      }).status !== 0
    ) {
      throw new Error(
        `HEAD ${head.slice(0, 12)} does not contain the train's tip ${tip.slice(0, 12)}`,
      );
    }
    const p = this.pr(n);
    if (p.state !== "OPEN") throw new Error(`#${n} is ${p.state}`);
    if (isBoarded(m, n, p.headRefOid)) {
      throw new Error(
        `#${n} is already boarded at ${p.headRefOid.slice(0, 12)}`,
      );
    }
    const old = latestBoarded(m, n);
    if (
      old &&
      this.sh("git", ["merge-base", "--is-ancestor", old, p.headRefOid], {
        allowFail: true,
      }).status !== 0
    ) {
      this.git("fetch", "--quiet", "origin", `pull/${n}/head`);
      if (
        this.sh("git", ["merge-base", "--is-ancestor", old, p.headRefOid], {
          allowFail: true,
        }).status !== 0 &&
        !force
      ) {
        throw new Error(
          `#${n}'s head ${p.headRefOid.slice(0, 12)} does not contain its boarded head ${old.slice(0, 12)} ` +
            "(force-pushed?); the train keeps the old content, so its replay would not match. " +
            "Rebuild the train, or --force",
        );
      }
    }
    const { green, bad } = this.checks(n);
    if (!green && !force) {
      throw new Error(
        `#${n}'s checks are not all green (${bad.join(", ") || "none reported"}); --force boards it anyway`,
      );
    }
    if (!green)
      this.log(
        `warning: boarding #${n} with checks not green: ${bad.join(", ")}`,
      );
    this.git("fetch", "--quiet", "origin", `pull/${n}/head`);
    const fetched = this.git("rev-parse", "FETCH_HEAD");
    const after = this.pr(n).headRefOid;
    if (fetched !== p.headRefOid || after !== p.headRefOid) {
      throw new Error(`#${n} moved while boarding; run add again`);
    }
    const delta =
      (m.steps ?? []).some((s) => s.pr === n) ||
      (m.boardings ?? []).some((b) => b.pr === n);
    const boarding = {
      pr: n,
      title: p.title,
      headRef: p.headRefName,
      baseRef: p.baseRefName,
      crossRepository: p.isCrossRepository,
      sha: p.headRefOid,
      trailers: this.trailers(n),
      delta,
      boardedAt: now().toISOString(),
    };
    const message = boardMessage({ ...boarding, branch: m.branch });
    const r = this.sh(
      "git",
      [...RERERE, "merge", "--no-ff", "--no-edit", "-m", message, boarding.sha],
      { allowFail: true },
    );
    const byRerere = rerereResolved(`${r.out}\n${r.err}`);
    if (r.status !== 0) {
      const files = this.git("diff", "--name-only", "--diff-filter=U")
        .split("\n")
        .filter(Boolean);
      if (files.length) {
        m.pending = {
          ...boarding,
          files: [...new Set([...byRerere, ...files])],
        };
        this.save(m);
        this.log(
          [
            `CONFLICT boarding #${n} ${p.title}:`,
            ...files.map((f) => `  ${f}`),
            ...byRerere.map((f) => `  ${f} (resolved by rerere; check it)`),
            "Resolve them and `git add` them, then:",
            `  node scripts/release/train.mjs add --resume --branch ${m.branch}`,
            "To give up instead: git merge --abort, and delete `pending` from the manifest.",
          ].join("\n"),
        );
        return { status: "conflict", files };
      }
      if (!byRerere.length || !this.merging()) {
        throw new Error(`boarding #${n}: git merge failed\n${r.err}`);
      }
      // Every conflict was one rerere had seen; its resolution is staged.
      // Pending first, so a failed commit leaves add --resume to finish it.
      m.pending = { ...boarding, files: byRerere };
      this.save(m);
      this.git(...RERERE, "commit", "--quiet", "--no-verify", "-m", message);
      delete m.pending;
    }
    return this.recordBoarding(m, boarding, {
      files: byRerere,
      by: byRerere.length ? "rerere" : null,
    });
  }

  merging() {
    return (
      this.sh("git", ["rev-parse", "--verify", "--quiet", "MERGE_HEAD"], {
        allowFail: true,
      }).status === 0
    );
  }

  /** `add --resume`: commits the resolved boarding, as the train's message. */
  addResume() {
    const m = this.load();
    const b = m.pending;
    if (!b)
      throw new Error("nothing to resume: no boarding stopped on a conflict");
    if (this.git("diff", "--name-only", "--diff-filter=U")) {
      throw new Error(
        "files are still unmerged; resolve and `git add` them first",
      );
    }
    const tip = m.tip ?? m.head;
    const message = boardMessage({ ...b, branch: m.branch });
    const onTip = (rev) =>
      this.sh("git", ["merge-base", "--is-ancestor", tip, rev], {
        allowFail: true,
      }).status === 0;
    if (!onTip(this.merging() ? "HEAD" : "HEAD^1")) {
      throw new Error(
        `the boarding is not on the train's tip ${tip.slice(0, 12)}`,
      );
    }
    if (this.merging()) {
      if (this.git("rev-parse", "MERGE_HEAD") !== b.sha) {
        throw new Error(
          `the merge in progress is not #${b.pr} at ${b.sha.slice(0, 12)}`,
        );
      }
      this.git(...RERERE, "commit", "--quiet", "--no-verify", "-m", message);
    } else {
      const [, ...parents] = this.git(
        "rev-list",
        "--parents",
        "-n",
        "1",
        "HEAD",
      ).split(" ");
      if (parents.length !== 2 || parents[1] !== b.sha) {
        throw new Error(
          `HEAD is not #${b.pr}'s boarding merge (second parent ${b.sha.slice(0, 7)})`,
        );
      }
      this.git(
        ...RERERE,
        "commit",
        "--amend",
        "--quiet",
        "--no-verify",
        "-m",
        message,
      );
    }
    const { files, ...boarding } = b;
    delete m.pending;
    return this.recordBoarding(m, boarding, { files, by: "hand" });
  }

  recordBoarding(m, boarding, resolution) {
    const prev = this.git("rev-parse", "HEAD^1^{tree}");
    const b = {
      ...boarding,
      commit: this.git("rev-parse", "HEAD"),
      tree: this.git("rev-parse", "HEAD^{tree}"),
      resolution,
    };
    if (b.tree === prev) {
      this.log(
        `warning: #${b.pr} at ${b.sha.slice(0, 12)} changes nothing on the train`,
      );
    }
    m.boardings = [...(m.boardings ?? []), b];
    m.tip = b.commit;
    m.status = "boarding";
    this.save(m);
    this.log(
      [
        `boarded #${b.pr}${b.delta ? " (delta)" : ""} at ${b.sha.slice(0, 12)} → ${b.commit.slice(0, 12)} tree ${b.tree.slice(0, 12)}` +
          (resolution.files.length
            ? `; resolved by ${resolution.by}: ${resolution.files.join(", ")}`
            : ""),
        "next:",
        `  git push origin HEAD:refs/heads/${m.branch}   # [skip ci]: the train tier runs debounced`,
      ].join("\n"),
    );
    return { status: "boarded", commit: b.commit, tree: b.tree };
  }

  /** The runs of `GREEN_WORKFLOWS` on one commit. */
  runsOn(sha) {
    const runs = {};
    for (const w of GREEN_WORKFLOWS) {
      runs[w] = JSON.parse(
        this.sh("gh", [
          "run",
          "list",
          "--workflow",
          w,
          "--commit",
          sha,
          "--limit",
          "50",
          "--json",
          "headSha,conclusion,databaseId,event",
        ]).out,
        // A pull_request run may be a draft's quick tier: the train tier is
        // build.yml's push or dispatch run on the train branch.
      ).filter((r) => r.event !== "pull_request");
    }
    return runs;
  }

  /** `checkpoint`: records a commit whose build and gates passed, the tree
   * `replay` must end on. */
  checkpoint({ ref, now = () => new Date() } = {}) {
    const m = this.load();
    this.git("fetch", "--quiet", "origin");
    const sha = this.git(
      "rev-parse",
      `${ref ?? `origin/${m.branch}`}^{commit}`,
    );
    const { green, missing } = isGreen(this.runsOn(sha), sha);
    if (!green) {
      throw new Error(
        `${sha.slice(0, 12)} has no passing ${missing.join(", ")} run`,
      );
    }
    const c = {
      sha,
      tree: this.git("rev-parse", `${sha}^{tree}`),
      at: now().toISOString(),
    };
    m.checkpoints = [...(m.checkpoints ?? []), c];
    this.save(m);
    this.log(`checkpoint ${sha.slice(0, 12)}, tree ${c.tree.slice(0, 12)}`);
    return c;
  }

  /** Teaches rerere every resolution the train's own merges made (its
   * boardings, its step merges, main merged in), in worktree `wt`, so that a
   * replay after the cache expired, or with a stale entry, repeats them. */
  learn(wt, from, to) {
    const g = (...a) => this.git("-C", wt, ...a);
    const lines = g(
      "rev-list",
      "--first-parent",
      "--merges",
      "--parents",
      "--reverse",
      `${from}..${to}`,
    )
      .split("\n")
      .filter(Boolean);
    let learned = 0;
    for (const line of lines) {
      const [commit, first, ...others] = line.split(" ");
      g("checkout", "-q", "--detach", first);
      // No autoupdate here: the conflicts stay in the index, so a resolution
      // recorded earlier (perhaps a discarded one) is forgotten and the
      // train's own replaces it.
      this.sh(
        "git",
        [
          "-C",
          wt,
          "-c",
          "rerere.enabled=true",
          "-c",
          "rerere.autoupdate=false",
          "merge",
          "--no-commit",
          "--no-ff",
          "-q",
          ...others,
        ],
        { allowFail: true },
      );
      // Only conflicts with both sides (rerere records nothing else, and
      // `checkout -m` cannot recreate a modify/delete); -z keeps paths raw.
      const files = [...conflictStages(g("ls-files", "-u", "-z").split("\0"))]
        .filter(([, v]) => v.includes("2:") && v.includes("3:"))
        .map(([p]) => p);
      // MERGE_RR can be empty when rerere already holds a resolution, so
      // the unmerged files decide.
      if (files.length) {
        const f = this.sh(
          "git",
          ["-C", wt, ...RERERE, "rerere", "forget", "--", ...files],
          { allowFail: true },
        );
        if (f.status !== 0) {
          this.log(
            `# warning: rerere forget failed at ${commit.slice(0, 12)}: ${f.err.trim()}`,
          );
        }
        // forget leaves the old resolution in the files; put the markers back
        // so rerere records a preimage, not that resolution.
        g("checkout", "-m", "--", ...files);
        g(...RERERE, "rerere");
        this.sh("git", ["-C", wt, "checkout", "-q", commit, "--", ...files], {
          allowFail: true,
        });
        g(...RERERE, "rerere");
        learned++;
      }
      g("reset", "-q", "--hard");
    }
    return learned;
  }

  /** What each commit of the train's first-parent history (`from`..`to`)
   * changed beyond git's own merge of its parents: its tree minus `git
   * merge-tree --write-tree` of them (a commit straight on the train: minus
   * its parent). rerere repeats a resolution only in the files its merge
   * conflicted on (there it replays the whole file), so the changes kept are
   * the ones outside those files: a cross-PR fix, a renumbered migration, a
   * regenerated golden. Each comes back with the replay step it belongs to
   * (resolutionSteps). */
  carried(m, from, to) {
    const history = this.git(
      "rev-list",
      "--first-parent",
      "--parents",
      "--reverse",
      `${from}..${to}`,
    )
      .split("\n")
      .filter(Boolean)
      .map((line) => {
        const [commit, ...parents] = line.split(" ");
        return { commit, parents };
      });
    const at = resolutionSteps(history, m);
    const out = [];
    // "<path> <stages>" → the commit that resolved that very conflict.
    const resolved = new Map();
    for (const [i, { commit, parents }] of history.entries()) {
      if (parents.length > 2) {
        throw new Error(
          `${commit.slice(0, 12)} merges ${parents.length} parents; the replay takes two`,
        );
      }
      let auto = this.git("rev-parse", `${parents[0]}^{tree}`);
      let conflicted = [];
      if (parents.length === 2) {
        const r = this.sh(
          "git",
          ["merge-tree", "--write-tree", "-z", parents[0], parents[1]],
          { allowFail: true },
        );
        if (r.status !== 0 && r.status !== 1) {
          throw new Error(
            `git merge-tree ${commit.slice(0, 12)}'s parents: ${r.err}`,
          );
        }
        const mt = parseMergeTree(r.out);
        ({ tree: auto, conflicted } = mt);
        for (const [p, sig] of mt.stages) {
          resolved.set(`${p} ${sig}`, commit);
          // `main` merged into the train: the replay merges with the sides
          // swapped (main is ours there).
          const swapped = sig
            .split(" ")
            .map((x) => x.replace(/^[23]:/, (m) => (m === "2:" ? "3:" : "2:")))
            .sort()
            .join(" ");
          if (!resolved.has(`${p} ${swapped}`)) {
            resolved.set(`${p} ${swapped}`, commit);
          }
        }
      }
      const entries = parseNameStatus(
        this.git(
          "diff-tree",
          "-r",
          "-z",
          "--name-status",
          "-M",
          auto,
          `${commit}^{tree}`,
        ),
      ).filter((e) => !e.paths.some((p) => conflicted.includes(p)));
      if (entries.length) {
        out.push({ commit, base: auto, entries, step: at[i] });
      }
    }
    return { deltas: out, resolved };
  }

  /** In worktree `wt`, in the middle of merging `theirs` into `ours`: each
   * conflict whose inputs (the base, ours and theirs blobs) are exactly those
   * of a conflict one of the train's merges resolved takes that merge's
   * result, whatever rerere made of it (rerere keys a resolution on the
   * conflict's text, so the same conflict in two files resolved two ways
   * comes back one way, or not at all). Returns the paths. */
  resolveKnown(wt, resolved, ours, theirs) {
    const g = (...a) => this.git("-C", wt, "--literal-pathspecs", ...a);
    const r = this.sh(
      "git",
      ["-C", wt, "merge-tree", "--write-tree", "-z", ours, theirs],
      { allowFail: true },
    );
    if (r.status !== 0 && r.status !== 1) {
      throw new Error(`git merge-tree ${ours} ${theirs}: ${r.err}`);
    }
    const taken = [];
    for (const [p, sig] of parseMergeTree(r.out).stages) {
      const commit = resolved.get(`${p} ${sig}`);
      if (!commit) continue;
      const inCommit =
        this.sh(
          "git",
          ["-C", wt, "--literal-pathspecs", "cat-file", "-e", `${commit}:${p}`],
          { allowFail: true },
        ).status === 0;
      if (inCommit) g("checkout", commit, "--", p);
      else g("rm", "--quiet", "--force", "--ignore-unmatch", "--", p);
      taken.push(p);
    }
    return taken;
  }

  /** After a `git apply --3way` that left conflicts in `wt`: lets rerere
   * resolve what it knows, stages each file it left without conflict
   * markers, and returns the paths still unmerged. */
  rerereUnmerged(wt) {
    const g = (...a) => this.git("-C", wt, "--literal-pathspecs", ...a);
    this.sh("git", ["-C", wt, ...RERERE, "rerere"], { allowFail: true });
    const left = [];
    for (const p of conflictStages(
      g("ls-files", "-u", "-z").split("\0"),
    ).keys()) {
      const full = path.join(wt, p);
      const text = existsSync(full) ? readFileSync(full, "utf8") : null;
      if (text !== null && !/^(<{7}|>{7})( |$)/m.test(text)) g("add", "--", p);
      else left.push(p);
    }
    return left;
  }

  /** Applies carried changes `c` (from `carried`) in worktree `wt`, on top of
   * the replayed step's commit, and amends it; a change already in place is
   * skipped. Returns the paths it changed. Throws, naming the step and files,
   * when one does not apply: it is never dropped. */
  applyCarried(wt, s, c, scratch) {
    const g = (...a) => this.git("-C", wt, "--literal-pathspecs", ...a);
    const changed = [];
    for (const d of c) {
      const paths = [...new Set(d.entries.flatMap((e) => e.paths))];
      const ls = (rev) =>
        new Map(
          g("ls-tree", "-r", "-z", rev, "--", ...paths)
            .split("\0")
            .filter(Boolean)
            .map((l) => {
              const tab = l.indexOf("\t");
              return [l.slice(tab + 1), l.slice(0, tab)];
            }),
        );
      const have = ls("HEAD");
      const want = ls(d.commit);
      const todo = d.entries.filter((e) =>
        e.paths.some((p) => have.get(p) !== want.get(p)),
      );
      if (!todo.length) continue;
      const files = [...new Set(todo.flatMap((e) => e.paths))];
      const patch = path.join(
        scratch,
        `carried-${d.commit.slice(0, 12)}.patch`,
      );
      // --output: the patch as git wrote it (the shell's output is trimmed).
      g(
        "diff",
        "--binary",
        "--full-index",
        "--no-color",
        "--no-ext-diff",
        "--no-textconv",
        "--src-prefix=a/",
        "--dst-prefix=b/",
        "-M",
        `--output=${patch}`,
        d.base,
        `${d.commit}^{tree}`,
        "--",
        ...files,
      );
      const r = this.sh(
        "git",
        ["-C", wt, "apply", "--3way", "--index", "--whitespace=nowarn", patch],
        { allowFail: true },
      );
      // A conflict the train resolved later (a delta boarding that adopted
      // this change differently): rerere, taught by learn(), repeats it.
      // A failure that left no conflict (a patch git would not take) is fatal.
      const unmerged =
        r.status === 0
          ? []
          : g("ls-files", "-u").length
            ? this.rerereUnmerged(wt)
            : files;
      if (unmerged.length) {
        throw new Error(
          [
            `replay step ${s.step} (#${s.pr}): the train's resolution in ${d.commit.slice(0, 12)} ` +
              "does not apply; nothing is merged. Files:",
            ...unmerged.map((f) => `  ${f}`),
            r.err.trim(),
          ].join("\n"),
        );
      }
      for (const f of files) if (!changed.includes(f)) changed.push(f);
    }
    if (changed.length) {
      g("commit", "--amend", "--quiet", "--no-verify", "--no-edit");
    }
    return changed;
  }

  /** Rebuilds the squash sequence on `origin/<main>` in a scratch worktree:
   * one merge per PR in boarding order, each at its latest boarded head,
   * rerere repeating the resolutions. Throws on a conflict rerere cannot
   * resolve. */
  replayBuild(m, { main, upTo }) {
    // A resolution committed by hand in a kept replay worktree: taught to
    // rerere below, since a plain `git commit` there records nothing.
    let handResolved = null;
    if (m.replayWorktree) {
      const h = this.sh(
        "git",
        ["-C", m.replayWorktree, "rev-list", "--parents", "-n", "1", "HEAD"],
        { allowFail: true },
      );
      if (h.status === 0 && h.out.split(" ").length === 3) {
        handResolved = h.out.split(" ")[0];
      }
      this.sh("git", ["worktree", "remove", "--force", m.replayWorktree], {
        allowFail: true,
      });
      rmSync(path.dirname(m.replayWorktree), { recursive: true, force: true });
      delete m.replayWorktree;
      this.save(m);
    }
    this.git("fetch", "--quiet", "origin");
    const baseSha = this.git("rev-parse", `origin/${main}^{commit}`);
    const order = boardingOrder(m);
    if (!order.length) throw new Error("nothing is boarded");
    for (const s of order) this.git("cat-file", "-e", `${s.prHead}^{commit}`);
    const tip = m.tip ?? m.head;
    // Learn up to the checkpoint when it is on the train: a main merge after
    // the last boarding is in it.
    const to =
      upTo &&
      this.sh("git", ["merge-base", "--is-ancestor", tip, upTo], {
        allowFail: true,
      }).status === 0
        ? upTo
        : tip;
    // What rerere does not repeat, per replay step: the train's changes
    // outside its merges' conflicted files, and its commits outside a merge.
    const { deltas: carried, resolved } = this.carried(m, m.base.sha, to);
    let keep = false;
    const scratch = mkdtempSync(path.join(tmpdir(), "train-replay-"));
    const wt = path.join(scratch, "wt");
    this.git("worktree", "add", "--quiet", "--detach", wt, baseSha);
    const g = (...a) => this.git("-C", wt, ...a);
    try {
      let learned = this.learn(wt, m.base.sha, to);
      if (handResolved) {
        learned += this.learn(wt, `${handResolved}^1`, handResolved);
      }
      g("checkout", "-q", "--detach", baseSha);
      const steps = [];
      let prevTree = g("rev-parse", "HEAD^{tree}");
      for (const [i, s] of order.entries()) {
        const message = replayMessage({
          ...s,
          branch: m.branch,
          total: order.length,
        });
        const ours = g("rev-parse", "HEAD");
        const r = this.sh(
          "git",
          [
            "-C",
            wt,
            ...RERERE,
            "merge",
            "--no-ff",
            "--no-edit",
            "-m",
            message,
            s.prHead,
          ],
          { allowFail: true },
        );
        const byRerere = rerereResolved(`${r.out}\n${r.err}`);
        let byTrain = [];
        if (r.status !== 0) {
          byTrain = this.resolveKnown(wt, resolved, ours, s.prHead);
          const files = g("diff", "--name-only", "--diff-filter=U")
            .split("\n")
            .filter(Boolean);
          if (files.length) {
            // A conflict the train never had (a delta merged in a new order):
            // resolve it here once; the next replay teaches rerere that commit.
            keep = true;
            m.replayWorktree = wt;
            this.save(m);
            throw new Error(
              [
                `replay step ${s.step} (#${s.pr}): rerere has no resolution for ${files.join(", ")}.`,
                `Resolve it in ${wt}, \`git add\` the files and \`git commit --no-edit\` there`,
                "then run replay again (it teaches rerere that resolution). The final tree is still checked",
                "against the checkpoint.",
              ].join("\n"),
            );
          }
          if (!byRerere.length && !byTrain.length) {
            throw new Error(
              `replay step ${s.step} (#${s.pr}): git merge failed\n${r.err}`,
            );
          }
          g(...RERERE, "commit", "--quiet", "--no-verify", "-m", message);
        }
        const resolution = this.applyCarried(
          wt,
          s,
          carried.filter((c) => c.step === i),
          scratch,
        );
        const commit = g("rev-parse", "HEAD");
        const tree = g("rev-parse", "HEAD^{tree}");
        if (g("rev-parse", "HEAD^2") !== s.prHead) {
          throw new Error(
            `replay step ${s.step}: not a merge of #${s.pr} at ${s.prHead}`,
          );
        }
        if (tree === prevTree) {
          throw new Error(
            `replay step ${s.step}: #${s.pr} adds nothing on ${main} (already merged?)`,
          );
        }
        steps.push({
          ...s,
          commit,
          tree,
          rerere: byRerere,
          byTrain,
          resolution,
        });
        prevTree = tree;
      }
      // Keeps the replayed commits reachable until merge pushes them.
      const ref = `refs/train/${m.branch.replace(/[^\w.-]+/g, "-")}/replay`;
      this.git("update-ref", ref, steps[steps.length - 1].commit);
      return {
        branch: m.branch,
        base: {
          ref: `origin/${main}`,
          sha: baseSha,
          tree: g("rev-parse", `${baseSha}^{tree}`),
        },
        steps,
        headTree: prevTree,
        learned,
      };
    } finally {
      if (!keep) {
        this.sh("git", ["worktree", "remove", "--force", wt], {
          allowFail: true,
        });
        rmSync(scratch, { recursive: true, force: true });
        this.sh("git", ["worktree", "prune"], { allowFail: true });
      }
    }
  }

  /** The checkpoint replay must end on: `--checkpoint` (a commit or a tree),
   * else the last one recorded. */
  checkpointFor(m, given) {
    if (given) {
      const type = this.git("cat-file", "-t", given);
      const tree = this.git("rev-parse", `${given}^{tree}`);
      return {
        sha:
          type === "commit" ? this.git("rev-parse", `${given}^{commit}`) : null,
        tree,
        given: true,
      };
    }
    const c = (m.checkpoints ?? []).at(-1);
    return c ? { ...c, given: false } : null;
  }

  /** `replay`: rebuilds the squash sequence from main, checks its tree against
   * the checkpoint, and prints the plan; with `execute`, runs it. */
  async replay({
    execute = false,
    main = "main",
    checkpoint,
    acceptGates,
  } = {}) {
    const m = this.load();
    if (m.pending) throw new Error(`boarding #${m.pending.pr} is unfinished`);
    if (execute) this.requireHold();
    const c = this.checkpointFor(m, checkpoint);
    const r = this.replayBuild(m, { main, upTo: c?.sha ?? undefined });
    this.log(
      `# replay of ${m.branch} on origin/${main} (${r.base.sha.slice(0, 12)}): ` +
        `${r.steps.length} PRs, ${r.learned} resolutions taught to rerere`,
    );
    for (const s of r.steps) {
      this.log(
        `#   step ${s.step}: #${s.pr} at ${s.prHead.slice(0, 12)} → tree ${s.tree.slice(0, 12)}` +
          (s.rerere.length ? ` (rerere: ${s.rerere.join(", ")})` : "") +
          (s.byTrain.length
            ? ` (${s.byTrain.length} conflicts as the train resolved them)`
            : "") +
          `; carries ${s.resolution.length} resolution file${s.resolution.length === 1 ? "" : "s"}`,
      );
    }
    m.replayed = {
      main: r.base.sha,
      headTree: r.headTree,
      steps: r.steps.map((s) => ({
        step: s.step,
        pr: s.pr,
        prHead: s.prHead,
        tree: s.tree,
        rerere: s.rerere,
        byTrain: s.byTrain,
        resolution: s.resolution,
      })),
    };
    this.save(m);
    if (!c) {
      this.log(
        `# no checkpoint: record one with train.mjs checkpoint, or pass --checkpoint; final tree ${r.headTree}`,
      );
      if (execute)
        throw new Error("no checkpoint to end on; nothing is merged");
      return { status: "no-checkpoint", replay: r };
    }
    if (r.headTree !== c.tree) {
      this.log(
        `# MISMATCH: the replay ends on tree ${r.headTree}, the checkpoint ${c.sha ?? "(tree)"} is ${c.tree}`,
      );
      if (execute)
        throw new Error(
          "the replay's tree is not the checkpoint's; nothing is merged",
        );
      return { status: "mismatch", replay: r, checkpoint: c };
    }
    this.log(
      `# the replay's final tree is checkpoint ${c.sha?.slice(0, 12) ?? ""} tree ${c.tree}`,
    );
    const plan = mergePlan(this.withTrailers(r), { main });
    if (!execute) {
      this.log(
        "# dry run: nothing is pushed or merged; maintainer runs --execute",
      );
      this.log(HOLD_LINE);
      for (const a of plan) this.log(describe(a));
      return { status: "dry-run", replay: r, checkpoint: c, plan };
    }
    if (!c.sha)
      throw new Error("--execute needs a checkpoint commit, not a bare tree");
    const cross = r.steps.filter(
      (s) => s.crossRepository || s.baseRef !== main,
    );
    if (cross.length) {
      throw new Error(
        `cannot merge ${cross.map((s) => `#${s.pr}`).join(", ")}: from a fork, or not based on ${main}`,
      );
    }
    if (this.verify().length) {
      throw new Error(
        "a PR's head is not the one boarded; board it again (add)",
      );
    }
    if (acceptGates) {
      const run = JSON.parse(
        this.sh("gh", [
          "run",
          "view",
          String(acceptGates),
          "--json",
          "headSha,workflowName,jobs",
        ]).out,
      );
      const { accepted, why } = acceptedGates(run, c.sha);
      if (!accepted)
        throw new Error(
          `--accept-gates ${acceptGates} is not accepted: ${why.join("; ")}`,
        );
      const { green, missing } = isGreen(this.runsOn(c.sha), c.sha, [
        "build.yml",
      ]);
      if (!green)
        throw new Error(
          `checkpoint ${c.sha.slice(0, 12)} has no passing ${missing.join(", ")} run`,
        );
      this.log(
        `# macOS/Windows gate waived by --accept-gates ${acceptGates}; its other gates passed`,
      );
    } else {
      const { green, missing } = isGreen(this.runsOn(c.sha), c.sha);
      if (!green) {
        throw new Error(
          `checkpoint ${c.sha.slice(0, 12)} has no passing ${missing.join(", ")} run`,
        );
      }
    }
    await this.runPlan(plan);
    m.status = "landed";
    m.landed = {
      main: r.base.sha,
      tree: r.headTree,
      prs: r.steps.map((s) => s.pr),
    };
    this.save(m);
    this.log(
      `landed ${r.steps.length} PRs; ${main}'s tree is checkpoint ${c.sha.slice(0, 12)}'s`,
    );
    return { status: "landed", replay: r };
  }

  // ------------------------------------------------- bisect and drop

  /** The train's first-parent history `from`..`to`, oldest first:
   * [{ commit, parents }]. */
  history(from, to) {
    return this.git(
      "rev-list",
      "--first-parent",
      "--parents",
      "--reverse",
      `${from}..${to}`,
    )
      .split("\n")
      .filter(Boolean)
      .map((line) => {
        const [commit, ...parents] = line.split(" ");
        return { commit, parents };
      });
  }

  isAncestor(a, b) {
    return (
      this.sh("git", ["merge-base", "--is-ancestor", a, b], { allowFail: true })
        .status === 0
    );
  }

  /** `bisect`: the first commit since the last green checkpoint whose tree
   * fails `test`. A dry run unless `execute`. */
  bisect({ test, execute = false, good, now = () => new Date() } = {}) {
    const m = this.load();
    if (m.pending) throw new Error(`boarding #${m.pending.pr} is unfinished`);
    const tip = m.tip ?? m.head;
    if (!tip) throw new Error("the train has no tip yet");
    if (execute && !test) throw new Error('bisect --execute needs --test "<command>"');
    let from;
    if (good) {
      from = { sha: this.git("rev-parse", `${good}^{commit}`), what: `--good ${good}` };
      // On the train's own (first-parent) line, or the search's start is wrong.
      const line = new Set([
        m.base.sha,
        ...this.history(m.base.sha, tip).map((h) => h.commit),
      ]);
      if (!line.has(from.sha)) {
        throw new Error(`${good} is not on the train's history (its first-parent line)`);
      }
    } else {
      const c = lastCheckpointOn(m, (sha) => this.isAncestor(sha, tip));
      from = c
        ? { sha: c.sha, what: `checkpoint ${c.sha.slice(0, 12)} (${c.at})` }
        : { sha: m.base.sha, what: `the train's base ${m.base.sha.slice(0, 12)} (no green checkpoint on the train)` };
    }
    const candidates = this.history(from.sha, tip).map(({ commit, parents }) => ({
      commit,
      ...describeCommit(m, commit, parents),
    }));
    this.log(`# bisect ${m.branch} from ${from.what} to the tip ${tip.slice(0, 12)}`);
    if (!candidates.length) {
      this.log("# nothing since then to bisect");
      return { status: "empty", candidates };
    }
    for (const [i, c] of candidates.entries()) {
      this.log(`#   ${i + 1}. ${c.commit.slice(0, 12)} ${c.what}`);
    }
    if (!test) {
      this.log('# dry run: pass --test "<command>" to see the search, and --execute to run it');
      return { status: "dry-run", from: from.sha, candidates };
    }
    this.log(
      `# test: ${test}\n# at most ${bisectRuns(candidates.length)} runs, assuming ${from.sha.slice(0, 12)} passes`,
    );
    if (!execute) {
      this.log("# dry run: nothing is run; --execute runs the test");
      return { status: "dry-run", from: from.sha, candidates };
    }
    const scratch = mkdtempSync(path.join(tmpdir(), "train-bisect-"));
    const wt = path.join(scratch, "wt");
    this.git("worktree", "add", "--quiet", "--detach", wt, tip);
    const results = new Map();
    const passes = (i) => {
      if (results.has(i)) return results.get(i);
      const c = candidates[i];
      this.git("-C", wt, "checkout", "-q", "--force", "--detach", c.commit);
      // Untracked files a run left go; ignored ones (dependencies) stay.
      this.git("-C", wt, "clean", "-q", "-fd");
      this.log(`# testing ${c.commit.slice(0, 12)} ${c.what}`);
      const status = this.run(test, { cwd: wt });
      this.log(`#   ${status === 0 ? "passes" : `fails (exit ${status})`}`);
      results.set(i, status === 0);
      return status === 0;
    };
    try {
      let result;
      if (passes(candidates.length - 1)) {
        this.log("# the tip passes: no failure to bisect");
        result = { status: "tip-passes", from: from.sha, candidates };
      } else {
        const { index } = firstFailing(candidates.length, passes);
        const bad = candidates[index];
        this.log(
          `first failing: ${bad.commit.slice(0, 12)} ${bad.what}` +
            (index === 0 ? " (the first since the checkpoint)" : ""),
        );
        result = { status: "found", from: from.sha, candidates, firstBad: bad };
      }
      m.bisects = [
        ...(m.bisects ?? []),
        {
          at: now().toISOString(),
          test,
          from: from.sha,
          tip,
          tested: [...results].map(([i, ok]) => ({ commit: candidates[i].commit, passed: ok })),
          firstBad: result.firstBad ? { commit: result.firstBad.commit, pr: result.firstBad.pr } : null,
        },
      ];
      this.save(m);
      return result;
    } finally {
      this.sh("git", ["worktree", "remove", "--force", wt], { allowFail: true });
      rmSync(scratch, { recursive: true, force: true });
      this.sh("git", ["worktree", "prune"], { allowFail: true });
    }
  }

  /** `drop <pr>`: rebuilds the train without one PR, onto a new branch. */
  drop({ pr, to, toDir, now = () => new Date() }) {
    const m = this.load();
    if (m.pending) throw new Error(`boarding #${m.pending.pr} is unfinished`);
    if (m.status === "landed") throw new Error("the train has landed");
    const tip = m.tip ?? m.head;
    if (!tip) throw new Error(`the train has no tip yet (it is ${m.status})`);
    const shas = [
      ...(m.steps ?? []).filter((s) => s.pr === pr).map((s) => s.prHead),
      ...(m.boardings ?? []).filter((b) => b.pr === pr).map((b) => b.sha),
    ];
    if (!shas.length) throw new Error(`#${pr} is not on ${m.branch}`);
    const next = to ?? nextBranch(m.branch);
    if (!/^train\//.test(next)) throw new Error(`--to must name a train/ branch (got ${next})`);
    if (next === m.branch) {
      throw new Error(`${m.branch} is already a rebuilt train; name the new branch with --to`);
    }
    if (
      this.sh("git", ["rev-parse", "--verify", "--quiet", `refs/heads/${next}`], {
        allowFail: true,
      }).status === 0
    ) {
      throw new Error(`${next} exists here; delete it or name another with --to`);
    }
    const nextDir =
      toDir ?? path.join(path.dirname(this.dir), next.replace(/[^\w.-]+/g, "-"));
    if (existsSync(path.join(nextDir, "MANIFEST.json"))) {
      throw new Error(
        `${nextDir} holds a manifest already (an unfinished drop? finish it with drop --resume, or drop --abort, --branch ${next})`,
      );
    }
    this.git("fetch", "--quiet", "origin");
    if (this.git("ls-remote", "--heads", "origin", `refs/heads/${next}`)) {
      throw new Error(`${next} exists on origin; name another with --to`);
    }
    const kept = boardingOrder(m).filter((e) => e.pr !== pr);
    for (const e of kept) {
      for (const d of shas) {
        if (this.isAncestor(d, e.prHead)) {
          throw new Error(
            `#${e.pr} at ${e.prHead.slice(0, 12)} contains #${pr}'s ${d.slice(0, 12)} (stacked on it); drop it too, or rebase it`,
          );
        }
      }
    }
    const history = this.history(m.base.sha, tip);
    const { deltas, resolved } = this.carried(m, m.base.sha, tip);
    const scratch = mkdtempSync(path.join(tmpdir(), "train-drop-"));
    const wt = path.join(scratch, "wt");
    this.git("worktree", "add", "--quiet", "--detach", wt, m.base.sha);
    let learned;
    try {
      learned = this.learn(wt, m.base.sha, tip);
      this.git("-C", wt, "checkout", "-q", "--detach", m.base.sha);
    } catch (error) {
      this.sh("git", ["worktree", "remove", "--force", wt], { allowFail: true });
      rmSync(scratch, { recursive: true, force: true });
      throw error;
    }
    // Beside this train's manifest, unless --to-dir names another place.
    const t = new Train({
      sh: this.sh,
      log: this.log,
      run: this.run,
      branch: next,
      dir: nextDir,
    });
    const state = {
      ...droppedManifest(m, {
        branch: next,
        pr,
        moved: new Map(),
        tip: null,
        tipTree: null,
        at: now().toISOString(),
      }),
      status: "rebuilding",
      rebuild: {
        from: { branch: m.branch, tip, manifest: m },
        dropped: pr,
        droppedShas: shas,
        wt,
        history,
        next: 0,
        moved: {},
        skipped: [],
        deltas,
        resolved: [...resolved],
        learned,
      },
    };
    t.save(state);
    this.log(
      `# rebuilding ${m.branch} without #${pr} as ${next}: ${history.length} commits from the base, ${learned} resolutions taught to rerere`,
    );
    return t.rebuildLoop(state);
  }

  /** `drop --resume`: after a conflict was resolved in the rebuild's worktree. */
  dropResume() {
    const state = this.load();
    if (state.status !== "rebuilding" || !state.rebuild) {
      throw new Error(`nothing to resume: ${this.branch} is ${state.status}`);
    }
    const r = state.rebuild;
    const g = (...a) => this.git("-C", r.wt, ...a);
    if (g("diff", "--name-only", "--diff-filter=U")) {
      throw new Error(`files are still unmerged in ${r.wt}; resolve and \`git add\` them`);
    }
    const h = r.history[r.next];
    if (r.carrying === h.commit) {
      // The commit was rebuilt and its carried change applied by hand.
      const unstaged =
        this.sh("git", ["-C", r.wt, "diff", "--quiet"], { allowFail: true }).status !== 0;
      if (unstaged) {
        throw new Error(`${r.wt} has changes not staged; \`git add\` your change first`);
      }
      const staged =
        this.sh("git", ["-C", r.wt, "diff", "--cached", "--quiet"], { allowFail: true }).status !== 0;
      if (inProgressIn(this, r.wt, "MERGE_HEAD") || staged) {
        g("commit", "--amend", "--quiet", "--no-verify", "--no-edit");
      }
      this.log(`# carried change of ${h.commit.slice(0, 12)} applied by hand`);
      delete r.carrying;
      this.record(state, h, "hand", []);
      return this.rebuildLoop(state);
    }
    const message = this.git("log", "-1", "--format=%B", h.commit);
    const inProgress = (ref) =>
      this.sh("git", ["-C", r.wt, "rev-parse", "--verify", "--quiet", ref], {
        allowFail: true,
      }).status === 0;
    if (inProgress("MERGE_HEAD") || inProgress("CHERRY_PICK_HEAD")) {
      g(...RERERE, "commit", "--quiet", "--no-verify", "--allow-empty", "-m", message);
    }
    const head = g("rev-list", "--parents", "-n", "1", "HEAD").split(" ");
    const want = h.parents.length === 2 ? h.parents[1] : null;
    if (want ? head[2] !== want : head.length !== 2) {
      throw new Error(
        `HEAD in ${r.wt} is not the rebuild of ${h.commit.slice(0, 12)}; commit its resolution there`,
      );
    }
    this.log(`# resolved ${h.commit.slice(0, 12)} by hand`);
    if (!this.finishOne(state, h, "hand")) {
      return { status: "conflict", files: [], worktree: r.wt };
    }
    return this.rebuildLoop(state);
  }

  /** `drop --abort`: gives up an unfinished rebuild: its worktree and its
   * manifest go; no branch was made. */
  dropAbort() {
    const state = this.load();
    if (state.status !== "rebuilding" || !state.rebuild) {
      throw new Error(`nothing to abort: ${this.branch} is ${state.status}`);
    }
    const wt = state.rebuild.wt;
    this.sh("git", ["worktree", "remove", "--force", wt], { allowFail: true });
    rmSync(path.dirname(wt), { recursive: true, force: true });
    this.sh("git", ["worktree", "prune"], { allowFail: true });
    rmSync(this.file, { force: true });
    rmSync(path.join(this.dir, "MANIFEST.md"), { force: true });
    this.log(`abandoned the rebuild of ${state.rebuild.from.branch} without #${state.rebuild.dropped}`);
    return { status: "aborted" };
  }

  /** Records history entry `h` as rebuilt at the worktree's HEAD, with its
   * carried resolution applied: a merge's only (a cherry-pick carries its
   * whole change already). Returns false, the rebuild stopped, when the
   * carried change does not apply. */
  finishOne(state, h, by) {
    const r = state.rebuild;
    const i = r.history.indexOf(h);
    const carried =
      h.parents.length === 2 ? r.deltas.filter((d) => d.commit === h.commit) : [];
    const label = describeCommit(state, h.commit, h.parents);
    let files;
    try {
      files = this.applyCarried(
        r.wt,
        { step: i + 1, pr: label.pr ?? "-" },
        carried,
        path.dirname(r.wt),
      );
    } catch (error) {
      r.next = i;
      r.carrying = h.commit;
      this.save(state);
      this.log(
        [
          error.message,
          `The merge is committed in ${r.wt}. Make the train's change there by hand (see ${h.commit.slice(0, 12)}), \`git add\` it, then:`,
          `  node scripts/release/train.mjs drop --resume --branch ${state.branch} --dir ${this.dir}`,
          "(resume amends the merge with it), or give up with drop --abort.",
        ].join("\n"),
      );
      return false;
    }
    this.record(state, h, by, files);
    return true;
  }

  record(state, h, by, files) {
    const r = state.rebuild;
    const i = r.history.indexOf(h);
    r.moved[h.commit] = {
      commit: this.git("-C", r.wt, "rev-parse", "HEAD"),
      tree: this.git("-C", r.wt, "rev-parse", "HEAD^{tree}"),
      by,
      carried: files,
    };
    r.next = i + 1;
    this.save(state);
  }

  rebuildLoop(state) {
    const r = state.rebuild;
    const g = (...a) => this.git("-C", r.wt, ...a);
    const resolved = new Map(r.resolved);
    const dropped = new Set(r.droppedShas);
    for (let i = r.next; i < r.history.length; i++) {
      const h = r.history[i];
      const label = describeCommit(state, h.commit, h.parents);
      if (h.parents.length === 2 && dropped.has(h.parents[1])) {
        r.skipped.push(h.commit);
        r.next = i + 1;
        this.save(state);
        this.log(`#   ${i + 1}. skip ${h.commit.slice(0, 12)}: the dropped #${r.dropped}`);
        continue;
      }
      const message = this.git("log", "-1", "--format=%B", h.commit);
      const ours = g("rev-parse", "HEAD");
      let res;
      let by = null;
      if (h.parents.length === 2) {
        res = this.sh(
          "git",
          ["-C", r.wt, ...RERERE, "merge", "--no-ff", "--no-edit", "-m", message, h.parents[1]],
          { allowFail: true },
        );
        if (res.status !== 0) {
          const byTrain = this.resolveKnown(r.wt, resolved, ours, h.parents[1]);
          if (byTrain.length) by = "train";
          if (rerereResolved(`${res.out}\n${res.err}`).length) by = by ?? "rerere";
        }
      } else {
        res = this.sh(
          "git",
          ["-C", r.wt, ...RERERE, "cherry-pick", "--allow-empty", "--keep-redundant-commits", h.commit],
          { allowFail: true },
        );
      }
      if (res.status !== 0) {
        const files = g("diff", "--name-only", "--diff-filter=U").split("\n").filter(Boolean);
        if (files.length) {
          r.next = i;
          this.save(state);
          this.log(
            [
              `CONFLICT rebuilding ${h.commit.slice(0, 12)} (${label.what}) without #${r.dropped}:`,
              ...files.map((f) => `  ${f}`),
              `Resolve them in ${r.wt} and \`git add\` them, then:`,
              `  node scripts/release/train.mjs drop --resume --branch ${state.branch} --dir ${this.dir}`,
              "or give up with drop --abort (same flags).",
            ].join("\n"),
          );
          return { status: "conflict", files, worktree: r.wt };
        }
        const inMerge =
          this.sh("git", ["-C", r.wt, "rev-parse", "--verify", "--quiet", "MERGE_HEAD"], {
            allowFail: true,
          }).status === 0;
        if (!inMerge) {
          throw new Error(`rebuilding ${h.commit.slice(0, 12)}: git failed\n${res.err}`);
        }
        g(...RERERE, "commit", "--quiet", "--no-verify", "-m", message);
      }
      if (!this.finishOne(state, h, by)) {
        return { status: "conflict", files: [], worktree: r.wt };
      }
      this.log(
        `#   ${i + 1}. ${h.commit.slice(0, 12)} → ${r.moved[h.commit].commit.slice(0, 12)} ${label.what}` +
          (by ? ` (resolved as the ${by === "train" ? "train did" : "train's rerere did"})` : ""),
      );
    }
    return this.finishRebuild(state);
  }

  /** Points the new branch at the rebuild, writes its manifest and verifies
   * it. */
  finishRebuild(state) {
    const r = state.rebuild;
    const tip = this.git("-C", r.wt, "rev-parse", "HEAD");
    const tipTree = this.git("-C", r.wt, "rev-parse", "HEAD^{tree}");
    const from = r.from.manifest;
    const moved = new Map(Object.entries(r.moved));
    const m = droppedManifest(from, {
      branch: state.branch,
      pr: r.dropped,
      moved,
      tip,
      tipTree,
      at: state.rebuiltFrom.at,
    });
    m.rebuiltFrom = { ...m.rebuiltFrom, skipped: r.skipped, learned: r.learned };
    this.git("branch", state.branch, tip);
    this.sh("git", ["worktree", "remove", "--force", r.wt], { allowFail: true });
    rmSync(path.dirname(r.wt), { recursive: true, force: true });
    this.sh("git", ["worktree", "prune"], { allowFail: true });
    this.save(m);
    const problems = this.verifyDrop(m, from, r);
    if (problems.hard.length) {
      for (const p of problems.hard) this.log(`FAILED: ${p}`);
      throw new Error(
        `${state.branch} does not verify; it is left unpushed for a look (delete it with git branch -D ${state.branch})`,
      );
    }
    for (const w of problems.warn) this.log(`warning: ${w}`);
    this.log(
      [
        `rebuilt ${from.branch} without #${r.dropped} as ${state.branch}: tip ${tip.slice(0, 12)}, tree ${tipTree.slice(0, 12)}; verified`,
        `manifest: ${this.file}`,
        "next (a [skip ci] tip starts no run, so dispatch its CI):",
        `  git push origin refs/heads/${state.branch}:refs/heads/${state.branch}`,
        `  gh workflow run build.yml --ref ${state.branch}`,
        `Once it is green, ${state.branch} replaces ${from.branch} (docs/release-process.md).`,
        "Its commits keep the train's messages, so a build-style step or head message may still name the dropped PR.",
      ].join("\n"),
    );
    return { status: "rebuilt", branch: state.branch, tip, tree: tipTree, warnings: problems.warn };
  }

  /** What is wrong with a rebuild: `hard` fails it; `warn` is for a person. */
  verifyDrop(m, from, r) {
    const hard = [];
    const warn = [];
    const tip = m.tip;
    if (this.git("rev-parse", `refs/heads/${m.branch}`) !== tip) {
      hard.push(`${m.branch} is not at the manifest's tip`);
    }
    for (const e of boardingOrder(m)) {
      if (!this.isAncestor(e.prHead, tip)) {
        hard.push(`#${e.pr} at ${e.prHead.slice(0, 12)} is not on the rebuilt train`);
      }
    }
    for (const d of r.droppedShas) {
      if (this.isAncestor(d, tip)) hard.push(`the dropped #${r.dropped}'s ${d.slice(0, 12)} is still on it`);
    }
    const kept = r.history.filter((h) => !r.skipped.includes(h.commit));
    const missing = kept.filter((h) => !r.moved[h.commit]);
    if (missing.length) hard.push(`${missing.length} commits were not rebuilt`);
    // The rebuilt train differs from the train only where the dropped PR
    // changed files; anything else came from a resolution, for a person to read.
    const own = new Set();
    for (const d of r.droppedShas) {
      const mb = this.git("merge-base", from.base.sha, d);
      for (const f of this.git("diff", "--name-only", "-z", mb, d).split("\0").filter(Boolean)) {
        own.add(f);
      }
    }
    const changed = this.git("diff", "--name-only", "-z", r.from.tip, tip)
      .split("\0")
      .filter(Boolean);
    const outside = changed.filter((f) => !own.has(f));
    if (outside.length) {
      warn.push(
        `the rebuild differs from ${from.branch} outside #${r.dropped}'s files (a resolution changed): ${outside.join(", ")}`,
      );
    }
    if (!changed.length) warn.push(`the rebuild's tree is ${from.branch}'s: #${r.dropped} changed nothing on it`);
    return { hard, warn };
  }

  costs(runIds, { record = false } = {}) {
    const jobs = [];
    for (const id of runIds) {
      const out = this.sh("gh", [
        "api",
        "--paginate",
        `repos/{owner}/{repo}/actions/runs/${id}/jobs?filter=all&per_page=100`,
        "--jq",
        ".jobs[] | tojson",
      ]).out;
      for (const line of out.split("\n").filter(Boolean))
        jobs.push(JSON.parse(line));
    }
    const byOs = costsOf(jobs);
    const lines = ["| OS | Jobs | Job-minutes |", "|---|---|---|"];
    for (const [os, v] of Object.entries(byOs))
      lines.push(`| ${os} | ${v.jobs} | ${v.minutes} |`);
    this.log(lines.join("\n"));
    if (record) {
      const m = this.load();
      m.costs = [...(m.costs ?? []), { runs: runIds, byOs }];
      this.save(m);
    }
    return byOs;
  }
}

/** Why landing must wait for the hold, given the Next release issue (or null);
 * null when it may land. */
export function holdRefusal(issue) {
  const how = [
    "Hold releases first, so no release runs mid-train:",
    '  node scripts/release/preview.mjs hold --reason "merge train landing"   # needs GH_TOKEN',
  ];
  if (!issue) {
    return [
      "there is no open Next release issue (label release-preview), so releases cannot be held;",
      "it is created on the next push to main. Nothing is merged.",
    ].join("\n");
  }
  if (isHeld(issue)) return null;
  return [
    `the Next release issue #${issue.number} does not carry ${HOLD}; nothing is merged.`,
    ...how,
    `  or: gh issue edit ${issue.number} --add-label ${HOLD}`,
  ].join("\n");
}

/** The dry run's line about the hold. */
export const HOLD_LINE = `# requires ${HOLD} on the Next release issue (preview.mjs hold); it stays on until the maintainer cuts the minor`;

/** One plan entry as the line a person would run. */
export function describe(a) {
  const prefix = a.step ? `# step ${a.step}\n` : "";
  if (a.check)
    return `${prefix}test "$(git rev-parse ${a.check}^{tree})" = ${a.tree}   # ${a.what}`;
  if (a.waitHead)
    return `${prefix}# wait until #${a.waitHead.pr}'s head is ${a.waitHead.sha}`;
  const line = a.run
    .map((x) => (/^[\w./:@$={}^-]+$/.test(x) ? x : JSON.stringify(x)))
    .join(" ");
  return `${prefix}${a.capture ? `${a.capture}=$(${line})` : line}`;
}

function option(name) {
  const i = process.argv.indexOf(`--${name}`);
  return i === -1 ? undefined : process.argv[i + 1];
}
const flag = (name) => process.argv.includes(`--${name}`);

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const command = process.argv[2];
  try {
    const train = new Train({ branch: option("branch"), dir: option("dir") });
    if (command === "build") {
      const r = flag("resume")
        ? train.resume()
        : train.build({
            base: option("base") ?? "origin/main",
            prs: parsePrs(option("prs")),
          });
      if (r.status === "conflict") process.exit(2);
    } else if (command === "interdiff") {
      train.interdiff(Number(option("step")));
    } else if (command === "verify") {
      if (train.verify().length) process.exit(1);
    } else if (command === "merge") {
      if (flag("execute") === flag("dry-run"))
        throw new Error("merge takes one of --dry-run or --execute");
      await train.merge({
        execute: flag("execute"),
        main: option("main") ?? "main",
      });
    } else if (command === "add") {
      const r = flag("resume")
        ? train.addResume()
        : train.add({
            pr: (() => {
              const arg = process.argv
                .slice(3)
                .find(
                  (a, i, all) =>
                    !a.startsWith("--") &&
                    !["--base", "--branch", "--dir"].includes(all[i - 1]),
                );
              if (!arg) throw new Error("add takes a PR number: add <pr>");
              return parsePrs(arg)[0];
            })(),
            force: flag("force"),
            base: option("base") ?? "origin/main",
          });
      if (r.status === "conflict") process.exit(2);
    } else if (command === "checkpoint") {
      train.checkpoint({ ref: option("sha") });
    } else if (command === "replay") {
      const r = await train.replay({
        execute: flag("execute"),
        main: option("main") ?? "main",
        checkpoint: option("checkpoint"),
        acceptGates: option("accept-gates"),
      });
      if (r.status === "mismatch" || r.status === "no-checkpoint")
        process.exit(1);
    } else if (command === "bisect") {
      train.bisect({
        test: option("test"),
        execute: flag("execute"),
        good: option("good"),
      });
    } else if (command === "drop") {
      const r = flag("abort")
        ? train.dropAbort()
        : flag("resume")
        ? train.dropResume()
        : train.drop({
            pr: (() => {
              const arg = process.argv
                .slice(3)
                .find(
                  (a, i, all) =>
                    !a.startsWith("--") &&
                    !["--to", "--to-dir", "--branch", "--dir"].includes(all[i - 1]),
                );
              if (!arg) throw new Error("drop takes a PR number: drop <pr>");
              return parsePrs(arg)[0];
            })(),
            to: option("to"),
            toDir: option("to-dir"),
          });
      if (r.status === "conflict") process.exit(2);
    } else if (command === "costs") {
      train.costs(
        String(option("runs") ?? "")
          .split(",")
          .filter(Boolean),
        { record: Boolean(option("branch") || option("dir")) },
      );
    } else {
      throw new Error(`unknown command "${command}"`);
    }
  } catch (error) {
    console.error(`train: ${error.message}`);
    process.exit(1);
  }
}
