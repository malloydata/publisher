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
import { mkdirSync, readFileSync, writeFileSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

export const SKIP_CI = "[skip ci]";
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

/** The squash commit's body: `[skip ci]` on every step but the last. */
export function mergeBody({ branch, step, total, tree }) {
  const lines = [
    `Merged by the merge train ${branch}, step ${step} of ${total} (tree ${tree}).`,
  ];
  if (step < total) lines.push("", SKIP_CI);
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

export class Train {
  constructor({ sh = defaultSh, log = console.log, dir, branch, sleep } = {}) {
    this.sh = sh;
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
        ["merge", "--no-ff", "--no-edit", "-m", message, s.prHead],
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
    const current = new Map();
    for (const s of m.steps) {
      try {
        current.set(s.pr, this.pr(s.pr));
      } catch {
        // reported as unreadable
      }
    }
    const bad = moved(m.steps, current);
    for (const s of bad) this.log(`step ${s.step}: #${s.pr} ${s.why}`);
    if (!bad.length) this.log(`all ${m.steps.length} PR heads are as built`);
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
    const plan = mergePlan(m, { main });
    if (!execute) {
      this.log(`# dry run: ${m.steps.length} steps; nothing is run`);
      this.log(
        "node scripts/release/train.mjs verify   # every PR head as built",
      );
      this.log(
        `# require a successful ${GREEN_WORKFLOWS.join(" and ")} run on ${m.head}`,
      );
      for (const a of plan) this.log(describe(a));
      return { status: "dry-run", plan };
    }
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
    this.log(
      `merged ${m.steps.length} PRs; ${main}'s tree is the train's ${m.headTree.slice(0, 12)}`,
    );
    return { status: "merged" };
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
