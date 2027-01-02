#!/usr/bin/env node
// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Merge `main` into `release/<minor>` at the end of the minor, through a PR.
//
//   node scripts/release/sync-release-branch.mjs <minor> [--version <x.y.z>] [--dry-run]
//   node scripts/release/sync-release-branch.mjs <minor> --finish
//
// A step of the minor's ledger (`sync-release-branch`), after its last large PR
// and before the final test runs. It refuses unless the repository allows merge commits
// (`allow_merge_commit`), since a sync PR is merged as a merge commit, never
// squashed. It fetches, branches `sync/<minor>-<main's sha10>` from
// `origin/release/<minor>` (no upstream), and merges `origin/main` into it
// with `git merge --no-ff` (never a rebase). On a clean merge it runs
// renumber-migrations.mjs with main's commit as `--base`, whose changes join the
// merge commit, so the PR has one commit of its own: a merge whose second
// parent is main (the renumber's base is that main commit, never a ref that
// moved since). Then `bun run test:drift` and `bun run typecheck`, a push
// with an explicit refspec, and a PR into `release/<minor>` titled
// `chore(release): merge main (<version>) into release/<minor>`.
//
// The body says what the gates will: it is marked "clean merge, no review
// needed" only when the commit's tree is the clean merge of its parents
// (`git merge-tree`, the check merge-when-green.mjs and landing-report.mjs
// make). Otherwise, after a renumber or a resolution, it is marked
// "independent review of the resolutions required" and lists every file the
// commit differs from that merge in (`git diff <merge-tree> HEAD`).
//
// On a conflict it stops (exit 4) and leaves the conflicted merge in the
// working tree. The agent resolves it, stages the files, and runs `--finish`
// on the sync branch, which checks that MERGE_HEAD is still the main commit
// the sync started from, renumbers, commits the merge and goes on as above;
// that PR's body also lists the conflicted files on a `conflicts:` line.
//
// The sync's state (in the git dir) is kept from the merge until its PR is
// open, so a failure at any later step (the renumber, the commit, a check,
// the push, `gh pr create`) is resumed with `--finish`, which skips what is
// done. A new start is refused while one is in progress, and a start for a
// main commit whose sync PR is already open reports that PR.
//
// A start is also refused while the sync branch is left locally, or on
// `origin` from a sync PR closed unmerged. A fix to a sync goes into the merge
// commit itself, before the first push: `git commit --amend --no-edit`, then
// `--finish`. A second commit makes the PR something other than a merge of
// `main`, so it is reviewed and squashed like any PR. The ledger step is done
// with the PR's number (`ledger.mjs done sync-release-branch --pr <n>`).
//
// `--version` defaults to the newest `v*` tag on `origin/main`. `--dry-run`
// reports whether the merge is clean (`git merge-tree`) and changes nothing.
// The working tree must be clean to start. merge-when-green.mjs merges a sync
// PR (markers.mjs SYNC_BRANCH) with `--merge`, never `--squash`.

import { execFileSync, spawnSync } from "node:child_process";
import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { syncBranchName } from "./markers.mjs";
import { MIGRATIONS_PATH, run as renumber } from "./renumber-migrations.mjs";

export const CLEAN = "clean merge, no review needed";
export const RESOLVED = "independent review of the resolutions required";
const STATE = "sync-release-branch.json";

export const DEFAULT_CHECKS = [
  ["bun", ["run", "test:drift"]],
  ["bun", ["run", "typecheck"]],
];

function parseArgs(argv) {
  const opts = { dryRun: false, finish: false };
  const rest = [];
  for (let i = 0; i < argv.length; i++) {
    const a = argv[i];
    if (a === "--dry-run") opts.dryRun = true;
    else if (a === "--finish") opts.finish = true;
    else if (a === "--version") {
      if (!/^\d+\.\d+\.\d+$/.test(argv[i + 1] ?? "")) {
        throw new Error("--version takes a version, such as 0.29.3");
      }
      opts.version = argv[++i];
    } else if (a.startsWith("--")) throw new Error(`unknown option ${a}`);
    else rest.push(a);
  }
  if (rest.length !== 1 || !/^\d+\.\d+$/.test(rest[0])) {
    throw new Error("name one minor, such as 0.30");
  }
  opts.minor = rest[0];
  return opts;
}

export function prTitle(minor, version) {
  return `chore(release): merge main (${version}) into release/${minor}`;
}

/**
 * `resolved`: the files that conflicted. `edited`: every file the merge
 * commit differs from the clean merge of its parents in (`git diff
 * <merge-tree> HEAD`): the resolutions, any other staged edit, and a
 * renumber. Clean only when `edited` is empty, as the gates decide.
 */
export function prBody({
  minor,
  version,
  mainSha,
  resolved,
  edited,
  renumbered,
}) {
  const lines = [
    `Merges \`main\` at \`${mainSha.slice(0, 10)}\` (${version}) into \`release/${minor}\`, with \`git merge --no-ff\`.`,
    "",
  ];
  if (edited.length === 0) {
    lines.push(`**${CLEAN}.**`);
  } else {
    lines.push(
      `**${RESOLVED}.** ${resolved.length ? "The merge conflicted. " : ""}The merge commit is not the clean merge of its parents; it differs from \`git merge-tree\` of them in these files, and only these need the review:`,
      "",
      `edited: ${edited.map((f) => `\`${f}\``).join(", ")}`,
    );
    if (resolved.length) {
      lines.push(
        "",
        `conflicts: ${resolved.map((f) => `\`${f}\``).join(", ")}`,
      );
    }
  }
  lines.push(
    "",
    "**Merge this PR with a merge commit, never a squash.** The landing report reads the merge's second parent as `main`; a squash would carry main's changes as the release branch's own.",
  );
  if (renumbered.length > 0) {
    lines.push(
      "",
      `Migrations renumbered after the merge (\`renumber-migrations.mjs --base ${mainSha.slice(0, 10)}\`, main's commit):`,
      "",
      ...renumbered.map((l) => `- ${l.replace(/^renumbered /, "")}`),
    );
  }
  lines.push(
    "",
    "Checks run locally on the merged tree: `bun run test:drift`, `bun run typecheck`.",
  );
  return lines.join("\n");
}

/** The URL of the open PR from `branch` into `base`, or null. */
function openPr(io, base, branch) {
  const url = io
    .gh([
      "pr",
      "list",
      "--base",
      base,
      "--head",
      branch,
      "--state",
      "open",
      "--json",
      "url",
      "--jq",
      ".[0].url // empty",
    ])
    .trim();
  return url || null;
}

/** `io`: `{ cwd, sh(cmd, args) -> { status, stdout, stderr }, gh(args) -> string, checks, log }`. */
export function run(argv, io) {
  let opts;
  try {
    opts = parseArgs(argv);
  } catch (e) {
    return {
      code: 2,
      message: `${e.message}\nUsage: sync-release-branch.mjs <minor> [--version <x.y.z>] [--dry-run] | <minor> --finish`,
    };
  }
  const log = io.log ?? (() => {});
  const git = (...args) => {
    const r = io.sh("git", args);
    if (r.status !== 0) {
      throw new Error(`git ${args.join(" ")}: ${r.stderr || r.stdout}`);
    }
    return r.stdout.trim();
  };
  const gitDir = path.resolve(io.cwd, git("rev-parse", "--git-dir"));
  const statePath = path.join(gitDir, STATE);
  const release = `release/${opts.minor}`;
  const pushHint = (branch) =>
    `fix it in the merge commit itself on ${branch} (\`git commit --amend --no-edit\`; a sync PR has one commit of its own, so a second commit fails the landing report), then run \`node scripts/release/sync-release-branch.mjs ${opts.minor} --finish\`, which checks, pushes and opens the PR; or stop. A fix amended into the merge is a resolution: the PR then needs a review of it`;

  try {
    // A sync PR lands as a merge commit; with merge commits off it could only be squashed.
    const allowed = io
      .gh(["api", "repos/{owner}/{repo}", "--jq", ".allow_merge_commit"])
      .trim();
    if (allowed !== "true") {
      return {
        code: 1,
        message: `REFUSED: the repository setting allow_merge_commit ("Allow merge commits", Settings > General > Pull Requests) is off (${allowed || "unreadable"}). A sync PR must be merged as a merge commit, never squashed; ask the maintainer to turn the setting on.`,
      };
    }
    let state;
    const saveState = () =>
      fs.writeFileSync(statePath, JSON.stringify(state, null, 2));
    if (opts.finish) {
      if (!fs.existsSync(statePath)) {
        return {
          code: 2,
          message: `no sync in progress (${statePath} is missing)`,
        };
      }
      state = JSON.parse(fs.readFileSync(statePath, "utf8"));
      if (state.minor !== opts.minor) {
        return {
          code: 2,
          message: `the sync in progress is for ${state.minor}`,
        };
      }
      const current = git("branch", "--show-current");
      if (current !== state.branch) {
        return {
          code: 2,
          message: `the sync in progress is on ${state.branch}, but HEAD is ${current || "detached"}; check out ${state.branch} first`,
        };
      }
      if (!state.committed) {
        // The merge in progress must still be of the main commit the sync
        // branch is named for, not one restarted against another.
        const mergeHead = io.sh("git", [
          "rev-parse",
          "-q",
          "--verify",
          "MERGE_HEAD",
        ]);
        const second = io.sh("git", ["rev-parse", "-q", "--verify", "HEAD^2"]);
        if (
          mergeHead.status !== 0 &&
          second.status === 0 &&
          second.stdout.trim() === state.mainSha
        ) {
          // Committed outside this script (a crash before `committed` was
          // saved, or a hand commit after a failed one): the commit is the
          // sync's, so carry on from it. test:drift still checks its numbering.
          state.committed = true;
          saveState();
        } else if (
          mergeHead.status !== 0 ||
          mergeHead.stdout.trim() !== state.mainSha
        ) {
          return {
            code: 2,
            message: `the merge in progress is not of main at ${state.mainSha.slice(0, 10)} (MERGE_HEAD is ${mergeHead.stdout.trim().slice(0, 10) || "missing"}); abort it (git merge --abort), check out another branch, delete ${state.branch} (git branch -D ${state.branch}) and the state file (${statePath}), and start the sync again`,
          };
        } else {
          const unmerged = git("diff", "--name-only", "--diff-filter=U");
          if (unmerged) {
            return {
              code: 4,
              message: `still conflicted:\n${unmerged}\nResolve and stage them, then run --finish again.`,
            };
          }
        }
      }
    } else {
      if (fs.existsSync(statePath)) {
        const held = JSON.parse(fs.readFileSync(statePath, "utf8"));
        return {
          code: 2,
          message: `a sync is in progress on ${held.branch}; finish it with: node scripts/release/sync-release-branch.mjs ${held.minor} --finish`,
        };
      }
      if (git("status", "--porcelain")) {
        return { code: 2, message: "the working tree is not clean" };
      }
      git("fetch", "--quiet", "--tags", "origin", "main", release);
      const mainSha = git("rev-parse", "origin/main");
      const version =
        opts.version ??
        git(
          "describe",
          "--tags",
          "--abbrev=0",
          "--match",
          "v*",
          "origin/main",
        ).replace(/^v/, "");
      const branch = syncBranchName(opts.minor, mainSha);
      if (opts.dryRun) {
        const r = io.sh("git", [
          "merge-tree",
          "--write-tree",
          "--name-only",
          `origin/${release}`,
          "origin/main",
        ]);
        const conflicted =
          r.status === 0
            ? []
            : r.stdout.split("\n\n")[0].split("\n").slice(1).filter(Boolean);
        return {
          code: 0,
          message: [
            `would branch ${branch} from origin/${release} and merge origin/main (${version})`,
            conflicted.length
              ? `the merge conflicts in:\n${conflicted.map((f) => `  ${f}`).join("\n")}`
              : "the merge is clean",
            `would open: ${prTitle(opts.minor, version)}`,
          ].join("\n"),
        };
      }
      // A sync of this main commit already published: report its PR rather
      // than branch again.
      const open = openPr(io, release, branch);
      if (open) return { code: 0, message: `already open: ${open}`, url: open };
      const local = io.sh("git", [
        "rev-parse",
        "-q",
        "--verify",
        `refs/heads/${branch}`,
      ]);
      if (local.status === 0) {
        return {
          code: 2,
          message: `${branch} already exists here with no open PR and no sync in progress; delete it (git branch -D ${branch}) and run again`,
        };
      }
      // A branch left on origin by a sync PR that was closed unmerged would
      // reject this sync's push as a non-fast-forward, at every --finish.
      const remote = io.sh("git", [
        "ls-remote",
        "--exit-code",
        "--heads",
        "origin",
        `refs/heads/${branch}`,
      ]);
      if (remote.status === 0) {
        return {
          code: 2,
          message: `origin already has ${branch} with no open PR (its sync PR was closed unmerged); delete it (git push origin --delete ${branch}) and run again`,
        };
      }
      git(
        "checkout",
        "--quiet",
        "--no-track",
        "-b",
        branch,
        `origin/${release}`,
      );
      state = { minor: opts.minor, version, branch, mainSha, resolved: [] };
      // Not committed yet: a renumber joins the merge commit, so the sync PR
      // is one commit, a merge whose second parent is main.
      const merge = io.sh("git", ["merge", "--no-ff", "--no-commit", mainSha]);
      if (merge.status !== 0) {
        state.resolved = git("diff", "--name-only", "--diff-filter=U")
          .split("\n")
          .filter(Boolean);
        if (state.resolved.length === 0) throw new Error(merge.stderr);
        saveState();
        return {
          code: 4,
          message: `the merge conflicts; it is left in ${branch} for you to resolve:\n${state.resolved
            .map((f) => `  ${f}`)
            .join(
              "\n",
            )}\nResolve and stage them, then run: node scripts/release/sync-release-branch.mjs ${opts.minor} --finish`,
        };
      }
      // Kept until the PR is open, so a failure past here resumes with --finish.
      saveState();
    }

    const resume = `run: node scripts/release/sync-release-branch.mjs ${opts.minor} --finish`;
    if (!state.committed) {
      let renumbered = [];
      if (fs.existsSync(path.join(io.cwd, MIGRATIONS_PATH))) {
        // Against the main commit being merged, never a ref that may have moved since.
        const r = renumber(["--base", state.mainSha], io.cwd);
        if (r.code !== 0) {
          return {
            code: 1,
            message: `${r.err.join("\n")}\nThe merge is left uncommitted on ${state.branch}; fix it, then ${resume}`,
          };
        }
        renumbered = r.out.filter((l) => l.startsWith("renumbered "));
        // Staged whether or not this run moved a file: a retry after a failed
        // commit finds the earlier renumber already in the working tree.
        git("add", "-A", MIGRATIONS_PATH);
      }
      state.renumbered = [...(state.renumbered ?? []), ...renumbered];
      saveState();
      const commit = io.sh("git", [
        "commit",
        "--quiet",
        "--signoff",
        "-m",
        prTitle(opts.minor, state.version),
      ]);
      if (commit.status !== 0) {
        return {
          code: 1,
          message: `git commit failed on ${state.branch}; the merge is left staged. Fix the cause, then ${resume}:\n${commit.stderr || commit.stdout}`,
        };
      }
      state.committed = true;
      saveState();
    }
    // The commit must still be the sync's: a merge whose second parent is
    // the main commit it is named for (an amend keeps that).
    const second = io.sh("git", ["rev-parse", "-q", "--verify", "HEAD^2"]);
    if (second.status !== 0 || second.stdout.trim() !== state.mainSha) {
      return {
        code: 2,
        message: `HEAD on ${state.branch} is not a merge of main at ${state.mainSha.slice(0, 10)}; delete the branch and the state file (${statePath}) and start the sync again`,
      };
    }
    // What the gates will see: the commit against the clean merge of its
    // parents. Exit 1 from merge-tree is a conflict; its first line is
    // still the tree, with the conflict markers in it.
    const auto = io.sh("git", [
      "merge-tree",
      "--write-tree",
      "HEAD^1",
      "HEAD^2",
    ]);
    const autoTree = auto.stdout.split("\n")[0].trim();
    if (auto.status > 1 || !autoTree) {
      throw new Error(`git merge-tree HEAD^1 HEAD^2: ${auto.stderr}`);
    }
    const edited = git("diff", "--name-only", autoTree, "HEAD")
      .split("\n")
      .filter(Boolean);
    for (const [cmd, args] of io.checks ?? DEFAULT_CHECKS) {
      log(`running ${cmd} ${args.join(" ")}`);
      const r = io.sh(cmd, args);
      if (r.status !== 0) {
        return {
          code: 1,
          message: `${cmd} ${args.join(" ")} failed on ${state.branch}; ${pushHint(state.branch)}:\n${(r.stdout + r.stderr).slice(-4000)}`,
        };
      }
    }
    git("push", "--quiet", "origin", `HEAD:refs/heads/${state.branch}`);
    const url =
      openPr(io, release, state.branch) ??
      io
        .gh([
          "pr",
          "create",
          "--base",
          release,
          "--head",
          state.branch,
          "--title",
          prTitle(opts.minor, state.version),
          "--body",
          prBody({ ...state, edited, renumbered: state.renumbered ?? [] }),
        ])
        .trim();
    fs.rmSync(statePath, { force: true });
    return {
      code: 0,
      message: `${edited.length ? RESOLVED : CLEAN}: ${url}`,
      url,
    };
  } catch (e) {
    return { code: 1, message: e.message };
  }
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const cwd = process.cwd();
  const { code, message } = run(process.argv.slice(2), {
    cwd,
    sh: (cmd, args) => {
      const r = spawnSync(cmd, args, {
        cwd,
        encoding: "utf8",
        maxBuffer: 64 * 1024 * 1024,
      });
      return {
        status: r.status ?? 1,
        stdout: r.stdout ?? "",
        stderr: r.stderr ?? "",
      };
    },
    gh: (args) =>
      execFileSync("gh", args, { cwd, encoding: "utf8" }).toString(),
    log: (line) => console.error(line),
  });
  (code === 0 ? console.log : console.error)(message);
  process.exit(code);
}
