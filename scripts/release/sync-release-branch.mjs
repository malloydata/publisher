#!/usr/bin/env node
// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Merge `main` into `release/<minor>` after a patch release, through a PR.
//
//   node scripts/release/sync-release-branch.mjs <minor> [--version <x.y.z>] [--dry-run]
//   node scripts/release/sync-release-branch.mjs <minor> --finish
//
// The patch agent's last ledger step (`sync-release-branch`), once the patch
// is confirmed. It fetches, branches `sync/<minor>-<main's sha10>` from
// `origin/release/<minor>`, and merges `origin/main` into it with
// `git merge --no-ff` (never a rebase). On a clean merge it runs
// renumber-migrations.mjs with `--base origin/main` (committing any renumber),
// then `bun run test:drift` and `bun run typecheck`, pushes with an explicit
// refspec, and opens a PR into `release/<minor>` titled
// `chore(release): merge main (<version>) into release/<minor>`, its body
// marked "clean merge, no review needed".
//
// On a conflict it stops (exit 4) and leaves the conflicted merge in the
// working tree. The agent resolves it, stages the files, and runs `--finish`,
// which commits the merge and goes on as above; that PR's body lists the
// resolved files, marked "independent review of the resolutions required".
//
// `--version` defaults to the newest `v*` tag on `origin/main`. `--dry-run`
// reports whether the merge is clean (`git merge-tree`) and changes nothing.
// The working tree must be clean to start.

import { execFileSync, spawnSync } from "node:child_process";
import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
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

export function prBody({ minor, version, mainSha, resolved, renumbered }) {
  const lines = [
    `Merges \`main\` at \`${mainSha.slice(0, 10)}\` (${version}) into \`release/${minor}\`, with \`git merge --no-ff\`.`,
    "",
  ];
  if (resolved.length === 0) {
    lines.push(`**${CLEAN}.**`);
  } else {
    lines.push(
      `**${RESOLVED}.** The merge conflicted; these files were resolved by hand:`,
      "",
      ...resolved.map((f) => `- \`${f}\``),
    );
  }
  if (renumbered.length > 0) {
    lines.push(
      "",
      "Migrations renumbered after the merge (`renumber-migrations.mjs --base origin/main`):",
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

  try {
    let state;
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
      const unmerged = git("diff", "--name-only", "--diff-filter=U");
      if (unmerged) {
        return {
          code: 4,
          message: `still conflicted:\n${unmerged}\nResolve and stage them, then run --finish again.`,
        };
      }
      git("commit", "--no-edit", "--signoff");
      fs.rmSync(statePath);
    } else {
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
      const branch = `sync/${opts.minor}-${mainSha.slice(0, 10)}`;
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
      git("checkout", "--quiet", "-b", branch, `origin/${release}`);
      state = { minor: opts.minor, version, branch, mainSha, resolved: [] };
      const merge = io.sh("git", [
        "merge",
        "--no-ff",
        "--signoff",
        "-m",
        prTitle(opts.minor, version),
        "origin/main",
      ]);
      if (merge.status !== 0) {
        state.resolved = git("diff", "--name-only", "--diff-filter=U")
          .split("\n")
          .filter(Boolean);
        if (state.resolved.length === 0) throw new Error(merge.stderr);
        fs.writeFileSync(statePath, JSON.stringify(state, null, 2));
        return {
          code: 4,
          message: `the merge conflicts; it is left in ${branch} for you to resolve:\n${state.resolved
            .map((f) => `  ${f}`)
            .join(
              "\n",
            )}\nResolve and stage them, then run: node scripts/release/sync-release-branch.mjs ${opts.minor} --finish`,
        };
      }
    }

    let renumbered = [];
    if (fs.existsSync(path.join(io.cwd, MIGRATIONS_PATH))) {
      const r = renumber(["--base", "origin/main"], io.cwd);
      if (r.code !== 0) {
        return { code: 1, message: r.err.join("\n") };
      }
      renumbered = r.out.filter((l) => l.startsWith("renumbered "));
      if (renumbered.length > 0) {
        git("add", "-A", MIGRATIONS_PATH);
        git(
          "commit",
          "--quiet",
          "--signoff",
          "-m",
          "chore(release): renumber migrations after merging main",
        );
      }
    }
    for (const [cmd, args] of io.checks ?? DEFAULT_CHECKS) {
      log(`running ${cmd} ${args.join(" ")}`);
      const r = io.sh(cmd, args);
      if (r.status !== 0) {
        return {
          code: 1,
          message: `${cmd} ${args.join(" ")} failed on ${state.branch}; fix it there and push, or stop:\n${(r.stdout + r.stderr).slice(-4000)}`,
        };
      }
    }
    git("push", "--quiet", "origin", `HEAD:refs/heads/${state.branch}`);
    const url = io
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
        prBody({ ...state, renumbered }),
      ])
      .trim();
    return {
      code: 0,
      message: `${state.resolved.length ? RESOLVED : CLEAN}: ${url}`,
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
