// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, describe, expect, it, setDefaultTimeout } from "bun:test";
import { spawnSync } from "node:child_process";
import {
  existsSync,
  mkdtempSync,
  readFileSync,
  rmSync,
  writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { CLEAN, prBody, RESOLVED, run } from "./sync-release-branch.mjs";

const dirs: string[] = [];
afterEach(() => {
  for (const d of dirs.splice(0)) rmSync(d, { recursive: true, force: true });
});

/** A bare origin with `main` (tagged v0.29.3) and `release/0.30`, and a clone to work in. */
function repository({
  conflict,
  allowMergeCommit = "true",
}: {
  conflict: boolean;
  allowMergeCommit?: string;
}) {
  const root = mkdtempSync(path.join(tmpdir(), "sync-release-branch-spec-"));
  dirs.push(root);
  const origin = path.join(root, "origin.git");
  const seed = path.join(root, "seed");
  const work = path.join(root, "work");
  const git = (cwd: string, ...args: string[]) => {
    const r = spawnSync("git", args, { cwd, encoding: "utf8" });
    if (r.status !== 0) throw new Error(`git ${args.join(" ")}: ${r.stderr}`);
    return r.stdout.trim();
  };
  const configure = (dir: string) => {
    git(dir, "config", "user.email", "t@example.test");
    git(dir, "config", "user.name", "T");
    git(dir, "config", "commit.gpgsign", "false");
  };
  git(root, "init", "-q", "--bare", "-b", "main", origin);
  git(root, "init", "-q", "-b", "main", seed);
  configure(seed);
  writeFileSync(path.join(seed, "a.txt"), "one\ntwo\nthree\n");
  git(seed, "add", ".");
  git(seed, "commit", "-q", "-m", "base");
  git(seed, "checkout", "-q", "-b", "release/0.30");
  writeFileSync(
    path.join(seed, conflict ? "a.txt" : "r.txt"),
    conflict ? "one\nRELEASE\nthree\n" : "release\n",
  );
  git(seed, "add", ".");
  git(seed, "commit", "-q", "-m", "release work");
  git(seed, "checkout", "-q", "main");
  writeFileSync(path.join(seed, "a.txt"), "one\nPATCH\nthree\n");
  git(seed, "commit", "-q", "-am", "the patch fix (#1)");
  git(seed, "tag", "v0.29.3");
  git(seed, "remote", "add", "origin", origin);
  git(seed, "push", "-q", "origin", "main", "release/0.30", "--tags");
  git(root, "clone", "-q", origin, work);
  configure(work);
  const ghCalls: string[][] = [];
  /** The PR `gh pr list` finds open from the sync branch, and whether `gh pr create` fails. */
  const gh = { open: "", createFails: false };
  const io = {
    cwd: work,
    sh: (cmd: string, args: string[]) => {
      const r = spawnSync(cmd, args, { cwd: work, encoding: "utf8" });
      return {
        status: r.status ?? 1,
        stdout: r.stdout ?? "",
        stderr: r.stderr ?? "",
      };
    },
    gh: (args: string[]) => {
      if (args[0] === "api") return `${allowMergeCommit}\n`;
      if (args[0] === "pr" && args[1] === "list") return `${gh.open}\n`;
      ghCalls.push(args);
      if (gh.createFails) throw new Error("gh: HTTP 502");
      return "https://github.com/owner/repo/pull/9\n";
    },
    checks: [["git", ["status", "--short"]]] as [string, string[]][],
  };
  const flag = (args: string[], name: string) => args[args.indexOf(name) + 1];
  return { origin, work, git, io, ghCalls, flag, gh };
}

describe("sync-release-branch", () => {
  // Many git starts per test, which a Windows runner is slow at: up to 3.2 s.
  setDefaultTimeout(30_000);

  it("merges main into a sync branch with --no-ff, pushes it and opens a PR marked clean", () => {
    const r = repository({ conflict: false });
    const result = run(["0.30"], r.io);
    expect(result.message).toContain(CLEAN);
    expect(result.code).toBe(0);

    const main = r.git(r.origin, "rev-parse", "main");
    const branch = `sync/0.30-${main.slice(0, 10)}`;
    const pushed = r.git(r.origin, "rev-parse", branch);
    // A merge commit: the release branch first, main second.
    expect(r.git(r.origin, "rev-parse", `${pushed}^2`)).toBe(main);
    expect(r.git(r.origin, "rev-parse", `${pushed}^1`)).toBe(
      r.git(r.origin, "rev-parse", "release/0.30"),
    );
    // The release branch itself is untouched; only the PR moves it.
    expect(r.ghCalls).toHaveLength(1);
    const args = r.ghCalls[0];
    expect(r.flag(args, "--base")).toBe("release/0.30");
    expect(r.flag(args, "--head")).toBe(branch);
    expect(r.flag(args, "--title")).toBe(
      "chore(release): merge main (0.29.3) into release/0.30",
    );
    expect(r.flag(args, "--body")).toContain(`**${CLEAN}.**`);
    expect(r.flag(args, "--body")).not.toContain(RESOLVED);
    expect(r.flag(args, "--body")).toContain("never a squash");
    expect(r.flag(args, "--body")).not.toContain("conflicts:");
  });

  it("keeps its state until the PR is open, so --finish resumes after a failed commit or a failed PR create", () => {
    const r = repository({ conflict: false });
    const statePath = path.join(r.work, ".git", "sync-release-branch.json");
    // The commit fails (a signing failure, say): the merge stays staged.
    r.git(r.work, "config", "commit.gpgsign", "true");
    r.git(r.work, "config", "gpg.program", "false");
    const failed = run(["0.30"], r.io);
    expect(failed.code).toBe(1);
    expect(failed.message).toContain("--finish");
    expect(existsSync(statePath)).toBe(true);
    // A fresh start is refused while that sync is in progress.
    expect(run(["0.30"], r.io).message).toContain("a sync is in progress");
    r.git(r.work, "config", "commit.gpgsign", "false");

    // The push succeeds and the PR create fails: --finish opens it.
    r.gh.createFails = true;
    expect(run(["0.30", "--finish"], r.io).code).toBe(1);
    expect(existsSync(statePath)).toBe(true);
    r.gh.createFails = false;
    const finished = run(["0.30", "--finish"], r.io);
    expect(finished.code).toBe(0);
    expect(finished.message).toContain(CLEAN);
    expect(existsSync(statePath)).toBe(false);

    // Run again for the same main commit: its open PR is reported, not recreated.
    r.gh.open = "https://github.com/owner/repo/pull/9";
    const again = run(["0.30"], r.io);
    expect(again).toMatchObject({ code: 0, url: r.gh.open });
    expect(again.message).toContain("already open");
  });

  it("carries on from a sync commit made outside the script, and names the state file at a dead end", () => {
    const r = repository({ conflict: true });
    const statePath = path.join(r.work, ".git", "sync-release-branch.json");
    expect(run(["0.30"], r.io).code).toBe(4);
    // Resolved and committed by hand: --finish finds no merge in progress.
    writeFileSync(path.join(r.work, "a.txt"), "one\nRELEASE\nPATCH\nthree\n");
    r.git(r.work, "add", "a.txt");
    r.git(r.work, "commit", "-q", "--no-edit");
    const finished = run(["0.30", "--finish"], r.io);
    expect(finished.code).toBe(0);
    expect(finished.message).toContain(RESOLVED);
    expect(existsSync(statePath)).toBe(false);

    // A commit that is not the sync's still stops, and says how to start over.
    const s = repository({ conflict: true });
    expect(run(["0.30"], s.io).code).toBe(4);
    s.git(s.work, "merge", "--abort");
    const stuck = run(["0.30", "--finish"], s.io);
    expect(stuck.code).toBe(2);
    expect(stuck.message).toContain(
      path.join(s.work, ".git", "sync-release-branch.json"),
    );
  });

  it("refuses a fresh start while origin keeps the branch of a closed sync PR", () => {
    const r = repository({ conflict: false });
    expect(run(["0.30"], r.io).code).toBe(0);
    // The PR was closed unmerged; the local branch is gone, origin's is not.
    const branch = r.git(r.work, "branch", "--show-current");
    r.git(r.work, "checkout", "-q", "main");
    r.git(r.work, "branch", "-D", branch);
    const again = run(["0.30"], r.io);
    expect(again.code).toBe(2);
    expect(again.message).toContain(`git push origin --delete ${branch}`);
  });

  it("--dry-run reports the conflict and changes nothing", () => {
    const r = repository({ conflict: true });
    const result = run(["0.30", "--dry-run"], r.io);
    expect(result.code).toBe(0);
    expect(result.message).toContain("the merge conflicts in:\n  a.txt");
    expect(r.git(r.work, "branch", "--show-current")).toBe("main");
    expect(r.ghCalls).toHaveLength(0);
  });

  it("stops on a conflict, leaves it for an agent, and --finish opens a PR listing the resolved files for review", () => {
    const r = repository({ conflict: true });
    const stopped = run(["0.30"], r.io);
    expect(stopped.code).toBe(4);
    expect(stopped.message).toContain("  a.txt");
    expect(r.git(r.work, "diff", "--name-only", "--diff-filter=U")).toBe(
      "a.txt",
    );
    expect(r.ghCalls).toHaveLength(0);

    // Finishing before the conflict is resolved is refused.
    expect(run(["0.30", "--finish"], r.io).code).toBe(4);
    // So is finishing when HEAD is not the sync branch.
    const statePath = path.join(r.work, ".git", "sync-release-branch.json");
    const state = JSON.parse(readFileSync(statePath, "utf8"));
    writeFileSync(
      statePath,
      JSON.stringify({ ...state, branch: "sync/other" }),
    );
    const elsewhere = run(["0.30", "--finish"], r.io);
    expect(elsewhere.code).toBe(2);
    expect(elsewhere.message).toContain(
      `the sync in progress is on sync/other, but HEAD is ${state.branch}`,
    );
    // And finishing a merge of another main commit than the sync's.
    writeFileSync(
      statePath,
      JSON.stringify({ ...state, mainSha: "0".repeat(40) }),
    );
    const otherMain = run(["0.30", "--finish"], r.io);
    expect(otherMain.code).toBe(2);
    expect(otherMain.message).toContain(
      "the merge in progress is not of main at 0000000000",
    );
    writeFileSync(statePath, JSON.stringify(state));

    writeFileSync(path.join(r.work, "a.txt"), "one\nPATCH\nRELEASE\nthree\n");
    r.git(r.work, "add", "a.txt");
    // A staged edit to a file that did not conflict is listed too.
    writeFileSync(path.join(r.work, "extra.txt"), "slipped in\n");
    r.git(r.work, "add", "extra.txt");
    const finished = run(["0.30", "--finish"], r.io);
    expect(finished.message).toContain(RESOLVED);
    expect(finished.code).toBe(0);

    const main = r.git(r.origin, "rev-parse", "main");
    const pushed = r.git(
      r.origin,
      "rev-parse",
      `sync/0.30-${main.slice(0, 10)}`,
    );
    expect(r.git(r.origin, "rev-parse", `${pushed}^2`)).toBe(main);
    const body = r.flag(r.ghCalls[0], "--body");
    expect(body).toContain(`**${RESOLVED}.**`);
    expect(body).toContain("conflicts: `a.txt`");
    expect(body).toContain("edited: `a.txt`, `extra.txt`");
    // One commit of its own: the merge, its first parent the release branch.
    expect(r.git(r.origin, "rev-parse", `${pushed}^1`)).toBe(
      r.git(r.origin, "rev-parse", "release/0.30"),
    );
    expect(body).not.toContain(CLEAN);
  });

  it("marks a body clean only when the commit is the clean merge: a renumber needs a review", () => {
    const args = {
      minor: "0.30",
      version: "0.29.3",
      mainSha: "abcdef0123456789",
      resolved: [],
    };
    const clean = prBody({ ...args, edited: [], renumbered: [] });
    expect(clean).toContain(`**${CLEAN}.**`);
    const renumbered = prBody({
      ...args,
      edited: ["packages/server/src/storage/migrations/0035_x.ts"],
      renumbered: ["renumbered 0034_x -> 0035_x"],
    });
    expect(renumbered).not.toContain(CLEAN);
    expect(renumbered).toContain(`**${RESOLVED}.**`);
    expect(renumbered).toContain(
      "edited: `packages/server/src/storage/migrations/0035_x.ts`",
    );
    expect(renumbered).not.toContain("conflicts:");
  });

  it("refuses loudly when the repository does not allow merge commits", () => {
    const r = repository({ conflict: false, allowMergeCommit: "false" });
    const result = run(["0.30"], r.io);
    expect(result.code).toBe(1);
    expect(result.message).toContain("allow_merge_commit");
    expect(r.git(r.work, "branch", "--show-current")).toBe("main");
    expect(r.ghCalls).toHaveLength(0);
  });

  it("refuses a malformed command line and a dirty tree", () => {
    const r = repository({ conflict: false });
    expect(run([], r.io).code).toBe(2);
    expect(run(["0.30", "--version", "x"], r.io).code).toBe(2);
    writeFileSync(path.join(r.work, "a.txt"), "dirty\n");
    expect(run(["0.30"], r.io).message).toBe("the working tree is not clean");
  });
});
