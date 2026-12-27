// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// A real repository for the train's specs: a bare origin, a seed that
// pushes PR heads to refs/pull/<n>/head, and a clone the train works in; gh
// is faked from `prs` and `runs`.

import { spawnSync } from "node:child_process";
import { mkdtempSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { defaultSh, Train } from "./train.mjs";

export function repository() {
  const root = mkdtempSync(path.join(tmpdir(), "train-drop-spec-"));
  const origin = path.join(root, "origin.git");
  const seed = path.join(root, "seed");
  const work = path.join(root, "work");
  const git = (cwd: string, ...args: string[]) => {
    const r = spawnSync("git", args, { cwd, encoding: "utf8" });
    if (r.status !== 0) throw new Error(`git ${args.join(" ")}: ${r.stderr}`);
    return r.stdout.trim();
  };
  const configure = (dir: string) => {
    for (const [k, v] of [
      ["user.email", "t@example.test"],
      ["user.name", "T"],
      ["commit.gpgsign", "false"],
    ]) {
      git(dir, "config", k, v);
    }
  };
  const prs = new Map<number, { head: string; ref: string }>();
  const runs = new Set<string>();
  git(root, "init", "-q", "--bare", "-b", "main", origin);
  git(root, "init", "-q", "-b", "main", seed);
  configure(seed);
  writeFileSync(path.join(seed, "a.txt"), "one\ntwo\nthree\n");
  writeFileSync(path.join(seed, "b.txt"), "ok\n");
  git(seed, "add", ".");
  git(seed, "commit", "-q", "-m", "base");
  git(seed, "remote", "add", "origin", origin);
  git(seed, "push", "-q", "origin", "main");
  const commitOn = (n: number, file: string, text: string, from = "main") => {
    const ref = `pr${n}`;
    if (prs.has(n)) git(seed, "checkout", "-q", ref);
    else git(seed, "checkout", "-q", "-b", ref, from);
    writeFileSync(path.join(seed, file), text);
    git(seed, "add", file);
    git(seed, "commit", "-q", "-m", `pr ${n}: ${file}`);
    git(seed, "push", "-q", "-f", "origin", `${ref}:refs/pull/${n}/head`);
    prs.set(n, { head: git(seed, "rev-parse", "HEAD"), ref });
  };
  git(root, "clone", "-q", origin, work);
  configure(work);
  const sh = (cmd: string, args: string[], opts?: { allowFail?: boolean }) => {
    const ok = (out: unknown) => ({
      status: 0,
      err: "",
      out: JSON.stringify(out),
    });
    if (cmd === "gh" && args[0] === "api") {
      if (args.some((a) => a.includes("/commits")))
        return { status: 0, err: "", out: "" };
      return ok([]);
    }
    if (cmd === "gh" && args[0] === "run") {
      const sha = args[args.indexOf("--commit") + 1];
      return ok(
        runs.has(sha)
          ? [{ headSha: sha, conclusion: "success", databaseId: 1 }]
          : [],
      );
    }
    if (cmd === "gh") {
      const n = Number(args[2]);
      const p = prs.get(n)!;
      if (args[1] === "checks") return ok([{ name: "build", bucket: "pass" }]);
      return ok({
        number: n,
        title: `PR ${n}`,
        state: "OPEN",
        headRefName: p.ref,
        headRefOid: p.head,
        baseRefName: "main",
        isCrossRepository: false,
      });
    }
    const prev = process.cwd();
    process.chdir(work);
    try {
      return defaultSh(cmd, args, opts);
    } finally {
      process.chdir(prev);
    }
  };
  const train = (branch: string, lines: string[] = []) =>
    new Train({
      sh: sh as never,
      log: (l: string) => lines.push(l),
      branch,
      dir: path.join(root, "manifests", branch.replace(/\//g, "-")),
    });
  const resolve = (file: string, text: string) => {
    writeFileSync(path.join(work, file), text);
    git(work, "add", file);
  };
  return { root, work, git, commitOn, runs, train, resolve };
}
