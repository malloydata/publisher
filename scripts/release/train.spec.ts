// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { spawnSync } from "node:child_process";
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import {
  assertTree,
  costsOf,
  defaultSh,
  endsWithSkipCi,
  headMessage,
  isGreen,
  mergeBody,
  mergePlan,
  moved,
  normalizeDiff,
  osOf,
  parsePrs,
  renderMarkdown,
  stepMessage,
  Train,
  wrapMessage,
} from "./train.mjs";

const step = (n: number, over = {}) => ({
  step: n,
  pr: 100 + n,
  title: `PR ${n}`,
  headRef: `feat/${n}`,
  baseRef: "main",
  crossRepository: false,
  prHead: `head${n}`.padEnd(40, "0"),
  commit: `commit${n}`.padEnd(40, "0"),
  tree: `tree${n}`.padEnd(40, "0"),
  resolved: false,
  ...over,
});

const manifest = (n = 3) => ({
  version: 1,
  branch: "train/0.28.0",
  base: { ref: "origin/main", sha: "b".repeat(40), tree: "base-tree" },
  status: "built",
  steps: Array.from({ length: n }, (_, i) => step(i + 1)),
  head: "h".repeat(40),
  headTree: step(n).tree,
});

describe("messages", () => {
  it("ends every step commit and wrap commit with [skip ci]", () => {
    const s = { ...step(1), branch: "train/x", total: 2 };
    expect(endsWithSkipCi(stepMessage(s))).toBe(true);
    expect(endsWithSkipCi(wrapMessage(s))).toBe(true);
  });

  it("leaves [skip ci] off the train's head, so its PR runs CI", () => {
    const m = manifest(2);
    expect(headMessage(m)).not.toContain("[skip ci]");
  });

  it("puts [skip ci] on every squash merge but the last", () => {
    const bodies = [1, 2, 3].map((n) =>
      mergeBody({ branch: "train/x", step: n, total: 3, tree: "t" }),
    );
    expect(bodies.map(endsWithSkipCi)).toEqual([true, true, false]);
    expect(bodies[2]).not.toContain("[skip ci]");
  });
});

describe("parsePrs", () => {
  it("keeps the order given", () => {
    expect(parsePrs("#12, 9,30")).toEqual([12, 9, 30]);
  });
  it("refuses a repeat, a non-number and nothing", () => {
    expect(() => parsePrs("1,2,1")).toThrow("twice");
    expect(() => parsePrs("1,x")).toThrow("not a PR");
    expect(() => parsePrs("")).toThrow("no PR");
  });
});

describe("mergePlan", () => {
  const plan = mergePlan(manifest(3));

  it("checks main's tree before and after every step, then the train's head", () => {
    const checks = plan.filter((a) => a.check).map((a) => [a.what, a.tree]);
    expect(checks).toEqual([
      ["before step 1", "base-tree"],
      ["after step 1", step(1).tree],
      ["before step 2", step(1).tree],
      ["after step 2", step(2).tree],
      ["before step 3", step(2).tree],
      ["after step 3", step(3).tree],
      ["the train's head", step(3).tree],
    ]);
  });

  it("ends by dispatching main's gates", () => {
    expect(plan[plan.length - 1].run).toEqual([
      "gh",
      "workflow",
      "run",
      "release-gates.yml",
      "--ref",
      "main",
    ]);
  });

  it("merges in order, each at the commit it pushed, and never pushes main", () => {
    const merges = plan.filter(
      (a) => a.run?.[1] === "pr" && a.run[2] === "merge",
    );
    expect(merges.map((a) => a.run![3])).toEqual(["101", "102", "103"]);
    for (const [i, a] of merges.entries()) {
      expect(a.run).toContain("--squash");
      expect(a.run).toContain("--admin");
      expect(a.run![a.run!.indexOf("--match-head-commit") + 1]).toBe(
        `$WRAP_${i + 1}`,
      );
    }
    const pushes = plan.filter((a) => a.run?.[1] === "push");
    expect(pushes.map((a) => a.run![3])).toEqual([
      "$WRAP_1:refs/heads/feat/1",
      "$WRAP_2:refs/heads/feat/2",
      "$WRAP_3:refs/heads/feat/3",
    ]);
    for (const a of plan.filter((a) => a.run)) {
      expect(a.run).not.toContain("--force");
      expect(a.run!.join(" ")).not.toMatch(/refs\/heads\/main\b/);
    }
  });

  it("wraps each step's tree on main's head and the train commit", () => {
    const wrap = plan.find((a) => a.capture === "WRAP_2")!;
    expect(wrap.run!.slice(0, 7)).toEqual([
      "git",
      "commit-tree",
      step(2).tree,
      "-p",
      "$MAIN_HEAD",
      "-p",
      step(2).commit,
    ]);
  });
});

describe("merge --execute against a fake git and gh", () => {
  function fake(
    m: ReturnType<typeof manifest>,
    { wrongAt = 0, failOnce = 0 } = {},
  ) {
    let mainTree = m.base.tree;
    const heads = new Map<number, string>();
    const calls: string[] = [];
    const sh = (cmd: string, args: string[]) => {
      calls.push(`${cmd} ${args.join(" ")}`);
      const ok = (out = "") => ({ status: 0, out, err: "" });
      if (
        cmd === "git" &&
        args[0] === "rev-parse" &&
        args[1].endsWith("^{tree}")
      )
        return ok(mainTree);
      if (cmd === "git" && args[0] === "rev-parse") return ok("mainhead");
      if (cmd === "git" && args[0] === "commit-tree")
        return ok(`wrap-${args[1]}`);
      if (cmd === "git" && args[0] === "push") {
        const [sha, ref] = args[2].split(":refs/heads/");
        const s = m.steps.find((x) => x.headRef === ref)!;
        heads.set(s.pr, sha);
        return ok();
      }
      if (cmd === "gh" && args[0] === "pr" && args[1] === "view") {
        const n = Number(args[2]);
        const s = m.steps.find((x) => x.pr === n)!;
        return ok(
          JSON.stringify({
            state: "OPEN",
            headRefOid: heads.get(n) ?? s.prHead,
          }),
        );
      }
      if (cmd === "gh" && args[0] === "run") {
        return ok(
          JSON.stringify([
            { headSha: m.head, conclusion: "success", databaseId: 1 },
          ]),
        );
      }
      if (cmd === "gh" && args[1] === "merge") {
        const s = m.steps.find((x) => x.pr === Number(args[2]))!;
        if (s.step === failOnce) {
          failOnce = 0;
          return { status: 1, out: "", err: "not mergeable" };
        }
        mainTree = s.step === wrongAt ? "someone-else" : s.tree;
        return ok();
      }
      return ok();
    };
    return { sh, calls };
  }

  const train = (m: ReturnType<typeof manifest>, sh: unknown, dir: string) => {
    const t = new Train({
      sh: sh as never,
      log: () => {},
      branch: m.branch,
      dir,
      sleep: async () => {},
    });
    t.load = () => structuredClone(m);
    return t;
  };

  it("merges every step and ends on the train's tree", async () => {
    const m = manifest(3);
    const { sh, calls } = fake(m);
    expect(
      (await train(m, sh, "/nonexistent").merge({ execute: true })).status,
    ).toBe("merged");
    expect(calls.filter((c) => c.startsWith("gh pr merge")).length).toBe(3);
    expect(calls.find((c) => c.startsWith("gh pr merge 101"))).toContain(
      "--match-head-commit wrap-",
    );
  });

  it("retries a merge GitHub is not ready for", async () => {
    const m = manifest(2);
    const { sh, calls } = fake(m, { failOnce: 1 });
    expect(
      (await train(m, sh, "/nonexistent").merge({ execute: true })).status,
    ).toBe("merged");
    expect(calls.filter((c) => c.startsWith("gh pr merge 101")).length).toBe(2);
  });

  it("stops at the first step whose tree does not match", async () => {
    const m = manifest(3);
    const { sh, calls } = fake(m, { wrongAt: 2 });
    await expect(
      train(m, sh, "/nonexistent").merge({ execute: true }),
    ).rejects.toThrow("after step 2");
    expect(calls.filter((c) => c.startsWith("gh pr merge")).length).toBe(2);
  });

  it("merges nothing when the head is not green", async () => {
    const m = manifest(2);
    const { sh: base, calls } = fake(m);
    const sh = (cmd: string, args: string[]) =>
      cmd === "gh" && args[0] === "run"
        ? { status: 0, out: "[]", err: "" }
        : base(cmd, args);
    await expect(
      train(m, sh, "/nonexistent").merge({ execute: true }),
    ).rejects.toThrow("no passing");
    expect(
      calls.some(
        (c) => c.startsWith("gh pr merge") || c.startsWith("git push"),
      ),
    ).toBe(false);
  });

  it("runs nothing on a dry run", async () => {
    const m = manifest(2);
    const calls: string[] = [];
    const sh = (cmd: string, args: string[]) => {
      calls.push(cmd);
      return { status: 0, out: "", err: "" };
    };
    const lines: string[] = [];
    const t = new Train({
      sh: sh as never,
      log: (l: string) => lines.push(l),
      branch: m.branch,
      dir: "/x",
    });
    t.load = () => structuredClone(m);
    await t.merge({ execute: false });
    expect(calls).toEqual([]);
    expect(lines.join("\n")).toContain(
      "gh pr merge 102 --squash --admin --match-head-commit $WRAP_2",
    );
  });
});

describe("small parts", () => {
  it("assertTree", () => {
    expect(() => assertTree("a", "a", "x")).not.toThrow();
    expect(() => assertTree("a", "b", "x")).toThrow("x: tree a, expected b");
    expect(() => assertTree("", "b", "x")).toThrow();
  });

  it("moved", () => {
    const steps = [step(1), step(2), step(3)];
    const current = new Map([
      [101, { state: "OPEN", headRefOid: step(1).prHead }],
      [102, { state: "OPEN", headRefOid: "f".repeat(40) }],
    ]);
    expect(
      moved(steps, current).map((s) => [s.pr, s.why.split(" ")[0]]),
    ).toEqual([
      [102, "head"],
      [103, "could"],
    ]);
  });

  it("isGreen needs a success on the head from every workflow", () => {
    const ok = { headSha: "h", conclusion: "success" };
    expect(
      isGreen({ "build.yml": [ok], "release-gates.yml": [ok] }, "h").green,
    ).toBe(true);
    expect(
      isGreen(
        { "build.yml": [ok], "release-gates.yml": [{ ...ok, headSha: "old" }] },
        "h",
      ).missing,
    ).toEqual(["release-gates.yml"]);
  });

  it("costsOf sums whole minutes per job by OS", () => {
    const job = (labels: string[], secs: number) => ({
      labels,
      started_at: "2026-12-19T00:00:00Z",
      completed_at: new Date(
        Date.parse("2026-12-19T00:00:00Z") + secs * 1000,
      ).toISOString(),
    });
    expect(
      costsOf([
        job(["ubuntu-latest"], 61),
        job(["ubuntu-latest"], 30),
        job(["macos-14"], 600),
        job(["windows-latest"], 120),
        job(["credible-ubuntu-24.04"], 60),
        { labels: ["ubuntu-latest"], started_at: null, completed_at: null },
      ]),
    ).toEqual({
      Linux: { jobs: 2, minutes: 3 },
      macOS: { jobs: 1, minutes: 10 },
      Windows: { jobs: 1, minutes: 2 },
      "Linux (self-hosted)": { jobs: 1, minutes: 1 },
    });
    expect(osOf([])).toBe("Linux");
  });

  it("normalizeDiff drops what differs between two places", () => {
    expect(normalizeDiff("index 1..2\n@@ -3,4 +5,6 @@ fn\n-a\n+b")).toBe(
      "@@\n-a\n+b",
    );
  });

  it("renderMarkdown lists every step", () => {
    const md = renderMarkdown({
      ...manifest(2),
      costs: [{ runs: ["7"], byOs: { Linux: { jobs: 1, minutes: 2 } } }],
    });
    expect(md).toContain("| 1 | #101 PR 1 |");
    expect(md).toContain("| 2 | #102 PR 2 |");
    expect(md).toContain("| 7 | Linux | 1 | 2 |");
  });
});

// build, a conflict, resume and interdiff on a real repository whose `origin`
// is a local bare repository with refs/pull/<n>/head, and a fake gh.
describe("build on a real repository", () => {
  let root: string;
  let work: string;
  const git = (cwd: string, ...args: string[]) => {
    const r = spawnSync("git", args, { cwd, encoding: "utf8" });
    if (r.status !== 0) throw new Error(`git ${args.join(" ")}: ${r.stderr}`);
    return r.stdout.trim();
  };
  const prs = new Map<number, { title: string; head: string; ref: string }>();

  beforeAll(() => {
    root = mkdtempSync(path.join(tmpdir(), "train-spec-"));
    const origin = path.join(root, "origin.git");
    const seed = path.join(root, "seed");
    git(root, "init", "-q", "--bare", "-b", "main", origin);
    git(root, "init", "-q", "-b", "main", seed);
    for (const [k, v] of [
      ["user.email", "t@example.test"],
      ["user.name", "T"],
      ["commit.gpgsign", "false"],
    ]) {
      git(seed, "config", k, v);
    }
    writeFileSync(path.join(seed, "a.txt"), "one\n");
    writeFileSync(path.join(seed, "b.txt"), "one\n");
    git(seed, "add", ".");
    git(seed, "commit", "-q", "-m", "base");
    git(seed, "remote", "add", "origin", origin);
    git(seed, "push", "-q", "origin", "main");
    const branch = (n: number, file: string, text: string) => {
      git(seed, "checkout", "-q", "-b", `pr${n}`, "main");
      writeFileSync(path.join(seed, file), text);
      git(seed, "commit", "-q", "-am", `pr ${n}`);
      git(seed, "push", "-q", "origin", `pr${n}:refs/pull/${n}/head`);
      prs.set(n, {
        title: `PR ${n}`,
        head: git(seed, "rev-parse", "HEAD"),
        ref: `pr${n}`,
      });
    };
    branch(1, "a.txt", "one\nfrom 1\n");
    branch(2, "b.txt", "two\n");
    branch(3, "a.txt", "one\nfrom 3\n"); // conflicts with 1
    work = path.join(root, "work");
    git(root, "clone", "-q", origin, work);
    for (const [k, v] of [
      ["user.email", "t@example.test"],
      ["user.name", "T"],
      ["commit.gpgsign", "false"],
    ]) {
      git(work, "config", k, v);
    }
  });
  afterAll(() => rmSync(root, { recursive: true, force: true }));

  const sh = (cmd: string, args: string[], opts?: { allowFail?: boolean }) => {
    if (cmd === "gh") {
      const p = prs.get(Number(args[2]))!;
      return {
        status: 0,
        err: "",
        out: JSON.stringify({
          number: Number(args[2]),
          title: p.title,
          state: "OPEN",
          headRefName: p.ref,
          headRefOid: p.head,
          baseRefName: "main",
          isCrossRepository: false,
        }),
      };
    }
    const prev = process.cwd();
    process.chdir(work);
    try {
      return defaultSh(cmd, args, opts);
    } finally {
      process.chdir(prev);
    }
  };

  it("builds, stops on a conflict, resumes, and records every tree", () => {
    const dir = path.join(root, "manifest");
    const t = new Train({
      sh: sh as never,
      log: () => {},
      branch: "train/test",
      dir,
    });
    const r = t.build({ base: "origin/main", prs: [1, 2, 3] });
    expect(r).toMatchObject({ status: "conflict", step: 3, files: ["a.txt"] });
    expect(
      t.load().steps.filter((s: { commit: string }) => s.commit).length,
    ).toBe(2);

    writeFileSync(path.join(work, "a.txt"), "one\nfrom 1\nfrom 3, resolved\n");
    git(work, "add", "a.txt");
    git(work, "commit", "-q", "--no-edit");
    expect(t.resume().status).toBe("built");

    const m = JSON.parse(readFileSync(path.join(dir, "MANIFEST.json"), "utf8"));
    expect(m.status).toBe("built");
    expect(m.steps.map((s: { resolved: boolean }) => s.resolved)).toEqual([
      false,
      false,
      true,
    ]);
    for (const s of m.steps) {
      expect(git(work, "rev-parse", `${s.commit}^{tree}`)).toBe(s.tree);
      expect(git(work, "rev-parse", `${s.commit}^2`)).toBe(s.prHead);
      expect(
        endsWithSkipCi(git(work, "log", "-1", "--format=%B", s.commit)),
      ).toBe(true);
    }
    expect(m.headTree).toBe(m.steps[2].tree);
    expect(git(work, "log", "-1", "--format=%B", m.head)).not.toContain(
      "[skip ci]",
    );
    expect(readFileSync(path.join(dir, "MANIFEST.md"), "utf8")).toContain(
      "| 3 | #3 PR 3 |",
    );

    // What merge does with each step: a commit of the step's tree on main's
    // head and the train commit squashes onto main as exactly that tree.
    git(work, "checkout", "-q", "-B", "sim", "origin/main");
    for (const s of m.steps) {
      const head = git(work, "rev-parse", "HEAD");
      const wrap = git(
        work,
        "commit-tree",
        s.tree,
        "-p",
        head,
        "-p",
        s.commit,
        "-m",
        "w",
      );
      expect(git(work, "merge-base", "--is-ancestor", s.prHead, wrap)).toBe("");
      git(work, "merge", "-q", "--squash", wrap);
      git(work, "commit", "-q", "-m", `squash ${s.pr}`);
      expect(git(work, "rev-parse", "HEAD^{tree}")).toBe(s.tree);
    }
    git(work, "checkout", "-q", "train/test");

    expect(t.interdiff(2)).toBe("");
    expect(t.interdiff(3)).toContain("++from 3, resolved");
  });

  it("refuses a branch outside train/", () => {
    const t = new Train({
      sh: sh as never,
      log: () => {},
      branch: "main",
      dir: path.join(root, "m2"),
    });
    expect(() => t.build({ base: "origin/main", prs: [1] })).toThrow("train/");
  });
});
