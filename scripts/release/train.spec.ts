// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { spawnSync } from "node:child_process";
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import {
  assertTree,
  boardingOrder,
  boardMessage,
  checksGreen,
  costsOf,
  defaultSh,
  HOLD_LINE,
  holdRefusal,
  collectTrailers,
  conflictStages,
  endsWithSkipCi,
  headMessage,
  isBoarded,
  isGreen,
  acceptedGates,
  mergeBody,
  replayMessage,
  mergePlan,
  moved,
  normalizeDiff,
  osOf,
  parseMergeTree,
  parseNameStatus,
  parsePrs,
  renderMarkdown,
  rerereResolved,
  resolutionSteps,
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
  trailers: [],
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

describe("collectTrailers", () => {
  it("keeps sign-offs and co-authors in first-seen order, once each, ignoring case", () => {
    const got = collectTrailers([
      "fix: a\n\nbody\n\nSigned-off-by: A <a@x.io>\nCo-authored-by: B <b@x.io>",
      "fix: b\n\nsigned-off-by: a <A@x.io>\nSigned-off-by: C <c@x.io>\nReviewed-by: D <d@x.io>",
      "fix: c\n\nCo-Authored-By: B <b@x.io>",
    ]);
    expect(got).toEqual([
      "Signed-off-by: A <a@x.io>",
      "Co-authored-by: B <b@x.io>",
      "Signed-off-by: C <c@x.io>",
    ]);
  });
  it("drops a trailer carrying a CI-skip marker", () => {
    expect(
      collectTrailers([
        "x\n\nCo-authored-by: B [skip ci] <b@x.io>\nSigned-off-by: A <a@x.io>",
      ]),
    ).toEqual(["Signed-off-by: A <a@x.io>"]);
  });
  it("is empty when no commit has one", () => {
    expect(collectTrailers(["fix: a\n\nSigned-off-by in prose"])).toEqual([]);
    expect(collectTrailers([])).toEqual([]);
  });
  it("lands them after the body and the [skip ci] line, in merge and replay", () => {
    const trailers = [
      "Signed-off-by: A <a@x.io>",
      "Co-authored-by: B <b@x.io>",
    ];
    const body = mergeBody({
      branch: "train/x",
      step: 1,
      total: 2,
      tree: "t",
      trailers,
    });
    expect(body.split("\n").slice(-4)).toEqual(["[skip ci]", "", ...trailers]);
    const last = mergeBody({
      branch: "train/x",
      step: 2,
      total: 2,
      tree: "t",
      trailers,
    });
    expect(last).not.toContain("[skip ci]");
    expect(last.endsWith(trailers.join("\n"))).toBe(true);
    expect(
      replayMessage({
        branch: "b",
        step: 1,
        total: 1,
        pr: 5,
        title: "t",
        prHead: "h",
        trailers,
      }),
    ).toMatch(/\[skip ci\]\n\nSigned-off-by: A <a@x.io>\nCo-authored-by: B/);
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
  const nextRelease = (labels: string[]) => ({
    number: 9,
    body: "<!-- publisher-release-preview -->\nbody",
    labels: labels.map((name) => ({ name })),
  });
  function fake(
    m: ReturnType<typeof manifest>,
    {
      wrongAt = 0,
      failOnce = 0,
      issues = [nextRelease(["release-preview", "hold-release"])] as unknown[],
    } = {},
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
      if (cmd === "gh" && args[0] === "api") return ok(JSON.stringify(issues));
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

  it("refuses to start without hold-release on the Next release issue", async () => {
    for (const issues of [[nextRelease(["release-preview"])], []]) {
      const m = manifest(2);
      const { sh, calls } = fake(m, { issues });
      await expect(
        train(m, sh, "/nonexistent").merge({ execute: true }),
      ).rejects.toThrow(
        issues.length ? "hold-release" : "no open Next release",
      );
      expect(calls.filter((c) => c.startsWith("gh api"))).toEqual([
        "gh api repos/{owner}/{repo}/issues?state=open&labels=release-preview&per_page=10",
      ]);
      expect(
        calls.some(
          (c) =>
            c.startsWith("gh pr") ||
            c.startsWith("git push") ||
            c.startsWith("gh run"),
        ),
      ).toBe(false);
    }
  });

  it("refuses when the Next release issue cannot be read", async () => {
    const m = manifest(2);
    const { sh: base, calls } = fake(m);
    const sh = (cmd: string, args: string[]) =>
      cmd === "gh" && args[0] === "api"
        ? { status: 1, out: "", err: "HTTP 401" }
        : base(cmd, args);
    await expect(
      train(m, sh, "/nonexistent").merge({ execute: true }),
    ).rejects.toThrow("cannot read the Next release issue");
    expect(calls.some((c) => c.startsWith("gh pr merge"))).toBe(false);
  });

  it("holdRefusal says how to set the label", () => {
    const why = holdRefusal(nextRelease(["release-preview"]))!;
    expect(why).toContain("preview.mjs hold");
    expect(why).toContain("gh issue edit 9 --add-label hold-release");
    expect(holdRefusal(nextRelease(["hold-release"]))).toBeNull();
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
    expect(lines).toContain(HOLD_LINE);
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

  it("acceptedGates waives only the macOS/Windows gate's jobs", () => {
    const job = (
      name: string,
      status = "completed",
      conclusion = "success",
    ) => ({
      name,
      status,
      conclusion,
    });
    const run = (jobs: object[], headSha = "h") => ({
      headSha,
      workflowName: "Release gates",
      jobs,
    });
    const base = [
      job("Reuse a passing run of this tree"),
      job("Gate (upgrade) / upgrade test"),
      job("Gate (main thread) / main-thread regression"),
    ];
    const mac = job(
      "Gate (macOS, Windows) / Platform: (macos-latest) server (2/2)",
      "in_progress",
      null as unknown as string,
    );
    const win = job(
      "Gate (macOS, Windows) / Platform: (windows-latest) server (1/4)",
      "completed",
      "failure",
    );
    expect(acceptedGates(run([...base, mac, win]), "h").accepted).toBe(true);
    // the bookkeeping jobs that wait on it are waived with it
    expect(
      acceptedGates(
        run([
          ...base,
          win,
          job("Mark the gates", "queued", ""),
          job("Next release issue", "queued", ""),
        ]),
        "h",
      ).accepted,
    ).toBe(true);
    // another gate still running or failed is not waived
    expect(
      acceptedGates(
        run([
          base[0],
          job("Gate (upgrade) / upgrade test", "in_progress", ""),
          mac,
        ]),
        "h",
      ).accepted,
    ).toBe(false);
    expect(
      acceptedGates(
        run([
          base[0],
          base[1],
          job(
            "Gate (main thread) / main-thread regression",
            "completed",
            "failure",
          ),
        ]),
        "h",
      ).why,
    ).toEqual([
      "Gate (main thread) / main-thread regression: completed failure",
    ]);
    // the wrong commit, the wrong workflow, or nothing but the waived gate
    expect(acceptedGates(run(base, "other"), "h").accepted).toBe(false);
    expect(
      acceptedGates({ ...run(base), workflowName: "build" }, "h").accepted,
    ).toBe(false);
    expect(acceptedGates(run([mac]), "h").accepted).toBe(false);
    // a run caught before a gate started lists none of its jobs
    expect(acceptedGates(run([base[0], mac]), "h").why).toEqual([
      expect.stringContaining("upgrade"),
      expect.stringContaining("main thread"),
    ]);
    expect(acceptedGates(run([base[0], base[1], mac]), "h").accepted).toBe(
      false,
    );
    // a gate the reuse step skipped shows its skipped call
    expect(
      acceptedGates(
        run([base[0], job("Gate (upgrade)", "completed", "skipped"), base[2]]),
        "h",
      ).accepted,
    ).toBe(true);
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
    if (cmd === "gh" && args[0] === "api") {
      return {
        status: 0,
        err: "",
        out: JSON.stringify("fix\n\nSigned-off-by: T <t@example.test>"),
      };
    }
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
      expect(s.trailers).toEqual(["Signed-off-by: T <t@example.test>"]);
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

describe("the incremental train: pure parts", () => {
  it("boardMessage carries [skip ci] in its subject and the PR as trailers", () => {
    const msg = boardMessage({
      branch: "train/x",
      pr: 7,
      title: "T",
      sha: "a".repeat(40),
    });
    expect(msg.split("\n")[0]).toBe("train(train/x): board #7 T [skip ci]");
    expect(msg).toContain(`Train-PR: 7\nTrain-PR-Head: ${"a".repeat(40)}`);
    expect(
      boardMessage({ branch: "b", pr: 7, title: "T", sha: "s", delta: true }),
    ).toContain("delta");
  });

  it("checksGreen wants every check passed or skipped, and at least one", () => {
    expect(checksGreen([{ name: "a", bucket: "pass" }]).green).toBe(true);
    expect(
      checksGreen([
        { name: "a", bucket: "pass" },
        { name: "b", bucket: "skipping" },
      ]).green,
    ).toBe(true);
    expect(
      checksGreen([
        { name: "a", bucket: "pass" },
        { name: "b", bucket: "pending" },
        { name: "c", bucket: "fail" },
      ]),
    ).toEqual({ green: false, bad: ["b (pending)", "c (fail)"] });
    expect(checksGreen([]).green).toBe(false);
  });

  it("boardingOrder: build steps first, first position kept, latest head taken", () => {
    const m = {
      steps: [step(1), step(2)],
      boardings: [
        {
          pr: 200,
          title: "new",
          headRef: "f/200",
          baseRef: "main",
          sha: "s200",
        },
        {
          pr: 101,
          title: "PR 1",
          headRef: "feat/1",
          baseRef: "main",
          sha: "s101b",
        },
        {
          pr: 200,
          title: "new",
          headRef: "f/200",
          baseRef: "main",
          sha: "s200b",
        },
      ],
    };
    expect(boardingOrder(m).map((e) => [e.step, e.pr, e.prHead])).toEqual([
      [1, 101, "s101b"],
      [2, 102, step(2).prHead],
      [3, 200, "s200b"],
    ]);
    expect(isBoarded(m, 200, "s200b")).toBe(true);
    expect(isBoarded(m, 200, "s200")).toBe(false); // only the latest counts
    expect(isBoarded(m, 102, step(2).prHead)).toBe(true);
    expect(isBoarded(m, 200, "s200c")).toBe(false);
  });

  it("rerereResolved reads the files git says rerere resolved", () => {
    expect(
      rerereResolved(
        "Auto-merging a.txt\nCONFLICT (content)\nStaged 'a.txt' using previous resolution.\nResolved 'b c.txt' using previous resolution.\n",
      ),
    ).toEqual(["a.txt", "b c.txt"]);
  });

  it("merge refuses a train that boarded since its build", async () => {
    const t = new Train({
      sh: (() => ({ status: 0, out: "", err: "" })) as never,
      log: () => {},
      branch: "train/x",
      dir: "/x",
    });
    t.load = () => ({ ...manifest(2), status: "boarding" });
    await expect(t.merge({ execute: false })).rejects.toThrow("boarding");
  });
});

// add, a conflict, add --resume, a delta, main merged in, then replay from a
// newer main with an empty rerere cache: the replay ends on the train's tree.
// Real git repositories and many git spawns: bun's 5 s default is too short on Windows CI.
const REAL_REPO_TIMEOUT_MS = 60_000;

describe("add and replay on a real repository", () => {
  let root: string;
  let origin: string;
  let seed: string;
  let work: string;
  const git = (cwd: string, ...args: string[]) => {
    const r = spawnSync("git", args, { cwd, encoding: "utf8" });
    if (r.status !== 0) throw new Error(`git ${args.join(" ")}: ${r.stderr}`);
    return r.stdout.trim();
  };
  const prs = new Map<
    number,
    { title: string; head: string; ref: string; checks: string }
  >();
  const configure = (dir: string) => {
    for (const [k, v] of [
      ["user.email", "t@example.test"],
      ["user.name", "T"],
      ["commit.gpgsign", "false"],
    ]) {
      git(dir, "config", k, v);
    }
  };
  const commitOn = (
    n: number,
    file: string,
    text: string,
    { from = "main", checks = "pass" } = {},
  ) => {
    const ref = `pr${n}`;
    if (prs.has(n)) git(seed, "checkout", "-q", ref);
    else git(seed, "checkout", "-q", "-b", ref, from);
    writeFileSync(path.join(seed, file), text);
    git(seed, "add", file);
    git(seed, "commit", "-q", "-m", `pr ${n}: ${file}`);
    git(seed, "push", "-q", "-f", "origin", `${ref}:refs/pull/${n}/head`);
    git(seed, "push", "-q", "-f", "origin", `${ref}:refs/heads/${ref}`);
    prs.set(n, {
      title: `PR ${n}`,
      head: git(seed, "rev-parse", "HEAD"),
      ref,
      checks,
    });
  };

  beforeAll(() => {
    root = mkdtempSync(path.join(tmpdir(), "train-add-spec-"));
    origin = path.join(root, "origin.git");
    seed = path.join(root, "seed");
    git(root, "init", "-q", "--bare", "-b", "main", origin);
    git(root, "init", "-q", "-b", "main", seed);
    configure(seed);
    writeFileSync(path.join(seed, "a.txt"), "one\ntwo\nthree\n");
    writeFileSync(path.join(seed, "b.txt"), "one\n");
    git(seed, "add", ".");
    git(seed, "commit", "-q", "-m", "base");
    git(seed, "remote", "add", "origin", origin);
    git(seed, "push", "-q", "origin", "main");
    commitOn(1, "a.txt", "one\nTWO from 1\nthree\n");
    commitOn(2, "a.txt", "one\ntwo from 2\nthree\n"); // conflicts with 1
    commitOn(3, "b.txt", "one\nfrom 3\n", { checks: "fail" });
    work = path.join(root, "work");
    git(root, "clone", "-q", origin, work);
    configure(work);
  });
  afterAll(() => rmSync(root, { recursive: true, force: true }));

  const runs = new Set<string>();
  let held = false;
  const sh = (cmd: string, args: string[], opts?: { allowFail?: boolean }) => {
    const ok = (out: unknown) => ({
      status: 0,
      err: "",
      out: JSON.stringify(out),
    });
    if (cmd === "gh" && args[0] === "api") {
      return ok([
        {
          number: 9,
          body: "<!-- publisher-release-preview -->",
          labels: [
            { name: "release-preview" },
            ...(held ? [{ name: "hold-release" }] : []),
          ],
        },
      ]);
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
      const p = prs.get(Number(args[2]))!;
      if (args[1] === "checks") {
        return ok([
          { name: "build", bucket: "pass" },
          { name: "test", bucket: p.checks },
        ]);
      }
      return ok({
        number: Number(args[2]),
        title: p.title,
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

  it(
    "boards, resolves once, boards a delta, and replays to the same tree",
    async () => {
      const dir = path.join(root, "manifest");
      const lines: string[] = [];
      const t = new Train({
        sh: sh as never,
        log: (l: string) => lines.push(l),
        branch: "train/test",
        dir,
      });
      const now = () => new Date("2026-12-19T00:00:00Z");

      expect(t.add({ pr: 1, now }).status).toBe("boarded");
      // rerere is per command: nothing in the config the worktrees share.
      expect(
        spawnSync("git", ["config", "--get", "rerere.enabled"], { cwd: work })
          .status,
      ).toBe(1);
      expect(() => t.add({ pr: 1, now })).toThrow("already boarded");
      expect(() => t.add({ pr: 3, now })).toThrow("not all green");

      expect(t.add({ pr: 2, now })).toMatchObject({
        status: "conflict",
        files: ["a.txt"],
      });
      expect(() => t.add({ pr: 3, now })).toThrow("add --resume");
      writeFileSync(
        path.join(work, "a.txt"),
        "one\nTWO from 1, two from 2\nthree\n",
      );
      git(work, "add", "a.txt");
      expect(t.addResume().status).toBe("boarded");

      expect(t.add({ pr: 3, force: true, now }).status).toBe("boarded");

      // A fix to #1, boarded again: only its delta.
      commitOn(1, "c.txt", "fix\n");
      expect(t.add({ pr: 1, now }).status).toBe("boarded");

      const m = t.load();
      expect(
        m.boardings.map((b: { pr: number; delta: boolean }) => [b.pr, b.delta]),
      ).toEqual([
        [1, false],
        [2, false],
        [3, false],
        [1, true],
      ]);
      expect(m.boardings[1].resolution).toEqual({
        files: ["a.txt"],
        by: "hand",
      });
      expect(m.boardings[0].boardedAt).toBe("2026-12-19T00:00:00.000Z");
      expect(m.tip).toBe(git(work, "rev-parse", "HEAD"));
      for (const b of m.boardings) {
        const msg = git(work, "log", "-1", "--format=%B", b.commit);
        expect(msg.split("\n")[0]).toContain("[skip ci]");
        expect(
          git(
            work,
            "log",
            "-1",
            "--format=%(trailers:key=Train-PR-Head,valueonly)",
            b.commit,
          ),
        ).toBe(b.sha);
        expect(git(work, "rev-parse", `${b.commit}^2`)).toBe(b.sha);
      }
      expect(readFileSync(path.join(dir, "MANIFEST.md"), "utf8")).toContain(
        "## Boardings",
      );

      // A patch lands on main, and main is merged into the train once.
      git(seed, "checkout", "-q", "main");
      writeFileSync(path.join(seed, "d.txt"), "patch\n");
      git(seed, "add", "d.txt");
      git(seed, "commit", "-q", "-m", "patch");
      git(seed, "push", "-q", "origin", "main");
      git(work, "fetch", "-q", "origin");
      git(work, "merge", "-q", "--no-edit", "origin/main");
      const checkpoint = git(work, "rev-parse", "HEAD");
      const tree = git(work, "rev-parse", "HEAD^{tree}");
      git(work, "push", "-q", "origin", "HEAD:refs/heads/train/test");

      // A checkpoint whose runs are not green is refused; a green one recorded.
      expect(() => t.checkpoint({ ref: checkpoint, now })).toThrow(
        "no passing",
      );
      runs.add(checkpoint);
      expect(t.checkpoint({ now }).sha).toBe(checkpoint);

      // Replay with no rerere cache at all: it learns from the train's merges.
      rmSync(
        git(
          work,
          "rev-parse",
          "--path-format=absolute",
          "--git-path",
          "rr-cache",
        ),
        {
          recursive: true,
          force: true,
        },
      );
      // A stale resolution of #1 vs #2's conflict, recorded and discarded.
      git(work, "checkout", "-q", "--detach", prs.get(1)!.head);
      spawnSync("git", ["merge", "--no-edit", prs.get(2)!.head], { cwd: work });
      writeFileSync(path.join(work, "a.txt"), "one\nSTALE\nthree\n");
      git(work, "add", "a.txt");
      git(work, "commit", "-q", "--no-edit");
      git(work, "checkout", "-q", "train/test");

      const r = await t.replay({});
      expect(r.status).toBe("dry-run");
      expect(r.replay.headTree).toBe(tree);
      expect(r.replay.base.sha).toBe(git(work, "rev-parse", "origin/main"));
      expect(r.replay.steps.map((s: { pr: number }) => s.pr)).toEqual([
        1, 2, 3,
      ]);
      expect(r.replay.steps[0].prHead).toBe(prs.get(1)!.head);
      expect(r.replay.steps[1].rerere).toEqual(["a.txt"]);
      expect(lines.join("\n")).toContain("gh pr merge 2 --squash --admin");
      expect(lines).toContain(HOLD_LINE);
      // --execute refuses before replaying anything while releases are not held.
      await expect(t.replay({ execute: true })).rejects.toThrow(
        "does not carry hold-release",
      );
      expect(git(work, "worktree", "list").split("\n").length).toBe(1);
      expect(git(work, "status", "--porcelain", "--untracked-files=no")).toBe(
        "",
      );

      // What --execute does with each step: a squash of the wrap is the step tree.
      git(work, "checkout", "-q", "-B", "sim", "origin/main");
      for (const s of r.replay.steps) {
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
        git(work, "merge", "-q", "--squash", wrap);
        git(work, "commit", "-q", "-m", `squash ${s.pr}`);
        expect(git(work, "rev-parse", "HEAD^{tree}")).toBe(s.tree);
      }
      expect(git(work, "rev-parse", "HEAD^{tree}")).toBe(tree);
      git(work, "checkout", "-q", "train/test");

      // An older checkpoint does not match, and --execute merges nothing then.
      const older = (await t.replay({ checkpoint: m.boardings[2].commit }))
        .status;
      expect(older).toBe("mismatch");
      held = true;
      await expect(
        t.replay({ execute: true, checkpoint: m.boardings[2].commit }),
      ).rejects.toThrow("not the checkpoint's");
      held = false;
    },
    REAL_REPO_TIMEOUT_MS,
  );

  it(
    "stops a replay on a conflict the train never had, and takes its resolution",
    async () => {
      // e.txt on main; X boards at A, Y conflicts with it, X's fix B conflicts
      // with the resolution. The replay merges X@B before Y: B vs Y is new.
      git(seed, "checkout", "-q", "main");
      writeFileSync(path.join(seed, "e.txt"), "1\n2\n3\n");
      git(seed, "add", "e.txt");
      git(seed, "commit", "-q", "-m", "e");
      git(seed, "push", "-q", "origin", "main");
      git(work, "fetch", "-q", "origin");
      git(work, "checkout", "-q", "--detach", "origin/main");

      const dir = path.join(root, "manifest2");
      const t = new Train({
        sh: sh as never,
        log: () => {},
        branch: "train/two",
        dir,
      });
      writeFileSync(path.join(work, "b.txt"), "dirty\n");
      expect(() => t.add({ pr: 4 })).toThrow("changes");
      expect(git(work, "rev-parse", "--abbrev-ref", "HEAD")).toBe("HEAD");
      git(work, "checkout", "-q", "--", "b.txt");

      commitOn(4, "e.txt", "1\nA\n3\n");
      commitOn(5, "e.txt", "1\nY\n3\n");
      expect(t.add({ pr: 4 }).status).toBe("boarded");
      expect(t.add({ pr: 5 }).status).toBe("conflict");
      writeFileSync(path.join(work, "e.txt"), "1\nAY\n3\n");
      git(work, "add", "e.txt");
      t.addResume();
      commitOn(4, "e.txt", "1\nB\n3\n");
      expect(t.add({ pr: 4 }).status).toBe("conflict");
      writeFileSync(path.join(work, "e.txt"), "1\nBY\n3\n");
      git(work, "add", "e.txt");
      t.addResume();
      const checkpoint = git(work, "rev-parse", "HEAD");

      // A force-pushed head that drops the boarded one is refused.
      git(seed, "checkout", "-q", "-B", "pr5", "main");
      writeFileSync(path.join(seed, "e.txt"), "1\nZ\n3\n");
      git(seed, "commit", "-q", "-am", "pr 5 rewritten");
      git(seed, "push", "-q", "-f", "origin", "pr5:refs/pull/5/head");
      const kept = prs.get(5)!.head;
      prs.set(5, { ...prs.get(5)!, head: git(seed, "rev-parse", "HEAD") });
      expect(() => t.add({ pr: 5 })).toThrow("does not contain");
      prs.set(5, { ...prs.get(5)!, head: kept });

      let wt = "";
      try {
        await t.replay({ checkpoint });
        throw new Error("expected a stop");
      } catch (e) {
        expect(String(e)).toContain("rerere has no resolution for e.txt");
        wt = t.load().replayWorktree;
      }
      writeFileSync(path.join(wt, "e.txt"), "1\nBY\n3\n");
      git(wt, "add", "e.txt");
      git(wt, "commit", "-q", "--no-edit");
      const r = await t.replay({ checkpoint });
      expect(r.status).toBe("dry-run");
      expect(r.replay.steps.map((s: { pr: number }) => s.pr)).toEqual([4, 5]);
      expect(r.replay.headTree).toBe(
        git(work, "rev-parse", `${checkpoint}^{tree}`),
      );
      expect(t.load().replayWorktree).toBeUndefined();
      expect(git(work, "worktree", "list").split("\n").length).toBe(1);
    },
    REAL_REPO_TIMEOUT_MS,
  );

  it(
    "replays the train's resolution edits outside a conflict, and stops when one no longer applies",
    async () => {
      // Main gains f.txt, g.txt and old.md. #6 and #7 conflict in f.txt; the
      // train resolves that hunk and, in the same commit, fixes g.txt (a file
      // neither PR conflicted on) and renames old.md: rerere repeats only the
      // hunk. #6's fix then boards as a delta that also touches g.txt.
      git(seed, "checkout", "-q", "main");
      writeFileSync(path.join(seed, "f.txt"), "1\n2\n3\n");
      writeFileSync(path.join(seed, "g.txt"), "g1\ng2\ng3\ng4\ng5\n");
      writeFileSync(path.join(seed, "old.md"), "a doc\nwith\nsome\nlines\n");
      git(seed, "add", ".");
      git(seed, "commit", "-q", "-m", "f g old");
      git(seed, "push", "-q", "origin", "main");
      git(work, "fetch", "-q", "origin");
      git(work, "checkout", "-q", "--detach", "origin/main");
      const t = new Train({
        sh: sh as never,
        log: () => {},
        branch: "train/three",
        dir: path.join(root, "manifest3"),
      });
      commitOn(6, "f.txt", "1\nsix\n3\n");
      commitOn(7, "f.txt", "1\nseven\n3\n");
      expect(t.add({ pr: 6 }).status).toBe("boarded");
      expect(t.add({ pr: 7 }).status).toBe("conflict");
      writeFileSync(path.join(work, "f.txt"), "1\nsix and seven\n3\n");
      writeFileSync(path.join(work, "g.txt"), "G1 fixed\ng2\ng3\ng4\ng5\n");
      git(work, "mv", "old.md", "new.md");
      git(work, "add", "f.txt", "g.txt");
      t.addResume();
      commitOn(6, "g.txt", "g1\ng2\ng3\ng4\ng5 from 6\n");
      expect(t.add({ pr: 6 }).status).toBe("boarded");
      // A commit straight on the train is carried too.
      writeFileSync(path.join(work, "s.txt"), "straight\n");
      git(work, "add", "s.txt");
      git(work, "commit", "-q", "-m", "straight");
      const m = t.load();
      t.save({ ...m, tip: git(work, "rev-parse", "HEAD") });
      const tree = git(work, "rev-parse", "HEAD^{tree}");

      // A patch lands on main, not merged into the train.
      git(seed, "checkout", "-q", "main");
      writeFileSync(path.join(seed, "p.txt"), "patch\n");
      git(seed, "add", "p.txt");
      git(seed, "commit", "-q", "-m", "patch p");
      git(seed, "push", "-q", "origin", "main");
      git(work, "fetch", "-q", "origin");
      const expected = git(
        work,
        "merge-tree",
        "--write-tree",
        "HEAD",
        "origin/main",
      );

      const r = await t.replay({ checkpoint: expected });
      expect(r.status).toBe("dry-run");
      expect(r.replay.headTree).toBe(expected);
      expect(r.replay.headTree).not.toBe(tree);
      const steps = r.replay.steps as {
        pr: number;
        prHead: string;
        rerere: string[];
        resolution: string[];
      }[];
      expect(steps.map((s) => s.pr)).toEqual([6, 7]);
      expect(steps[0].prHead).toBe(prs.get(6)!.head);
      expect(steps[0].resolution).toEqual([]);
      expect(steps[1].rerere).toEqual(["f.txt"]);
      expect([...steps[1].resolution].sort()).toEqual([
        "g.txt",
        "new.md",
        "old.md",
        "s.txt",
      ]);
      const saved = t.load().replayed;
      expect(saved.headTree).toBe(expected);
      expect(saved.steps[1].resolution).toHaveLength(4);
      expect(
        readFileSync(path.join(root, "manifest3", "MANIFEST.md"), "utf8"),
      ).toContain("## Last replay");

      // Main now changes the line the train's g.txt fix changed: the fix no
      // longer applies, and the replay says where instead of dropping it.
      git(seed, "checkout", "-q", "main");
      writeFileSync(path.join(seed, "g.txt"), "g1 on main\ng2\ng3\ng4\ng5\n");
      git(seed, "commit", "-q", "-am", "g on main");
      git(seed, "push", "-q", "origin", "main");
      let err = "";
      try {
        await t.replay({ checkpoint: expected });
      } catch (e) {
        err = String(e);
      }
      expect(err).toContain("replay step 2 (#7)");
      expect(err).toContain("does not apply");
      expect(err).toContain("g.txt");
      expect(git(work, "worktree", "list").split("\n").length).toBe(1);
    },
    REAL_REPO_TIMEOUT_MS,
  );

  it(
    "takes the train's resolution of a conflict rerere cannot repeat (one conflict, two files, two resolutions)",
    async () => {
      git(seed, "checkout", "-q", "main");
      writeFileSync(path.join(seed, "x1.txt"), "x\n1\ny\n");
      writeFileSync(path.join(seed, "x2.txt"), "x\n1\ny\n");
      git(seed, "add", ".");
      git(seed, "commit", "-q", "-m", "x1 x2");
      git(seed, "push", "-q", "origin", "main");
      git(work, "fetch", "-q", "origin");
      git(work, "checkout", "-q", "--detach", "origin/main");
      const t = new Train({
        sh: sh as never,
        log: () => {},
        branch: "train/four",
        dir: path.join(root, "manifest4"),
      });
      for (const [n, text] of [
        [8, "x\nA\ny\n"],
        [9, "x\nB\ny\n"],
      ] as const) {
        commitOn(n, "x1.txt", text);
        commitOn(n, "x2.txt", text);
      }
      expect(t.add({ pr: 8 }).status).toBe("boarded");
      expect(t.add({ pr: 9 }).status).toBe("conflict");
      writeFileSync(path.join(work, "x1.txt"), "x\nAB\ny\n");
      writeFileSync(path.join(work, "x2.txt"), "x\nBA\ny\n");
      git(work, "add", "x1.txt", "x2.txt");
      t.addResume();
      const checkpoint = git(work, "rev-parse", "HEAD");
      const r = await t.replay({ checkpoint });
      expect(r.status).toBe("dry-run");
      expect(r.replay.headTree).toBe(
        git(work, "rev-parse", `${checkpoint}^{tree}`),
      );
      expect([...r.replay.steps[1].byTrain].sort()).toEqual([
        "x1.txt",
        "x2.txt",
      ]);
    },
    REAL_REPO_TIMEOUT_MS,
  );

  const onMainAndDetach = (files: Record<string, string>) => {
    git(seed, "checkout", "-q", "main");
    for (const [f, text] of Object.entries(files)) {
      writeFileSync(path.join(seed, f), text);
    }
    git(seed, "add", ".");
    git(seed, "commit", "-q", "-m", Object.keys(files).join(" "));
    git(seed, "push", "-q", "origin", "main");
    git(work, "fetch", "-q", "origin");
    git(work, "checkout", "-q", "--detach", "origin/main");
  };

  it(
    "repeats a carried change a later delta boarding resolved against",
    async () => {
      // The train fixes g2.txt while resolving #11 × #12; #11's fix then
      // changes the same line, and boarding it resolves that conflict. The
      // replay merges #11's fix first, so #12's carried g2.txt conflicts, and
      // the train's own later resolution (rerere) settles it.
      onMainAndDetach({ "f2.txt": "1\n2\n3\n", "g2.txt": "g1\ng2\ng3\n" });
      const t = new Train({
        sh: sh as never,
        log: () => {},
        branch: "train/five",
        dir: path.join(root, "manifest5"),
      });
      commitOn(11, "f2.txt", "1\nF11\n3\n");
      commitOn(12, "f2.txt", "1\nF12\n3\n");
      expect(t.add({ pr: 11 }).status).toBe("boarded");
      expect(t.add({ pr: 12 }).status).toBe("conflict");
      writeFileSync(path.join(work, "f2.txt"), "1\nAB\n3\n");
      writeFileSync(path.join(work, "g2.txt"), "g1 by the train\ng2\ng3\n");
      git(work, "add", "f2.txt", "g2.txt");
      t.addResume();
      commitOn(11, "g2.txt", "g1 by 11\ng2\ng3\n");
      expect(t.add({ pr: 11 }).status).toBe("conflict");
      writeFileSync(path.join(work, "g2.txt"), "g1 by 11\ng2\ng3\n");
      git(work, "add", "g2.txt");
      t.addResume();
      const checkpoint = git(work, "rev-parse", "HEAD");
      const r = await t.replay({ checkpoint });
      expect(r.status).toBe("dry-run");
      expect(r.replay.headTree).toBe(
        git(work, "rev-parse", `${checkpoint}^{tree}`),
      );
    },
    REAL_REPO_TIMEOUT_MS,
  );

  it(
    "replays a modify/delete conflict the train resolved",
    async () => {
      onMainAndDetach({ "md.txt": "m1\nm2\n", "k.txt": "1\n2\n3\n" });
      const t = new Train({
        sh: sh as never,
        log: () => {},
        branch: "train/six",
        dir: path.join(root, "manifest6"),
      });
      commitOn(13, "k.txt", "1\nK13\n3\n");
      commitOn(14, "k.txt", "1\nK14\n3\n");
      commitOn(15, "md.txt", "m1\nm2 changed\n");
      commitOn(15, "x15.txt", "x\n");
      expect(t.add({ pr: 13 }).status).toBe("boarded");
      expect(t.add({ pr: 14 }).status).toBe("conflict");
      writeFileSync(path.join(work, "k.txt"), "1\nK13 K14\n3\n");
      git(work, "rm", "-q", "md.txt");
      git(work, "add", "k.txt");
      t.addResume();
      expect(t.add({ pr: 15 }).status).toBe("conflict");
      git(work, "rm", "-q", "md.txt");
      t.addResume();
      const checkpoint = git(work, "rev-parse", "HEAD");
      const r = await t.replay({ checkpoint });
      expect(r.status).toBe("dry-run");
      expect(r.replay.headTree).toBe(
        git(work, "rev-parse", `${checkpoint}^{tree}`),
      );
      expect(r.replay.steps[2].byTrain).toEqual(["md.txt"]);
    },
    REAL_REPO_TIMEOUT_MS,
  );
});

describe("the replay's resolution helpers", () => {
  it("reads merge-tree's conflicts and a conflict's inputs", () => {
    const out = [
      "t".repeat(40),
      `100644 ${"1".repeat(40)} 1\ta b.txt`,
      `100644 ${"2".repeat(40)} 2\ta b.txt`,
      `100644 ${"3".repeat(40)} 3\ta b.txt`,
      `100644 ${"4".repeat(40)} 3\tadded.txt`,
      "",
      "1",
      "a b.txt",
      "Auto-merging",
      "Auto-merging a b.txt",
      "",
    ].join("\0");
    const r = parseMergeTree(out);
    expect(r.tree).toBe("t".repeat(40));
    expect(r.conflicted).toEqual(["a b.txt", "added.txt"]);
    expect(r.stages.get("added.txt")).toBe(`3:100644:${"4".repeat(40)}`);
    // The index lists the same entries the same way, in any order.
    expect(
      conflictStages([
        `100644 ${"3".repeat(40)} 3\ta b.txt`,
        `100644 ${"1".repeat(40)} 1\ta b.txt`,
        `100644 ${"2".repeat(40)} 2\ta b.txt`,
      ]).get("a b.txt"),
    ).toBe(r.stages.get("a b.txt"));
    expect(parseMergeTree(`${"t".repeat(40)}\0`).conflicted).toEqual([]);
  });

  it("reads renames with both paths", () => {
    expect(
      parseNameStatus(
        ["M", "a.txt", "R087", "old.md", "new.md", "D", "gone"].join("\0"),
      ),
    ).toEqual([
      { status: "M", paths: ["a.txt"] },
      { status: "R087", paths: ["old.md", "new.md"] },
      { status: "D", paths: ["gone"] },
    ]);
  });

  it("places a delta boarding, main merged in and a straight commit at the last PR's step", () => {
    const m = {
      steps: [],
      boardings: [
        { pr: 1, sha: "h1" },
        { pr: 2, sha: "h2" },
        { pr: 1, sha: "h1b" },
        { pr: 3, sha: "h3" },
      ],
    };
    const history = [
      { commit: "c0", parents: ["base"] }, // straight, before any PR
      { commit: "c1", parents: ["c0", "h1"] },
      { commit: "c2", parents: ["c1", "h2"] },
      { commit: "c3", parents: ["c2", "h1b"] }, // #1's delta
      { commit: "c4", parents: ["c3", "main2"] }, // main merged in
      { commit: "c5", parents: ["c4"] }, // straight
      { commit: "c6", parents: ["c5", "h3"] },
    ];
    expect(resolutionSteps(history, m)).toEqual([0, 0, 1, 1, 1, 1, 2]);
  });
});
