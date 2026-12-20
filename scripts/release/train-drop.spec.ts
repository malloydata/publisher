// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterAll, describe, expect, it } from "bun:test";
import { spawnSync } from "node:child_process";
import { existsSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import path from "node:path";
import { droppedManifest, nextBranch } from "./train.mjs";
import { repository } from "./train-repo.fixture";

describe("drop: pure parts", () => {
  it("writes a rebuilt train to <branch>-next", () => {
    expect(nextBranch("train/0290")).toBe("train/0290-next");
    expect(nextBranch("train/0290-next")).toBe("train/0290-next");
  });

  it("drops the PR from the manifest and moves the rest", () => {
    const m = {
      branch: "train/0290",
      status: "boarding",
      base: { sha: "base" },
      steps: [],
      boardings: [
        { pr: 1, commit: "o1", tree: "t1", sha: "h1" },
        { pr: 2, commit: "o2", tree: "t2", sha: "h2" },
        { pr: 1, commit: "o3", tree: "t3", sha: "h3", delta: true },
      ],
      checkpoints: [{ sha: "o2" }],
      tip: "o3",
      replayed: {},
    };
    const out = droppedManifest(m, {
      branch: "train/0290-next",
      pr: 2,
      moved: new Map([
        ["o1", { commit: "n1", tree: "u1" }],
        ["o3", { commit: "n3", tree: "u3" }],
      ]),
      tip: "n3",
      tipTree: "u3",
      at: "2026-12-19T00:00:00.000Z",
    });
    expect(out.boardings.map((b) => [b.pr, b.commit, b.tree])).toEqual([
      [1, "n1", "u1"],
      [1, "n3", "u3"],
    ]);
    expect(out.checkpoints).toEqual([]);
    expect(out.tip).toBe("n3");
    expect(out.replayed).toBeUndefined();
    expect(out.rebuiltFrom).toMatchObject({
      branch: "train/0290",
      tip: "o3",
      dropped: 2,
    });
  });
});

describe("drop on a real repository", () => {
  const roots: string[] = [];
  afterAll(() => {
    for (const r of roots) rmSync(r, { recursive: true, force: true });
  });
  const now = () => new Date("2026-12-19T00:00:00Z");

  it("drops a PR onto train/<v>-next, repeating the train's resolutions", () => {
    const r = repository();
    roots.push(r.root);
    r.commitOn(1, "a.txt", "one\nTWO from 1\nthree\n");
    r.commitOn(2, "a.txt", "one\ntwo from 2\nthree\n"); // conflicts with 1
    r.commitOn(3, "b.txt", "from 3\n");
    r.commitOn(4, "d.txt", "four\n");
    const t = r.train("train/drop");
    t.add({ pr: 1, now });
    expect(t.add({ pr: 2, now }).status).toBe("conflict");
    r.resolve("a.txt", "one\nTWO from 1, two from 2\nthree\n");
    t.addResume();
    t.add({ pr: 3, now });
    // a fix to #1 boards as a delta
    r.commitOn(1, "e.txt", "fix\n");
    t.add({ pr: 1, now });
    // a cross-PR change straight on the train
    writeFileSync(path.join(r.work, "f.txt"), "train fix\n");
    r.git(r.work, "add", "f.txt");
    r.git(r.work, "commit", "-q", "-m", "train: cross-PR fix [skip ci]");
    const m0 = t.load();
    m0.tip = r.git(r.work, "rev-parse", "HEAD");
    t.save(m0);
    t.add({ pr: 4, now });
    const before = r.git(r.work, "rev-parse", "train/drop");
    r.runs.add(before);
    t.checkpoint({ ref: "HEAD", now });

    const lines: string[] = [];
    const t2 = r.train("train/drop", lines);
    const out = t2.drop({ pr: 3, now });
    expect(out.status).toBe("rebuilt");
    expect(out.branch).toBe("train/drop-next");
    // the train itself is untouched
    expect(r.git(r.work, "rev-parse", "train/drop")).toBe(before);
    const show = (f: string) => r.git(r.work, "show", `train/drop-next:${f}`);
    expect(show("a.txt")).toBe("one\nTWO from 1, two from 2\nthree");
    expect(show("b.txt")).toBe("ok");
    expect(show("e.txt")).toBe("fix");
    expect(show("f.txt")).toBe("train fix");
    expect(show("d.txt")).toBe("four");
    // only #3's file differs from the train
    expect(
      r.git(r.work, "diff", "--name-only", "train/drop", "train/drop-next"),
    ).toBe("b.txt");
    const next = r.train("train/drop-next").load();
    expect(next.branch).toBe("train/drop-next");
    expect(next.checkpoints).toEqual([]);
    expect(next.tip).toBe(r.git(r.work, "rev-parse", "train/drop-next"));
    expect(next.boardings.map((b: { pr: number }) => b.pr)).toEqual([
      1, 2, 1, 4,
    ]);
    expect(next.rebuiltFrom).toMatchObject({
      branch: "train/drop",
      dropped: 3,
    });
    expect(lines.join("\n")).toContain(
      "git push origin refs/heads/train/drop-next:refs/heads/train/drop-next",
    );
    expect(r.git(r.work, "worktree", "list").split("\n")).toHaveLength(1);

    // a second drop would overwrite the -next branch: refused
    expect(() => t2.drop({ pr: 4, now })).toThrow("exists here");
    expect(() => t2.drop({ pr: 8, now })).toThrow("not on train/drop");
  }, 60_000);

  it("stops on a conflict the train never had, and resumes", () => {
    const r = repository();
    roots.push(r.root);
    r.commitOn(1, "a.txt", "one\nA\nthree\n");
    r.commitOn(2, "a.txt", "one\nB\nthree\n");
    r.commitOn(3, "a.txt", "one\nC\nthree\n");
    const t = r.train("train/conflict");
    t.add({ pr: 1, now });
    expect(t.add({ pr: 2, now }).status).toBe("conflict");
    r.resolve("a.txt", "one\nA B\nthree\n");
    t.addResume();
    expect(t.add({ pr: 3, now }).status).toBe("conflict");
    r.resolve("a.txt", "one\nA B C\nthree\n");
    t.addResume();

    const out = t.drop({ pr: 2, now });
    expect(out.status).toBe("conflict");
    expect(out.files).toEqual(["a.txt"]);
    writeFileSync(path.join(out.worktree, "a.txt"), "one\nA C\nthree\n");
    r.git(out.worktree, "add", "a.txt");
    const next = r.train("train/conflict-next");
    expect(next.load().status).toBe("rebuilding");
    const done = next.dropResume();
    expect(done.status).toBe("rebuilt");
    expect(r.git(r.work, "show", "train/conflict-next:a.txt")).toBe(
      "one\nA C\nthree",
    );
    expect(existsSync(out.worktree)).toBe(false);
    expect(next.load().status).toBe("boarding");
  }, 60_000);

  it("refuses to drop a PR another boarded PR is stacked on", () => {
    const r = repository();
    roots.push(r.root);
    r.commitOn(1, "a.txt", "one\nfrom 1\nthree\n");
    r.commitOn(2, "g.txt", "on top of 1\n", "pr1");
    const t = r.train("train/stacked");
    t.add({ pr: 1, now });
    t.add({ pr: 2, now });
    expect(() => t.drop({ pr: 1, now })).toThrow("stacked on it");
    expect(
      spawnSync("git", ["rev-parse", "--verify", "train/stacked-next"], {
        cwd: r.work,
      }).status,
    ).not.toBe(0);
    expect(readFileSync(path.join(r.work, "a.txt"), "utf8")).toContain(
      "from 1",
    );
  }, 60_000);
});
