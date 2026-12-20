// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterAll, describe, expect, it } from "bun:test";
import { rmSync } from "node:fs";
import {
  bisectRuns,
  describeCommit,
  firstFailing,
  lastCheckpointOn,
} from "./train.mjs";
import { repository } from "./train-repo.fixture";

describe("bisect: pure parts", () => {
  it("halves to the first failing candidate", () => {
    for (let n = 1; n <= 9; n++) {
      for (let bad = 0; bad < n; bad++) {
        const { index, tested } = firstFailing(n, (i) => i < bad);
        expect(index).toBe(bad);
        // the tip is tested by the caller first, so at most log2(n) more
        expect(tested.length).toBeLessThanOrEqual(bisectRuns(n) - 1);
      }
    }
    expect(bisectRuns(0)).toBe(0);
    expect(bisectRuns(1)).toBe(1);
    expect(bisectRuns(8)).toBe(4);
  });

  it("names a commit by its boarding, step, or kind", () => {
    const m = {
      boardings: [
        {
          pr: 7,
          title: "Seven",
          sha: "a".repeat(40),
          commit: "c1",
          delta: true,
        },
      ],
      steps: [{ step: 1, pr: 3, title: "Three", commit: "c0" }],
    };
    expect(describeCommit(m, "c1", ["p", "q"])).toEqual({
      pr: 7,
      what: `#7 Seven (delta) at ${"a".repeat(12)}`,
    });
    expect(describeCommit(m, "c0", ["p", "q"]).pr).toBe(3);
    expect(describeCommit(m, "c9", ["p", "q".repeat(40)]).what).toBe(
      `a merge of ${"q".repeat(12)}`,
    );
    expect(describeCommit(m, "c9", ["p"]).what).toBe("a commit on the train");
  });

  it("takes the last checkpoint still on the train", () => {
    const m = { checkpoints: [{ sha: "a" }, { sha: "b" }, { sha: "c" }] };
    expect(lastCheckpointOn(m, (s) => s !== "c")?.sha).toBe("b");
    expect(lastCheckpointOn({}, () => true)).toBeUndefined();
  });
});

describe("bisect on a real repository", () => {
  const roots: string[] = [];
  afterAll(() => {
    for (const r of roots) rmSync(r, { recursive: true, force: true });
  });
  const now = () => new Date("2026-12-19T00:00:00Z");

  it("bisects to the boarding that broke the test, from the last checkpoint", () => {
    const r = repository();
    roots.push(r.root);
    r.commitOn(1, "a.txt", "one\nTWO from 1\nthree\n");
    r.commitOn(2, "c.txt", "two\n");
    r.commitOn(3, "b.txt", "BROKEN\n");
    r.commitOn(4, "d.txt", "four\n");
    const lines: string[] = [];
    const t = r.train("train/bisect", lines);
    t.add({ pr: 1, now });
    const green = r.git(r.work, "rev-parse", "HEAD");
    r.runs.add(green);
    t.checkpoint({ ref: "HEAD", now });
    for (const pr of [2, 3, 4]) t.add({ pr, now });

    const test = "! grep -q BROKEN b.txt";
    const dry = t.bisect({ test });
    expect(dry.status).toBe("dry-run");
    expect(dry.from).toBe(green);
    expect(dry.candidates.map((c: { pr: number }) => c.pr)).toEqual([2, 3, 4]);
    expect(lines.join("\n")).toContain("at most 3 runs");

    const found = t.bisect({ test, execute: true, now });
    expect(found.status).toBe("found");
    expect(found.firstBad.pr).toBe(3);
    const m = t.load();
    expect(m.bisects.at(-1).firstBad.pr).toBe(3);
    // the scratch worktree is gone
    expect(r.git(r.work, "worktree", "list").split("\n")).toHaveLength(1);

    expect(t.bisect({ test: "true", execute: true, now }).status).toBe(
      "tip-passes",
    );
    // --good off the train is refused
    // the dry run lists without a test, and exits cleanly
    expect(t.bisect({}).status).toBe("dry-run");
    expect(() => t.bisect({ execute: true })).toThrow("needs --test");
    // a PR head is an ancestor, but not on the train's own line
    expect(() =>
      t.bisect({ test, good: r.git(r.work, "rev-parse", "train/bisect^2") }),
    ).toThrow("first-parent");
    const off = r.git(r.work, "commit-tree", "HEAD^{tree}", "-m", "off");
    expect(() => t.bisect({ test, good: off })).toThrow("not on the train");
  }, 60_000);
});
