// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The delivery metrics, computed from fixture gh responses and a fixture
// release history: the quantile maths, revert detection, which release ships
// each PR, the CI re-run rule, and the whole report.

import { describe, expect, it } from "bun:test";
import { readFileSync } from "node:fs";
import path from "node:path";
import {
  ciStats,
  computeMetrics,
  followUpPatches,
  isRevert,
  parseArgs,
  prFromNode,
  quantile,
  releaseIndex,
  renderMarkdown,
  summarize,
  weekOf,
} from "./metrics.mjs";

const FIXTURES = path.join(import.meta.dir, "fixtures", "metrics");
const fixture = (name: string) =>
  JSON.parse(readFileSync(path.join(FIXTURES, name), "utf8"));

const search = fixture("search.json");
const prs = search.data.search.nodes.map(prFromNode);
const tags = fixture("tags.json");
const runsByHead = new Map(Object.entries(fixture("runs.json")));
const window = {
  since: "2026-12-01T00:00:00.000Z",
  until: "2026-12-10T00:00:00.000Z",
};

describe("quantile", () => {
  it("is null for no values", () => {
    expect(quantile([], 0.5)).toBeNull();
    expect(summarize([])).toEqual({ n: 0, median: null, p90: null });
  });

  it("takes the middle value, or the mean of the two middle values", () => {
    expect(quantile([3, 1, 2], 0.5)).toBe(2);
    expect(quantile([4, 1, 3, 2], 0.5)).toBe(2.5);
  });

  it("interpolates p90 between the nearest ranks", () => {
    // Ten values 1..10: position 8.1 lies between 9 and 10.
    const values = [10, 9, 8, 7, 6, 5, 4, 3, 2, 1];
    expect(quantile(values, 0.9)).toBeCloseTo(9.1);
    expect(quantile([1, 4, 6, 10], 0.9)).toBeCloseTo(8.8);
    expect(quantile([7], 0.9)).toBe(7);
  });

  it("does not reorder its input", () => {
    const values = [3, 1, 2];
    quantile(values, 0.5);
    expect(values).toEqual([3, 1, 2]);
  });
});

describe("isRevert", () => {
  it("takes GitHub's revert titles and conventional revert titles", () => {
    expect(isRevert('Revert "feat(server): a feature"')).toBe(true);
    expect(isRevert("Revert #123")).toBe(true);
    expect(isRevert("revert: undo a direct commit")).toBe(true);
    expect(isRevert("revert(server): undo it")).toBe(true);
  });

  it("does not take a title that only mentions a revert", () => {
    expect(isRevert("fix(server): revert the cache change")).toBe(false);
    expect(isRevert("Reverted rows are kept")).toBe(false);
    expect(isRevert("reverts: plural")).toBe(false);
  });
});

describe("prFromNode", () => {
  it("reads the first independent review, from comments or reviews", () => {
    expect(prs[0].reviewedAt).toBe("2026-12-01T05:00:00Z");
    expect(prs[1].reviewedAt).toBe("2026-12-02T01:00:00Z");
    expect(prs[2].reviewedAt).toBeNull();
  });

  it("is ready when first marked ready, or at creation when opened ready", () => {
    expect(prs[0].readyAt).toBe("2026-12-01T02:00:00Z");
    expect(prs[1].readyAt).toBe(prs[1].createdAt);
  });

  it("keeps labels, the merge commit and the head", () => {
    expect(prs[1]).toMatchObject({
      labels: ["regression"],
      mergeSha: "m102",
      headSha: "head102",
    });
  });
});

describe("the release mapping", () => {
  it("maps each commit to the first release that holds it", () => {
    const index = releaseIndex(tags);
    expect(index.get("m101")?.tag).toBe("v1.0.0");
    expect(index.get("m103")?.tag).toBe("v1.0.1");
    expect(index.get("m104")).toBeUndefined();
  });

  it("finds the next patch of the same minor within 48 hours", () => {
    const follow = followUpPatches(tags);
    expect(follow.get("v1.0.0")).toBe("v1.0.1"); // 36 h later
    expect(follow.get("v1.0.1")).toBeNull(); // v1.0.2 came 60 h later
    expect(follow.get("v1.1.0")).toBeNull(); // v1.1.1 came 96 h later
    expect(follow.get("v1.1.1")).toBeNull(); // none yet
  });
});

describe("ciStats", () => {
  it("leaves skipped runs out and separates events", () => {
    expect(ciStats(runsByHead.get("head101"))).toEqual({
      runs: 3,
      reruns: 0,
      needed: false,
    });
  });

  it("counts each extra attempt as a re-run that was needed", () => {
    expect(ciStats(runsByHead.get("head102"))).toEqual({
      runs: 2,
      reruns: 2,
      needed: true,
    });
  });

  it("needs a second run only when the one before it did not succeed", () => {
    expect(ciStats(runsByHead.get("head103"))).toEqual({
      runs: 2,
      reruns: 1,
      needed: false,
    });
    expect(ciStats(runsByHead.get("head104"))).toEqual({
      runs: 2,
      reruns: 1,
      needed: true,
    });
  });
});

describe("weekOf", () => {
  it("is the Monday of the week, in UTC", () => {
    expect(weekOf("2026-12-01T10:00:00Z")).toBe("2026-11-30");
    expect(weekOf("2026-12-06T23:59:00Z")).toBe("2026-11-30");
    expect(weekOf("2026-12-07T00:00:00Z")).toBe("2026-12-07");
  });
});

describe("computeMetrics", () => {
  const m = computeMetrics({ prs, tags, runsByHead, ...window });

  it("reports lead time to merge and to a release", () => {
    expect(m.leadTime.openToMergeHours).toEqual({ n: 4, median: 5, p90: 8.8 });
    expect(m.leadTime.mergeToReleaseHours).toEqual({
      n: 3,
      median: 14,
      p90: 28.4,
      unreleased: 1,
    });
  });

  it("reports review wait for the reviewed PRs and merge wait for all", () => {
    expect(m.reviewWait.reviewedPrs).toBe(2);
    expect(m.reviewWait.readyToReviewHours).toEqual({
      n: 2,
      median: 2,
      p90: 2.8,
    });
    expect(m.reviewWait.readyToMergeHours).toEqual({
      n: 4,
      median: 5,
      p90: 7.4,
    });
  });

  it("reports CI runs and re-runs per head", () => {
    expect(m.ci).toMatchObject({
      prsWithRuns: 4,
      totalRuns: 9,
      totalReruns: 4,
      prsNeedingRerun: 2,
      rerunFraction: 0.5,
    });
    expect(m.ci.runsPerHead.median).toBe(2);
    expect(m.ci.rerunsPerHead.median).toBe(1);
  });

  it("counts reverts and regressions per release", () => {
    const byTag = Object.fromEntries(
      m.changeFailure.perRelease.map((r) => [r.tag, r]),
    );
    expect(Object.keys(byTag)).toEqual([
      "v1.0.0",
      "v1.0.1",
      "v1.1.0",
      "v1.0.2",
      "v1.1.1",
    ]);
    expect(byTag["v1.0.1"]).toMatchObject({ reverts: 1, regressions: 1 });
    expect(byTag["v1.1.0"]).toMatchObject({ reverts: 1, regressions: 0 });
    expect(m.changeFailure).toMatchObject({
      releases: 5,
      releasesWithRevertOrRegression: 2,
      changeFailureRate: 0.4,
      releasesWithFollowUpPatch: 1,
      followUpPatchRate: 0.2,
    });
  });

  it("reports throughput per week", () => {
    expect(m.throughput.perWeek).toEqual([
      { week: "2026-11-30", prsMerged: 3, releases: 4 },
      { week: "2026-12-07", prsMerged: 1, releases: 1 },
    ]);
    expect(m.throughput.prsMergedPerWeek).toBe(3.1);
    expect(m.throughput.releasesPerWeek).toBe(3.9);
  });

  it("renders markdown tables that say what they cover", () => {
    const md = renderMarkdown(m);
    expect(md).toContain("Repository only");
    expect(md).toContain("| PR opened → merged | 4 | 5 h | 8.8 h |");
    expect(md).toContain("| v1.0.0 | 2026-12-02 00:00 | 2 | 0 | 0 | v1.0.1 |");
  });
});

describe("parseArgs", () => {
  const now = new Date("2026-12-20T00:00:00Z");

  it("defaults to the 28 days before now", () => {
    expect(parseArgs([], now)).toEqual({
      json: false,
      since: "2026-11-22T00:00:00.000Z",
      until: "2026-12-20T00:00:00.000Z",
    });
  });

  it("takes a window and --json", () => {
    expect(
      parseArgs(
        ["--since", "2026-11-20", "--until", "2026-12-01", "--json"],
        now,
      ),
    ).toEqual({
      json: true,
      since: "2026-11-20T00:00:00.000Z",
      until: "2026-12-01T00:00:00.000Z",
    });
  });

  it("refuses a bad date and an unknown argument", () => {
    expect(() => parseArgs(["--since", "yesterday"], now)).toThrow();
    expect(() => parseArgs(["--weeks", "2"], now)).toThrow();
  });
});
