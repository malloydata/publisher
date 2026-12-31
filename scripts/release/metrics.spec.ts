// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The delivery metrics, computed from fixture gh responses and a fixture
// release history: the quantile maths, revert and regression detection (with
// #2904 fixing #2865 as the worked case), which release ships each PR, the
// release time, the CI re-run rule, and the whole report.

import { describe, expect, it } from "bun:test";
import { readFileSync } from "node:fs";
import path from "node:path";
import {
  cell,
  ciStats,
  completeNode,
  computeMetrics,
  failureOf,
  ghError,
  isRevert,
  parseArgs,
  prFromNode,
  quantile,
  readKnownPrs,
  regressionPhrases,
  releaseIndex,
  releaseTime,
  renderMarkdown,
  summarize,
  weekOf,
  withRetries,
} from "./metrics.mjs";

const FIXTURES = path.join(import.meta.dir, "fixtures", "metrics");
const fixture = (name: string) =>
  JSON.parse(readFileSync(path.join(FIXTURES, name), "utf8"));

const search = fixture("search.json");
const prs = search.data.search.nodes.map(prFromNode);
const pr = (n: number) => prs.find((p: { number: number }) => p.number === n);
const issues = fixture("issues.json");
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

describe("regressionPhrases", () => {
  it("finds a regression word followed by a PR or release", () => {
    expect(regressionPhrases("refused as misplaced, as before #2865")).toEqual([
      { matched: "as before #2865", ref: "#2865" },
    ]);
    expect(regressionPhrases("A regression from v1.0.1.")[0].ref).toBe(
      "v1.0.1",
    );
    expect(regressionPhrases("regression introduced in #12")[0].ref).toBe(
      "#12",
    );
    expect(regressionPhrases("It broke in v0.27.0")[0].ref).toBe("v0.27.0");
    expect(regressionPhrases("Broken since v1.1.0")[0].ref).toBe("v1.1.0");
  });

  it("does not take a phrase with nothing named after it", () => {
    expect(regressionPhrases("Adds a regression test.")).toEqual([]);
    expect(regressionPhrases("Nothing broke in this area.")).toEqual([]);
    expect(regressionPhrases("as before, see #12")).toEqual([]);
    expect(regressionPhrases("fixes #12")).toEqual([]);
  });
});

describe("failureOf", () => {
  it("takes #2904 as a fix of #2865", () => {
    expect(failureOf(pr(2904))).toEqual({
      kind: "reference",
      matched: ["as before #2865"],
      refs: ["#2865"],
      revertedTitle: null,
    });
  });

  it("takes a revert, with the PR it reverts", () => {
    expect(failureOf(pr(103))).toMatchObject({
      kind: "revert",
      refs: ["#2865"],
      revertedTitle: "feat(server): refuse an empty gate",
    });
  });

  it("takes a regression label on a PR or an issue", () => {
    expect(failureOf(pr(106))).toMatchObject({
      kind: "label",
      matched: ["label:regression", "regression from v1.0.1"],
      refs: ["v1.0.1"],
    });
    expect(failureOf(issues[0])).toMatchObject({
      kind: "label",
      refs: ["v1.1.0"],
    });
  });

  it("ignores a PR naming itself, and lists a phrase once", () => {
    expect(
      failureOf({
        number: 7,
        title: "fix: keep serving",
        body: "withdraws, as before #7. Again: as before #7.",
        labels: [],
      }),
    ).toBeNull();
    expect(
      failureOf({
        number: 8,
        title: "fix: keep serving",
        body: "as before #7, and as before #7",
        labels: [],
      })?.matched,
    ).toEqual(["as before #7"]);
  });

  it("needs a fix title for a phrase alone", () => {
    expect(failureOf(pr(104))).toBeNull(); // docs: … as before #2865
    expect(failureOf(pr(105))).toBeNull(); // a regression test
    expect(failureOf(pr(2865))).toBeNull();
  });

  it("takes an unlabelled issue's first release only when it has no phrase", () => {
    expect(
      failureOf({
        number: 1,
        title: "x",
        body: "Seen on v2.0.0, fine on v1.9.0.",
        labels: ["regression"],
        isIssue: true,
      })?.refs,
    ).toEqual(["v2.0.0"]);
  });
});

describe("prFromNode", () => {
  it("reads the first independent review, from comments or reviews", () => {
    expect(pr(2865).reviewedAt).toBe("2026-12-01T05:00:00Z");
    expect(pr(2904).reviewedAt).toBe("2026-12-02T01:00:00Z");
    expect(pr(103).reviewedAt).toBeNull();
  });

  it("is ready when first marked ready, or at creation when opened ready", () => {
    expect(pr(2865).readyAt).toBe("2026-12-01T02:00:00Z");
    expect(pr(2904).readyAt).toBe(pr(2904).createdAt);
  });

  it("keeps the body, labels, the merge commit and the head", () => {
    expect(pr(106)).toMatchObject({
      body: "A regression from v1.0.1.",
      labels: ["regression"],
      mergeSha: "m106",
      headSha: "head106",
    });
  });
});

describe("the release mapping", () => {
  it("maps each commit to the first release that holds it", () => {
    const index = releaseIndex(tags);
    expect(index.get("m2865")?.tag).toBe("v1.0.0");
    expect(index.get("m103")?.tag).toBe("v1.0.1");
    expect(index.get("m104")).toBeUndefined();
  });

  it("times a release by its publish, else its first run, else its tag", () => {
    const tagged = "2026-12-01T00:00:00Z";
    expect(
      releaseTime({
        published: "2026-12-02T00:00:00Z",
        firstRun: null,
        tagged,
      }),
    ).toEqual({ date: "2026-12-02T00:00:00Z", dateSource: "release" });
    expect(
      releaseTime({
        published: undefined,
        firstRun: "2026-12-01T05:00:00Z",
        tagged,
      }),
    ).toEqual({ date: "2026-12-01T05:00:00Z", dateSource: "workflow-run" });
    expect(
      releaseTime({ published: undefined, firstRun: null, tagged }),
    ).toEqual({ date: tagged, dateSource: "tag" });
  });
});

describe("ciStats", () => {
  it("leaves skipped and dynamic runs out, and re-runs a workflow on any event", () => {
    expect(ciStats(runsByHead.get("head2865"))).toEqual({
      workflows: 2,
      runs: 3,
      reruns: 1,
      needed: false,
    });
  });

  it("counts each extra attempt as a re-run that was needed", () => {
    expect(ciStats(runsByHead.get("head2904"))).toEqual({
      workflows: 2,
      runs: 4,
      reruns: 2,
      needed: true,
    });
  });

  it("needs a second run only when the one before it did not succeed", () => {
    expect(ciStats(runsByHead.get("head103"))).toEqual({
      workflows: 1,
      runs: 2,
      reruns: 1,
      needed: false,
    });
    expect(ciStats(runsByHead.get("head104"))).toEqual({
      workflows: 1,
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
  const m = computeMetrics({ prs, issues, tags, runsByHead, ...window });

  it("reports lead time to merge and to a release", () => {
    expect(m.leadTime.openToMergeHours).toEqual({ n: 6, median: 4, p90: 8 });
    expect(m.leadTime.mergeToReleaseHours).toEqual({
      n: 4,
      median: 19,
      p90: 29.6,
      unreleased: 2,
    });
    expect(m.leadTime.releaseTimeSources).toEqual({
      release: 3,
      "workflow-run": 1,
      tag: 1,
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
      n: 6,
      median: 4,
      p90: 7,
    });
  });

  it("reports workflows and re-runs per head", () => {
    expect(m.ci).toMatchObject({
      prsWithRuns: 4,
      totalRuns: 11,
      totalReruns: 5,
      prsNeedingRerun: 2,
      rerunFraction: 0.5,
    });
    expect(m.ci.workflowsPerHead.median).toBe(1.5);
    expect(m.ci.rerunsPerHead.median).toBe(1);
  });

  it("lists each failed change and the release that shipped what it undoes", () => {
    expect(
      m.changeFailure.failures.map(
        (f: { number: number; kind: string; brokenReleases: string[] }) => [
          f.number,
          f.kind,
          f.brokenReleases,
        ],
      ),
    ).toEqual([
      [2904, "reference", ["v1.0.0"]],
      [103, "revert", ["v1.0.0"]],
      [106, "label", ["v1.0.1"]],
      [900, "label", ["v1.1.0"]],
    ]);
    expect(m.changeFailure.failures[0]).toMatchObject({
      matched: ["as before #2865"],
      refs: ["#2865"],
      fixRelease: "v1.0.1",
    });
  });

  it("counts a release failed once, however many changes undo it", () => {
    const byTag = Object.fromEntries(
      m.changeFailure.perRelease.map((r: { tag: string }) => [r.tag, r]),
    );
    expect(byTag["v1.0.0"].failedBy).toEqual([2904, 103]);
    expect(byTag["v1.0.2"].failedBy).toEqual([]);
    expect(m.changeFailure).toMatchObject({
      releases: 5,
      failedReleases: 3,
      changeFailureRate: 0.6,
      failedChanges: 4,
    });
  });

  it("takes a PR merged before the window from knownPrs", () => {
    const earlier = computeMetrics({
      prs: [pr(2904)],
      knownPrs: new Map([[2865, "m2865"]]),
      tags,
      runsByHead,
      ...window,
    });
    expect(earlier.changeFailure.failures[0].brokenReleases).toEqual([
      "v1.0.0",
    ]);
  });

  it("reports throughput per week", () => {
    expect(m.throughput.perWeek).toEqual([
      { week: "2026-11-30", prsMerged: 4, releases: 4 },
      { week: "2026-12-07", prsMerged: 2, releases: 1 },
    ]);
    expect(m.throughput.prsMergedPerWeek).toBe(4.7);
    expect(m.throughput.releasesPerWeek).toBe(3.9);
  });

  it("escapes a backslash and a pipe in a table cell", () => {
    expect(cell("a\\|b\n c")).toBe("a\\\\\\|b c");
  });

  it("renders whole markdown tables that say what they cover", () => {
    const md = renderMarkdown(m);
    expect(md).toContain("Repository only");
    expect(md).toContain("lower bound");
    expect(md).toContain("| PR opened → merged | 6 | 4 h | 8 h |");
    expect(md).toContain("| v1.0.0 | 2026-12-02 00:00 | 2 | #2904, #103 |");
    expect(md).toContain(
      "| #2904 | reference | as before #2865 | #2865 | v1.0.0 |",
    );
    // Every table row sits under a header and a separator.
    const blocks = md.split("\n\n").filter((b) => b.startsWith("|"));
    expect(blocks.length).toBe(5);
    for (const block of blocks) {
      const rows = block.trim().split("\n");
      const separator = rows[1].slice(2, -2).split(" | ");
      for (const c of separator) expect(c).toMatch(/^-+:?$/);
      const width = rows[0].split(" | ").length;
      for (const row of rows) expect(row.split(" | ").length).toBe(width);
    }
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

  it("refuses an impossible date and a date with a time", () => {
    expect(() => parseArgs(["--since", "2026-02-30"], now)).toThrow(
      "YYYY-MM-DD",
    );
    expect(() => parseArgs(["--since", "2026-13-01"], now)).toThrow();
    expect(() => parseArgs(["--since", "2026-11-20T05:00"], now)).toThrow();
    expect(() => parseArgs(["--until", "2026-11-20Z"], now)).toThrow();
  });

  it("refuses a reversed or empty window", () => {
    expect(() =>
      parseArgs(["--since", "2026-12-01", "--until", "2026-11-01"], now),
    ).toThrow("--since must be before --until");
    expect(() =>
      parseArgs(["--since", "2026-12-01", "--until", "2026-12-01"], now),
    ).toThrow();
    expect(() => parseArgs(["--since", "2026-12-21"], now)).toThrow();
  });
});

describe("reading GitHub", () => {
  it("reads every page of a PR's comments and reviews", async () => {
    const node = {
      ...search.data.search.nodes[2],
      comments: {
        pageInfo: { hasNextPage: true, endCursor: "c1" },
        nodes: [{ createdAt: "2026-12-03T00:30:00Z", body: "first page" }],
      },
      reviews: {
        pageInfo: { hasNextPage: true, endCursor: "r1" },
        nodes: [],
      },
    };
    const pages: Record<string, unknown> = {
      "comments:c1": {
        pageInfo: { hasNextPage: true, endCursor: "c2" },
        nodes: [{ createdAt: "2026-12-03T00:40:00Z", body: "second page" }],
      },
      "comments:c2": {
        pageInfo: { hasNextPage: false, endCursor: null },
        nodes: [
          {
            createdAt: "2026-12-03T00:50:00Z",
            body: "Independent review summary at 1: fine",
          },
        ],
      },
      "reviews:r1": {
        pageInfo: { hasNextPage: false, endCursor: null },
        nodes: [
          {
            submittedAt: "2026-12-03T00:45:00Z",
            body: "Independent review summary at 0: earlier",
          },
        ],
      },
    };
    const asked: string[] = [];
    const complete = await completeNode(
      node,
      async (number: number, connection: string, cursor: string) => {
        asked.push(`${number}:${connection}:${cursor}`);
        return pages[`${connection}:${cursor}`];
      },
    );
    expect(asked).toEqual([
      "103:comments:c1",
      "103:comments:c2",
      "103:reviews:r1",
    ]);
    expect(complete.comments.nodes.length).toBe(3);
    expect(prFromNode(complete).reviewedAt).toBe("2026-12-03T00:45:00Z");
  });

  it("asks for no page when the first was the last", async () => {
    let calls = 0;
    await completeNode(search.data.search.nodes[0], async () => {
      calls += 1;
      return { pageInfo: { hasNextPage: false }, nodes: [] };
    });
    expect(calls).toBe(0);
  });

  it("marks a 404 as not found", () => {
    expect(ghError(["api", "x"], "gh: Not Found (HTTP 404)").notFound).toBe(
      true,
    );
    expect(ghError(["api", "x"], "gh: Server Error (HTTP 502)").notFound).toBe(
      false,
    );
  });

  it("retries a failure but not a 404", async () => {
    const waits: number[] = [];
    const wait = async (ms: number) => {
      waits.push(ms);
    };
    let calls = 0;
    await expect(
      withRetries(
        async () => {
          calls += 1;
          throw ghError(["api", "x"], "gh: Not Found (HTTP 404)");
        },
        { wait },
      ),
    ).rejects.toThrow("404");
    expect(calls).toBe(1);
    calls = 0;
    const answer = await withRetries(
      async () => {
        calls += 1;
        if (calls < 3)
          throw ghError(["api", "x"], "gh: Server Error (HTTP 502)");
        return "ok";
      },
      { wait },
    );
    expect(answer).toBe("ok");
    expect(waits).toEqual([2000, 4000]);
  });

  it("skips a number that is not a PR, and stops on any other failure", async () => {
    const read = async (n: number) => {
      if (n === 1) return { merge_commit_sha: "s1", merged_at: "2026-11-01" };
      if (n === 2) return { merge_commit_sha: null, merged_at: null };
      if (n === 3) throw ghError(["api", "x"], "gh: Not Found (HTTP 404)");
      throw ghError(["api", "x"], "gh: API rate limit exceeded (HTTP 403)");
    };
    expect(await readKnownPrs([1, 2, 3], read)).toEqual(new Map([[1, "s1"]]));
    await expect(readKnownPrs([1, 4], read)).rejects.toThrow("403");
  });
});
