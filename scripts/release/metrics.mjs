#!/usr/bin/env node
// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Delivery metrics for this repository: how long a change takes to merge and
// to ship, how long it waits for review, how often CI is run again, how often
// a release is followed by a revert, a regression or a quick patch, and how
// much merges and ships each week.
//
//   metrics.mjs [--since YYYY-MM-DD] [--until YYYY-MM-DD] [--json]
//
// The window (default: the 28 days before --until, which defaults to now)
// selects the PRs merged in it and the release tags (v*) dated in it. It reads
// GitHub with the `gh` CLI (`gh api`, so `gh auth login` first) and the release
// tags from the local git repository, so fetch tags first.
//
// It covers the repository only. What the agents that made the changes cost in
// tokens is in the release ledger, not here.
//
// Definitions:
//
// - Lead time: PR created → merged; merged → the first v* tag whose history
//   holds the merge commit, at the tag's date. A fix cherry-picked onto a
//   release branch is a different commit, so its PR counts when main's commit
//   is first tagged.
// - Review wait: the PR's first ready-for-review event (its creation, when it
//   opened ready) → the first comment or review whose body starts with
//   REVIEW_PREFIX, and → merge. A review posted while the PR was still a draft
//   waits zero.
// - CI: the workflow runs GitHub lists for the PR's last head commit, skipped
//   runs left out. A re-run is a run of a workflow, on the same commit and for
//   the same event, beyond its first, plus each extra attempt of one run. A PR
//   needed a re-run when one of its runs was re-attempted, or a run of the same
//   workflow and event followed one that did not succeed.
// - Change failure: per release, the commits it shipped first whose subject is
//   a revert, and the PRs labelled `regression` it shipped; a release has a
//   follow-up patch when the next patch of its minor is tagged within 48 hours.

import { execFileSync, spawn } from "node:child_process";
import { fileURLToPath } from "node:url";
import { repo } from "./github.mjs";
import { releaseTags } from "./git.mjs";
import { LINES } from "./paths.mjs";

const PUBLISHER_LINE = LINES.find((line) => line.id === "publisher");

export const REVIEW_PREFIX = "Independent review summary at";
export const REGRESSION_LABEL = "regression";
export const FOLLOW_UP_HOURS = 48;
const HOUR = 3_600_000;
const DAY = 24 * HOUR;

// ---------------------------------------------------------------- the maths

/**
 * The q-quantile (0..1) of `values`, interpolated between the nearest ranks
 * (the usual "type 7" estimate, so q = 0.5 is the ordinary median). Null for
 * no values.
 */
export function quantile(values, q) {
  if (values.length === 0) return null;
  const sorted = [...values].sort((a, b) => a - b);
  const position = (sorted.length - 1) * q;
  const below = Math.floor(position);
  const above = Math.ceil(position);
  return sorted[below] + (sorted[above] - sorted[below]) * (position - below);
}

/** Count, median and p90 of a list of numbers. */
export function summarize(values) {
  return {
    n: values.length,
    median: quantile(values, 0.5),
    p90: quantile(values, 0.9),
  };
}

/** Whether a PR title or commit subject is a revert. */
export function isRevert(title) {
  return /^(Revert\b|revert(\([^)]*\))?!?:)/.test(title);
}

function hoursBetween(from, to) {
  return (Date.parse(to) - Date.parse(from)) / HOUR;
}

function round(x, digits = 1) {
  if (x === null || x === undefined) return null;
  const f = 10 ** digits;
  return Math.round(x * f) / f;
}

// ------------------------------------------------------------- the releases

/** `{ major, minor, patch }` of a v* tag, or null. */
export function parseTag(tag) {
  const m = /^v(\d+)\.(\d+)\.(\d+)$/.exec(tag);
  return m ? { major: +m[1], minor: +m[2], patch: +m[3] } : null;
}

/**
 * Which release first shipped each commit. `tags` is every release, oldest
 * first, each `{ tag, date, commits }` where `commits` is what that tag holds
 * and no earlier tag does (`{ sha, subject }`). Returns a map of sha → tag.
 */
export function releaseIndex(tags) {
  const firstTag = new Map();
  for (const t of tags) {
    for (const c of t.commits) if (!firstTag.has(c.sha)) firstTag.set(c.sha, t);
  }
  return firstTag;
}

/**
 * For each release, the next patch of its own minor, when it was tagged
 * within `hours` of it, else null.
 */
export function followUpPatches(tags, hours = FOLLOW_UP_HOURS) {
  const result = new Map();
  for (const t of tags) {
    const v = parseTag(t.tag);
    const next = v
      ? tags.find((o) => {
          const w = parseTag(o.tag);
          return (
            w &&
            w.major === v.major &&
            w.minor === v.minor &&
            w.patch === v.patch + 1
          );
        })
      : undefined;
    const within =
      next &&
      hoursBetween(t.date, next.date) >= 0 &&
      hoursBetween(t.date, next.date) <= hours;
    result.set(t.tag, within ? next.tag : null);
  }
  return result;
}

// ---------------------------------------------------------------------- CI

/**
 * The runs on one PR head: how many, how many were re-runs, and whether the PR
 * needed one. `runs` are GitHub workflow runs (`workflow_id`, `event`,
 * `run_attempt`, `conclusion`, `created_at`); skipped runs are not counted.
 */
export function ciStats(runs) {
  const counted = runs.filter((r) => r.conclusion !== "skipped");
  const groups = new Map();
  for (const r of counted) {
    const key = `${r.workflow_id}\u0000${r.event}`;
    if (!groups.has(key)) groups.set(key, []);
    groups.get(key).push(r);
  }
  let reruns = 0;
  let needed = false;
  for (const group of groups.values()) {
    group.sort((a, b) => Date.parse(a.created_at) - Date.parse(b.created_at));
    reruns += group.length - 1;
    for (const [i, r] of group.entries()) {
      const attempts = r.run_attempt ?? 1;
      reruns += attempts - 1;
      if (attempts > 1) needed = true;
      if (i > 0 && group[i - 1].conclusion !== "success") needed = true;
    }
  }
  return { runs: counted.length, reruns, needed };
}

// ----------------------------------------------------------------- weeks

/** The Monday (UTC, YYYY-MM-DD) of the week holding `iso`. */
export function weekOf(iso) {
  const d = new Date(iso);
  const day = (d.getUTCDay() + 6) % 7;
  const monday = new Date(
    Date.UTC(d.getUTCFullYear(), d.getUTCMonth(), d.getUTCDate() - day),
  );
  return monday.toISOString().slice(0, 10);
}

// --------------------------------------------------------------- metrics

function inWindow(iso, since, until) {
  const t = Date.parse(iso);
  return t >= Date.parse(since) && t < Date.parse(until);
}

/**
 * Every metric, from data already read.
 *
 * - `prs`: merged PRs, each `{ number, title, createdAt, mergedAt, readyAt,
 *   reviewedAt, labels, mergeSha, headSha }` (`reviewedAt` null when no
 *   independent review was posted).
 * - `tags`: every release, oldest first, as `releaseIndex` takes them.
 * - `runsByHead`: head sha → its workflow runs, for the PRs read.
 */
export function computeMetrics({ prs, tags, runsByHead, since, until }) {
  const merged = prs.filter((p) => inWindow(p.mergedAt, since, until));
  const index = releaseIndex(tags);
  const releases = tags.filter((t) => inWindow(t.date, since, until));

  // Lead time.
  const openToMerge = merged.map((p) => hoursBetween(p.createdAt, p.mergedAt));
  const shipped = [];
  let unreleased = 0;
  const prsByRelease = new Map();
  for (const p of merged) {
    const t = index.get(p.mergeSha);
    if (!t) {
      unreleased += 1;
      continue;
    }
    shipped.push(hoursBetween(p.mergedAt, t.date));
    if (!prsByRelease.has(t.tag)) prsByRelease.set(t.tag, []);
    prsByRelease.get(t.tag).push(p);
  }

  // Review wait.
  const reviewed = merged.filter((p) => p.reviewedAt);
  const readyToReview = reviewed.map((p) =>
    Math.max(0, hoursBetween(p.readyAt, p.reviewedAt)),
  );
  const readyToMerge = merged.map((p) =>
    Math.max(0, hoursBetween(p.readyAt, p.mergedAt)),
  );

  // CI.
  const perPr = merged
    .filter((p) => runsByHead.has(p.headSha))
    .map((p) => ciStats(runsByHead.get(p.headSha)));
  const neededRerun = perPr.filter((s) => s.needed).length;

  // Change failure.
  const follow = followUpPatches(tags);
  const perRelease = releases.map((t) => {
    const reverts = t.commits.filter((c) => isRevert(c.subject)).length;
    const regressions = (prsByRelease.get(t.tag) ?? []).filter((p) =>
      p.labels.includes(REGRESSION_LABEL),
    ).length;
    return {
      tag: t.tag,
      date: t.date,
      commits: t.commits.length,
      reverts,
      regressions,
      followUpPatch: follow.get(t.tag) ?? null,
    };
  });
  const failed = perRelease.filter((r) => r.reverts + r.regressions > 0);
  const patched = perRelease.filter((r) => r.followUpPatch);

  // Throughput.
  const weeks = new Map();
  const week = (iso) => {
    const w = weekOf(iso);
    if (!weeks.has(w)) weeks.set(w, { week: w, prsMerged: 0, releases: 0 });
    return weeks.get(w);
  };
  for (const p of merged) week(p.mergedAt).prsMerged += 1;
  for (const t of releases) week(t.date).releases += 1;
  const perWeek = [...weeks.values()].sort((a, b) =>
    a.week.localeCompare(b.week),
  );
  const spanWeeks = (Date.parse(until) - Date.parse(since)) / (7 * DAY);

  const hours = (s) => ({ n: s.n, median: round(s.median), p90: round(s.p90) });
  return {
    repository: repo(),
    since,
    until,
    leadTime: {
      openToMergeHours: hours(summarize(openToMerge)),
      mergeToReleaseHours: { ...hours(summarize(shipped)), unreleased },
    },
    reviewWait: {
      reviewedPrs: reviewed.length,
      mergedPrs: merged.length,
      readyToReviewHours: hours(summarize(readyToReview)),
      readyToMergeHours: hours(summarize(readyToMerge)),
    },
    ci: {
      prsWithRuns: perPr.length,
      runsPerHead: summarize(perPr.map((s) => s.runs)),
      rerunsPerHead: summarize(perPr.map((s) => s.reruns)),
      totalRuns: perPr.reduce((a, s) => a + s.runs, 0),
      totalReruns: perPr.reduce((a, s) => a + s.reruns, 0),
      prsNeedingRerun: neededRerun,
      rerunFraction: perPr.length ? round(neededRerun / perPr.length, 3) : null,
    },
    changeFailure: {
      releases: perRelease.length,
      releasesWithRevertOrRegression: failed.length,
      changeFailureRate: perRelease.length
        ? round(failed.length / perRelease.length, 3)
        : null,
      releasesWithFollowUpPatch: patched.length,
      followUpPatchRate: perRelease.length
        ? round(patched.length / perRelease.length, 3)
        : null,
      perRelease,
    },
    throughput: {
      prsMergedPerWeek: spanWeeks > 0 ? round(merged.length / spanWeeks) : null,
      releasesPerWeek:
        spanWeeks > 0 ? round(releases.length / spanWeeks) : null,
      perWeek,
    },
  };
}

// ---------------------------------------------------------------- render

function duration(h) {
  if (h === null || h === undefined) return "–";
  if (Math.abs(h) < 48) return `${round(h)} h`;
  return `${round(h / 24)} d`;
}

function pct(x) {
  return x === null || x === undefined ? "–" : `${round(x * 100)}%`;
}

function num(x) {
  return x === null || x === undefined ? "–" : String(round(x));
}

/** The metrics as markdown tables. */
export function renderMarkdown(m) {
  const lines = [];
  const row = (...cells) => lines.push(`| ${cells.join(" | ")} |`);
  lines.push(
    `## Delivery metrics, ${m.repository}, ${m.since.slice(0, 10)} to ${m.until.slice(0, 10)}`,
    "",
    "Repository only: agent token cost is in the release ledger.",
    "",
  );
  row("Metric", "n", "Median", "p90");
  row("---", "--:", "--:", "--:");
  const lt = m.leadTime;
  row(
    "PR opened → merged",
    lt.openToMergeHours.n,
    duration(lt.openToMergeHours.median),
    duration(lt.openToMergeHours.p90),
  );
  row(
    `Merged → in a release (${lt.mergeToReleaseHours.unreleased} not in a tag yet)`,
    lt.mergeToReleaseHours.n,
    duration(lt.mergeToReleaseHours.median),
    duration(lt.mergeToReleaseHours.p90),
  );
  const rw = m.reviewWait;
  row(
    `Ready → independent review (${rw.reviewedPrs} of ${rw.mergedPrs} PRs)`,
    rw.readyToReviewHours.n,
    duration(rw.readyToReviewHours.median),
    duration(rw.readyToReviewHours.p90),
  );
  row(
    "Ready → merged",
    rw.readyToMergeHours.n,
    duration(rw.readyToMergeHours.median),
    duration(rw.readyToMergeHours.p90),
  );
  const ci = m.ci;
  row(
    "Workflow runs per PR head",
    ci.runsPerHead.n,
    num(ci.runsPerHead.median),
    num(ci.runsPerHead.p90),
  );
  row(
    "Re-runs per PR head",
    ci.rerunsPerHead.n,
    num(ci.rerunsPerHead.median),
    num(ci.rerunsPerHead.p90),
  );
  lines.push("");
  row("Rate", "Value");
  row("---", "--:");
  row(
    `PRs that needed a CI re-run (${ci.prsNeedingRerun} of ${ci.prsWithRuns})`,
    pct(ci.rerunFraction),
  );
  row(
    `CI re-runs / runs (${ci.totalReruns} of ${ci.totalRuns})`,
    ci.totalRuns ? pct(ci.totalReruns / ci.totalRuns) : "–",
  );
  const cf = m.changeFailure;
  row(
    `Releases with a revert or regression (${cf.releasesWithRevertOrRegression} of ${cf.releases})`,
    pct(cf.changeFailureRate),
  );
  row(
    `Releases followed by a patch within ${FOLLOW_UP_HOURS} h (${cf.releasesWithFollowUpPatch} of ${cf.releases})`,
    pct(cf.followUpPatchRate),
  );
  row("PRs merged per week", num(m.throughput.prsMergedPerWeek));
  row("Releases per week", num(m.throughput.releasesPerWeek));
  lines.push("");
  row("Week of", "PRs merged", "Releases");
  row("---", "--:", "--:");
  for (const w of m.throughput.perWeek) row(w.week, w.prsMerged, w.releases);
  lines.push("");
  row(
    "Release",
    "Tagged",
    "Commits",
    "Reverts",
    "Regressions",
    `Patch within ${FOLLOW_UP_HOURS} h`,
  );
  row("---", "---", "--:", "--:", "--:", "---");
  for (const r of cf.perRelease) {
    row(
      r.tag,
      r.date.slice(0, 16).replace("T", " "),
      r.commits,
      r.reverts,
      r.regressions,
      r.followUpPatch ?? "",
    );
  }
  return `${lines.join("\n")}\n`;
}

// ------------------------------------------------------------ reading data

/** A `gh` call, tried again (three tries in all) when GitHub fails it. */
async function gh(args) {
  for (let attempt = 1; ; attempt++) {
    try {
      return await ghOnce(args);
    } catch (error) {
      if (attempt >= 3) throw error;
      await new Promise((r) => setTimeout(r, 2000 * attempt));
    }
  }
}

function ghOnce(args) {
  return new Promise((resolve, reject) => {
    const child = spawn("gh", args, { stdio: ["ignore", "pipe", "pipe"] });
    const out = [];
    const err = [];
    child.stdout.on("data", (d) => out.push(d));
    child.stderr.on("data", (d) => err.push(d));
    child.on("error", reject);
    child.on("close", (code) => {
      if (code === 0) resolve(Buffer.concat(out).toString("utf8"));
      else
        reject(
          new Error(`gh ${args.slice(0, 2).join(" ")}: ${Buffer.concat(err)}`),
        );
    });
  });
}

const PR_QUERY = `
query($q: String!, $cursor: String) {
  search(query: $q, type: ISSUE, first: 25, after: $cursor) {
    pageInfo { hasNextPage endCursor }
    nodes {
      ... on PullRequest {
        number title createdAt mergedAt
        headRefOid
        mergeCommit { oid }
        labels(first: 20) { nodes { name } }
        timelineItems(first: 1, itemTypes: [READY_FOR_REVIEW_EVENT]) {
          nodes { ... on ReadyForReviewEvent { createdAt } }
        }
        comments(first: 100) { nodes { createdAt body } }
        reviews(first: 50) { nodes { submittedAt body } }
      }
    }
  }
}`;

/** One PR as `computeMetrics` takes it, from the search result's node. */
export function prFromNode(node) {
  const reviews = [
    ...node.comments.nodes.map((c) => ({ at: c.createdAt, body: c.body })),
    ...node.reviews.nodes.map((r) => ({ at: r.submittedAt, body: r.body })),
  ]
    .filter((c) => c.at && c.body.trimStart().startsWith(REVIEW_PREFIX))
    .map((c) => c.at)
    .sort();
  return {
    number: node.number,
    title: node.title,
    createdAt: node.createdAt,
    mergedAt: node.mergedAt,
    readyAt: node.timelineItems.nodes[0]?.createdAt ?? node.createdAt,
    reviewedAt: reviews[0] ?? null,
    labels: node.labels.nodes.map((l) => l.name),
    mergeSha: node.mergeCommit?.oid ?? null,
    headSha: node.headRefOid,
  };
}

/**
 * The PRs merged in the window. Search answers at most 1000 results a query,
 * so the window is read a week at a time.
 */
async function readMergedPrs(since, until) {
  const prs = [];
  for (
    let from = Date.parse(since);
    from < Date.parse(until);
    from += 7 * DAY
  ) {
    const to = Math.min(from + 7 * DAY, Date.parse(until));
    const range = `${new Date(from).toISOString().slice(0, 19)}Z..${new Date(to - 1000).toISOString().slice(0, 19)}Z`;
    const q = `repo:${repo()} is:pr is:merged merged:${range}`;
    let cursor = null;
    do {
      const args = [
        "api",
        "graphql",
        "-f",
        `query=${PR_QUERY}`,
        "-f",
        `q=${q}`,
      ];
      if (cursor) args.push("-f", `cursor=${cursor}`);
      const { data } = JSON.parse(await gh(args));
      for (const node of data.search.nodes) prs.push(prFromNode(node));
      cursor = data.search.pageInfo.hasNextPage
        ? data.search.pageInfo.endCursor
        : null;
    } while (cursor);
  }
  return prs;
}

/** Each head's workflow runs, a few requests at a time. */
async function readRuns(heads, concurrency = 8) {
  const runsByHead = new Map();
  const queue = [...new Set(heads)];
  async function worker() {
    while (queue.length) {
      const sha = queue.shift();
      const pages = await gh([
        "api",
        "--paginate",
        "--jq",
        ".workflow_runs[] | {workflow_id, event, run_attempt, conclusion, created_at}",
        `repos/${repo()}/actions/runs?head_sha=${sha}&per_page=100`,
      ]);
      runsByHead.set(
        sha,
        pages
          .split("\n")
          .filter(Boolean)
          .map((line) => JSON.parse(line)),
      );
    }
  }
  await Promise.all(Array.from({ length: concurrency }, worker));
  return runsByHead;
}

function git(args) {
  return execFileSync("git", args, {
    encoding: "utf8",
    maxBuffer: 256 * 1024 * 1024,
    stdio: ["ignore", "pipe", "pipe"],
  });
}

/**
 * Every v* release, oldest first, with what each shipped first. Only releases
 * dated from `since` on are given commits (an earlier one ships nothing read
 * here), each counted against all the releases before it.
 */
function readReleases(since) {
  const tags = releaseTags(PUBLISHER_LINE)
    .map(({ tag }) => ({
      tag,
      date: new Date(
        git([
          "for-each-ref",
          "--format=%(creatordate:iso-strict)",
          `refs/tags/${tag}`,
        ]).trim(),
      ).toISOString(),
    }))
    .sort((a, b) => Date.parse(a.date) - Date.parse(b.date));
  const out = [];
  for (const [i, t] of tags.entries()) {
    if (Date.parse(t.date) < Date.parse(since)) {
      out.push({ ...t, commits: [] });
      continue;
    }
    const earlier = tags.slice(0, i).map((e) => e.tag);
    const log = git([
      "log",
      "--format=%H%x09%s",
      t.tag,
      ...(earlier.length ? ["--not", ...earlier] : []),
    ]);
    const commits = log
      .split("\n")
      .filter(Boolean)
      .map((line) => {
        const [sha, ...subject] = line.split("\t");
        return { sha, subject: subject.join("\t") };
      });
    out.push({ ...t, commits });
  }
  return out;
}

// -------------------------------------------------------------------- CLI

export function parseArgs(argv, now = new Date()) {
  const opts = { json: false, since: null, until: null };
  for (let i = 0; i < argv.length; i++) {
    const a = argv[i];
    if (a === "--json") opts.json = true;
    else if (a === "--since" || a === "--until") {
      const value = argv[++i];
      if (
        !/^\d{4}-\d{2}-\d{2}/.test(value ?? "") ||
        Number.isNaN(Date.parse(value))
      ) {
        throw new Error(`${a} takes a date, YYYY-MM-DD`);
      }
      opts[a.slice(2)] = new Date(value).toISOString();
    } else throw new Error(`unknown argument ${a}`);
  }
  opts.until ??= now.toISOString();
  opts.since ??= new Date(Date.parse(opts.until) - 28 * DAY).toISOString();
  return opts;
}

async function main() {
  let opts;
  try {
    opts = parseArgs(process.argv.slice(2));
  } catch (error) {
    console.error(
      `${error.message}\nusage: metrics.mjs [--since YYYY-MM-DD] [--until YYYY-MM-DD] [--json]`,
    );
    process.exit(2);
  }
  const prs = await readMergedPrs(opts.since, opts.until);
  const tags = readReleases(opts.since);
  const runsByHead = await readRuns(prs.map((p) => p.headSha));
  const metrics = computeMetrics({ prs, tags, runsByHead, ...opts });
  process.stdout.write(
    opts.json
      ? `${JSON.stringify(metrics, null, 2)}\n`
      : renderMarkdown(metrics),
  );
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  main().catch((error) => {
    console.error(error.message);
    process.exit(1);
  });
}
