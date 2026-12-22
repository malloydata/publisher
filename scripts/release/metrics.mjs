#!/usr/bin/env node
// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Delivery metrics for this repository: how long a change takes to merge and
// to ship, how long it waits for review, how often CI runs again, how often a
// release ships a change that a later fix or revert had to undo, and how much
// merges and ships each week.
//
//   metrics.mjs [--since YYYY-MM-DD] [--until YYYY-MM-DD] [--json]
//
// The window (default: the 28 days before --until, which defaults to now)
// selects the PRs merged in it, the regression issues opened in it and the
// releases (v* tags) made in it. It reads GitHub with the `gh` CLI (`gh api`,
// so `gh auth login` first) and the release tags from the local git
// repository, so fetch tags first.
//
// It covers the repository only. What the agents that made the changes cost in
// tokens is in the release ledger, not here.
//
// Definitions:
//
// - Release time: the GitHub release's `published_at`; for a tag with no
//   GitHub release, the first workflow run the tag started; failing both, the
//   tag's own date (a lightweight tag's is its commit's, which is too early).
// - Lead time: PR created → merged; merged → the release time of the first v*
//   tag whose history holds the merge commit. A fix cherry-picked onto a
//   release branch is a different commit, so its PR counts when main's commit
//   is first tagged.
// - Review wait: the PR's first ready-for-review event (its creation, when it
//   opened ready) → the first comment or review whose body starts with
//   REVIEW_PREFIX, and → merge. A review posted while the PR was still a draft
//   waits zero. Only a review posted on the PR as "Independent review summary
//   at …" counts, so the figure is empty while reviews go only to the session
//   or the ledger.
// - CI: the workflow runs GitHub lists for the PR's last head commit, skipped
//   runs and dynamic runs (CodeQL's "PR #N") left out. Workflows per head
//   counts distinct workflows. A re-run is an extra attempt of a run
//   (run_attempt > 1) or an extra run of the same workflow on the same commit.
//   A PR needed a re-run when a run was re-attempted, or a run followed one of
//   the same workflow that did not succeed.
// - Change failure: see FAILURE_DEFINITION.

import { execFileSync, spawn } from "node:child_process";
import { fileURLToPath } from "node:url";
import { repo } from "./github.mjs";
import { releaseTags } from "./git.mjs";
import { LINES } from "./paths.mjs";

const PUBLISHER_LINE = LINES.find((line) => line.id === "publisher");

export const REVIEW_PREFIX = "Independent review summary at";
export const REGRESSION_LABEL = "regression";
const HOUR = 3_600_000;
const DAY = 24 * HOUR;

export const FAILURE_DEFINITION =
  "A failed change is a revert, a PR or issue labelled `regression`, or a fix PR " +
  "whose title or body says it fixes a regression from a named PR or release " +
  '("as before #N", "regression from #N", "broke in vX.Y.Z"). A release failed ' +
  "when a later change fixes or reverts a change it shipped. This is a lower bound " +
  "until regressions are labelled consistently, and the newest releases have had " +
  "the least time to show a failure.";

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

function hoursBetween(from, to) {
  return (Date.parse(to) - Date.parse(from)) / HOUR;
}

function round(x, digits = 1) {
  if (x === null || x === undefined) return null;
  const f = 10 ** digits;
  return Math.round(x * f) / f;
}

// --------------------------------------------------------- failed changes

/** Whether a PR title or commit subject is a revert. */
export function isRevert(title) {
  return /^(Revert\b|revert(\([^)]*\))?!?:)/.test(title);
}

const isFix = (title) => /^fix(\([^)]*\))?!?:/.test(title);

const REF = String.raw`(#\d+|v\d+\.\d+\.\d+)`;

/**
 * The phrases that name the change a fix undoes. Deliberately narrow: each
 * needs a regression word and a PR number or release right after it.
 */
const REGRESSION_PHRASES = [
  new RegExp(String.raw`\bas (?:it was )?before ${REF}`, "gi"),
  new RegExp(
    String.raw`\bregress(?:ion|ed)\s+(?:(?:introduced|caused)\s+)?(?:from|in|by|since)\s+${REF}`,
    "gi",
  ),
  new RegExp(String.raw`\bbroken?\s+(?:in|by|since)\s+${REF}`, "gi"),
];

/** The regression phrases in `text`: `{ matched, ref }` each. */
export function regressionPhrases(text) {
  const found = [];
  for (const pattern of REGRESSION_PHRASES) {
    for (const m of (text ?? "").matchAll(pattern)) {
      found.push({ matched: m[0], ref: m[1] });
    }
  }
  return found;
}

/**
 * Why a PR or issue is a failed change, or null: `{ kind, matched, refs,
 * revertedTitle }`. `kind` is `revert`, `label` or `reference`; `refs` are
 * the PRs (`#N`) and releases (`vX.Y.Z`) it names as the change it undoes.
 */
export function failureOf(item) {
  const text = `${item.title}\n${item.body ?? ""}`;
  if (!item.isIssue && isRevert(item.title)) {
    const refs = [
      ...text.matchAll(/\bReverts\s+(?:[\w.-]+\/[\w.-]+)?#(\d+)/g),
    ].map((m) => `#${m[1]}`);
    const quoted = /^Revert "(.*)"$/.exec(item.title);
    return {
      kind: "revert",
      matched: [item.title],
      refs,
      revertedTitle: quoted ? quoted[1] : null,
    };
  }
  // A PR naming itself ("as before #N" in #N's own body) names no other change.
  const phrases = regressionPhrases(text).filter(
    (p) => p.ref !== `#${item.number}`,
  );
  const matched = [...new Set(phrases.map((p) => p.matched))];
  if (item.labels.includes(REGRESSION_LABEL)) {
    // A labelled issue with no phrase is taken to name the release it broke
    // in first.
    const first = /\bv\d+\.\d+\.\d+\b/.exec(text);
    const versions =
      item.isIssue && phrases.length === 0 && first ? [first[0]] : [];
    return {
      kind: "label",
      matched: [`label:${REGRESSION_LABEL}`, ...matched],
      refs: [...new Set([...phrases.map((p) => p.ref), ...versions])],
      revertedTitle: null,
    };
  }
  if (!item.isIssue && isFix(item.title) && phrases.length > 0) {
    return {
      kind: "reference",
      matched,
      refs: [...new Set(phrases.map((p) => p.ref))],
      revertedTitle: null,
    };
  }
  return null;
}

// ------------------------------------------------------------- the releases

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
 * The release time of a tag: its GitHub release's `published_at`, else the
 * first workflow run the tag started, else the tag's date in git.
 */
export function releaseTime({ published, firstRun, tagged }) {
  if (published) return { date: published, dateSource: "release" };
  if (firstRun) return { date: firstRun, dateSource: "workflow-run" };
  return { date: tagged, dateSource: "tag" };
}

// ---------------------------------------------------------------------- CI

/**
 * The runs on one PR head: how many distinct workflows ran, how many runs and
 * attempts there were, how many were re-runs, and whether the PR needed one.
 * `runs` are GitHub workflow runs (`workflow_id`, `event`, `run_attempt`,
 * `conclusion`, `created_at`); skipped and dynamic runs are not counted.
 */
export function ciStats(runs) {
  const counted = runs.filter(
    (r) => r.conclusion !== "skipped" && r.event !== "dynamic",
  );
  const groups = new Map();
  for (const r of counted) {
    if (!groups.has(r.workflow_id)) groups.set(r.workflow_id, []);
    groups.get(r.workflow_id).push(r);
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
  const attempts = counted.reduce((a, r) => a + (r.run_attempt ?? 1), 0);
  return { workflows: groups.size, runs: attempts, reruns, needed };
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
 * - `prs`: merged PRs, each `{ number, title, body, createdAt, mergedAt,
 *   readyAt, reviewedAt, labels, mergeSha, headSha }` (`reviewedAt` null when
 *   no independent review was posted).
 * - `issues`: issues labelled `regression`, each `{ number, title, body,
 *   labels, createdAt, isIssue: true }`.
 * - `knownPrs`: number → merge sha for PRs a failure names that are not in
 *   `prs` (merged before the window).
 * - `tags`: every release, oldest first, as `releaseIndex` takes them, each
 *   with its `date` and `dateSource`.
 * - `runsByHead`: head sha → its workflow runs, for the PRs read.
 */
export function computeMetrics({
  prs,
  issues = [],
  knownPrs = new Map(),
  tags,
  runsByHead,
  since,
  until,
}) {
  const merged = prs.filter((p) => inWindow(p.mergedAt, since, until));
  const index = releaseIndex(tags);
  const releases = tags.filter((t) => inWindow(t.date, since, until));
  const byNumber = new Map(prs.map((p) => [p.number, p]));
  const shipOf = (sha) => (sha ? (index.get(sha) ?? null) : null);

  // Lead time.
  const openToMerge = merged.map((p) => hoursBetween(p.createdAt, p.mergedAt));
  const shipped = [];
  let unreleased = 0;
  for (const p of merged) {
    const t = shipOf(p.mergeSha);
    if (t) shipped.push(hoursBetween(p.mergedAt, t.date));
    else unreleased += 1;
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
  const totalRuns = perPr.reduce((a, s) => a + s.runs, 0);
  const totalReruns = perPr.reduce((a, s) => a + s.reruns, 0);

  // Change failure: each failed change, and the release that shipped what it
  // undoes.
  const tagByName = new Map(tags.map((t) => [t.tag, t]));
  const releaseOfRef = (ref) => {
    if (ref.startsWith("v")) return tagByName.get(ref) ?? null;
    const n = Number(ref.slice(1));
    return shipOf(byNumber.get(n)?.mergeSha ?? knownPrs.get(n) ?? null);
  };
  const failures = [];
  const candidates = [
    ...merged.map((p) => ({ ...p, isIssue: false })),
    ...issues.filter((i) => inWindow(i.createdAt, since, until)),
  ];
  for (const item of candidates) {
    const why = failureOf(item);
    if (!why) continue;
    const refs = [...why.refs];
    if (why.revertedTitle) {
      const original = prs
        .filter(
          (p) =>
            p.title === why.revertedTitle &&
            p.number !== item.number &&
            Date.parse(p.mergedAt) <= Date.parse(item.mergedAt),
        )
        .sort((a, b) => Date.parse(b.mergedAt) - Date.parse(a.mergedAt))[0];
      if (original && !refs.includes(`#${original.number}`)) {
        refs.push(`#${original.number}`);
      }
    }
    const fixRelease = item.isIssue ? null : shipOf(item.mergeSha);
    // A release failed when it shipped the change and the fix came later.
    const broken = [
      ...new Set(
        refs
          .map(releaseOfRef)
          .filter((t) => t && t !== fixRelease)
          .map((t) => t.tag),
      ),
    ];
    failures.push({
      number: item.number,
      isIssue: Boolean(item.isIssue),
      kind: why.kind,
      title: item.title,
      matched: why.matched,
      refs,
      brokenReleases: broken,
      fixRelease: fixRelease?.tag ?? null,
    });
  }
  const failedBy = new Map();
  for (const f of failures) {
    for (const tag of f.brokenReleases) {
      if (!failedBy.has(tag)) failedBy.set(tag, []);
      failedBy.get(tag).push(f.number);
    }
  }
  const perRelease = releases.map((t) => ({
    tag: t.tag,
    date: t.date,
    dateSource: t.dateSource ?? "tag",
    commits: t.commits.length,
    failedBy: failedBy.get(t.tag) ?? [],
  }));
  const failed = perRelease.filter((r) => r.failedBy.length > 0);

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
  const sources = {};
  for (const r of perRelease) {
    sources[r.dateSource] = (sources[r.dateSource] ?? 0) + 1;
  }
  return {
    repository: repo(),
    since,
    until,
    leadTime: {
      openToMergeHours: hours(summarize(openToMerge)),
      mergeToReleaseHours: { ...hours(summarize(shipped)), unreleased },
      releaseTimeSources: sources,
    },
    reviewWait: {
      reviewedPrs: reviewed.length,
      mergedPrs: merged.length,
      readyToReviewHours: hours(summarize(readyToReview)),
      readyToMergeHours: hours(summarize(readyToMerge)),
    },
    ci: {
      prsWithRuns: perPr.length,
      workflowsPerHead: summarize(perPr.map((s) => s.workflows)),
      rerunsPerHead: summarize(perPr.map((s) => s.reruns)),
      totalRuns,
      totalReruns,
      prsNeedingRerun: neededRerun,
      rerunFraction: perPr.length ? round(neededRerun / perPr.length, 3) : null,
    },
    changeFailure: {
      definition: FAILURE_DEFINITION,
      releases: perRelease.length,
      failedReleases: failed.length,
      changeFailureRate: perRelease.length
        ? round(failed.length / perRelease.length, 3)
        : null,
      failedChanges: failures.length,
      failures,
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

/** Text safe inside a markdown table cell. */
export function cell(text) {
  return String(text)
    .replace(/\\/g, "\\\\")
    .replace(/\|/g, "\\|")
    .replace(/\s+/g, " ");
}

/** The metrics as markdown: each table with its header and separator. */
export function renderMarkdown(m) {
  const lines = [];
  const table = (header, align, rows) => {
    lines.push(`| ${header.map(cell).join(" | ")} |`);
    lines.push(`| ${align.join(" | ")} |`);
    for (const r of rows) lines.push(`| ${r.map(cell).join(" | ")} |`);
    lines.push("");
  };
  const lt = m.leadTime;
  const rw = m.reviewWait;
  const ci = m.ci;
  const cf = m.changeFailure;
  const sources = Object.entries(lt.releaseTimeSources)
    .map(([k, v]) => `${v} from ${k}`)
    .join(", ");
  lines.push(
    `## Delivery metrics, ${m.repository}, ${m.since.slice(0, 10)} to ${m.until.slice(0, 10)}`,
    "",
    "Repository only: agent token cost is in the release ledger.",
    `Release time is the GitHub release's publish time, else the tag's first workflow run, else the tag date (${sources || "no releases"}).`,
    "",
  );
  const triple = (label, s, fmt) => [label, s.n, fmt(s.median), fmt(s.p90)];
  table(
    ["Metric", "n", "Median", "p90"],
    ["---", "--:", "--:", "--:"],
    [
      triple("PR opened → merged", lt.openToMergeHours, duration),
      triple(
        `Merged → in a release (${lt.mergeToReleaseHours.unreleased} not in a tag yet)`,
        lt.mergeToReleaseHours,
        duration,
      ),
      triple(
        `Ready → independent review posted on the PR as "${REVIEW_PREFIX} …"; empty while reviews go only to the session or ledger (${rw.reviewedPrs} of ${rw.mergedPrs} PRs)`,
        rw.readyToReviewHours,
        duration,
      ),
      triple("Ready → merged", rw.readyToMergeHours, duration),
      triple("Workflows per PR head", ci.workflowsPerHead, num),
      triple("Re-runs per PR head", ci.rerunsPerHead, num),
    ],
  );
  table(
    ["Rate", "Value"],
    ["---", "--:"],
    [
      [
        `PRs that needed a CI re-run (${ci.prsNeedingRerun} of ${ci.prsWithRuns})`,
        pct(ci.rerunFraction),
      ],
      [
        `CI re-runs / runs and attempts (${ci.totalReruns} of ${ci.totalRuns})`,
        ci.totalRuns ? pct(ci.totalReruns / ci.totalRuns) : "–",
      ],
      [
        `Change failure rate: failed releases (${cf.failedReleases} of ${cf.releases})`,
        pct(cf.changeFailureRate),
      ],
      ["Failed changes found", cf.failedChanges],
      ["PRs merged per week", num(m.throughput.prsMergedPerWeek)],
      ["Releases per week", num(m.throughput.releasesPerWeek)],
    ],
  );
  lines.push(cf.definition, "");
  if (cf.failures.length > 0) {
    table(
      ["Failed change", "Kind", "Matched", "Undoes", "Failed release"],
      ["---", "---", "---", "---", "---"],
      cf.failures.map((f) => [
        `${f.isIssue ? "issue " : ""}#${f.number}`,
        f.kind,
        f.matched.join("; "),
        f.refs.join(", ") || "–",
        f.brokenReleases.join(", ") || "–",
      ]),
    );
  }
  table(
    ["Week of", "PRs merged", "Releases"],
    ["---", "--:", "--:"],
    m.throughput.perWeek.map((w) => [w.week, w.prsMerged, w.releases]),
  );
  table(
    ["Release", "Released (UTC)", "Commits", "Failed by"],
    ["---", "---", "--:", "---"],
    cf.perRelease.map((r) => [
      r.tag,
      r.date.slice(0, 16).replace("T", " "),
      r.commits,
      r.failedBy.map((n) => `#${n}`).join(", "),
    ]),
  );
  return `${lines.join("\n").trimEnd()}\n`;
}

// ------------------------------------------------------------ reading data

/**
 * `call()`, tried again (`tries` in all) when it fails, except on a 404,
 * which no retry changes.
 */
export async function withRetries(
  call,
  { tries = 3, wait = (ms) => new Promise((r) => setTimeout(r, ms)) } = {},
) {
  for (let attempt = 1; ; attempt++) {
    try {
      return await call();
    } catch (error) {
      if (error.notFound || attempt >= tries) throw error;
      await wait(2000 * attempt);
    }
  }
}

/** A `gh` call, tried again when GitHub fails it. */
function gh(args) {
  return withRetries(() => ghOnce(args));
}

/** The error a failed `gh` call rejects with; `notFound` on an HTTP 404. */
export function ghError(args, stderr) {
  const error = new Error(`gh ${args.slice(0, 2).join(" ")}: ${stderr}`);
  error.notFound = /\bHTTP 404\b/.test(stderr);
  return error;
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
      else reject(ghError(args, Buffer.concat(err).toString("utf8")));
    });
  });
}

/** Every JSON line a paginated `gh api --jq` call prints. */
async function ghLines(path, jq) {
  const out = await gh(["api", "--paginate", "--jq", jq, path]);
  return out
    .split("\n")
    .filter(Boolean)
    .map((line) => JSON.parse(line));
}

const PR_QUERY = `
query($q: String!, $cursor: String) {
  search(query: $q, type: ISSUE, first: 25, after: $cursor) {
    pageInfo { hasNextPage endCursor }
    nodes {
      ... on PullRequest {
        number title body createdAt mergedAt
        headRefOid
        mergeCommit { oid }
        labels(first: 20) { nodes { name } }
        timelineItems(first: 1, itemTypes: [READY_FOR_REVIEW_EVENT]) {
          nodes { ... on ReadyForReviewEvent { createdAt } }
        }
        comments(first: 100) {
          pageInfo { hasNextPage endCursor }
          nodes { createdAt body }
        }
        reviews(first: 50) {
          pageInfo { hasNextPage endCursor }
          nodes { submittedAt body }
        }
      }
    }
  }
}`;

/** The next page of a PR's comments or reviews. */
const MORE_QUERY = (connection, fields) => `
query($owner: String!, $name: String!, $number: Int!, $cursor: String) {
  repository(owner: $owner, name: $name) {
    pullRequest(number: $number) {
      ${connection}(first: 100, after: $cursor) {
        pageInfo { hasNextPage endCursor }
        nodes { ${fields} }
      }
    }
  }
}`;

/**
 * A search node with every comment and review, not only the first page of
 * each. `fetchPage(number, connection, cursor)` answers the next page as
 * `{ pageInfo, nodes }`.
 */
export async function completeNode(node, fetchPage) {
  const out = { ...node };
  for (const connection of ["comments", "reviews"]) {
    const nodes = [...node[connection].nodes];
    let info = node[connection].pageInfo;
    while (info?.hasNextPage) {
      const page = await fetchPage(node.number, connection, info.endCursor);
      nodes.push(...page.nodes);
      info = page.pageInfo;
    }
    out[connection] = { nodes };
  }
  return out;
}

async function fetchMore(number, connection, cursor) {
  const [owner, name] = repo().split("/");
  const fields =
    connection === "comments" ? "createdAt body" : "submittedAt body";
  const { data } = JSON.parse(
    await gh([
      "api",
      "graphql",
      "-f",
      `query=${MORE_QUERY(connection, fields)}`,
      "-f",
      `owner=${owner}`,
      "-f",
      `name=${name}`,
      "-F",
      `number=${number}`,
      "-f",
      `cursor=${cursor}`,
    ]),
  );
  return data.repository.pullRequest[connection];
}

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
    body: node.body ?? "",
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
      for (const node of data.search.nodes) {
        prs.push(prFromNode(await completeNode(node, fetchMore)));
      }
      cursor = data.search.pageInfo.hasNextPage
        ? data.search.pageInfo.endCursor
        : null;
    } while (cursor);
  }
  return prs;
}

/** The issues labelled `regression` opened from `since` on. */
async function readRegressionIssues(since) {
  const issues = await ghLines(
    `repos/${repo()}/issues?labels=${REGRESSION_LABEL}&state=all&since=${since}&per_page=100`,
    ".[] | select(.pull_request == null) | {number, title, body, created_at, labels: [.labels[].name]}",
  );
  return issues.map((i) => ({
    number: i.number,
    title: i.title,
    body: i.body ?? "",
    labels: i.labels,
    createdAt: i.created_at,
    isIssue: true,
  }));
}

/**
 * The merge commit of each PR number, for PRs merged before the window.
 * `read(n)` answers `{ merge_commit_sha, merged_at }`. A 404 (an issue
 * number, or no such PR) means nothing shipped it; any other failure stops
 * the run, since a missing merge commit would understate the failures.
 */
export async function readKnownPrs(numbers, read = readPull) {
  const known = new Map();
  for (const n of numbers) {
    let pr;
    try {
      pr = await read(n);
    } catch (error) {
      if (error.notFound) continue;
      throw error;
    }
    if (pr.merged_at) known.set(n, pr.merge_commit_sha);
  }
  return known;
}

async function readPull(n) {
  const [pr] = await ghLines(
    `repos/${repo()}/pulls/${n}`,
    "{merge_commit_sha, merged_at}",
  );
  return pr;
}

/** Each head's workflow runs, a few requests at a time. */
async function readRuns(heads, concurrency = 8) {
  const runsByHead = new Map();
  const queue = [...new Set(heads)];
  async function worker() {
    while (queue.length) {
      const sha = queue.shift();
      runsByHead.set(
        sha,
        await ghLines(
          `repos/${repo()}/actions/runs?head_sha=${sha}&per_page=100`,
          ".workflow_runs[] | {workflow_id, event, run_attempt, conclusion, created_at}",
        ),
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
 * Every v* release, oldest first, at its release time, with what each shipped
 * first. Only releases from `since` on are given commits (an earlier one ships
 * nothing read here), each counted against all the releases before it.
 */
async function readReleases(since) {
  const published = new Map(
    (
      await ghLines(
        `repos/${repo()}/releases?per_page=100`,
        ".[] | select(.draft | not) | {tag_name, published_at}",
      )
    ).map((r) => [r.tag_name, r.published_at]),
  );
  const tags = [];
  for (const { tag } of releaseTags(PUBLISHER_LINE)) {
    const tagged = new Date(
      git([
        "for-each-ref",
        "--format=%(creatordate:iso-strict)",
        `refs/tags/${tag}`,
      ]).trim(),
    ).toISOString();
    let firstRun = null;
    if (
      !published.has(tag) &&
      Date.parse(tagged) >= Date.parse(since) - 7 * DAY
    ) {
      const runs = await ghLines(
        `repos/${repo()}/actions/runs?branch=${tag}&per_page=100`,
        ".workflow_runs[] | .created_at",
      );
      firstRun = runs.sort()[0] ?? null;
    }
    tags.push({
      tag,
      ...releaseTime({ published: published.get(tag), firstRun, tagged }),
    });
  }
  tags.sort((a, b) => Date.parse(a.date) - Date.parse(b.date));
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
      // A calendar date, read as UTC midnight; one that does not round-trip
      // (2026-02-30) is not a date.
      const date = /^\d{4}-\d{2}-\d{2}$/.test(value ?? "")
        ? new Date(`${value}T00:00:00Z`)
        : null;
      if (
        !date ||
        Number.isNaN(date.getTime()) ||
        date.toISOString().slice(0, 10) !== value
      ) {
        throw new Error(`${a} takes a date, YYYY-MM-DD`);
      }
      opts[a.slice(2)] = date.toISOString();
    } else throw new Error(`unknown argument ${a}`);
  }
  opts.until ??= now.toISOString();
  opts.since ??= new Date(Date.parse(opts.until) - 28 * DAY).toISOString();
  if (Date.parse(opts.since) >= Date.parse(opts.until)) {
    throw new Error("--since must be before --until");
  }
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
  const issues = await readRegressionIssues(opts.since);
  const seen = new Set(prs.map((p) => p.number));
  const named = new Set();
  for (const item of [...prs, ...issues]) {
    for (const ref of failureOf(item)?.refs ?? []) {
      const n = Number(ref.slice(1));
      if (ref.startsWith("#") && !seen.has(n)) named.add(n);
    }
  }
  const knownPrs = await readKnownPrs([...named]);
  const tags = await readReleases(opts.since);
  const runsByHead = await readRuns(prs.map((p) => p.headSha));
  const metrics = computeMetrics({
    prs,
    issues,
    knownPrs,
    tags,
    runsByHead,
    ...opts,
  });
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
