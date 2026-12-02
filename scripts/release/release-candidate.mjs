#!/usr/bin/env node
// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Choose what a release run publishes, and plan it.
//
//   node scripts/release/release-candidate.mjs --branch <main|release/0.N.x> --creator <login> --out <dir>
//
// In order:
//  1. A release that was tagged but has no GitHub Release (a run that failed
//     after tagging) is finished first, at its tagged commit and versions.
//  2. Otherwise the candidate is the newest commit on the branch since its last
//     release that carries every gate mark (statuses.mjs) from the CI evidence
//     App. A commit whose gates failed is passed over, so a red day releases
//     the last green commit rather than nothing.
//  3. That commit is planned (next-release.mjs).
//
// Writes plan.json and notes.md to --out and prints the GitHub Actions outputs:
// `action` (release, resume or none), `sha`, `primary`, `publisher_version`,
// `dist_tag`, `docker_tags` and `latest`.

import { execFileSync } from "node:child_process";
import { appendFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { repo, request } from "./github.mjs";
import {
  linesFor,
  nextRelease,
  npmLatest,
  planWithAuthors,
  unfinishedRelease,
  writePlan,
} from "./next-release.mjs";
import { lastRelease } from "./git.mjs";
import { GATES, latestByContext, passed, readStatuses } from "./statuses.mjs";
import { LINES } from "./paths.mjs";

/** The series a release branch releases, or null for main. */
export function seriesOf(branch) {
  const match = /^release\/(0\.\d+)\.x$/.exec(branch);
  return match ? match[1] : null;
}

/**
 * The newest of `shas` (newest first) whose marks pass every gate, or null.
 * `marksOf(sha)` resolves to the latest trusted status per context.
 */
export async function newestPassing(shas, marksOf, gates = GATES) {
  for (const sha of shas) {
    if (passed(await marksOf(sha), gates)) return sha;
  }
  return null;
}

/** Where a release goes: npm dist-tag, Docker tags, GitHub's latest flag. */
export function destinations(branch, plan) {
  const publisher = plan.releases.find((r) => r.line === "publisher");
  const series = seriesOf(branch);
  const line = publisher
    ? publisher.version.split(".").slice(0, 2).join(".")
    : "";
  return {
    dist_tag: series ? `release-${series}.x` : "latest",
    docker_tags: publisher ? (series ? line : `latest ${line}`) : "",
    publisher_version: publisher?.version ?? "",
    latest: String(!series && plan.primary?.line === "publisher"),
  };
}

function git(...args) {
  return execFileSync("git", args, { encoding: "utf8" }).trim();
}

function option(name) {
  const index = process.argv.indexOf(`--${name}`);
  return index === -1 ? undefined : process.argv[index + 1];
}

/** The tags of the newest GitHub Releases. A tag name can hold a slash, so they are listed rather than looked up. */
async function releasedTags() {
  const tags = new Set();
  for (let page = 1; page <= 2; page++) {
    const releases = await request(
      "GET",
      `/repos/${repo()}/releases?per_page=100&page=${page}`,
    );
    for (const release of releases) tags.add(release.tag_name);
    if (releases.length < 100) break;
  }
  return tags;
}

function output(values) {
  const lines = Object.entries(values).map(([k, v]) => `${k}=${v}`);
  console.log(lines.join("\n"));
  if (process.env.GITHUB_OUTPUT) {
    appendFileSync(process.env.GITHUB_OUTPUT, `${lines.join("\n")}\n`);
  }
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const branch = option("branch");
  const creator = option("creator");
  const out = option("out");
  const series = seriesOf(branch);
  if (branch !== "main" && !series) {
    console.error(`release-candidate: ${branch} is not main or release/0.N.x`);
    process.exit(1);
  }
  const head = git("rev-parse", `origin/${branch}`);

  let plan = null;
  let action = "none";
  const released = await releasedTags();
  const unfinished = await unfinishedRelease({
    ref: head,
    series,
    hasRelease: async (tag) => released.has(tag),
  });
  if (unfinished) {
    console.error(
      `${unfinished.tags.join(", ")} has no GitHub Release; finishing it first`,
    );
    const tagged = new Map();
    for (const tag of unfinished.tags) {
      const line = LINES.find((l) => tag.startsWith(l.tagPrefix));
      if (linesFor(series).includes(line)) {
        tagged.set(line.id, tag.slice(line.tagPrefix.length));
      }
    }
    plan = await planWithAuthors(
      nextRelease({
        ref: unfinished.sha,
        series,
        skipSha: unfinished.sha,
        fallbackVersion: npmLatest,
      }),
      { tagged },
    );
    action = "resume";
  } else {
    const anchor = lastRelease(linesFor(series)[0], { ref: head, series });
    if (!anchor) throw new Error(`no release tag to count from on ${branch}`);
    const shas = git(
      "rev-list",
      "--first-parent",
      "--max-count=200",
      `${anchor.base}..${head}`,
    )
      .split("\n")
      .filter(Boolean);
    const candidate = await newestPassing(shas, async (sha) =>
      latestByContext(await readStatuses(sha), creator),
    );
    if (!candidate) {
      console.error(
        `No commit on ${branch} since ${anchor.tag} carries a passing ${GATES.join(" and ")}; nothing to release.`,
      );
    } else {
      plan = await planWithAuthors(
        nextRelease({ ref: candidate, series, fallbackVersion: npmLatest }),
      );
      if (plan.releases.length) action = "release";
      else console.error(`${candidate.slice(0, 7)} ships nothing new.`);
    }
  }

  if (plan && action !== "none") {
    writePlan(out, { ...plan, action, branch });
    output({
      action,
      sha: plan.sha,
      primary: plan.primary.tag,
      ...destinations(branch, plan),
    });
  } else {
    output({ action: "none" });
  }
}
