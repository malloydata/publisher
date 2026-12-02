#!/usr/bin/env node
// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Choose what a release run publishes, and plan it.
//
//   node scripts/release/release-candidate.mjs --creator <login> --out <dir>
//
// In order:
//  1. A release that was tagged but has no GitHub Release (a run that failed
//     after tagging) is finished first, at its tagged commit and versions.
//  2. Otherwise the candidate is the newest commit on main since the last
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
  nextRelease,
  npmLatest,
  planWithAuthors,
  unfinishedRelease,
  writePlan,
} from "./next-release.mjs";
import { lastRelease } from "./git.mjs";
import { GATES, latestByContext, passed, readStatuses } from "./statuses.mjs";
import { LINES } from "./paths.mjs";

const PUBLISHER_LINE = LINES.find((line) => line.id === "publisher");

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
export function destinations(plan) {
  const publisher = plan.releases.find((r) => r.line === "publisher");
  const line = publisher
    ? publisher.version.split(".").slice(0, 2).join(".")
    : "";
  return {
    dist_tag: "latest",
    docker_tags: publisher ? `latest ${line}` : "",
    publisher_version: publisher?.version ?? "",
    latest: String(plan.primary?.line === "publisher"),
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
  const creator = option("creator");
  const out = option("out");
  const head = git("rev-parse", "origin/main");

  let plan = null;
  let action = "none";
  const released = await releasedTags();
  const unfinished = await unfinishedRelease({
    ref: head,
    hasRelease: async (tag) => released.has(tag),
  });
  if (unfinished) {
    console.error(
      `${unfinished.tags.join(", ")} has no GitHub Release; finishing it first`,
    );
    const tagged = new Map();
    for (const tag of unfinished.tags) {
      const line = LINES.find((l) => tag.startsWith(l.tagPrefix));
      if (line) tagged.set(line.id, tag.slice(line.tagPrefix.length));
    }
    plan = await planWithAuthors(
      nextRelease({
        ref: unfinished.sha,
        skipSha: unfinished.sha,
        fallbackVersion: npmLatest,
      }),
      { tagged },
    );
    action = "resume";
  } else {
    const anchor = lastRelease(PUBLISHER_LINE, { ref: head });
    if (!anchor) throw new Error("no release tag to count from on main");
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
        `No commit on main since ${anchor.tag} carries a passing ${GATES.join(" and ")}; nothing to release.`,
      );
    } else {
      plan = await planWithAuthors(
        nextRelease({ ref: candidate, fallbackVersion: npmLatest }),
      );
      if (plan.releases.length) action = "release";
      else console.error(`${candidate.slice(0, 7)} ships nothing new.`);
    }
  }

  if (plan && action !== "none") {
    writePlan(out, { ...plan, action });
    output({
      action,
      sha: plan.sha,
      primary: plan.primary.tag,
      ...destinations(plan),
    });
  } else {
    output({ action: "none" });
  }
}
