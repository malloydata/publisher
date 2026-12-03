#!/usr/bin/env node
// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Choose what a release run does, and plan it.
//
//   node scripts/release/release-candidate.mjs --creator <login> --out <dir> --staged <dir>
//
// GH_TOKEN (the workflow's token) reads commit statuses and PR authors;
// RELEASE_TOKEN (the release App's) reads, downloads and deletes drafts, which
// only a token that can write contents sees.
// A release stages everything in a draft GitHub Release before it tags
// (RELEASING.md), so the drafts and tags this run finds say where the last run
// stopped. The release workflow runs one release at a time, so this run is the
// only one reading or changing them. In order:
//  1. A draft whose tag does not exist is a staging that never reached its
//     tag. It claimed nothing, so it is deleted.
//  2. A draft whose tag exists is a release that was tagged but not finished.
//     Everything it publishes is already built, checked and in the draft, so
//     it is finished first, from the draft: its plan and notes to --out, its
//     npm tarballs to --staged.
//  3. Otherwise the candidate is the newest commit on main since the newest
//     release tag that carries every gate mark (statuses.mjs) from the CI
//     evidence App, and it is planned (next-release.mjs). Its notes count from
//     the last published release, so the changes of a version that was tagged
//     and abandoned are in them.
//
// Prints the GitHub Actions outputs: `action` (release, resume or none),
// `sha`, `primary`, `publisher_version`, `dist_tag`, `docker_tags`, `latest`,
// and for a resume `digest`, the staged image.

import { execFileSync } from "node:child_process";
import { appendFileSync, existsSync, readFileSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { lastRelease } from "./git.mjs";
import { repo, request } from "./github.mjs";
import {
  nextRelease,
  npmLatest,
  planWithAuthors,
  writePlan,
} from "./next-release.mjs";
import { LINES } from "./paths.mjs";
import { GATES, latestByContext, passed, readStatuses } from "./statuses.mjs";

const PUBLISHER_LINE = LINES.find((line) => line.id === "publisher");

/** The staged image's digest, as a file in the draft. */
export const IMAGE_FILE = "image.txt";

/** The files a draft holds for the run that publishes it, and not for users. */
export const INTERNAL_FILES = ["plan.json", "notes.md", IMAGE_FILE];

/**
 * What the last run left: `resume`, the draft to finish (the one created
 * first, when there are several), and `stale`, the drafts to delete. Only
 * drafts named for a release tag count; `tagExists` says whether a git tag
 * exists.
 */
export function reconcile(releases, tagExists) {
  const drafts = releases.filter(
    (r) => r.draft && LINES.some((line) => r.tag.startsWith(line.tagPrefix)),
  );
  const stale = drafts.filter((r) => !tagExists(r.tag));
  const resumable = drafts
    .filter((r) => tagExists(r.tag))
    .sort((a, b) => a.id - b.id);
  return { resume: resumable[0] ?? null, stale };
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

const RELEASE_TOKEN = process.env.RELEASE_TOKEN;

/** Every GitHub Release, drafts included. */
async function listReleases() {
  const releases = [];
  for (let page = 1; ; page++) {
    const batch = await request(
      "GET",
      `/repos/${repo()}/releases?per_page=100&page=${page}`,
      undefined,
      { token: RELEASE_TOKEN },
    );
    for (const r of batch) {
      releases.push({ id: r.id, tag: r.tag_name, draft: r.draft });
    }
    if (batch.length < 100) return releases;
  }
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
  const staged = option("staged");
  const head = git("rev-parse", "origin/main");

  const releases = await listReleases();
  const tags = new Set(git("tag", "--list").split("\n").filter(Boolean));
  const { resume, stale } = reconcile(releases, (tag) => tags.has(tag));

  for (const draft of stale) {
    await request(
      "DELETE",
      `/repos/${repo()}/releases/${draft.id}`,
      undefined,
      { token: RELEASE_TOKEN },
    );
    console.error(
      `deleted the draft for ${draft.tag}: its staging never reached its tag`,
    );
  }

  if (resume) {
    console.error(`${resume.tag} was tagged but not finished; finishing it`);
    const download = (dir, ...patterns) =>
      execFileSync(
        "gh",
        [
          "release",
          "download",
          resume.tag,
          "--dir",
          dir,
          "--clobber",
          ...patterns.flatMap((p) => ["--pattern", p]),
        ],
        {
          stdio: ["ignore", 2, 2],
          env: { ...process.env, GH_TOKEN: RELEASE_TOKEN },
        },
      );
    download(out, ...INTERNAL_FILES);
    download(staged, "*.tgz");
    const plan = JSON.parse(readFileSync(path.join(out, "plan.json"), "utf8"));
    const image = path.join(out, IMAGE_FILE);
    output({
      action: "resume",
      sha: plan.sha,
      primary: plan.primary.tag,
      digest: existsSync(image) ? readFileSync(image, "utf8").trim() : "",
      ...destinations(plan),
    });
  } else {
    const finished = new Set(
      releases.filter((r) => !r.draft).map((r) => r.tag),
    );
    const newest = lastRelease(PUBLISHER_LINE, { ref: head });
    if (!newest) throw new Error("no release tag to count from on main");
    const shas = git(
      "rev-list",
      "--first-parent",
      "--max-count=200",
      `${newest.base}..${head}`,
    )
      .split("\n")
      .filter(Boolean);
    const candidate = await newestPassing(shas, async (sha) =>
      latestByContext(await readStatuses(sha), creator),
    );
    let plan = null;
    if (!candidate) {
      console.error(
        `No commit on main since ${newest.tag} carries a passing ${GATES.join(" and ")}; nothing to release.`,
      );
    } else {
      plan = await planWithAuthors(
        nextRelease({
          ref: candidate,
          fallbackVersion: npmLatest,
          finished: (tag) => finished.has(tag),
        }),
      );
      if (!plan.releases.length) {
        console.error(`${candidate.slice(0, 7)} ships nothing new.`);
        plan = null;
      }
    }
    if (plan) {
      writePlan(out, plan);
      output({
        action: "release",
        sha: plan.sha,
        primary: plan.primary.tag,
        digest: "",
        ...destinations(plan),
      });
    } else {
      output({ action: "none" });
    }
  }
}
