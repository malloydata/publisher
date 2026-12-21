#!/usr/bin/env node
// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// A release's record: what it staged, written into the message of each of its
// annotated tags when the release is tagged.
//
//   node scripts/release/record.mjs tag --sha <commit> --tags <tag,...> \
//        [--digest <image digest>] [--dlt-digest <-dlt image digest>]
//        [--dlt-image <true|false>] [--computed <version>] <tarball>...
//        creates each tag, annotated with the record (GH_TOKEN: the release
//        App's); a tag that already exists with the same record is fine.
//        --computed names the version an admin's override replaced
//   node scripts/release/record.mjs tag --from-tag <tag>
//        creates any tag <tag>'s record lists that does not exist yet
//   node scripts/release/record.mjs verify --tag <tag> --head <ref>
//        reads <tag>'s record from git and checks it can be resumed: every tag
//        it lists that exists carries the same record on the same commit,
//        which is on <head>'s history (a listed tag that does not exist yet is
//        one a failed run did not get to; resuming creates it); prints sha=,
//        digest=, dlt_digest= and tags= (GitHub outputs)
//
// Only the release App creates release tags, and the tag ruleset lets nobody
// move or delete one, so the record is the one account of a staged release
// that only the release path can write. A draft GitHub Release can be edited by
// anyone with push access, so a resumed release checks everything it takes
// from its draft against the record: the commit, each tarball's integrity, and
// the digests of the image and of its -dlt variant, which it takes from the
// record alone. A record from before the -dlt image has no `image-dlt` line.

import { execFileSync } from "node:child_process";
import { appendFileSync, readFileSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { repo, request } from "./github.mjs";
import { LINES } from "./paths.mjs";
import { compareVersions } from "./plan.mjs";
import { integrityOf } from "./publish-npm.mjs";

const HEADER = "Publisher release record";

/**
 * A record's tag message. `override`, when an admin chose the Publisher
 * version, holds the version the plan computed and the one chosen.
 */
export function formatRecord({
  sha,
  tags,
  tarballs,
  digest = "",
  dltDigest = "",
  override = null,
}) {
  return [
    HEADER,
    "",
    `commit ${sha}`,
    ...tags.map((tag) => `tag ${tag}`),
    ...tarballs.map(({ file, integrity }) => `npm ${file} ${integrity}`),
    ...(digest ? [`image ${digest}`] : []),
    ...(dltDigest ? [`image-dlt ${dltDigest}`] : []),
    ...(override ? [`override ${override.computed} ${override.version}`] : []),
    "",
  ].join("\n");
}

/**
 * The refusal, before any tag exists, of a release that staged an image but not
 * its -dlt image. Only a commit that predates the -dlt image (`dltImage` is
 * "false") may have none; anything else, an absent flag included, may not.
 */
export function checkDltDigest({ digest, dltDigest, dltImage }) {
  if (digest && !dltDigest && dltImage !== "false") {
    throw new Error(
      "the release staged an image but no -dlt image, and the plan did not say its commit predates the -dlt image: nothing is tagged",
    );
  }
}

/** The override a release's tags carry, given the version it replaced. */
export function overrideOf(tags, computed) {
  if (!computed) return null;
  const line = LINES.find((l) => l.id === "publisher");
  const tag = tags.find((t) => t.startsWith(line.tagPrefix));
  if (!tag)
    throw new Error("an override names a Publisher tag, and none is listed");
  return { computed, version: tag.slice(line.tagPrefix.length) };
}

/** A tag message's record, or null when the message is not one. */
export function parseRecord(message) {
  const lines = message.split("\n").map((line) => line.trim());
  if (lines[0] !== HEADER) return null;
  const record = {
    sha: null,
    tags: [],
    tarballs: [],
    digest: "",
    dltDigest: "",
    override: null,
  };
  for (const line of lines.slice(1)) {
    const [kind, ...rest] = line.split(" ");
    if (kind === "commit") record.sha = rest[0];
    else if (kind === "tag") record.tags.push(rest[0]);
    else if (kind === "npm") {
      record.tarballs.push({ file: rest[0], integrity: rest[1] });
    } else if (kind === "image") record.digest = rest[0];
    else if (kind === "image-dlt") record.dltDigest = rest[0];
    else if (kind === "override") {
      record.override = { computed: rest[0], version: rest[1] };
    }
  }
  return /^[0-9a-f]{40}$/.test(record.sha ?? "") ? record : null;
}

/**
 * The problems with resuming from `files` (name → bytes, the draft's tarballs)
 * against `record`: a tarball the record names that is missing or differs.
 * Files the record does not name are not published, so they are not problems.
 */
export function checkTarballs(record, files) {
  const problems = [];
  for (const { file, integrity } of record.tarballs) {
    const bytes = files.get(file);
    if (!bytes) problems.push(`${file} is not in the draft`);
    else if (integrityOf(bytes) !== integrity) {
      problems.push(`${file} in the draft is not the tarball that was staged`);
    }
  }
  return problems;
}

/** The record a local tag carries, or null for a lightweight or other tag. */
export function localRecord(tag, cwd = process.cwd()) {
  const git = (...args) =>
    execFileSync("git", args, { cwd, encoding: "utf8" }).trim();
  let type;
  try {
    type = git("cat-file", "-t", `refs/tags/${tag}`);
  } catch {
    return null;
  }
  if (type !== "tag") return null;
  const raw = git("cat-file", "tag", `refs/tags/${tag}`);
  return parseRecord(raw.slice(raw.indexOf("\n\n") + 2));
}

/**
 * The problems with resuming the release `tag` names, from local git: its
 * record must exist, every tag it lists that exists must carry the same record
 * and name its commit, and that commit must be on `head`'s history. `missing`
 * lists the tags the record names that do not exist yet: tags are created one
 * at a time, so a run can stop partway, and resuming creates the rest.
 */
export function verifyRecord(tag, head, cwd = process.cwd()) {
  const git = (...args) =>
    execFileSync("git", args, { cwd, encoding: "utf8" }).trim();
  const record = localRecord(tag, cwd);
  if (!record) {
    return {
      record: null,
      problems: [`${tag} carries no release record`],
      missing: [],
    };
  }
  const problems = [];
  const missing = [];
  if (!record.tags.includes(tag))
    problems.push(`${tag}'s record does not list it`);
  for (const listed of record.tags) {
    try {
      git("rev-parse", "--verify", "--quiet", `refs/tags/${listed}`);
    } catch {
      missing.push(listed);
      continue;
    }
    const other = localRecord(listed, cwd);
    if (!other || formatRecord(other) !== formatRecord(record)) {
      problems.push(`${listed} does not carry ${tag}'s record`);
      continue;
    }
    if (git("rev-list", "-n", "1", `refs/tags/${listed}`) !== record.sha) {
      problems.push(`${listed} does not name ${record.sha}`);
    }
  }
  try {
    git("merge-base", "--is-ancestor", record.sha, head);
  } catch {
    problems.push(`${record.sha} is not on ${head}`);
  }
  return { record, problems, missing };
}

/**
 * The release tags whose releases finished. A tag a release made (it carries
 * a record) is finished only when its commit carries the `publisher/release`
 * success mark naming the release's first tag, which only the release run's
 * last job posts, through the CI evidence App: a GitHub Release someone
 * published by hand does not count. A tag the old process made has no record,
 * and is finished when its GitHub Release is published. `marksOf(sha)`
 * resolves to the CI evidence App's latest status per context.
 *
 * Each line's tags are read newest first, and the marks only down to its
 * newest finished release: a release starts only once the one before it
 * finished or was abandoned, so every older tag counts as finished. An
 * abandoned tag counted so shipped nothing, which is what `abandon` checks
 * before it gives up on one. The reads stay bounded as releases accumulate.
 */
export async function finishedTags({ releases, marksOf, cwd = process.cwd() }) {
  const published = new Set(releases.filter((r) => !r.draft).map((r) => r.tag));
  const refs = execFileSync(
    "git",
    [
      "for-each-ref",
      "--format=%(refname:short)%09%(objecttype)",
      "refs/tags/v*",
      "refs/tags/@malloy-publisher/",
    ],
    { cwd, encoding: "utf8" },
  )
    .split("\n")
    .filter(Boolean)
    .map((line) => line.split("\t"));
  const finished = new Set();
  const byRelease = new Map();
  for (const line of LINES) {
    const tags = refs
      .filter(([tag]) => tag.startsWith(line.tagPrefix))
      .map(([tag, type]) => ({
        tag,
        type,
        version: tag.slice(line.tagPrefix.length),
      }))
      .filter(({ version }) => /^\d+\.\d+\.\d+$/.test(version))
      .sort((a, b) => compareVersions(b.version, a.version));
    let settled = false;
    for (const { tag, type } of tags) {
      const record = type === "tag" ? localRecord(tag, cwd) : null;
      if (!record) {
        if (published.has(tag)) finished.add(tag);
        continue;
      }
      if (settled) {
        finished.add(tag);
        continue;
      }
      const first = record.tags[0];
      if (!byRelease.has(first)) {
        const mark = (await marksOf(record.sha)).get("publisher/release");
        byRelease.set(
          first,
          mark?.state === "success" && mark.description === first,
        );
      }
      if (byRelease.get(first)) {
        finished.add(tag);
        settled = true;
      }
    }
  }
  return finished;
}

/**
 * The tags that carry a record and did not finish, newest first: the ones
 * newer than their line's newest finished release (finishedTags).
 */
export function unfinishedTags(finished, cwd = process.cwd()) {
  return execFileSync(
    "git",
    ["tag", "--list", "v*", "@malloy-publisher/*", "--sort=-v:refname"],
    { cwd, encoding: "utf8" },
  )
    .split("\n")
    .filter((tag) => tag && !finished.has(tag) && localRecord(tag, cwd));
}

/** Create a release's tags, annotated with its record, through the API. */
async function createTags(record) {
  const message = formatRecord(record);
  for (const tag of record.tags) {
    let existing = null;
    try {
      existing = await request("GET", `/repos/${repo()}/git/ref/tags/${tag}`);
    } catch (error) {
      if (!/: 404 /.test(error.message)) throw error;
    }
    if (existing) {
      const annotated =
        existing.object.type === "tag"
          ? await request(
              "GET",
              `/repos/${repo()}/git/tags/${existing.object.sha}`,
            )
          : null;
      if (
        annotated?.object.sha !== record.sha ||
        annotated.message.trim() !== message.trim()
      ) {
        throw new Error(
          `${tag} already exists with another commit or record; nothing is published here`,
        );
      }
      console.error(`${tag} exists with this record`);
      continue;
    }
    const object = await request("POST", `/repos/${repo()}/git/tags`, {
      tag,
      message,
      object: record.sha,
      type: "commit",
    });
    await request("POST", `/repos/${repo()}/git/refs`, {
      ref: `refs/tags/${tag}`,
      sha: object.sha,
    });
    console.error(`tagged ${tag}`);
  }
}

function option(name) {
  const index = process.argv.indexOf(`--${name}`);
  return index === -1 ? undefined : process.argv[index + 1];
}

function output(values) {
  const lines = Object.entries(values).map(([k, v]) => `${k}=${v}`);
  console.log(lines.join("\n"));
  if (process.env.GITHUB_OUTPUT) {
    appendFileSync(process.env.GITHUB_OUTPUT, `${lines.join("\n")}\n`);
  }
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const command = process.argv[2];
  if (command === "tag" && option("from-tag")) {
    const record = localRecord(option("from-tag"));
    if (!record) {
      console.error(`${option("from-tag")} carries no release record`);
      process.exit(1);
    }
    await createTags(record);
  } else if (command === "tag") {
    const args = process.argv.slice(3);
    const valued = new Set([
      "--sha",
      "--tags",
      "--digest",
      "--dlt-digest",
      "--dlt-image",
      "--computed",
    ]);
    const tarballs = args.filter(
      (arg, i) => !arg.startsWith("--") && !valued.has(args[i - 1]),
    );
    const tags = option("tags").split(",");
    checkDltDigest({
      digest: option("digest") ?? "",
      dltDigest: option("dlt-digest") ?? "",
      dltImage: option("dlt-image"),
    });
    await createTags({
      sha: option("sha"),
      tags,
      digest: option("digest") ?? "",
      dltDigest: option("dlt-digest") ?? "",
      override: overrideOf(tags, option("computed")),
      tarballs: tarballs.map((file) => ({
        file: path.basename(file),
        integrity: integrityOf(readFileSync(file)),
      })),
    });
  } else if (command === "verify") {
    const { record, problems } = verifyRecord(option("tag"), option("head"));
    if (problems.length) {
      for (const problem of problems) {
        console.error(`::error title=Release record::${problem}`);
      }
      process.exit(1);
    }
    output({
      sha: record.sha,
      digest: record.digest,
      dlt_digest: record.dltDigest,
      tags: record.tags.join(","),
    });
  } else {
    console.error(`record: unknown command "${command}"`);
    process.exit(1);
  }
}
