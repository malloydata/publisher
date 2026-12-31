#!/usr/bin/env node
// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The canary: on demand, when a maintainer runs it, the newest commit is
// published to npm under `canary` and as the Docker image, both under one
// version (prerelease-versions.mjs).
//
//   node scripts/release/canary.mjs plan
//        what this run publishes, as GitHub outputs: `sha`, `versions` (every
//        package's version, JSON), `dirs` (the packages to publish), `npm`
//        (true when npm lacks any of them), `server_version` (the image's
//        version, empty when the server ships nothing new) and `prs` (the
//        shipping PRs since the commit of the canary npm names now)
//   node scripts/release/canary.mjs push --before <sha>
//        sorts the PRs a push carries for their comments: `queued` (they ship,
//        and the next release has them) and `not_shipped`

import { execFileSync } from "node:child_process";
import { appendFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { commitsBetween, lastRelease } from "./git.mjs";
import { nextRelease } from "./next-release.mjs";
import { isShipped, LINES } from "./paths.mjs";
import { prereleaseVersions } from "./prerelease-versions.mjs";
import { prNumberOf } from "./titles.mjs";

const SERVER = "@malloy-publisher/server";

function git(...args) {
  return execFileSync("git", args, { encoding: "utf8" }).trim();
}

/** `npm view <spec> <field>`, or "" when npm has no such package or version. */
function npmView(spec, field) {
  try {
    return execFileSync("npm", ["view", spec, field], {
      encoding: "utf8",
      stdio: ["ignore", "pipe", "pipe"],
    }).trim();
  } catch (error) {
    if (String(error.stderr).includes("E404")) return "";
    throw new Error(`could not ask npm about ${spec}: ${error.stderr}`);
  }
}

/** The PRs of `commits` whose own changes ship, and those whose do not. */
export function sortPrs(commits) {
  const queued = [];
  const notShipped = [];
  for (const commit of commits) {
    const pr = prNumberOf(commit.subject);
    if (pr === null) continue;
    (commit.files.some(isShipped) ? queued : notShipped).push(pr);
  }
  return { queued, notShipped };
}

/**
 * The newer of two commits on `ref`'s history: the one the other is an
 * ancestor of. Either may be null; `a` wins when neither contains the other.
 */
export function newerCommit(a, b, isAncestor = defaultIsAncestor) {
  if (!a || !b) return a ?? b ?? null;
  return isAncestor(a, b) && a !== b ? b : a;
}

function defaultIsAncestor(older, newer) {
  try {
    git("merge-base", "--is-ancestor", older, newer);
    return true;
  } catch {
    return false;
  }
}

/**
 * The commit a canary version was built from: its `g<hash>` suffix, when that
 * names a commit on `ref`'s history; otherwise null.
 */
export function canaryCommit(version, ref = "HEAD") {
  const hash = /\.g([0-9a-f]{7,})$/.exec(version ?? "")?.[1];
  if (!hash) return null;
  try {
    const sha = git("rev-parse", "--verify", "--quiet", `${hash}^{commit}`);
    git("merge-base", "--is-ancestor", sha, ref);
    return sha;
  } catch {
    return null;
  }
}

function output(values) {
  const lines = Object.entries(values).map(([k, v]) => `${k}=${v}`);
  console.log(lines.join("\n"));
  if (process.env.GITHUB_OUTPUT) {
    appendFileSync(process.env.GITHUB_OUTPUT, `${lines.join("\n")}\n`);
  }
}

function option(name) {
  const index = process.argv.indexOf(`--${name}`);
  return index === -1 ? undefined : process.argv[index + 1];
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const command = process.argv[2];
  if (command === "plan") {
    const sha = git("rev-parse", "HEAD");
    const { versions, publish } = prereleaseVersions(
      nextRelease({
        ref: sha,
        fallbackVersion: (name) => npmView(name, "dist-tags.latest"),
      }),
    );
    const npm = publish.some(
      (name) => npmView(`${name}@${versions[name]}`, "version") === "",
    );
    // The PRs since the canary npm names now or since the last release,
    // whichever is newer: a release after the canary has already commented.
    const base = newerCommit(
      canaryCommit(npmView(SERVER, "dist-tags.canary"), sha),
      lastRelease(LINES[0], { ref: sha })?.base,
    );
    const { queued } = base
      ? sortPrs(commitsBetween(base, sha))
      : { queued: [] };
    output({
      sha,
      versions: JSON.stringify(versions),
      dirs: [
        ...new Set(
          publish.map((n) => n.replace(/^@malloy-publisher\//, "packages/")),
        ),
      ].join(" "),
      npm,
      server_version: publish.includes(SERVER) ? versions[SERVER] : "",
      prs: npm ? queued.join(",") : "",
    });
  } else if (command === "push") {
    const before = option("before");
    let base = "HEAD^";
    if (before && !/^0+$/.test(before)) {
      try {
        git("merge-base", "--is-ancestor", before, "HEAD");
        base = before;
      } catch {
        // not an ancestor, or not fetched: the head commit alone
      }
    }
    const { queued, notShipped } = sortPrs(commitsBetween(base, "HEAD"));
    output({ queued: queued.join(","), not_shipped: notShipped.join(",") });
  } else {
    console.error(`canary: unknown command "${command}"`);
    process.exit(1);
  }
}
