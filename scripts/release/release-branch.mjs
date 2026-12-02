#!/usr/bin/env node
// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Create the branch that backports to the previous line release from.
//
//   node scripts/release/release-branch.mjs --line 0.19
//
// `release/<line>.x` starts at that line's newest tag, so the branch holds only
// what was released; every later change reaches it through a reviewed PR.
// Only the line just before the current one gets a branch: the current line
// releases from main, and older lines are no longer supported. A push to the
// branch runs the release, so this is the only way one is created (the branch
// ruleset lets only the release App create release/*).

import { execFileSync } from "node:child_process";
import { fileURLToPath } from "node:url";
import { repo, request } from "./github.mjs";
import { compareVersions } from "./plan.mjs";

const VERSION = /^v(\d+)\.(\d+)\.(\d+)$/;

/**
 * Which branch to create for `line`, and the tag it starts at, given every
 * tag name in the repository. Throws, with the reason, for a line that is not
 * the previous one.
 */
export function releaseBranchFor(line, tags) {
  if (!/^0\.\d+$/.test(line ?? "")) {
    throw new Error(`"${line}" is not a 0.N line`);
  }
  const versions = tags
    .map((tag) => VERSION.exec(tag))
    .filter(Boolean)
    .map((m) => `${m[1]}.${m[2]}.${m[3]}`)
    .sort((a, b) => compareVersions(b, a));
  const lines = [
    ...new Set(versions.map((v) => v.split(".").slice(0, 2).join("."))),
  ];
  const [current, previous] = lines;
  if (line === current) {
    throw new Error(`${line} is the current line; it releases from main`);
  }
  if (line !== previous) {
    throw new Error(
      `only the previous line (${previous}) gets a release branch, not ${line}`,
    );
  }
  const newest = versions.find((v) => v.startsWith(`${line}.`));
  return { branch: `release/${line}.x`, tag: `v${newest}` };
}

function option(name) {
  const index = process.argv.indexOf(`--${name}`);
  return index === -1 ? undefined : process.argv[index + 1];
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const tags = execFileSync("git", ["tag", "--list", "v*"], {
    encoding: "utf8",
  })
    .split("\n")
    .filter(Boolean);
  let target;
  try {
    target = releaseBranchFor(option("line"), tags);
  } catch (error) {
    console.error(`::error title=Release branch::${error.message}`);
    process.exit(1);
  }
  try {
    await request("GET", `/repos/${repo()}/git/ref/heads/${target.branch}`);
    console.log(`${target.branch} already exists`);
    process.exit(0);
  } catch (error) {
    if (!/: 404 /.test(error.message)) throw error;
  }
  const sha = execFileSync("git", ["rev-list", "-n", "1", target.tag], {
    encoding: "utf8",
  }).trim();
  await request("POST", `/repos/${repo()}/git/refs`, {
    ref: `refs/heads/${target.branch}`,
    sha,
  });
  console.log(`created ${target.branch} at ${target.tag} (${sha.slice(0, 7)})`);
}
