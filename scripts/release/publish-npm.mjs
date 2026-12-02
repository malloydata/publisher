#!/usr/bin/env node
// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Publish built workspace packages to npm, idempotently.
//
//   node scripts/release/publish-npm.mjs --tag <dist-tag> [--forward-only] <dir>...
//
// Each package is published at the version its package.json declares. A
// version already on npm is skipped, so re-running a failed release finishes
// it instead of failing on what already shipped. Before publishing, each
// `workspace:*` dependency is rewritten to `^` the version that workspace
// declares in this same checkout (npm does not understand the protocol).
//
// A dist-tag is only ever set by the publish itself: trusted publishing
// authenticates `npm publish` and nothing else, so `npm dist-tag add` is not
// available here. With --forward-only, a version older than what <dist-tag>
// already names is published under the `build` tag instead, so a prerelease
// run that finishes after a newer one leaves the tag alone. The check runs
// right before each publish; two runs racing through it can leave the tag one
// prerelease behind, which the next push's prerelease corrects. Prints the
// published "name@version"s.
//
// Authentication is npm trusted publishing (OIDC) from the calling workflow;
// there is no npm token.

import { execFileSync } from "node:child_process";
import { readdirSync, readFileSync, writeFileSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { compareVersions } from "./plan.mjs";

function npm(args, options = {}) {
  return execFileSync("npm", args, {
    encoding: "utf8",
    stdio: ["ignore", "pipe", "pipe"],
    ...options,
  });
}

function isPublished(name, version) {
  try {
    return npm(["view", `${name}@${version}`, "version"]).trim() === version;
  } catch (error) {
    if (String(error.stderr).includes("E404")) return false;
    throw new Error(
      `could not ask npm about ${name}@${version}: ${error.stderr}`,
    );
  }
}

function distTag(name, tag) {
  try {
    return JSON.parse(npm(["view", name, "dist-tags", "--json"]))[tag] ?? null;
  } catch {
    return null;
  }
}

/** The version every workspace package declares, by name. */
function workspaceVersions(root) {
  const versions = new Map();
  for (const dir of readdirSync(path.join(root, "packages"))) {
    try {
      const pkg = JSON.parse(
        readFileSync(path.join(root, "packages", dir, "package.json"), "utf8"),
      );
      versions.set(pkg.name, pkg.version);
    } catch {
      // not a package directory
    }
  }
  return versions;
}

/**
 * The dist-tag a publish sets: `tag`, unless `current` (what the tag names now,
 * for --forward-only) is already newer, in which case `build`, which nothing
 * installs from.
 */
export function publishTag(tag, version, current) {
  return current && compareVersions(version, current) <= 0 ? "build" : tag;
}

/** Rewrite `workspace:` ranges in a package.json text to `^<version>`. */
export function resolveWorkspaceRanges(text, versions) {
  return text.replace(/"(@[^"]+)": "workspace:[^"]*"/g, (whole, name) => {
    const version = versions.get(name);
    if (!version) throw new Error(`no workspace declares ${name}`);
    return `"${name}": "^${version}"`;
  });
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  main(process.argv.slice(2));
}

function main(args) {
  const tagIndex = args.indexOf("--tag");
  const tag = tagIndex === -1 ? null : args[tagIndex + 1];
  const forwardOnly = args.includes("--forward-only");
  const dirs = args.filter(
    (arg, i) => !arg.startsWith("--") && i !== tagIndex + 1,
  );

  if (!tag || dirs.length === 0) {
    console.error(
      "usage: publish-npm.mjs --tag <dist-tag> [--forward-only] <dir>...",
    );
    process.exit(1);
  }

  const versions = workspaceVersions(process.cwd());
  for (const dir of dirs) {
    const file = path.join(dir, "package.json");
    const before = readFileSync(file, "utf8");
    const { name, version } = JSON.parse(before);

    if (isPublished(name, version)) {
      console.error(`${name}@${version} is already on npm; skipping it`);
      continue;
    }
    const target = publishTag(
      tag,
      version,
      forwardOnly ? distTag(name, tag) : null,
    );
    if (target !== tag) {
      console.error(
        `${name}'s ${tag} already names a newer version; publishing ${version} under ${target}`,
      );
    }
    writeFileSync(file, resolveWorkspaceRanges(before, versions));
    try {
      npm(["publish", "--access", "public", "--tag", target], {
        cwd: dir,
        stdio: "inherit",
        env: { ...process.env, NODE_AUTH_TOKEN: "" },
      });
    } finally {
      writeFileSync(file, before);
    }
    console.log(`${name}@${version}`);
  }
}
