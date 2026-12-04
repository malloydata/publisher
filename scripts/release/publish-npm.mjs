#!/usr/bin/env node
// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Publish packed tarballs to npm, idempotently.
//
//   node scripts/release/publish-npm.mjs --tag <dist-tag> [--forward-only] <tarball>...
//
// Each tarball (from pack-npm.mjs) is published as it is. A version npm already
// has is skipped when npm's integrity for it matches the tarball's, so
// re-running or resuming a release finishes it, including after a publish that
// npm accepted but the run saw fail. A version npm has with different contents
// fails the run: that is a real conflict for a person.
//
// A publish moves the dist-tag it names; only `set-latest` moves one otherwise
// (set-latest.mjs). With --forward-only, a version older than what <dist-tag>
// already names is published under the `build` tag instead, so a run that
// finishes after a newer one leaves the tag alone. The check runs right before
// each publish; two runs racing through it can leave the tag one version
// behind, which the next publish corrects. Prints the published
// "name@version"s, and writes `tagged` (a GitHub output): the ones that now
// carry <dist-tag>, so a caller can follow npm's decision without reading the
// registry back, which can lag a publish by several minutes.
//
// Authentication is npm trusted publishing (OIDC) from the calling workflow;
// there is no npm token.

import { execFileSync } from "node:child_process";
import { createHash } from "node:crypto";
import { appendFileSync, readFileSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { PUBLISH_ORDER } from "./paths.mjs";
import { compareVersions } from "./plan.mjs";

function npm(args, options = {}) {
  return execFileSync("npm", args, {
    encoding: "utf8",
    stdio: ["ignore", "pipe", "pipe"],
    ...options,
  });
}

/**
 * The version a dist-tag names now, or null when the package or the tag does
 * not exist. Any other error fails: read as "no tag", a registry hiccup would
 * let an older version take the tag.
 */
export function distTag(name, tag, run = npm) {
  let out;
  try {
    out = run(["view", name, "dist-tags", "--json"]);
  } catch (error) {
    if (String(error.stderr).includes("E404")) return null;
    throw new Error(`could not read ${name}'s dist-tags: ${error.stderr}`);
  }
  return JSON.parse(out)[tag] ?? null;
}

/**
 * The dist-tag a publish sets: `tag`, unless `current` (what the tag names now,
 * for --forward-only) is already newer, in which case `build`, which nothing
 * installs from.
 */
export function publishTag(tag, version, current) {
  return current && compareVersions(version, current) <= 0 ? "build" : tag;
}

/** A file's npm integrity string (sha512, base64), as npm reports it. */
export function integrityOf(bytes) {
  return `sha512-${createHash("sha512").update(bytes).digest("base64")}`;
}

/** The name and version a tarball's package.json declares. */
function manifestOf(tarball) {
  return JSON.parse(
    execFileSync("tar", ["-xzOf", tarball, "package/package.json"], {
      encoding: "utf8",
    }),
  );
}

/**
 * npm's integrity for a published version, or null when npm does not have it.
 * npm's reads can lag a publish, so after a publish attempt this asks a few
 * times before believing a "not found".
 */
function publishedIntegrity(name, version, attempts = 1) {
  for (let attempt = 1; ; attempt++) {
    try {
      return (
        npm(["view", `${name}@${version}`, "dist.integrity"]).trim() || null
      );
    } catch (error) {
      if (!String(error.stderr).includes("E404")) {
        throw new Error(
          `could not ask npm about ${name}@${version}: ${error.stderr}`,
        );
      }
      if (attempt >= attempts) return null;
      execFileSync("sleep", [String(5 * attempt)]);
    }
  }
}

/** Tarballs, each with its package `name`, in PUBLISH_ORDER. */
export function inPublishOrder(entries) {
  const rank = (name) => {
    const index = PUBLISH_ORDER.indexOf(name);
    return index === -1 ? PUBLISH_ORDER.length : index;
  };
  return [...entries].sort((a, b) => rank(a.name) - rank(b.name));
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  main(process.argv.slice(2));
}

function main(args) {
  const tagIndex = args.indexOf("--tag");
  const tag = tagIndex === -1 ? null : args[tagIndex + 1];
  const forwardOnly = args.includes("--forward-only");
  const tarballs = args.filter(
    (arg, i) => !arg.startsWith("--") && i !== tagIndex + 1,
  );

  if (!tag || tarballs.length === 0) {
    console.error(
      "usage: publish-npm.mjs --tag <dist-tag> [--forward-only] <tarball>...",
    );
    process.exit(1);
  }

  const tagged = [];
  for (const { tarball, name, version } of inPublishOrder(
    tarballs.map((tarball) => ({ tarball, ...manifestOf(tarball) })),
  )) {
    const ours = integrityOf(readFileSync(tarball));
    const check = (attempts) => {
      const theirs = publishedIntegrity(name, version, attempts);
      if (theirs && theirs !== ours) {
        throw new Error(
          `${name}@${version} is on npm with different contents (${theirs}, this tarball ${ours}); a person has to decide`,
        );
      }
      return Boolean(theirs);
    };

    if (check(1)) {
      console.error(`${name}@${version} is already on npm; skipping it`);
      // A re-run: it carries the tag when an earlier attempt gave it the tag.
      if (distTag(name, tag) === version) tagged.push(`${name}@${version}`);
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
    try {
      npm(
        [
          "publish",
          path.resolve(tarball),
          "--access",
          "public",
          "--tag",
          target,
        ],
        {
          stdio: "inherit",
          env: { ...process.env, NODE_AUTH_TOKEN: "" },
        },
      );
    } catch (error) {
      // npm may have taken the publish and failed to say so; it refuses a
      // second publish of a version it has.
      if (!check(4)) throw error;
      console.error(
        `${name}@${version} reached npm though the publish reported an error`,
      );
    }
    if (target === tag) tagged.push(`${name}@${version}`);
    console.log(`${name}@${version}`);
  }
  if (process.env.GITHUB_OUTPUT) {
    appendFileSync(process.env.GITHUB_OUTPUT, `tagged=${tagged.join(" ")}\n`);
  }
}
