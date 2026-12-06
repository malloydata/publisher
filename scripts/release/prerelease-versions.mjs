#!/usr/bin/env node
// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The prerelease versions for a commit, as JSON on stdout:
// `{ "versions": { name: version }, "publish": [name, ...] }`.
//
//   node scripts/release/prerelease-versions.mjs [--ref HEAD]
//
// Each line with unreleased shipped changes gets the version its next release
// would have, then `-canary.<merge time>.<hash>`, and is listed in `publish`.
// Every other package keeps its last released version, which is what a
// published canary's dependency on it names. An empty `publish` means "publish
// nothing".

import { execFileSync } from "node:child_process";
import { fileURLToPath } from "node:url";
import { nextRelease } from "./next-release.mjs";
import { prereleaseVersion } from "./plan.mjs";

function option(name, fallback) {
  const index = process.argv.indexOf(`--${name}`);
  return index === -1 ? fallback : process.argv[index + 1];
}

/** The canary versions for a planned release (see nextRelease). */
export function prereleaseVersions(next) {
  const versions = {};
  const publish = [];
  for (const l of next.lines) {
    let version = l.last.version;
    if (l.version) {
      version = prereleaseVersion(
        l.version,
        "canary",
        next.committedAt,
        next.sha,
      );
    }
    for (const name of l.line.packages) {
      versions[name] = version;
      if (version !== l.last.version) publish.push(name);
    }
  }
  return { versions, publish };
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const next = nextRelease({
    ref: option("ref", "HEAD"),
    fallbackVersion: (name) =>
      execFileSync("npm", ["view", name, "dist-tags.latest"], {
        encoding: "utf8",
      }).trim(),
  });
  console.log(JSON.stringify(prereleaseVersions(next)));
}
