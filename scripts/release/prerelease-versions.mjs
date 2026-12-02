#!/usr/bin/env node
// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The prerelease versions for a commit, as JSON on stdout:
// `{ "versions": { name: version }, "publish": [name, ...] }`.
//
//   node scripts/release/prerelease-versions.mjs --channel canary|next [--ref HEAD]
//
// For `canary`, each line with unreleased shipped changes gets the version its
// next release would have, then `-canary.<merge time>.<hash>`, and is listed in
// `publish`. For `next`, the Publisher packages get the next breaking release's
// version (the next minor, pre-1.0) with `-next.<merge time>.<hash>`. Every
// other package keeps its last released version, which is what a published
// prerelease's dependency on it names. An empty `publish` means "publish
// nothing".

import { execFileSync } from "node:child_process";
import { fileURLToPath } from "node:url";
import { nextRelease } from "./next-release.mjs";
import { bumpVersion, prereleaseVersion } from "./plan.mjs";

function option(name, fallback) {
  const index = process.argv.indexOf(`--${name}`);
  return index === -1 ? fallback : process.argv[index + 1];
}

/** The prerelease versions for a planned release (see nextRelease). */
export function prereleaseVersions(next, channel) {
  const versions = {};
  const publish = [];
  for (const l of next.lines) {
    let version = l.last.version;
    if (channel === "canary" && l.version) {
      version = prereleaseVersion(
        l.version,
        "canary",
        next.committedAt,
        next.sha,
      );
    } else if (channel === "next" && l.line.id === "publisher") {
      version = prereleaseVersion(
        bumpVersion(l.last.version, "minor"),
        "next",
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
  const channel = option("channel", "canary");
  if (!["canary", "next"].includes(channel)) {
    console.error(`prerelease-versions: unknown channel "${channel}"`);
    process.exit(1);
  }
  const next = nextRelease({
    ref: option("ref", "HEAD"),
    fallbackVersion: (name) =>
      execFileSync("npm", ["view", name, "dist-tags.latest"], {
        encoding: "utf8",
      }).trim(),
  });
  console.log(JSON.stringify(prereleaseVersions(next, channel)));
}
