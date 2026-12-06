#!/usr/bin/env node
// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Whether publishing a Publisher version may move the floating names: the
// Docker `latest` and `0.N` tags and GitHub's "latest release" mark.
//
//   node scripts/release/forward.mjs --version <0.N.M>
//
// Prints `latest=true|false` and `line=true|false` (GitHub Actions outputs).
// A floating name only moves forward: a run re-run after a newer release, or a
// release finished late, publishes its version without moving a name that
// already points at a newer one. Every `v` tag counts, finished or not, since
// a tag is a version claimed. npm's dist-tags have the same rule in
// publish-npm.mjs (--forward-only).

import { execFileSync } from "node:child_process";
import { appendFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { compareVersions } from "./plan.mjs";

const VERSION = /^v(\d+\.\d+\.\d+)$/;

/** Which floating names `version` may take, given every Publisher version tagged. */
export function forward(version, tagged) {
  const line = (v) => v.split(".").slice(0, 2).join(".");
  const newer = tagged.filter((v) => compareVersions(v, version) > 0);
  return {
    latest: newer.length === 0,
    line: !newer.some((v) => line(v) === line(version)),
  };
}

function option(name) {
  const index = process.argv.indexOf(`--${name}`);
  return index === -1 ? undefined : process.argv[index + 1];
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const version = option("version");
  const tagged = execFileSync("git", ["tag", "--list", "v*"], {
    encoding: "utf8",
  })
    .split("\n")
    .map((tag) => VERSION.exec(tag)?.[1])
    .filter(Boolean);
  const { latest, line } = forward(version, tagged);
  const lines = [`latest=${latest}`, `line=${line}`];
  console.log(lines.join("\n"));
  if (process.env.GITHUB_OUTPUT) {
    appendFileSync(process.env.GITHUB_OUTPUT, `${lines.join("\n")}\n`);
  }
}
