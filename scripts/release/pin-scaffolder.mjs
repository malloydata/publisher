#!/usr/bin/env node
// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Pin the scaffolder to the Publisher version in this same checkout.
//
//   node scripts/release/pin-scaffolder.mjs
//
// A scaffolded workspace runs `npx @malloy-publisher/server@<SERVER_VERSION>`.
// The scaffolder is released with the Publisher packages (plan.mjs adds it to
// every release that bumps them), so the version to pin is the server's version
// in the commit being published: no registry read, and nothing to wait for. It
// rewrites the runner's tree only, before the scaffolder's build.

import { readFileSync, writeFileSync } from "node:fs";

const FILE = "packages/create-malloy-package/src/scaffold.ts";
const LINE = /^export const SERVER_VERSION = ".*";$/m;

const server = JSON.parse(
  readFileSync("packages/server/package.json", "utf8"),
).version;
const source = readFileSync(FILE, "utf8");
const matches = source.match(new RegExp(LINE.source, "gm")) ?? [];
if (matches.length !== 1) {
  console.error(
    `pin-scaffolder: ${FILE} has ${matches.length} SERVER_VERSION declarations; expected exactly 1`,
  );
  process.exit(1);
}
const pinned = source.replace(
  LINE,
  `export const SERVER_VERSION = "${server}";`,
);
writeFileSync(FILE, pinned);
console.log(server);
