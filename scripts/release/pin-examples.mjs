#!/usr/bin/env node
// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Pin the server's bundled example packages to a release's tag.
//
//   node scripts/release/pin-examples.mjs v0.19.4
//
// The default configuration (packages/server/src/default-publisher.config.json)
// fetches the examples from this repository at `tree/main/…`. A release build
// rewrites each to `tree/<tag>/…` in the runner's tree, before the server is
// built, so a release serves the examples it was tested with rather than
// whatever main holds when it starts. The server clones the ref a location
// names. Canary builds keep `main`, which is what they are built from.

import { readFileSync, writeFileSync } from "node:fs";
import { fileURLToPath } from "node:url";

export const CONFIG = "packages/server/src/default-publisher.config.json";
const REPO = "https://github.com/malloydata/publisher/tree/";

/** Rewrite this repository's `tree/<ref>/` locations to `tree/<tag>/`. */
export function pinExamples(text, tag) {
  if (!/^v\d+\.\d+\.\d+$/.test(tag)) {
    throw new Error(
      `refusing to pin to "${tag}": expected a release tag such as v0.19.4`,
    );
  }
  let pinned = 0;
  const out = text.replace(
    /https:\/\/github\.com\/malloydata\/publisher\/tree\/[^/"]+\//g,
    () => {
      pinned++;
      return `${REPO}${tag}/`;
    },
  );
  if (pinned === 0) {
    throw new Error("found no example location to pin");
  }
  return out;
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const tag = process.argv[2];
  writeFileSync(CONFIG, pinExamples(readFileSync(CONFIG, "utf8"), tag));
  console.log(`pinned the bundled examples to ${tag}`);
}
