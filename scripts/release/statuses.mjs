#!/usr/bin/env node
// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Commit statuses: the marks a commit collects on its way to a release.
//
//   statuses.mjs set     --sha <sha> --context <c> --state <s> [--description <d>] [--url <u>]
//   statuses.mjs require --sha <sha> --creator <login> [--contexts <c,c,...>]
//
// The gates (macOS and Windows, the main-thread check, the upgrade test) mark
// the commit they tested; the release picks the newest commit marked green on
// all of them, and every
// later step marks that same commit: its canary, its npm and Docker publishes,
// its GitHub Release. Nothing on the merge path requires a mark, so a gate
// never holds up a merge.
//
// Anyone with write access can post a status, and a workflow on any branch can
// post one with its own token, so a mark counts only when the CI evidence App
// posted it. That App's key is a secret of the `ci-evidence` environment, which
// only main reaches, and it can post statuses and nothing else.

import { fileURLToPath } from "node:url";
import { repo, request } from "./github.mjs";

/** The marks a commit needs before it is released. */
export const GATES = [
  "publisher/cross-platform",
  "publisher/main-thread",
  "publisher/upgrade",
  "publisher/mixed-version",
  "publisher/hammer",
  "publisher/warehouse-conformance",
];

/** What the gates test, in prose, for the messages that name them. */
export const GATES_PROSE =
  "macOS, Windows, the main-thread check, the upgrade and mixed-version tests, the hammer and warehouse conformance";

/** The marks the release flow adds to a commit. */
export const MARKS = {
  canary: "publisher/canary",
  npm: "publisher/npm",
  docker: "publisher/docker",
  release: "publisher/release",
};

/**
 * The newest status per context that `creator` posted, from the API's list
 * (newest first).
 */
export function latestByContext(statuses, creator) {
  const latest = new Map();
  for (const status of statuses) {
    if (status.creator?.login !== creator) continue;
    if (!latest.has(status.context)) latest.set(status.context, status);
  }
  return latest;
}

/** Whether every one of `contexts` is a success. */
export function passed(latest, contexts = GATES) {
  return contexts.every((context) => latest.get(context)?.state === "success");
}

/** The statuses on a commit, newest first. */
export async function readStatuses(sha) {
  const all = [];
  for (let page = 1; page <= 3; page++) {
    const statuses = await request(
      "GET",
      `/repos/${repo()}/commits/${sha}/statuses?per_page=100&page=${page}`,
    );
    all.push(...statuses);
    if (statuses.length < 100) break;
  }
  return all;
}

/** Post a status; GitHub keeps the newest per context. */
export async function setStatus(sha, { context, state, description, url }) {
  await request("POST", `/repos/${repo()}/statuses/${sha}`, {
    context,
    state,
    description: description ? description.slice(0, 140) : undefined,
    target_url: url || undefined,
  });
}

function option(name) {
  const index = process.argv.indexOf(`--${name}`);
  return index === -1 ? undefined : process.argv[index + 1];
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const command = process.argv[2];
  const sha = option("sha");
  if (command === "set") {
    await setStatus(sha, {
      context: option("context"),
      state: option("state"),
      description: option("description"),
      url: option("url"),
    });
    console.log(
      `${option("context")}=${option("state")} on ${sha.slice(0, 7)}`,
    );
  } else if (command === "require") {
    const contexts = option("contexts")?.split(",") ?? GATES;
    const latest = latestByContext(await readStatuses(sha), option("creator"));
    const missing = contexts.filter(
      (context) => latest.get(context)?.state !== "success",
    );
    if (missing.length) {
      console.error(
        `${sha.slice(0, 7)} lacks a passing ${missing.join(", ")} from ${option("creator")}`,
      );
      process.exit(1);
    }
    console.log(`${sha.slice(0, 7)} carries ${contexts.join(", ")}`);
  } else {
    console.error(`statuses: unknown command "${command}"`);
    process.exit(1);
  }
}
