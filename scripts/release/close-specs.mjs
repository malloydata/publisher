// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Which specs are close to a change, so that they run before its merge into a
// release branch (review-tier.mjs, derive; docs/release-process.md, "The test
// pyramid"). The full run is on the branch.
//
// - A module that more than HUB specs import is a hub: only the importers in
//   its own folder are close. Most of the others use it to set up a test.
// - A spec that only may read a changed page of docs (read-specs.mjs,
//   `undecided`) is not close.
// - Nothing is narrowed for a file in `isWide`: a security path, or a helper, a
//   fixture or a golden of the specs. It keeps every spec it had before.
// - A change to the store runs every spec of the store and its migrations too,
//   whoever imports what (STORE).
// - A code file that no spec imports, or a file that decides how the server is
//   built, gets a minimum (minimumSpecs).
//
// As with golden-specs.mjs, this applies only to a head whose tree has this
// file, so a head reviewed before it landed still derives the list its marker
// carries.

import path from "node:path";
import { patternToRegex } from "./merge-when-green.mjs";
import { isDoc, isPlaywright, isSpec, isTest } from "./review-tier.mjs";
import { ALL_SECURITY_PATHS } from "./security-paths.mjs";

export const RULES_FILE = "scripts/release/close-specs.mjs";

/** The most specs that may import a module before it is a hub. */
export const HUB = 20;

/**
 * The store: a change under `when` runs all its specs, which are the server's
 * specs under `specs` and those with a word of `named` in their path.
 * close-specs.spec.ts fails for a server spec whose titles are about it
 * (`about`) and that neither finds.
 */
export const STORE = {
  when: "packages/server/src/storage/",
  specs: [
    "packages/server/src/storage/",
    "packages/server/tests/integration/store_migrations/",
    "packages/server/src/service/server_root/environment_store_unusable.spec.ts",
    "packages/server/tests/integration/durability/cor_unreadable.integration.spec.ts",
  ],
  named: /[/_.-](?:migrations?|store_rows)(?=[/_.-])/,
  about: /\bmigrations?\b|\bpublisher\.db\b/i,
};

/** The specs that start the server and load a package in a worker: the minimum for a change to how it is built. */
export const START_SPECS = [
  "packages/server/tests/integration/first_boot/",
  "packages/server/tests/component/package_worker_path.component.spec.ts",
];
const BUILD_FILE =
  /^(?:packages\/server\/)?(?:build\.ts|externals\.ts|bunfig\.toml|tsconfig[^/]*\.json|package\.json|bun\.lock)$/;

let security = null;
const isSecurity = (p) =>
  (security ??= ALL_SECURITY_PATHS.map(patternToRegex)).some((re) =>
    re.test(p),
  );
const paths = (f) => [f.file, f.previous].filter(Boolean);
/** Whether nothing is narrowed for a changed file. */
export const isWide = (f) =>
  paths(f).some(
    (p) =>
      isSecurity(p) ||
      (isTest(p) && !isSpec(p)) ||
      p.includes("/__fixtures__/") ||
      p.includes("/__snapshots__/"),
  );
/**
 * Whether the change deletes a security path. Git shows no rename for a file moved and
 * rewritten, so any other file may hold its code now: nothing in the change is narrowed.
 */
export const deletesSecurityPath = (files) =>
  files.some((f) => f.status === "removed" && isSecurity(f.file));
/** Whether the specs that only may read a changed file are left to the branch: a page of docs. */
export const leavesUndecided = (f) => !isWide(f) && paths(f).every(isDoc);

/** The importers of a changed module that are close to it: all of them when its folder has none. */
export function closeImporters(f, importers) {
  if (importers.length <= HUB || isWide(f)) return importers;
  const folder = path.posix.dirname(f.file);
  const near = importers.filter((s) => path.posix.dirname(s) === folder);
  return near.length ? near : importers;
}

const runs = (f) => isSpec(f) && !isPlaywright(f);
/** Whether `f` is a spec of the store. */
export const isStoreSpec = (f) =>
  f.startsWith("packages/server/") &&
  runs(f) &&
  (STORE.specs.some((d) => f.startsWith(d)) || STORE.named.test(f));

/** The specs of the store when `files` change it, by a removed or renamed file too. `tree` is every path. */
export const storeSpecs = (files, tree) =>
  files.flatMap(paths).some((f) => f.startsWith(STORE.when) && !isTest(f))
    ? tree.filter(isStoreSpec)
    : [];

/**
 * What runs for a changed file that no spec imports or reads: the specs in its
 * folder, else, in the server, START_SPECS. A file that decides how the server
 * is built gets START_SPECS in any case (`found` or not).
 */
export function minimumSpecs(f, found, tree) {
  const start = () =>
    tree.filter((s) => runs(s) && START_SPECS.some((d) => s.startsWith(d)));
  if (BUILD_FILE.test(f.file)) return start();
  if (found) return [];
  const folder = path.posix.dirname(f.file);
  const near = tree.filter((s) => runs(s) && path.posix.dirname(s) === folder);
  if (near.length) return near;
  return f.file.startsWith("packages/server/") ? start() : [];
}
