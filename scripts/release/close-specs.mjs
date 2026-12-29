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
// - A change to the store, the access rules or the secrets runs that area's
//   specs too, whoever imports what (AREAS).
// - A code file that no spec imports, or a file that decides how the server is
//   built, gets a minimum (minimumSpecs).
//
// As with golden-specs.mjs, this applies only to a head whose tree has this
// file, so a head reviewed before it landed still derives the list its marker
// carries.

import path from "node:path";
import { patternToRegex } from "./merge-when-green.mjs";
import { isDoc, isPlaywright, isSpec, isTest } from "./review-tier.mjs";
import {
  ACCESS_PATHS,
  ALL_SECURITY_PATHS,
  SECRET_PATHS,
} from "./security-paths.mjs";

export const RULES_FILE = "scripts/release/close-specs.mjs";
/** The specs of an area that their path does not show: `{ <area>: [paths] }`. */
export const LISTED_FILE = "scripts/release/area-specs.json";

/** The most specs that may import a module before it is a hub. */
export const HUB = 20;

/** Specs whose path has one of these words, between `/`, `_`, `.` or `-`. */
const words = (list) => new RegExp(`[/_.-](?:${list})(?=[/_.-])`);

/**
 * The areas whose own specs run whole when a changed file matches `when`: the
 * server's specs under `folders`, those that `named` finds in their path, and
 * those in LISTED_FILE. close-specs.spec.ts fails for a spec whose titles are
 * about an area (`about`) and that none of the three finds.
 */
export const AREAS = [
  {
    name: "store and migrations",
    when: ["/packages/server/src/storage/"],
    folders: [
      "packages/server/src/storage/",
      "packages/server/tests/integration/store_migrations/",
    ],
    named: words("migrations?|store_rows"),
    about: /\b(?:store )?migrations?\b|\bpublisher\.db\b/i,
  },
  {
    name: "access rules",
    when: ACCESS_PATHS,
    folders: [
      "packages/server/src/service/governance/",
      "packages/server/tests/component/authorize/",
      "packages/server/tests/integration/authorize/",
    ],
    named: words(
      "authorize|gate[sd]?|regate|givens?|governance|governed|access|carries|classification|permits?|bypass|" +
        "listener_auth|role_guard|origin_guard|filter_binding_guard|row_level|row_scope|own_lock|explore_visibility",
    ),
    about:
      /#\((?:authorize|access_filter|secure|carries|classification)\)|\b(?:authorize|access (?:rule|gate|filter|record)s?|(?:row-level|entry-point|row) gates?|gated|givens?|classifications?)\b/i,
  },
  {
    name: "secrets",
    when: SECRET_PATHS,
    folders: [
      "packages/server/src/service/connections/types/",
      "packages/server/tests/integration/connection_secrets/",
    ],
    named: words(
      "secrets?|secrecy|redact|redaction|mask|credentials?|credentialed|impersonation|internal_leak|public_view|userinfo",
    ),
    about: /\b(?:secrets?|redact\w*|credentials?|passwords?|mask\w*|bearer)\b/i,
  },
];

/** The specs that start the server and load a package in a worker: the minimum for a change to how it is built. */
export const START_SPECS = [
  "packages/server/tests/integration/first_boot/",
  "packages/server/tests/component/package_worker_path.component.spec.ts",
];
const BUILD_FILE =
  /^(?:packages\/server\/)?(?:build\.ts|externals\.ts|bunfig\.toml|tsconfig[^/]*\.json|package\.json|bun\.lock)$/;

let security = null;
const paths = (f) => [f.file, f.previous].filter(Boolean);
/** Whether nothing is narrowed for a changed file. */
export const isWide = (f) =>
  paths(f).some(
    (p) =>
      (security ??= ALL_SECURITY_PATHS.map(patternToRegex)).some((re) =>
        re.test(p),
      ) ||
      (isTest(p) && !isSpec(p)) ||
      p.includes("/__fixtures__/") ||
      p.includes("/__snapshots__/"),
  );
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
/** Whether the spec `f` is one of `area`'s. `listed` is LISTED_FILE's content. */
export const inArea = (area, f, listed) =>
  f.startsWith("packages/server/") &&
  runs(f) &&
  (area.folders.some((d) => f.startsWith(d)) ||
    area.named.test(f) ||
    Boolean(listed[area.name]?.includes(f)));

/** The specs of each area that `files` change, a removed or renamed file included. `repo` is deriveChecks's. */
export function areaSpecs(files, repo) {
  const changed = files.flatMap(paths).filter((f) => !isTest(f));
  const areas = AREAS.filter((a) => {
    const when = a.when.map(patternToRegex);
    return changed.some((f) => when.some((re) => re.test(f)));
  });
  if (!areas.length) return [];
  const listed = repo.exists(LISTED_FILE)
    ? JSON.parse(repo.read(LISTED_FILE))
    : {};
  return repo.files().filter((f) => areas.some((a) => inArea(a, f, listed)));
}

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
