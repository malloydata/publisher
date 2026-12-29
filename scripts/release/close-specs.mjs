// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Which specs are close to a change, so that they run before its merge into a
// release branch (review-tier.mjs, derive; docs/release-process.md, "The test
// pyramid"). The full suites run on the branch.
//
// - A module that more than HUB specs import is a hub: only the importers in
//   its own folder are close. Most of the others use it to set up a test.
// - A change to the store, the access rules or the secrets runs that area's
//   specs too, whoever imports what (AREAS).
//
// A spec that only may read a changed file (read-specs.mjs, `undecided`) is
// not close.
//
// As with golden-specs.mjs, this applies only to a head whose tree has this
// file, so a head reviewed before it landed still derives the list its marker
// carries.

import path from "node:path";
import { patternToRegex } from "./merge-when-green.mjs";
import { isPlaywright, isSpec, isTest } from "./review-tier.mjs";
import { ACCESS_PATHS, SECRET_PATHS } from "./security-paths.mjs";

export const RULES_FILE = "scripts/release/close-specs.mjs";

/** The most specs that may import a module before it is a hub. */
export const HUB = 20;

/** The areas whose own specs run whole: `when` a changed file matches, the specs under `run`. */
export const AREAS = [
  {
    name: "store and migrations",
    when: ["/packages/server/src/storage/"],
    run: [
      "packages/server/src/storage/",
      "packages/server/tests/integration/store_migrations/",
    ],
  },
  {
    name: "access rules",
    when: ACCESS_PATHS,
    run: [
      "packages/server/src/service/governance/",
      "packages/server/tests/component/authorize/",
    ],
  },
  {
    name: "secrets",
    when: SECRET_PATHS,
    run: ["packages/server/tests/integration/connection_secrets/"],
  },
];

/** The importers of the changed module `file` that are close to it. */
export function closeImporters(file, importers) {
  if (importers.length <= HUB) return importers;
  const folder = path.posix.dirname(file);
  return importers.filter((s) => path.posix.dirname(s) === folder);
}

/** The specs of each area that `files` change, a removed or renamed file included. `tree` is every path. */
export function areaSpecs(files, tree) {
  const changed = files
    .flatMap((f) => [f.file, f.previous])
    .filter((f) => f && !isTest(f));
  const run = AREAS.filter((a) => {
    const when = a.when.map(patternToRegex);
    return changed.some((f) => when.some((re) => re.test(f)));
  }).flatMap((a) => a.run);
  return tree.filter(
    (f) => isSpec(f) && !isPlaywright(f) && run.some((d) => f.startsWith(d)),
  );
}
