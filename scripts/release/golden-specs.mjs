// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The golden specs a change needs beyond the ones that import a changed module
// themselves (review-tier.mjs, deriveChecks):
//
// - a spec with `golden` in its path that reaches a changed module through
//   test helpers, however many. Only golden specs: every spec's helpers would
//   double the checks;
// - for a changed materialization golden, the specs that compare it.
//
// They apply only to a head whose tree has this file, so a head reviewed before
// it landed still derives the list its marker carries.

import path from "node:path";
import {
  importsOf,
  isPlaywright,
  isSpec,
  isTest,
  MODULE,
  stripExt,
} from "./review-tier.mjs";

export const RULES_FILE = "scripts/release/golden-specs.mjs";
const GOLDENS = "packages/server/tests/goldens/materialization/";
const GOLDENS_SPECS =
  "packages/server/tests/component/materialization_goldens/";
const EXTRACT_GOLDENS = `${GOLDENS}extract_conformance/`;
const EXTRACT_SPEC =
  "packages/server/tests/component/r4/extract_conformance.component.spec.ts";

const isHelper = (f) =>
  !isSpec(f) && (isTest(f) || f.includes("/__fixtures__/"));

/** The files `spec` imports, following the imports of the test helpers among them. */
function reachedBy(spec, importedBy) {
  const seen = new Set();
  const next = [spec];
  while (next.length) {
    for (const f of importedBy(next.pop())) {
      if (seen.has(f)) continue;
      seen.add(f);
      if (isHelper(f)) next.push(f);
    }
  }
  return seen;
}

/** The golden specs `files` need. `repo` is deriveChecks's, with `files()`, every path of the tree. */
export function goldenSpecs(files, repo) {
  if (!repo.exists(RULES_FILE)) return [];
  const tree = repo.files();
  const specs = new Set();

  const goldens = files
    .flatMap((f) => [f.file, f.previous ?? ""])
    .filter((f) => f.startsWith(GOLDENS));
  if (goldens.some((f) => f.startsWith(EXTRACT_GOLDENS)))
    for (const f of tree) if (f === EXTRACT_SPEC) specs.add(f);
  if (goldens.some((f) => !f.startsWith(EXTRACT_GOLDENS)))
    for (const f of tree)
      if (f.startsWith(GOLDENS_SPECS) && isSpec(f)) specs.add(f);

  const changed = files
    .filter((f) => f.status !== "removed" && MODULE.test(f.file))
    .map((f) => f.file);
  if (!changed.length) return [...specs];
  const byModule = new Map();
  for (const f of tree) {
    if (!MODULE.test(f)) continue;
    const key = stripExt(f);
    byModule.set(key, [...(byModule.get(key) ?? []), f]);
  }
  const read = new Map();
  const importedBy = (f) => {
    if (!read.has(f))
      read.set(
        f,
        importsOf(repo.read(f)).flatMap(
          (rel) =>
            byModule.get(
              stripExt(path.posix.join(path.posix.dirname(f), rel)),
            ) ?? [],
        ),
      );
    return read.get(f);
  };
  for (const f of tree) {
    if (!isSpec(f) || isPlaywright(f) || !/golden/i.test(f)) continue;
    const reached = reachedBy(f, importedBy);
    if (changed.some((c) => reached.has(c))) specs.add(f);
  }
  return [...specs];
}
