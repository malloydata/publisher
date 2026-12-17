// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Whether a change touches only documentation, one of the reasons
// test-gate.mjs lets a workflow's test jobs skip their work.
//
// The rule is an allow-list, so a path nobody thought of runs the suites:
// every changed file must be a Markdown file that no test reads, and must be
// added or modified. `.coderabbit.yaml` is not documentation: a spec checks it,
// and an invalid one stops every CodeRabbit review. A deleted or renamed doc runs the
// suites, because docLinks.spec.ts checks that the Console's doc links name
// files that exist. Markdown under skills/, packages/ or examples/ ships or is
// read by tests (the skills bundle, the scaffolder's templates), so it always
// runs them.

/**
 * Markdown a spec reads or a generator writes: a change to one runs the suites.
 * checked-docs.spec.ts fails when a spec reads one that is missing here.
 */
export const CHECKED_DOCS = new Set([
  "README.md", // create-malloy-package pinned_command.spec.ts
  "docs/annotation-reference.md", // annotation_reference.spec.ts
  "docs/api-overview.md", // errors_mapping.snapshot.spec.ts
  "docs/README.md", // deprecations/reference.spec.ts
  "docs/configuration.md", // settings/reference.spec.ts
  "docs/deprecations.md", // deprecations/reference.spec.ts
  "docs/extracts.md", // extracts_contract.spec.ts
  "docs/materialization.md", // dialect_evidence.spec.ts
  "docs/publisher-v1.md", // deprecations/reference.spec.ts
]);

/** Where documentation-only Markdown lives: the not-shipped docs of scripts/release/paths.mjs. */
const DOC_DIRS = [/^[^/]+\.md$/, /^docs\//, /^changelog\//, /^\.changeset\//, /^\.github\//];

/** Whether one path is documentation that no test reads. */
export function isDocPath(path) {
  if (!path.endsWith(".md") || CHECKED_DOCS.has(path)) return false;
  return DOC_DIRS.some((dir) => dir.test(path));
}

/**
 * Whether a change is documentation only, from `git diff --name-status` lines
 * (`M\tpath`, `A\tpath`, `D\tpath`, `R100\told\tnew`). An empty change is not.
 */
export function isDocsOnly(nameStatus) {
  const entries = nameStatus
    .split("\n")
    .filter((line) => line.trim() !== "")
    .map((line) => line.split("\t"));
  if (entries.length === 0) return false;
  return entries.every(
    ([status, path]) => (status === "A" || status === "M") && isDocPath(path),
  );
}
