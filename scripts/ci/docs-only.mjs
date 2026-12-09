// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Whether a change touches only documentation, so a workflow can report its
// required checks as passed without running the suites. The local action
// .github/actions/docs-only runs it; .github/workflows/CONTEXT.md, "CI", says
// how build.yml and app-playwright.yml gate on it.
//
// The rule is an allow-list, so a path nobody thought of runs the suites:
// every changed file must be `.coderabbit.yaml` or a Markdown file that no test
// reads, and must be added or modified. A deleted or renamed doc runs the
// suites, because docLinks.spec.ts checks that the Console's doc links name
// files that exist. Markdown under skills/, packages/ or examples/ ships or is
// read by tests (the skills bundle, the scaffolder's templates), so it always
// runs them.
//
//   node scripts/ci/docs-only.mjs <base>
//
// diffs <base> against HEAD and prints `docs_only=true` or `docs_only=false`,
// also to $GITHUB_OUTPUT when it is set.

import { execFileSync } from "node:child_process";
import { appendFileSync } from "node:fs";
import { pathToFileURL } from "node:url";

/** Markdown a spec reads or a generator writes: a change to one runs the suites. */
export const CHECKED_DOCS = new Set([
  "README.md", // create-malloy-package pinned_command.spec.ts
  "docs/annotation-reference.md", // annotation_reference.spec.ts
  "docs/configuration.md", // settings/reference.spec.ts
  "docs/extracts.md", // extracts_contract.spec.ts
  "docs/materialization.md", // dialect_evidence.spec.ts
]);

/** Where documentation-only Markdown lives: the not-shipped docs of scripts/release/paths.mjs. */
const DOC_DIRS = [/^[^/]+\.md$/, /^docs\//, /^changelog\//, /^\.changeset\//, /^\.github\//];

/** Whether one path is documentation that no test reads. */
export function isDocPath(path) {
  if (path === ".coderabbit.yaml") return true;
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

function main(base) {
  if (!base) {
    console.error("usage: node scripts/ci/docs-only.mjs <base>");
    process.exit(2);
  }
  const nameStatus = execFileSync(
    "git",
    ["diff", "--name-status", "--no-renames", base, "HEAD"],
    { encoding: "utf8" },
  );
  const docsOnly = isDocsOnly(nameStatus);
  console.log(nameStatus.trim() || "(no changes)");
  const line = `docs_only=${docsOnly}`;
  console.log(line);
  if (process.env.GITHUB_OUTPUT) appendFileSync(process.env.GITHUB_OUTPUT, `${line}\n`);
}

if (import.meta.url === pathToFileURL(process.argv[1] ?? "").href) {
  main(process.argv[2]);
}
