// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT
import { describe, expect, it } from "bun:test";
import { execFileSync } from "node:child_process";
import { existsSync, readFileSync } from "node:fs";
import { join } from "node:path";
import { CHECKED_DOCS, isDocPath } from "./docs-only.mjs";

// A spec that reads a top-level or docs/ Markdown file must find it in
// CHECKED_DOCS, or an edit to that file counts as documentation only and skips
// the spec on the pull request and in the queue, then fails on main. This
// finds the Markdown paths the repo's specs name and fails on one the gate
// would treat as documentation. It is a rough scan that over-matches, which is
// the safe side: an extra CHECKED_DOCS entry only means the suites run.

const REPO_ROOT = join(import.meta.dir, "..", "..");

/**
 * Specs that name a top-level Markdown file without reading the repository's
 * copy: they read a file of that name in a directory they made. Keyed by the
 * doc, so a new spec that names one of these is still checked.
 */
const NOT_THE_REPOS_COPY: Record<string, string[]> = {
  // The scaffolder's specs read the AGENTS.md and CLAUDE.md a run writes into a
  // temporary workspace.
  "AGENTS.md": [
    "packages/create-malloy-package/src/index.spec.ts",
    "packages/create-malloy-package/src/scaffold.spec.ts",
    "packages/create-malloy-package/src/templates.spec.ts",
    "packages/create-malloy-package/tests/e2e/scaffold.e2e.spec.ts",
  ],
  "CLAUDE.md": [
    "packages/create-malloy-package/src/index.spec.ts",
    "packages/create-malloy-package/src/scaffold.spec.ts",
  ],
  // The merge helper's spec names these as CODEOWNERS and changed-file fixtures; it reads none.
  ".changeset/README.md": ["scripts/release/merge-when-green.spec.ts"],
  "docs/authorize.md": ["scripts/release/merge-when-green.spec.ts"],
  "docs/givens.md": ["scripts/release/merge-when-green.spec.ts"],
  // Its spec writes a file of this name into a repository it made.
  "docs/process-decisions/older-lines/0.27.5.md": [
    "scripts/release/older-line.spec.ts",
  ],
  "docs/security-posture.md": [
    "scripts/release/merge-when-green.spec.ts",
    // Names it as a listed path; reads only workflows.
    "scripts/release/security-paths.spec.ts",
  ],
};

/** Test files tracked in the repository, except this directory's, whose inputs name docs on purpose. */
function specFiles(): string[] {
  const patterns = [
    "*.spec.ts",
    "*.spec.tsx",
    "*.test.ts",
    "*.test.tsx",
    "*.spec.mjs",
    "*.test.mjs",
  ];
  return execFileSync("git", ["ls-files", "-z", "--", ...patterns], {
    cwd: REPO_ROOT,
    encoding: "utf8",
  })
    .split("\0")
    .filter((file) => file !== "" && !file.startsWith("scripts/ci/"));
}

/**
 * The repository Markdown files a spec may read: every quoted `.md` literal in
 * a spec that reads files, outside comment lines, taken as a path from the
 * repository root once leading `./` and `../` are dropped. A bare name also
 * counts under docs/ when the spec names a "docs" segment, as
 * `path.join(repo, "docs", "api-overview.md")` does. Only files that exist count.
 */
function docsSpecsRead(files: string[]): Map<string, Set<string>> {
  const read = new Map<string, Set<string>>();
  for (const file of files) {
    const text = readFileSync(join(REPO_ROOT, file), "utf8");
    if (!/readFileSync|readFile\(|Bun\.file\(/.test(text)) continue;
    const code = text
      .split("\n")
      .filter((line) => !/^\s*(\/\/|\/?\*)/.test(line))
      .join("\n");
    const namesDocsDir = /["'`]docs["'`]/.test(code);
    for (const match of code.matchAll(/["'`]([^"'`\s$]*\.md)["'`]/g)) {
      const literal = match[1].replace(/^(\.\.?\/)+/, "");
      const candidates = literal.includes("/")
        ? [literal]
        : namesDocsDir
          ? [literal, `docs/${literal}`]
          : [literal];
      for (const doc of candidates) {
        if (!existsSync(join(REPO_ROOT, doc))) continue;
        if (!read.has(doc)) read.set(doc, new Set());
        read.get(doc)!.add(file);
      }
    }
  }
  return read;
}

describe("CHECKED_DOCS", () => {
  it("holds every top-level or docs/ Markdown file a spec reads", () => {
    const missing: string[] = [];
    for (const [doc, specs] of docsSpecsRead(specFiles())) {
      if (!isDocPath(doc)) continue;
      const exempt = new Set(NOT_THE_REPOS_COPY[doc] ?? []);
      const readers = [...specs].filter((spec) => !exempt.has(spec));
      if (readers.length > 0)
        missing.push(`${doc} (read by ${readers.join(", ")})`);
    }
    expect(missing).toEqual([]);
  });

  it("finds the docs it is known to read, so the scan has not gone blind", () => {
    const found = docsSpecsRead(specFiles());
    for (const doc of CHECKED_DOCS) {
      expect(found.has(doc)).toBe(true);
    }
  });
});
