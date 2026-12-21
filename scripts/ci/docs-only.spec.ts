// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT
import { describe, expect, it } from "bun:test";
import { existsSync } from "node:fs";
import { join } from "node:path";
import { CHECKED_DOCS, isDocPath, isDocsOnly } from "./docs-only.mjs";

const REPO_ROOT = join(import.meta.dir, "..", "..");

describe("isDocPath", () => {
  it.each([
    "REVIEW.md",
    "RELEASING.md",
    "docs/deployment.md",
    "docs/agent-skills/design-principles.md",
    ".changeset/2026-12-09-a-fix.md",
    ".github/workflows/CONTEXT.md",
    "changelog/RELEASE_NOTES.md",
  ])("%s is documentation", (path) => {
    expect(isDocPath(path)).toBe(true);
  });

  it.each([
    // Read by a spec or written by a generator.
    ".coderabbit.yaml", // coderabbit-config.spec.ts
    "README.md",
    "docs/configuration.md",
    "docs/annotation-reference.md",
    "docs/api-overview.md",
    "docs/extracts.md",
    "docs/materialization.md",
    // Markdown that ships or that tests read.
    "skills/malloy-analysis/SKILL.md",
    "packages/server/README.md",
    "packages/create-malloy-package/templates/AGENTS.md",
    "examples/storefront/README.md",
    // Not Markdown.
    "docs/screenshots/home.png",
    "package.json",
    ".github/workflows/build.yml",
    "packages/server/src/boot/server.ts",
  ])("%s runs the suites", (path) => {
    expect(isDocPath(path)).toBe(false);
  });

  it("names checked docs that exist, so a rename does not silently drop one", () => {
    for (const doc of CHECKED_DOCS) {
      expect(existsSync(join(REPO_ROOT, doc))).toBe(true);
    }
  });
});

describe("isDocsOnly", () => {
  it("is true when every file is an added or modified doc", () => {
    expect(isDocsOnly("M\tREVIEW.md\nA\tdocs/new-plan.md\n")).toBe(true);
  });

  it("is false when any file is not documentation", () => {
    expect(isDocsOnly("M\tdocs/deployment.md\nM\tpackages/server/src/boot/server.ts\n")).toBe(false);
    expect(isDocsOnly("M\tREVIEW.md\nM\t.coderabbit.yaml\n")).toBe(false);
  });

  it("is false for an edit to a doc a spec reads", () => {
    // errors_mapping.snapshot.spec.ts checks the reason table in it.
    expect(isDocsOnly("M\tdocs/api-overview.md\n")).toBe(false);
    expect(isDocsOnly("M\tdocs/deployment.md\nM\tdocs/api-overview.md\n")).toBe(false);
  });

  it("is false for a deleted doc, which docLinks.spec.ts may still name", () => {
    expect(isDocsOnly("D\tdocs/dashboards.md\n")).toBe(false);
  });

  it("is false for a rename, whatever it renames", () => {
    expect(isDocsOnly("R100\tdocs/a.md\tdocs/b.md\n")).toBe(false);
  });

  it("is false for an empty change", () => {
    expect(isDocsOnly("")).toBe(false);
    expect(isDocsOnly("\n")).toBe(false);
  });
});
