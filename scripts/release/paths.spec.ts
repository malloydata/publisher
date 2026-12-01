// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import {
  isShipped,
  packageForPath,
  packagesForPaths,
  PUBLISHER,
  SCAFFOLDER,
  SKILLS,
} from "./paths.mjs";

describe("isShipped", () => {
  it.each([
    "packages/server/src/service/model.ts",
    "packages/sdk/src/index.ts",
    "skills/malloy-model/SKILL.md",
    "Dockerfile",
    "bun.lock",
    "package.json",
    "examples/storefront/storefront.malloy",
    "a-new-top-level-dir/thing.ts",
    "packages/server/README.md",
  ])("ships %s", (path) => {
    expect(isShipped(path)).toBe(true);
  });

  it.each([
    "packages/server/src/service/model.spec.ts",
    "packages/app/src/thing.test.tsx",
    "packages/server/tests/integration/foo.ts",
    "e2e/tests/givens.playwright.spec.ts",
    "hammer/lib/run.ts",
    ".github/workflows/build.yml",
    ".claude/skills/x/SKILL.md",
    ".changeset/brave-otters.md",
    "docs/connections.md",
    "README.md",
    "RELEASING.md",
    "CHANGELOG.md",
    "changelog/RELEASE_NOTES.md",
    "pending-breaks.json",
  ])("does not ship %s", (path) => {
    expect(isShipped(path)).toBe(false);
  });
});

describe("packageForPath", () => {
  it("names the Publisher package a path is in", () => {
    expect(packageForPath("packages/sdk/src/a.ts")).toBe(
      "@malloy-publisher/sdk",
    );
    expect(packageForPath("packages/cli/src/a.ts")).toBe(
      "@malloy-publisher/cli",
    );
  });

  it("gives skills and the scaffolder their own lines", () => {
    expect(packageForPath("skills/malloy-model/SKILL.md")).toBe(SKILLS);
    expect(packageForPath("packages/skills/src/x.ts")).toBe(SKILLS);
    expect(packageForPath("packages/create-malloy-package/src/x.ts")).toBe(
      SCAFFOLDER,
    );
  });

  it("attributes anything outside a package to the Publisher version", () => {
    expect(packageForPath("Dockerfile")).toBe(PUBLISHER);
    expect(packageForPath("bun.lock")).toBe(PUBLISHER);
    expect(packageForPath("examples/storefront/x.malloy")).toBe(PUBLISHER);
  });
});

describe("packagesForPaths", () => {
  it("ignores unshipped paths", () => {
    expect(
      packagesForPaths(["docs/a.md", "packages/server/src/a.spec.ts"]).size,
    ).toBe(0);
    expect([...packagesForPaths(["docs/a.md", "skills/x/SKILL.md"])]).toEqual([
      SKILLS,
    ]);
  });
});

describe("server sources the skills build loads", () => {
  it("release both the server and skills", () => {
    expect(
      [...packagesForPaths(["packages/server/src/compare_text.ts"])].sort(),
    ).toEqual(["@malloy-publisher/server", SKILLS]);
  });
});
