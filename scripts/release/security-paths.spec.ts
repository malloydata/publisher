// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { execFileSync } from "node:child_process";
import path from "node:path";
import { patternToRegex } from "./merge-when-green.mjs";
import { SECURITY_PATHS } from "./security-paths.mjs";

// The SECURITY_PATHS list names real files: a pattern left behind by a rename
// or a deletion would quietly stop guarding whatever replaced it.

const ROOT = path.resolve(import.meta.dir, "..", "..");
const tracked = execFileSync("git", ["ls-files"], {
  cwd: ROOT,
  encoding: "utf8",
})
  .split("\n")
  .filter(Boolean);

describe("SECURITY_PATHS", () => {
  it("anchors every pattern at the repository root", () => {
    for (const pattern of SECURITY_PATHS)
      expect(pattern.startsWith("/")).toBe(true);
  });

  it("has no duplicate pattern", () => {
    expect(new Set(SECURITY_PATHS).size).toBe(SECURITY_PATHS.length);
  });

  it.each(SECURITY_PATHS)("%s names a tracked file", (pattern) => {
    const re = patternToRegex(pattern);
    expect(tracked.some((file) => re.test(file))).toBe(true);
  });

  it("matches a directory by prefix and a file exactly", () => {
    for (const pattern of SECURITY_PATHS) {
      const rel = pattern.slice(1);
      if (rel.endsWith("/"))
        expect([pattern, tracked.some((f) => f.startsWith(rel))]).toEqual([
          pattern,
          true,
        ]);
      else expect([pattern, tracked.includes(rel)]).toEqual([pattern, true]);
    }
  });

  it("covers each area the confirmed list names", () => {
    const covered = (file: string) =>
      SECURITY_PATHS.some((pattern) => patternToRegex(pattern).test(file));
    for (const file of [
      "packages/server/src/routes/host_origin_guard.ts",
      "packages/server/src/service/governance/givens.ts",
      "packages/server/src/storage/secrets.ts",
      "packages/server/src/settings/registry/access.ts",
      "packages/server/src/service/connections/google_credentials.ts",
      "packages/server/src/path_safety.ts",
      "packages/server/src/routes/report_write.ts",
      ".github/workflows/build.yml",
      ".github/CODEOWNERS",
      "scripts/release/merge-when-green.mjs",
      "scripts/release/process-decisions.mjs",
      "scripts/release/upgrade-guide.mjs",
      "scripts/ci/test-gate.mjs",
      "packages/server/src/storage/migrations/0028_x.ts",
      "packages/server/src/mcp/package_scope.ts",
      "packages/server/src/listener_auth.ts",
      "packages/server/src/otel_span_redaction.ts",
      "packages/server/src/service/server_root/health.ts",
      "docs/security-posture.md",
    ]) {
      expect([file, covered(file)]).toEqual([file, true]);
    }
    expect(covered("packages/server/src/service/query/other.ts")).toBe(false);
  });
});
