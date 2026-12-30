// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { execFileSync } from "node:child_process";
import { readFileSync } from "node:fs";
import path from "node:path";
import { patternToRegex } from "./merge-when-green.mjs";
import {
  ALL_SECURITY_PATHS,
  ASK_PATHS,
  PENDING_SECURITY_PATHS,
  SECURITY_PATHS,
} from "./security-paths.mjs";

// The SECURITY_PATHS and ASK_PATHS lists name real files: a pattern left behind by a rename
// or a deletion would quietly stop guarding whatever replaced it.

const ROOT = path.resolve(import.meta.dir, "..", "..");
const tracked = execFileSync("git", ["ls-files"], {
  cwd: ROOT,
  encoding: "utf8",
})
  .split("\n")
  .filter(Boolean);

describe("ASK_PATHS", () => {
  it.each(ASK_PATHS)("%s is anchored, listed once and tracked", (pattern) => {
    expect(ASK_PATHS.filter((p) => p === pattern)).toEqual([pattern]);
    const rel = pattern.replace(/^\//, "");
    expect(rel).not.toBe(pattern);
    expect(
      rel.endsWith("/")
        ? tracked.some((f) => f.startsWith(rel))
        : tracked.includes(rel),
    ).toBe(true);
  });
});

describe("workflows that can publish", () => {
  // The release and ci-evidence environments hold the publishing tokens and the
  // key that posts gate marks: a workflow that names one, or calls one that does, can use them.
  const holds = (text: string) =>
    [
      ...text.matchAll(/^\s*environment:\s*(?:\n\s*name:\s*)?(.*)$/gm),
    ].some((m) =>
      /(?:^|["'\s])(?:release|ci-evidence)(?:["'\s]|$)/.test(m[1]),
    );

  it("reads each way a workflow names an environment", () => {
    for (const text of [
      "    environment: release\n",
      "    environment:\n      name: 'release'\n",
      "    environment: ${{ x && 'ci-evidence' || '' }}\n",
    ])
      expect(holds(text)).toBe(true);
    expect(holds("    environment: warehouse-conformance\n")).toBe(false);
  });

  it("are all in ASK_PATHS", () => {
    const files = tracked.filter((f) =>
      /^\.github\/workflows\/.*\.ya?ml$/.test(f),
    );
    const text = (f: string) => readFileSync(path.join(ROOT, f), "utf8");
    const named = files.filter((f) => holds(text(f)));
    const callers = files.filter((f) =>
      named.some((n) => text(f).includes(`uses: ./${n}`)),
    );
    expect(named).toContain(".github/workflows/release.yml");
    expect(
      [...named, ...callers].filter((f) => !ASK_PATHS.includes(`/${f}`)),
    ).toEqual([]);
  });
});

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
      "packages/server/src/service/ingest/work_dir.ts",
      "packages/server/src/service/pipelines/credential_auth.ts",
      "docs/security-posture.md",
    ]) {
      expect([file, covered(file)]).toEqual([file, true]);
    }
    expect(covered("packages/server/src/service/query/other.ts")).toBe(false);
  });
});

describe("PENDING_SECURITY_PATHS", () => {
  it("anchors every pattern at the repository root, and lists none twice or in SECURITY_PATHS too", () => {
    for (const pattern of PENDING_SECURITY_PATHS)
      expect(pattern.startsWith("/")).toBe(true);
    expect(new Set(ALL_SECURITY_PATHS).size).toBe(ALL_SECURITY_PATHS.length);
  });

  it("covers the paths of ingest whose files have not landed yet", () => {
    for (const file of [
      "packages/server/dlt/dlt_child.py",
      "docker/dlt/supervisor.py",
      "packages/server/src/service/credentials/credential_service.ts",
    ])
      expect([
        file,
        ALL_SECURITY_PATHS.some((p) => patternToRegex(p).test(file)),
      ]).toEqual([file, true]);
  });
});
