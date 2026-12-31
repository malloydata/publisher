// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { execFileSync, spawnSync } from "node:child_process";
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { PATHS } from "./patch-gate.mjs";
import {
  securityChanges,
  firstParentCommits,
  parseArgs,
  surfaceReport,
} from "./surface-report.mjs";

// A small repository: a release tag, then a release branch's first-parent
// line of two PR squashes and one sync merge, as release/<minor> has.

const SRC = "packages/server/src/";
const api = (extraPath = "") =>
  [
    "openapi: 3.1.0",
    "info:",
    "  version: v0",
    "paths:",
    "  /status:",
    "    get:",
    "      summary: The status",
    ...(extraPath ? [`  ${extraPath}:`, "    get:", "      summary: New"] : []),
    "",
  ].join("\n");

describe("surfaceReport", () => {
  let root: string;
  const git = (...args: string[]) =>
    execFileSync("git", args, { cwd: root, encoding: "utf8" });
  const write = (file: string, text: string) => {
    mkdirSync(path.join(root, path.dirname(file)), { recursive: true });
    writeFileSync(path.join(root, file), text);
  };
  const commit = (message: string) => {
    git("add", "-A");
    git("commit", "-q", "-m", message);
  };

  beforeAll(() => {
    root = mkdtempSync(path.join(tmpdir(), "surface-report-spec-"));
    git("init", "-q", "-b", "main");
    git("config", "user.email", "spec@example.com");
    git("config", "user.name", "spec");
    git("config", "commit.gpgsign", "false");
    write(PATHS.api, api());
    write(`${SRC}service/governance/given.ts`, "export const a = 1;\n");
    write("README.md", "readme\n");
    commit("chore(release): 1.0.0");
    git("tag", "v1.0.0");
    git("checkout", "-q", "-b", "release/1.1");
    write(PATHS.api, api("/things"));
    write(
      `${SRC}service/governance/given.ts`,
      "export const a = 2;\nexport const b = 3;\n",
    );
    commit("feat(server): list things (#10)");
    write("README.md", "readme, edited\n");
    commit("docs: a readme edit (#11)");
    // A patch on main, merged forward into the release branch.
    git("checkout", "-q", "main");
    write(".github/workflows/ci.yml", "on: push\n");
    commit("ci: a workflow (#12)");
    git("checkout", "-q", "release/1.1");
    git(
      "merge",
      "-q",
      "--no-ff",
      "main",
      "-m",
      "Merge pull request #13 from sync/1.1-a1b2c3d4e5",
    );
  });
  afterAll(() => rmSync(root, { recursive: true, force: true }));

  it("lists the first-parent commits with their PR numbers", () => {
    const commits = firstParentCommits("v1.0.0", "release/1.1", root);
    expect(commits.map((c) => c.pr)).toEqual([10, 11, 13]);
    expect(commits[2].parents.length).toBe(2);
  });

  it("puts the security-path changes first, PR by PR", () => {
    const { markdown, security } = surfaceReport({
      prev: "v1.0.0",
      ref: "release/1.1",
      cwd: root,
    });
    expect(
      security.map((e: { commit: { pr: number } }) => e.commit.pr),
    ).toEqual([10, 13]);
    const sec = markdown.indexOf("## Security-path changes");
    const surf = markdown.indexOf("## Consumer-contract surfaces");
    expect(sec).toBeGreaterThan(0);
    expect(surf).toBeGreaterThan(sec);
    expect(markdown).toContain("### feat(server): list things (#10) (squash ");
    expect(markdown).toContain(
      `- \`${SRC}service/governance/given.ts\` (+2 −1)`,
    );
    expect(markdown).toContain(
      "### Merge pull request #13 from sync/1.1-a1b2c3d4e5 (merge ",
    );
    expect(markdown).toContain("- `.github/workflows/ci.yml` (+1 −0)");
    expect(markdown).not.toContain("README.md");
  });

  it("lists every surface change with no pass or fail", () => {
    const { markdown } = surfaceReport({
      prev: "v1.0.0",
      ref: "release/1.1",
      cwd: root,
    });
    expect(markdown).toContain("### REST API spec (api-doc.yaml): 1 added");
    expect(markdown).toContain("- added `GET /things`");
    expect(markdown).toContain(
      "### MCP tools (tools_list.golden.json): unchanged",
    );
    expect(markdown).not.toMatch(/PASS|FAIL/);
  });

  it("says so when no commit touches a security path", () => {
    const { markdown } = surfaceReport({
      prev: "release/1.1~1",
      ref: "release/1.1~1",
      cwd: root,
    });
    expect(markdown).toContain(
      "No commit on the branch touches a security path.",
    );
  });

  it("runs from the command line, and exits 2 on a bad revision", () => {
    const script = path.join(import.meta.dir, "surface-report.mjs");
    const ok = spawnSync("node", [script, "v1.0.0", "release/1.1"], {
      cwd: root,
      encoding: "utf8",
    });
    expect(ok.status).toBe(0);
    expect(ok.stdout).toContain("# Surface report: v1.0.0");
    const bad = spawnSync("node", [script, "v9.9.9"], {
      cwd: root,
      encoding: "utf8",
    });
    expect(bad.status).toBe(2);
    expect(bad.stderr).toContain("v9.9.9");
  });

  it("parses its arguments", () => {
    expect(parseArgs(["v1", "ref", "--out", "r.md"])).toMatchObject({
      positional: ["v1", "ref"],
      out: "r.md",
    });
    expect(() => parseArgs([])).toThrow();
    expect(() => parseArgs(["a", "b", "c"])).toThrow();
    expect(() => parseArgs(["a", "--bogus"])).toThrow();
  });
});

describe("securityChanges", () => {
  it("reads a non-ASCII path unquoted, so a security pattern still matches it", () => {
    const root = mkdtempSync(path.join(tmpdir(), "surface-report-z-"));
    const g = (...args: string[]) =>
      execFileSync("git", args, { cwd: root, encoding: "utf8" });
    try {
      g("init", "-q", "-b", "main");
      g("config", "user.email", "spec@example.com");
      g("config", "user.name", "spec");
      g("config", "commit.gpgsign", "false");
      writeFileSync(path.join(root, "a.txt"), "a\n");
      g("add", "-A");
      g("commit", "-q", "-m", "base");
      const base = g("rev-parse", "HEAD").trim();
      mkdirSync(path.join(root, "gate"));
      writeFileSync(path.join(root, "gate", "café.mjs"), "x\ny\n");
      g("add", "-A");
      g("commit", "-q", "-m", "add");
      const sha = g("rev-parse", "HEAD").trim();
      expect(
        securityChanges({ sha, parents: [base] }, root, ["/gate/"]),
      ).toEqual([{ file: "gate/café.mjs", added: "2", deleted: "0" }]);
    } finally {
      rmSync(root, { recursive: true, force: true });
    }
  });
});
