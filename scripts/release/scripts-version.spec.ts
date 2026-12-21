// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The scripts version a review marker records (review-tier.mjs
// scriptsVersion), and review-tier.mjs run from one checkout against another
// branch's range, as the gate runs it from main (docs/release-process.md,
// "Where the gate scripts run").

import { describe, expect, it } from "bun:test";
import { spawnSync } from "node:child_process";
import { createHash } from "node:crypto";
import { mkdirSync, mkdtempSync, readFileSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import {
  ALWAYS,
  DERIVING_SCRIPTS,
  importsOf,
  scriptsVersion,
} from "./review-tier.mjs";
import { listedPaths } from "./security-paths.mjs";

describe("the deriving scripts' version", () => {
  const here = (f: string) => new URL(`./${f}`, import.meta.url);
  it("hashes the git blob sha of each deriving script", () => {
    const h = createHash("sha256");
    for (const f of DERIVING_SCRIPTS) {
      const blob = spawnSync("git", ["hash-object", fileURLToPath(here(f))], {
        encoding: "utf8",
      });
      h.update(`${f} ${blob.stdout.trim()}\n`);
    }
    expect(scriptsVersion()).toBe(h.digest("hex").slice(0, 12));
    expect(scriptsVersion()).toMatch(/^[0-9a-f]{12}$/);
  });
  it("changes with a deriving script, not with line endings", () => {
    const read = (f: string) => readFileSync(here(f), "utf8");
    expect(scriptsVersion((f: string) => read(f).replace(/\n/g, "\r\n"))).toBe(
      scriptsVersion(),
    );
    expect(
      scriptsVersion((f: string) =>
        f === "security-paths.mjs" ? `${read(f)}// x\n` : read(f),
      ),
    ).not.toBe(scriptsVersion());
  });
  it("names every local module the derivation imports (markers.mjs only writes the block)", () => {
    const writesOnly = ["markers.mjs"];
    for (const f of DERIVING_SCRIPTS) {
      for (const rel of importsOf(readFileSync(here(f), "utf8"))) {
        const name = rel.replace(/^\.\//, "");
        if (f === "review-tier.mjs" && writesOnly.includes(name)) continue;
        expect(`${f} imports ${name}: ${DERIVING_SCRIPTS.includes(name)}`).toBe(
          `${f} imports ${name}: true`,
        );
      }
    }
  });
  it("runs from this checkout against another branch's range, with this checkout's rules", () => {
    const dir = mkdtempSync(join(tmpdir(), "tier-main-"));
    const env = {
      ...process.env,
      GIT_AUTHOR_NAME: "t",
      GIT_AUTHOR_EMAIL: "t@t",
      GIT_COMMITTER_NAME: "t",
      GIT_COMMITTER_EMAIL: "t@t",
    };
    const git = (args: string[]) => {
      const r = spawnSync("git", ["-C", dir, ...args], {
        encoding: "utf8",
        env,
      });
      if (r.status !== 0) throw new Error(r.stderr);
      return r.stdout;
    };
    // The release branch carries an older security-path list of its own: it
    // lacks main's merge-when-green.mjs, and names old-gate.mjs, a file main
    // has since renamed. Both count.
    git(["init", "-q", "-b", "release/0.1"]);
    mkdirSync(join(dir, "scripts/release"), { recursive: true });
    writeFileSync(
      join(dir, "scripts/release/security-paths.mjs"),
      'export const SECURITY_PATHS = [\n  "/scripts/release/old-gate.mjs", // renamed on main\n];\n',
    );
    git(["add", "."]);
    git(["commit", "-qm", "base"]);
    git(["checkout", "-qb", "pr"]);
    writeFileSync(
      join(dir, "scripts/release/merge-when-green.mjs"),
      "export {};\n",
    );
    writeFileSync(join(dir, "scripts/release/old-gate.mjs"), "export {};\n");
    git(["add", "."]);
    git(["commit", "-qm", "pr"]);
    const r = spawnSync(
      process.execPath,
      [fileURLToPath(here("review-tier.mjs")), "release/0.1...pr", "--json"],
      { cwd: dir, encoding: "utf8", env },
    );
    expect(r.status).toBe(0);
    const out = JSON.parse(r.stdout);
    expect(out.scripts).toBe(scriptsVersion());
    expect(out.tier).toBe("high");
    expect(out.reasons).toContain(
      "scripts/release/merge-when-green.mjs: a security path",
    );
    expect(out.reasons).toContain(
      "scripts/release/old-gate.mjs: a security path",
    );
    expect(out.checks).toEqual(ALWAYS);
  });
  it("parses another copy's list without running it", () => {
    expect(
      listedPaths(
        'export const SECURITY_PATHS = [\n  "/a/b.ts", // x\n  // "/not/this.ts",\n  "/c/",\n];\nconst y = "/z";\n',
      ),
    ).toEqual(["/a/b.ts", "/c/"]);
  });
});
