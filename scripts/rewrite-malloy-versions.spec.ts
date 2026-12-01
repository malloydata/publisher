// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Tests for scripts/rewrite-malloy-versions.mjs, the package.json step of
// scripts/upgrade-malloy.sh, run as upgrade-malloy.sh runs it: a subprocess
// whose working directory is the repository, here a temporary copy.
//
// The case that matters is the one the sed loops it replaced got wrong: a
// `patchedDependencies` key names a package at an exact version, and was
// rewritten as a version spec (`"@malloydata/render@0.0.441": "^0.0.442"`),
// which `bun install` rejects.

import { afterEach, describe, expect, it } from "bun:test";
import {
  existsSync,
  mkdirSync,
  mkdtempSync,
  readFileSync,
  rmSync,
  writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";

const SCRIPT = path.join(import.meta.dir, "rewrite-malloy-versions.mjs");
const PATCH = "patches/@malloydata%2Frender@0.0.441.patch";

const ROOT = `{
  "name": "publisher",
  "devDependencies": {
    "@malloydata/malloy-filter": "^0.0.441",
    "prettier": "^3.0.0"
  },
  "resolutions": {
    "pg": "8.23.1",
    "@malloydata/malloy-explorer": "0.0.338-dev260215172810",
    "@malloydata/malloy-tag": "^0.0.441"
  },
  "patchedDependencies": {
    "@malloydata/render@0.0.441": "${PATCH}"
  }
}
`;

const SDK = `{
   "name": "@malloy-publisher/sdk",
   "dependencies": {
      "@malloydata/malloy": "^0.0.441",
      "@malloydata/render": "^0.0.441",
      "react": "^19.1.0"
   }
}
`;

const dirs: string[] = [];

/** A temporary repository: a root package.json, one package, the patch. */
function repo(root = ROOT) {
  const dir = mkdtempSync(path.join(tmpdir(), "rewrite-malloy-"));
  dirs.push(dir);
  writeFileSync(path.join(dir, "package.json"), root);
  mkdirSync(path.join(dir, "packages", "sdk"), { recursive: true });
  writeFileSync(path.join(dir, "packages", "sdk", "package.json"), SDK);
  mkdirSync(path.join(dir, "patches"));
  writeFileSync(path.join(dir, PATCH), "diff --git a/x b/x\n");
  return dir;
}

afterEach(() => {
  while (dirs.length) rmSync(dirs.pop()!, { recursive: true, force: true });
});

function run(cwd: string, ...args: string[]) {
  const proc = Bun.spawnSync(["node", SCRIPT, ...args], { cwd });
  return {
    code: proc.exitCode,
    stdout: proc.stdout.toString(),
    stderr: proc.stderr.toString(),
  };
}

const read = (dir: string, file: string) =>
  readFileSync(path.join(dir, file), "utf8");

describe("rewrite-malloy-versions", () => {
  it("moves every @malloydata spec to the new version, explorer to its own spec", () => {
    const dir = repo();
    expect(run(dir, "0.0.450", "0.0.340").code).toBe(0);
    const root = JSON.parse(read(dir, "package.json"));
    expect(root.devDependencies["@malloydata/malloy-filter"]).toBe("^0.0.450");
    expect(root.devDependencies.prettier).toBe("^3.0.0");
    expect(root.resolutions["@malloydata/malloy-tag"]).toBe("^0.0.450");
    expect(root.resolutions["@malloydata/malloy-explorer"]).toBe("0.0.340");
    expect(root.resolutions.pg).toBe("8.23.1");
    const sdk = JSON.parse(read(dir, "packages/sdk/package.json"));
    expect(sdk.dependencies).toEqual({
      "@malloydata/malloy": "^0.0.450",
      "@malloydata/render": "^0.0.450",
      react: "^19.1.0",
    });
    // Formatting is left as it was: only the specs change.
    expect(read(dir, "packages/sdk/package.json")).toBe(
      SDK.replaceAll("0.0.441", "0.0.450"),
    );
  });

  it("carries the render patch to the new version, and warns that it must be checked", () => {
    const dir = repo();
    const { code, stderr } = run(dir, "0.0.450", "0.0.340");
    expect(code).toBe(0);
    const root = JSON.parse(read(dir, "package.json"));
    const newPatch = "patches/@malloydata%2Frender@0.0.450.patch";
    // Still a patch entry, keyed by the exact new version: not a spec.
    expect(root.patchedDependencies).toEqual({
      "@malloydata/render@0.0.450": newPatch,
    });
    expect(existsSync(path.join(dir, PATCH))).toBe(false);
    expect(read(dir, newPatch)).toBe("diff --git a/x b/x\n");
    expect(stderr).toMatch(/^WARNING: the patch on @malloydata\/render/m);
    expect(stderr).toContain("not re-ported");
  });

  it("leaves a patch already at the new version alone, with no warning", () => {
    const dir = repo();
    const { code, stderr } = run(dir, "0.0.441", "0.0.338");
    expect(code).toBe(0);
    expect(JSON.parse(read(dir, "package.json")).patchedDependencies).toEqual({
      "@malloydata/render@0.0.441": PATCH,
    });
    expect(existsSync(path.join(dir, PATCH))).toBe(true);
    expect(stderr).toBe("");
  });

  it("stops, changing nothing, when the patch file it names is missing", () => {
    const dir = repo();
    rmSync(path.join(dir, PATCH));
    const { code, stderr } = run(dir, "0.0.450", "0.0.340");
    expect(code).toBe(1);
    expect(stderr).toContain("does not exist");
    expect(read(dir, "package.json")).toBe(ROOT);
  });

  it("refuses a missing or malformed version", () => {
    const dir = repo();
    expect(run(dir, "0.0.450").code).toBe(1);
    expect(run(dir, "latest", "0.0.340").code).toBe(1);
    expect(read(dir, "package.json")).toBe(ROOT);
  });
});
