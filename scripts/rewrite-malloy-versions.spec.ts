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
  readdirSync,
  readFileSync,
  rmSync,
  writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";

const SCRIPT = path.join(import.meta.dir, "rewrite-malloy-versions.mjs");
const PATCH = "patches/@malloydata%2Frender@0.0.441.patch";
const OTHER_PATCH = "patches/left-pad@1.0.0.patch";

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
    "@malloydata/render@0.0.441": "${PATCH}",
    "left-pad@1.0.0": "${OTHER_PATCH}"
  }
}
`;

const SECOND_PATCH = "patches/@malloydata%2Fmalloy@0.0.441.patch";
/** ROOT with a second @malloydata patch, listed after render's. */
const TWO_PATCHES = ROOT.replace(
  `"left-pad@1.0.0"`,
  `"@malloydata/malloy@0.0.441": "${SECOND_PATCH}",\n    "left-pad@1.0.0"`,
);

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

/** A temporary repository: a root package.json, one package, the patches. */
function repo(root = ROOT, patches = [PATCH, OTHER_PATCH]) {
  const dir = mkdtempSync(path.join(tmpdir(), "rewrite-malloy-"));
  dirs.push(dir);
  writeFileSync(path.join(dir, "package.json"), root);
  mkdirSync(path.join(dir, "packages", "sdk"), { recursive: true });
  writeFileSync(path.join(dir, "packages", "sdk", "package.json"), SDK);
  mkdirSync(path.join(dir, "patches"));
  for (const patch of patches) {
    writeFileSync(path.join(dir, patch), `diff for ${patch}\n`);
  }
  return dir;
}

const patchFiles = (dir: string) =>
  readdirSync(path.join(dir, "patches")).sort();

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

  it("leaves @malloydata/motly-ts-parser, which has its own version line, alone", () => {
    const withParser = SDK.replace(
      `"react"`,
      `"@malloydata/motly-ts-parser": "0.9.1",\n      "react"`,
    );
    const dir = repo();
    writeFileSync(
      path.join(dir, "packages", "sdk", "package.json"),
      withParser,
    );
    expect(run(dir, "0.0.450", "0.0.340").code).toBe(0);
    const sdk = JSON.parse(read(dir, "packages/sdk/package.json"));
    expect(sdk.dependencies["@malloydata/motly-ts-parser"]).toBe("0.9.1");
    expect(sdk.dependencies["@malloydata/malloy"]).toBe("^0.0.450");
  });

  it("carries the render patch to the new version, and warns that it must be checked", () => {
    const dir = repo();
    const { code, stderr } = run(dir, "0.0.450", "0.0.340");
    expect(code).toBe(0);
    const root = JSON.parse(read(dir, "package.json"));
    const newPatch = "patches/@malloydata%2Frender@0.0.450.patch";
    // Still a patch entry, keyed by the exact new version: not a spec. A
    // patch on a package outside @malloydata is not the upgrade's to move.
    expect(root.patchedDependencies).toEqual({
      "@malloydata/render@0.0.450": newPatch,
      "left-pad@1.0.0": OTHER_PATCH,
    });
    expect(existsSync(path.join(dir, PATCH))).toBe(false);
    expect(read(dir, newPatch)).toBe(`diff for ${PATCH}\n`);
    expect(read(dir, OTHER_PATCH)).toBe(`diff for ${OTHER_PATCH}\n`);
    expect(stderr).toMatch(/^WARNING: the patch on @malloydata\/render/m);
    expect(stderr).toContain("not re-ported");
  });

  it("leaves a patch already at the new version alone, with no warning", () => {
    const dir = repo();
    const { code, stderr } = run(dir, "0.0.441", "0.0.338");
    expect(code).toBe(0);
    expect(JSON.parse(read(dir, "package.json")).patchedDependencies).toEqual({
      "@malloydata/render@0.0.441": PATCH,
      "left-pad@1.0.0": OTHER_PATCH,
    });
    expect(existsSync(path.join(dir, PATCH))).toBe(true);
    expect(stderr).toBe("");
  });

  it("carries every @malloydata patch, each with its own warning", () => {
    const dir = repo(TWO_PATCHES, [PATCH, SECOND_PATCH, OTHER_PATCH]);
    const { code, stderr } = run(dir, "0.0.450", "0.0.340");
    expect(code).toBe(0);
    expect(JSON.parse(read(dir, "package.json")).patchedDependencies).toEqual({
      "@malloydata/render@0.0.450":
        "patches/@malloydata%2Frender@0.0.450.patch",
      "@malloydata/malloy@0.0.450":
        "patches/@malloydata%2Fmalloy@0.0.450.patch",
      "left-pad@1.0.0": OTHER_PATCH,
    });
    expect(patchFiles(dir)).toEqual([
      "@malloydata%2Fmalloy@0.0.450.patch",
      "@malloydata%2Frender@0.0.450.patch",
      "left-pad@1.0.0.patch",
    ]);
    expect(stderr.match(/^WARNING:/gm)?.length).toBe(2);
  });

  it("stops, changing nothing, when the patch file it names is missing", () => {
    const dir = repo(ROOT, [OTHER_PATCH]);
    const { code, stderr } = run(dir, "0.0.450", "0.0.340");
    expect(code).toBe(1);
    expect(stderr).toContain("does not exist");
    expect(read(dir, "package.json")).toBe(ROOT);
    expect(read(dir, "packages/sdk/package.json")).toBe(SDK);
  });

  it("renames no patch when a later one is missing", () => {
    // render's file is there and comes first; malloy's is missing.
    const dir = repo(TWO_PATCHES, [PATCH, OTHER_PATCH]);
    const { code, stderr } = run(dir, "0.0.450", "0.0.340");
    expect(code).toBe(1);
    expect(stderr).toContain(SECOND_PATCH);
    expect(read(dir, "package.json")).toBe(TWO_PATCHES);
    expect(read(dir, "packages/sdk/package.json")).toBe(SDK);
    expect(patchFiles(dir)).toEqual([
      "@malloydata%2Frender@0.0.441.patch",
      "left-pad@1.0.0.patch",
    ]);
  });

  it("renames nothing when a patch's new name is already taken", () => {
    // A re-ported patch already sits at the new name: overwriting it with
    // the old one would lose it.
    const reported = "patches/@malloydata%2Frender@0.0.450.patch";
    const dir = repo(ROOT, [PATCH, OTHER_PATCH, reported]);
    const { code, stderr } = run(dir, "0.0.450", "0.0.340");
    expect(code).toBe(1);
    expect(stderr).toContain(reported);
    expect(stderr).toContain("already exists");
    expect(read(dir, "package.json")).toBe(ROOT);
    expect(read(dir, "packages/sdk/package.json")).toBe(SDK);
    expect(read(dir, PATCH)).toBe(`diff for ${PATCH}\n`);
    expect(read(dir, reported)).toBe(`diff for ${reported}\n`);
  });

  it("keys an explorer patch by the explorer's exact version", () => {
    const explorerPatch =
      "patches/@malloydata%2Fmalloy-explorer@0.0.338-dev260215172810.patch";
    const root = ROOT.replace(
      `"left-pad@1.0.0"`,
      `"@malloydata/malloy-explorer@0.0.338-dev260215172810": "${explorerPatch}",\n    "left-pad@1.0.0"`,
    );
    const dir = repo(root, [PATCH, explorerPatch, OTHER_PATCH]);
    const { code, stderr } = run(dir, "0.0.450", "0.0.340");
    expect(code).toBe(0);
    expect(JSON.parse(read(dir, "package.json")).patchedDependencies).toEqual({
      "@malloydata/render@0.0.450":
        "patches/@malloydata%2Frender@0.0.450.patch",
      "@malloydata/malloy-explorer@0.0.340":
        "patches/@malloydata%2Fmalloy-explorer@0.0.340.patch",
      "left-pad@1.0.0": OTHER_PATCH,
    });
    expect(stderr).toContain("@malloydata/malloy-explorer@0.0.340");

    // A range is no key: refuse, changing nothing.
    const ranged = repo(root, [PATCH, explorerPatch, OTHER_PATCH]);
    const refused = run(ranged, "0.0.450", "^0.0.340");
    expect(refused.code).toBe(1);
    expect(refused.stderr).toContain("not one");
    expect(read(ranged, "package.json")).toBe(root);
    expect(existsSync(path.join(ranged, explorerPatch))).toBe(true);
  });

  it("says the key moved when the patch file's name has no version", () => {
    const unversioned = "patches/render-fix.patch";
    const root = ROOT.replace(PATCH, unversioned);
    const dir = repo(root, [unversioned, OTHER_PATCH]);
    const { code, stderr } = run(dir, "0.0.450", "0.0.340");
    expect(code).toBe(0);
    expect(JSON.parse(read(dir, "package.json")).patchedDependencies).toEqual({
      "@malloydata/render@0.0.450": unversioned,
      "left-pad@1.0.0": OTHER_PATCH,
    });
    expect(stderr).toContain("moved from key @malloydata/render@0.0.441");
    expect(stderr).not.toContain("renamed");
  });

  it("refuses a missing or malformed version", () => {
    const dir = repo();
    expect(run(dir, "0.0.450").code).toBe(1);
    expect(run(dir, "latest", "0.0.340").code).toBe(1);
    expect(read(dir, "package.json")).toBe(ROOT);
  });
});
