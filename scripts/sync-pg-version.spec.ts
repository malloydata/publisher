// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Tests for scripts/sync-pg-version.js against a temporary repository
// (`--root=`): the root `pg` resolution and packages/server's direct `pg`
// dependency both track what @malloydata/db-postgres declares in bun.lock.
// #2052 found the server's direct pin at 8.7.3 beside a resolution of 8.23.1,
// because the script checked only the resolution.

import { afterEach, describe, expect, it } from "bun:test";
import {
  mkdirSync,
  mkdtempSync,
  readFileSync,
  rmSync,
  writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";

const SCRIPT = path.join(import.meta.dir, "sync-pg-version.js");

const LOCK = `{
  "packages": {
    "@malloydata/db-postgres": ["@malloydata/db-postgres@0.0.441", "", { "dependencies": { "@malloydata/malloy": "0.0.441", "pg": "^8.23.1" } }, "sha512-x"],
    "pg": ["pg@8.23.1", "", {}, "sha512-y"],
  }
}
`;

const root = (pg: string) => `{
  "name": "publisher",
  "resolutions": {
    "esbuild": "0.25.9",
    "pg": "${pg}"
  }
}
`;

const server = (pg: string) => `{
   "name": "@malloy-publisher/server",
   "dependencies": {
      "express": "^4.21.0",
      "pg": "${pg}"
   },
   "devDependencies": {
      "@types/pg": "^8.11.0"
   }
}
`;

const dirs: string[] = [];

function repo(rootPg: string, serverPg: string) {
  const dir = mkdtempSync(path.join(tmpdir(), "sync-pg-"));
  dirs.push(dir);
  writeFileSync(path.join(dir, "bun.lock"), LOCK);
  writeFileSync(path.join(dir, "package.json"), root(rootPg));
  mkdirSync(path.join(dir, "packages", "server"), { recursive: true });
  writeFileSync(
    path.join(dir, "packages", "server", "package.json"),
    server(serverPg),
  );
  return dir;
}

afterEach(() => {
  while (dirs.length) rmSync(dirs.pop()!, { recursive: true, force: true });
});

function run(dir: string, ...args: string[]) {
  const proc = Bun.spawnSync(["node", SCRIPT, `--root=${dir}`, ...args]);
  return {
    code: proc.exitCode,
    stdout: proc.stdout.toString(),
    stderr: proc.stderr.toString(),
  };
}

const read = (dir: string, file: string) =>
  readFileSync(path.join(dir, file), "utf8");

describe("sync-pg-version", () => {
  it("passes when both pins match the connector", () => {
    expect(run(repo("8.23.1", "8.23.1")).code).toBe(0);
  });

  it("fails the check on a stale server pin alone, naming it", () => {
    const dir = repo("8.23.1", "8.7.3");
    const { code, stderr } = run(dir);
    expect(code).toBe(1);
    expect(stderr).toContain(
      "packages/server/package.json dependencies.pg is 8.7.3",
    );
    expect(stderr).not.toContain("root resolutions.pg is");
    expect(read(dir, "packages/server/package.json")).toBe(server("8.7.3"));
  });

  it("rewrites both pins with --write, and nothing else", () => {
    const dir = repo("8.16.3", "8.7.3");
    expect(run(dir, "--write").code).toBe(0);
    expect(read(dir, "package.json")).toBe(root("8.23.1"));
    expect(read(dir, "packages/server/package.json")).toBe(server("8.23.1"));
    expect(run(dir).code).toBe(0);
  });

  it("rewrites only the pin that drifted with --write", () => {
    const dir = repo("8.23.1", "8.7.3");
    const { code, stdout } = run(dir, "--write");
    expect(code).toBe(0);
    expect(stdout).toContain("rewrote packages/server/package.json");
    expect(stdout).not.toContain("rewrote root resolutions.pg");
    expect(read(dir, "package.json")).toBe(root("8.23.1"));
    expect(read(dir, "packages/server/package.json")).toBe(server("8.23.1"));

    const other = repo("8.16.3", "8.23.1");
    expect(run(other, "--write").code).toBe(0);
    expect(read(other, "package.json")).toBe(root("8.23.1"));
    expect(read(other, "packages/server/package.json")).toBe(server("8.23.1"));
  });

  it("fails when the server declares no pg dependency", () => {
    const dir = repo("8.23.1", "8.23.1");
    writeFileSync(
      path.join(dir, "packages", "server", "package.json"),
      `{ "name": "@malloy-publisher/server", "dependencies": { "express": "^4.21.0" } }\n`,
    );
    const { code, stderr } = run(dir, "--write");
    expect(code).toBe(1);
    expect(stderr).toContain('declares no "pg" dependency');
  });
});
