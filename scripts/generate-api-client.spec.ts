// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Tests for scripts/generate-api-client.mjs, which the SDK's and the CLI's
// generate-api-types run openapi-generator-cli through (#1428). Run as a
// subprocess: its exit code is what stops a build at the step that failed.

import { afterEach, describe, expect, it } from "bun:test";
import {
  existsSync,
  mkdirSync,
  mkdtempSync,
  rmSync,
  symlinkSync,
  writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { windowsCommandLine } from "./generate-api-client.mjs";

const SCRIPT = path.join(import.meta.dir, "generate-api-client.mjs");
const dirs: string[] = [];

afterEach(() => {
  for (const dir of dirs.splice(0))
    rmSync(dir, { recursive: true, force: true });
});

/** Run the script in a fresh directory with a `node -e` command. */
function run(code: string, setup?: (dir: string) => void) {
  const dir = mkdtempSync(path.join(tmpdir(), "gen-api-client-"));
  dirs.push(dir);
  mkdirSync(path.join(dir, "out"));
  setup?.(dir);
  const result = Bun.spawnSync(
    [
      process.execPath,
      SCRIPT,
      "--expect",
      "out/api.ts",
      "--",
      process.execPath,
      "-e",
      code,
    ],
    { cwd: dir, stdout: "pipe", stderr: "pipe" },
  );
  return {
    dir,
    status: result.exitCode,
    stderr: result.stderr.toString(),
  };
}

describe("generate-api-client.mjs", () => {
  it("fails when the generator exits 0 without writing the client", () => {
    const { status, stderr } = run("process.exit(0)");
    expect(status).toBe(1);
    expect(stderr).toContain("did not write out/api.ts");
  });

  it("does not take a client a previous run left for a fresh one", () => {
    const { dir, status } = run("process.exit(0)", (d) =>
      writeFileSync(path.join(d, "out", "api.ts"), "// stale"),
    );
    expect(status).toBe(1);
    expect(existsSync(path.join(dir, "out", "api.ts"))).toBe(false);
  });

  it("passes when the generator writes the client", () => {
    const { status } = run(
      "require('fs').writeFileSync('out/api.ts', 'export {}')",
    );
    expect(status).toBe(0);
  });

  it("passes on the generator's own failing exit code", () => {
    expect(run("process.exit(3)").status).toBe(3);
  });

  it("runs, not exits 0 silently, when started through a symlink", () => {
    // A linked checkout or a bin shim puts argv's path on the link and the
    // module's URL on the target; the script must still see itself as run.
    const dir = mkdtempSync(path.join(tmpdir(), "gen-api-client-link-"));
    dirs.push(dir);
    const link = path.join(dir, "linked.mjs");
    symlinkSync(SCRIPT, link);
    const runtimes = [process.execPath];
    const node = Bun.which("node");
    if (node) runtimes.push(node);
    for (const runtime of runtimes) {
      const result = Bun.spawnSync([runtime, link, "--expect", "x"], {
        stdout: "pipe",
        stderr: "pipe",
      });
      expect({ runtime, code: result.exitCode }).toEqual({ runtime, code: 2 });
    }
  });

  it("refuses a call with no command", () => {
    const result = Bun.spawnSync([process.execPath, SCRIPT, "--expect", "x"], {
      stdout: "pipe",
      stderr: "pipe",
    });
    expect(result.exitCode).toBe(2);
  });
});

// On Windows the command runs through cmd.exe, which keeps no argument
// boundaries of its own, so the line must carry them.
describe("windowsCommandLine", () => {
  it("quotes an argument holding a space or a character cmd reads", () => {
    expect(
      windowsCommandLine("C:\\Program Files\\bun.exe", [
        "-e",
        "require('fs').writeFileSync('out/api.ts', 'export {}')",
        "a&b",
      ]),
    ).toBe(
      `"C:\\Program Files\\bun.exe" -e "require('fs').writeFileSync('out/api.ts', 'export {}')" "a&b"`,
    );
  });

  it("escapes a quote and the backslashes before it, and a trailing backslash", () => {
    expect(
      windowsCommandLine("x", ['say "hi"', 'a\\"b', "dir with space\\"]),
    ).toBe(`x "say \\"hi\\"" "a\\\\\\"b" "dir with space\\\\"`);
  });

  it("passes the generator's own arguments byte for byte", () => {
    const args = [
      "openapi-generator-cli",
      "generate",
      "-i",
      "../../api-doc.yaml",
      "--additional-properties=supportsES6=true,withSeparateModelsAndApi=true,apiPackage=api",
    ];
    expect(windowsCommandLine("bunx", args)).toBe(["bunx", ...args].join(" "));
  });

  it("quotes an empty argument, so it is not dropped", () => {
    expect(windowsCommandLine("x", [""])).toBe('x ""');
  });
});
