// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Tests for the helpers of scripts/docker-smoke-fs-write-errors.sh (#1363).
// The script itself needs Docker and a built image, so these run its own
// functions, cut from the file, under bash with `set -euo pipefail` and stand-ins
// for docker and curl: a check that passes when it should fail is otherwise
// found only when the regression it should have caught ships.

import { describe, expect, it } from "bun:test";
import { readFileSync } from "node:fs";
import path from "node:path";

const SCRIPT = readFileSync(
  path.join(import.meta.dir, "docker-smoke-fs-write-errors.sh"),
  "utf8",
);

/** A function's definition, `name() {` to the first `}` at column 0. */
function fn(name: string): string {
  const lines = SCRIPT.split("\n");
  const start = lines.findIndex((line) => line === `${name}() {`);
  if (start < 0) throw new Error(`no function ${name} in the script`);
  const end = lines.findIndex((line, i) => i > start && line === "}");
  return lines.slice(start, end + 1).join("\n");
}

/** A top-level `NAME=...` assignment, as the script writes it. */
function assignment(name: string): string {
  const line = SCRIPT.split("\n").find((each) => each.startsWith(`${name}=`));
  if (!line) throw new Error(`no ${name}= in the script`);
  return line;
}

/** Run `body` after the script's helpers; returns stdout, the exit code and `failures`. */
function bash(body: string) {
  const program = [
    "set -euo pipefail",
    "failures=0",
    "PREFIX=fsw-smoke",
    assignment("GENERIC"),
    fn("fail"),
    fn("pass"),
    body,
    'echo "failures=$failures"',
  ].join("\n");
  // /bin/bash: on macOS that is bash 3.2, which the cleanup must survive.
  const result = Bun.spawnSync(["/bin/bash", "-c", program], {
    stdout: "pipe",
    stderr: "pipe",
  });
  const stdout = result.stdout.toString();
  return {
    stdout,
    stderr: result.stderr.toString(),
    exitCode: result.exitCode,
    failures: Number(/failures=(\d+)\s*$/.exec(stdout)?.[1] ?? NaN),
  };
}

const c2 = (message: string) =>
  bash(
    [
      fn("assert_names"),
      assignment("IS_A_DIRECTORY"),
      assignment("MISSING_FILE"),
      `assert_names C2 "$IS_A_DIRECTORY" ${JSON.stringify(
        JSON.stringify({ message }),
      )} "$MISSING_FILE"`,
    ].join("\n"),
  );

// The script runs on Linux CI and macOS; Windows has no /bin/bash.
describe.skipIf(process.platform === "win32")(
  "docker-smoke-fs-write-errors.sh helpers",
  () => {
    it("C2 passes the server's directory message", () => {
      const run = c2(
        "GOOGLE_APPLICATION_CREDENTIALS names a directory, not a key file: '/var/secrets/google/credentials.json'. A bind mount whose source path does not exist creates a directory there; mount the key file itself.",
      );
      expect(run.exitCode).toBe(0);
      expect(run.failures).toBe(0);
    });

    it("C2 refuses the missing-file messages it exists to reject", () => {
      for (const message of [
        "ENOENT: no such file or directory, open '/var/secrets/google/credentials.json'",
        "The file at /var/secrets/google/credentials.json does not exist, or it is not a file.",
        "Failed to mount local directory",
      ]) {
        const run = c2(message);
        expect(run.exitCode).toBe(0);
        expect(run.failures).toBe(1);
      }
    });

    it("records a server that never serves as a failure and goes on", () => {
      const run = bash(
        [
          "wait_state() { :; }",
          "docker() { :; }",
          fn("wait_serving"),
          "if wait_serving s9; then echo ran; else echo skipped; fi",
          "echo after",
        ].join("\n"),
      );
      expect(run.exitCode).toBe(0);
      expect(run.stdout).toContain("skipped");
      expect(run.stdout).toContain("after");
      expect(run.failures).toBe(1);
    });

    it("cleans up a run that started no container", () => {
      const run = bash(
        [
          "IMAGE=x; VOLUMES=(a); work=$(mktemp -d); containers=()",
          "docker() { :; }",
          fn("cleanup"),
          "cleanup",
          '[ ! -d "$work" ] && echo removed',
        ].join("\n"),
      );
      expect(run.stderr).not.toContain("unbound variable");
      expect(run.exitCode).toBe(0);
      expect(run.stdout).toContain("removed");
    });
  },
);
