#!/usr/bin/env node
// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Runs an API-client generator and fails when it wrote no client.
//
//   bun generate-api-client.mjs --expect <file> -- <command> [args...]
//
// openapi-generator-cli downloads its generator jar on first use, and when
// that download does not complete it can still exit 0 having written nothing
// (#1428). The build then fails later, in whatever imports the client, with a
// message that does not name the cause. So <file>, one the generator always
// writes, is removed first (a stale copy must not pass for a fresh one) and
// must exist once the command has exited 0. The command's own exit code is
// passed on when it fails.

import { spawnSync } from "node:child_process";
import { existsSync, rmSync } from "node:fs";

const args = process.argv.slice(2);
const separator = args.indexOf("--");
const expectAt = args.indexOf("--expect");
if (
  separator < 0 ||
  expectAt < 0 ||
  expectAt > separator ||
  !args[expectAt + 1] ||
  separator + 1 >= args.length
) {
  console.error(
    "usage: generate-api-client.mjs --expect <file> -- <command> [args...]",
  );
  process.exit(2);
}
const expected = args[expectAt + 1];
const [command, ...commandArgs] = args.slice(separator + 1);

rmSync(expected, { force: true });
const run = spawnSync(command, commandArgs, {
  stdio: "inherit",
  // `bunx` is a .cmd shim on Windows.
  shell: process.platform === "win32",
});
if (run.error) {
  console.error(
    `generate-api-client: could not run ${command}: ${run.error.message}`,
  );
  process.exit(1);
}
if (run.status !== 0) {
  process.exit(run.status ?? 1);
}
if (!existsSync(expected)) {
  console.error(
    `generate-api-client: ${command} exited 0 but did not write ${expected}. ` +
      "openapi-generator-cli does this when its generator jar did not download; " +
      "its output above says why. Run it again.",
  );
  process.exit(1);
}
