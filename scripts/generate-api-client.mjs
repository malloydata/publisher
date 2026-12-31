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
import { existsSync, realpathSync, rmSync } from "node:fs";
import process from "node:process";
import { fileURLToPath } from "node:url";

/**
 * The command line cmd.exe runs for `command` and `args` on Windows, where the
 * command goes through the shell (`bunx` is a .cmd shim, and spawning it
 * without one fails with ENOENT). A shell joins its arguments with spaces and
 * keeps no boundaries of its own, so an argument holding whitespace, a quote
 * or a character cmd reads (`& | < > ^ ( ) % !`) is put in double quotes, its
 * quotes and the backslashes before them escaped as the C runtime reads them
 * back. Any other argument, the generator's `--additional-properties=…`
 * included, is passed byte for byte.
 *
 * This keeps boundaries; it does not make an argument safe from cmd. Inside
 * the quotes cmd still expands `%VAR%`, and an argument holding both a quote
 * and a metacharacter (`a"&b`) can still be split, since cmd's own quoting
 * flips at the escaped quote. The arguments the package scripts pass hold
 * neither, and none comes from outside the repository.
 */
export function windowsCommandLine(command, args) {
  return [command, ...args].map(quoteForCmd).join(" ");
}

function quoteForCmd(arg) {
  if (arg !== "" && !/[\s"&|<>^()%!]/.test(arg)) return arg;
  const escaped = arg.replace(/(\\*)"/g, '$1$1\\"').replace(/(\\*)$/, "$1$1");
  return `"${escaped}"`;
}

if (isEntryPoint()) main();

/**
 * Whether this file is the script being run, not a module a test imported.
 * `import.meta.main` where the runtime has it (Bun, newer Node); otherwise
 * both paths are compared after resolving symlinks, since a script run
 * through a link (a linked checkout, a bin shim) has its argv path on the
 * link and its module URL on the target.
 */
function isEntryPoint() {
  if (typeof import.meta.main === "boolean") return import.meta.main;
  const script = process.argv[1];
  if (!script) return false;
  try {
    return (
      realpathSync(fileURLToPath(import.meta.url)) === realpathSync(script)
    );
  } catch {
    return false;
  }
}

function main() {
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
  // `bunx` is a .cmd shim on Windows, so the command runs through the shell
  // there, as one command line whose arguments keep their boundaries.
  const run =
    process.platform === "win32"
      ? spawnSync(windowsCommandLine(command, commandArgs), {
          stdio: "inherit",
          shell: true,
        })
      : spawnSync(command, commandArgs, { stdio: "inherit" });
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
}
