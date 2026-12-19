// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Sends its protocol line, leaves a helper holding its stdout open, and exits without done.
//   bun child_orphan.ts --pids=file
import { spawn } from "child_process";
import { parseArgs, PROTOCOL, recordPids } from "./child_support";

const args = parseArgs(process.argv.slice(2));
const helper = spawn("sleep", ["300"], {
   stdio: ["ignore", "inherit", "ignore"],
});
recordPids(args, helper.pid!);
process.stdout.write(`${JSON.stringify(PROTOCOL)}\n`, () => process.exit(0));
