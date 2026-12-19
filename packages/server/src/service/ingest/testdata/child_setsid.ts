// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Starts a helper in a new session that keeps the child's stdout open, which no group kill reaches.
//   bun child_setsid.ts --pids=file --mode=done|idle
// done: sends protocol and done, then exits. idle: sends protocol, then never exits.
import { spawn } from "child_process";
import { parseArgs, PROTOCOL, recordPids } from "./child_support";

const args = parseArgs(process.argv.slice(2));
const helper = spawn("sleep", ["300"], {
   detached: true,
   stdio: ["ignore", "inherit", "ignore"],
});
recordPids(args, helper.pid!);
const lines = [PROTOCOL];
if (args.flags.get("mode") === "done")
   lines.push({ type: "finished", outcome: "done" } as never);
process.stdout.write(
   lines.map((line) => `${JSON.stringify(line)}\n`).join(""),
   () => {
      if (args.flags.get("mode") === "done") process.exit(0);
      setInterval(() => undefined, 1 << 30);
   },
);
