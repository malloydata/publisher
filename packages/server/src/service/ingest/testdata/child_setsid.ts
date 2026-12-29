// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Starts a helper in a new session that keeps the child's stdout open, which no group kill reaches.
//   bun child_setsid.ts --pids=file --mode=done|lost|idle|chatter|flood
// chatter, flood: as lost, and the helper goes on sending lines the protocol allows, now and then or without a pause. done: sends protocol, a whole stream and done, then exits. lost: sends protocol, then exits. idle: sends protocol, then never exits.
import { spawn } from "child_process";
import fs from "fs";
import { parseArgs, PROTOCOL, recordPids, wholeStream } from "./child_support";

const args = parseArgs(process.argv.slice(2));
// Never `process.stdout`, which makes the pipe non-blocking for the helper too: its flood would end at a full pipe.
const say = (events: readonly unknown[]) =>
   fs.writeSync(
      1,
      events.map((event) => `${JSON.stringify(event)}\n`).join(""),
   );
const mode = args.flags.get("mode")!;
// Before the helper starts, whose lines come after it.
say([PROTOCOL]);
const LINE = '{"type":"progress"}';
const helpers: Record<string, string[]> = {
   chatter: ["sh", "-c", `while :; do echo '${LINE}'; sleep 0.1; done`],
   flood: ["yes", LINE],
};
const [program, ...rest] = helpers[mode] ?? ["sleep", "300"];
const helper = spawn(program, rest, {
   detached: true,
   stdio: ["ignore", "inherit", "ignore"],
});
recordPids(args, helper.pid!);
if (mode === "done")
   say([...wholeStream("orders"), { type: "finished", outcome: "done" }]);
if (mode !== "idle") process.exit(0);
setInterval(() => undefined, 1 << 30);
