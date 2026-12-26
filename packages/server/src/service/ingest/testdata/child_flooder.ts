// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// After its protocol line, writes what the host must refuse, and never exits.
//   bun child_flooder.ts --pids=file [--shape=endless|line]
// endless: 64 KiB chunks of x with no newline, forever. line: one 2 MiB line of valid JSON (a done event), then silence.
import {
   emit,
   parseArgs,
   PROTOCOL,
   recordPids,
   stdioPeer,
} from "./child_support";

const args = parseArgs(process.argv.slice(2));
recordPids(args, process.pid);
const peer = stdioPeer();
emit(peer, PROTOCOL);
if (args.flags.get("shape") === "line") {
   // Valid JSON, so only the line bound refuses it.
   peer.write(
      `${JSON.stringify({ type: "finished", outcome: "done", pad: "x".repeat(2 * 1024 * 1024) })}\n`,
   );
   setInterval(() => undefined, 1 << 30);
} else {
   const chunk = "x".repeat(64 * 1024);
   const pump = () => {
      while (process.stdout.write(chunk)) {
         // Until the pipe is full.
      }
      process.stdout.once("drain", pump);
   };
   pump();
}
