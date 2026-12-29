// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Sends its protocol line, then waits for SIGTERM, notes it, and exits.
//   bun child_hold.ts [--trace=file] [--eof=file]
import fs from "fs";
import { emit, parseArgs, PROTOCOL, stdioPeer, trace } from "./child_support";

const args = parseArgs(process.argv.slice(2));
const peer = stdioPeer();
emit(peer, PROTOCOL);
trace(args, `start ${process.pid}`);
void peer.readLine();
process.on("SIGTERM", () => {
   const eof = args.flags.get("eof");
   if (eof) fs.writeFileSync(eof, "sigterm");
   trace(args, `end ${process.pid}`);
   process.exit(0);
});
setInterval(() => undefined, 1 << 30);
