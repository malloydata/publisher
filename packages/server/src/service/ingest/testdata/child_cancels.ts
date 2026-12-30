// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Sends its protocol line, then waits; on SIGTERM it reports the run cancelled and leaves, as the dlt child does.
//   bun child_cancels.ts [--trace=file]
import { emit, parseArgs, PROTOCOL, stdioPeer, trace } from "./child_support";

const args = parseArgs(process.argv.slice(2));
const peer = stdioPeer();
emit(peer, PROTOCOL);
trace(args, `start ${process.pid}`);
void peer.readLine();
process.on("SIGTERM", () => {
   emit(peer, { type: "finished", outcome: "cancelled" });
   process.stdout.write("", () => process.exit(0));
});
setInterval(() => undefined, 1 << 30);
