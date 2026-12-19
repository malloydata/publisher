// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Records the line it was sent and its environment, then runs to done.
//   bun child_env.ts --dump=file
import fs from "fs";
import { emit, parseArgs, PROTOCOL, stdioPeer } from "./child_support";

const args = parseArgs(process.argv.slice(2));
const peer = stdioPeer();
emit(peer, PROTOCOL);
const line = await peer.readLine();
// The host closes stdin after the one request.
const eof = await Promise.race([
   peer.closed.then(() => true),
   new Promise<boolean>((resolve) => setTimeout(resolve, 2000, false)),
]);
fs.writeFileSync(
   args.flags.get("dump")!,
   JSON.stringify({ line, eof, env: Bun.env }),
);
emit(peer, { type: "finished", outcome: "done" });
process.exit(0);
