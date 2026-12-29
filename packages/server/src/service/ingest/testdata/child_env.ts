// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Records the line it was sent, its arguments, its environment and its working directory, then runs to done.
//   bun child_env.ts --dump=file
import fs from "fs";
import {
   emit,
   parseArgs,
   PROTOCOL,
   stdioPeer,
   wholeStream,
} from "./child_support";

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
   JSON.stringify({
      line,
      eof,
      argv: process.argv,
      env: Bun.env,
      cwd: process.cwd(),
   }),
);
for (const { name } of JSON.parse(line).streams) {
   for (const event of wholeStream(name)) emit(peer, event);
}
emit(peer, { type: "finished", outcome: "done" });
process.exit(0);
