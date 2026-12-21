// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Plans a stream, sends done a moment later, and exits at once.
//   bun child_paced.ts [--gap=ms]
import {
   CODE_VERSION,
   emit,
   parseArgs,
   PROTOCOL,
   stdioPeer,
} from "./child_support";

const args = parseArgs(process.argv.slice(2));
const peer = stdioPeer();
emit(peer, PROTOCOL);
const input = JSON.parse(await peer.readLine());
emit(peer, {
   type: "planned",
   stream: input.streams[0].name,
   codeVersion: CODE_VERSION,
   mode: "replace",
   cursor: null,
   key: null,
   ranges: [
      { range: 0, from: "2024-01-01T00:00:00Z", to: "2024-01-02T00:00:00Z" },
   ],
});
await new Promise((resolve) =>
   setTimeout(resolve, Number(args.flags.get("gap") ?? 100)),
);
process.stdout.write(
   `${JSON.stringify({ type: "finished", outcome: "done" })}\n`,
   () => process.exit(0),
);
