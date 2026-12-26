// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Plans a stream, completes it and sends done a moment later, and exits at once.
//   bun child_paced.ts [--gap=ms]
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
const input = JSON.parse(await peer.readLine());
const [planned, complete] = wholeStream(input.streams[0].name);
emit(peer, planned);
await new Promise((resolve) =>
   setTimeout(resolve, Number(args.flags.get("gap") ?? 100)),
);
process.stdout.write(
   [complete, { type: "finished", outcome: "done" }]
      .map((event) => `${JSON.stringify(event)}\n`)
      .join(""),
   () => process.exit(0),
);
