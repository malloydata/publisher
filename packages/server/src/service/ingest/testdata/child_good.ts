// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// A well-behaved child: protocol, then planned and range_complete per stream, then done.
//   bun child_good.ts [--trace=file] [--delay=ms]
import {
   CODE_VERSION,
   emit,
   parseArgs,
   PROTOCOL,
   stdioPeer,
   trace,
   type Peer,
} from "./child_support";

const args = parseArgs(process.argv.slice(2));

async function run(peer: Peer): Promise<void> {
   trace(args, `start ${process.pid}`);
   emit(peer, PROTOCOL);
   const input = JSON.parse(await peer.readLine());
   await new Promise((resolve) =>
      setTimeout(resolve, Number(args.flags.get("delay") ?? 0)),
   );
   for (const stream of input.streams) {
      emit(peer, {
         type: "planned",
         stream: stream.name,
         codeVersion: CODE_VERSION,
         mode: "merge",
         cursor: stream.type[0].name,
         key: [stream.type[0].name],
         ranges: [
            {
               range: 0,
               from: "2024-01-01T00:00:00Z",
               to: "2024-01-02T00:00:00Z",
            },
         ],
         future_field: { ignored: true },
      });
      emit(peer, {
         type: "range_complete",
         stream: stream.name,
         range: 0,
         from: "2024-01-01T00:00:00Z",
         to: "2024-01-02T00:00:00Z",
         objects: [
            {
               path: `${input.staging.dir}/${stream.name}-0.parquet`,
               rows: 3,
               bytes: 99,
            },
         ],
      });
   }
   emit(peer, { type: "finished", outcome: "done" });
   trace(args, `end ${process.pid}`);
   peer.end();
}

void run(stdioPeer()).then(() => process.exit(0));
