// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// A well-behaved child: protocol, then planned and range_complete per stream, then done.
//   bun child_good.ts [--trace=file] [--delay=ms]
import fs from "fs";
import {
   AS_OF,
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
         mode: "merge",
         cursor: stream.type[0].name,
         key: [stream.type[0].name],
         ranges: [
            {
               range: 0,
               from: null,
               to: AS_OF,
            },
         ],
         future_field: { ignored: true },
      });
      const path = `${input.staging.dir}/out/${stream.name}-0.parquet`;
      fs.writeFileSync(path, "rows");
      emit(peer, {
         type: "range_complete",
         stream: stream.name,
         range: 0,
         from: null,
         to: AS_OF,
         objects: [
            {
               path,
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
