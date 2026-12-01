// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// A TCP proxy that holds every chunk D ms in each direction, so a round trip
// through it costs 2·D: a hosted catalog's RTT in front of a local Postgres.
// Run as its own process, so the load generator's event loop cannot delay it.
//
//   bun perf/lib/delay_proxy.ts <listenHost> <listenPort> <upstreamHost> <upstreamPort> <delayMs>
//
// Prints `DELAY_PROXY_READY <port>` once it listens.

import type { Socket } from "bun";

const [listenHost, listenPort, upstreamHost, upstreamPort, delay] =
   process.argv.slice(2);
if (!upstreamPort) {
   console.error(
      "usage: delay_proxy.ts <listenHost> <listenPort> <upstreamHost> <upstreamPort> <delayMs>",
   );
   process.exit(2);
}
const delayMs = Number(delay ?? 0);

/** One direction's writer: a socket write may take part of a chunk. */
class Pipe {
   private pending: Uint8Array[] = [];
   private ending = false;
   constructor(private readonly socket: () => Socket<unknown> | undefined) {}

   write(chunk: Uint8Array): void {
      this.pending.push(chunk);
      this.flush();
   }

   end(): void {
      this.ending = true;
      this.flush();
   }

   flush(): void {
      const socket = this.socket();
      if (!socket) return;
      while (this.pending.length > 0) {
         const chunk = this.pending[0]!;
         const written = socket.write(chunk);
         if (written < chunk.length) {
            this.pending[0] = chunk.subarray(Math.max(0, written));
            return;
         }
         this.pending.shift();
      }
      if (this.ending) socket.end();
   }
}

interface Client {
   upstream?: Socket<undefined>;
   toUpstream: Pipe;
   toClient: Pipe;
}

// setTimeout with one delay fires in order, so each direction stays ordered.
const later = (run: () => void): void => {
   if (delayMs > 0) setTimeout(run, delayMs);
   else run();
};

const server = Bun.listen<Client>({
   hostname: listenHost!,
   port: Number(listenPort),
   socket: {
      async open(client) {
         const state: Client = {
            toUpstream: new Pipe(() => state.upstream),
            toClient: new Pipe(() => client),
         };
         client.data = state;
         try {
            state.upstream = await Bun.connect({
               hostname: upstreamHost!,
               port: Number(upstreamPort),
               socket: {
                  data(_u, chunk) {
                     const copy = new Uint8Array(chunk);
                     later(() => state.toClient.write(copy));
                  },
                  drain() {
                     state.toUpstream.flush();
                  },
                  close() {
                     later(() => state.toClient.end());
                  },
                  error() {
                     client.end();
                  },
               },
            });
            state.toUpstream.flush();
         } catch {
            client.end();
         }
      },
      data(client, chunk) {
         const copy = new Uint8Array(chunk);
         later(() => client.data.toUpstream.write(copy));
      },
      drain(client) {
         client.data.toClient.flush();
      },
      close(client) {
         later(() => client.data.toUpstream.end());
      },
      error(client) {
         client.data.upstream?.end();
      },
   },
});
console.log(`DELAY_PROXY_READY ${server.port}`);
