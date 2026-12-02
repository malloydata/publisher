// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Test helper: a Postgres-wire TCP proxy that breaks a connection at a chosen
 * statement, to lose the reply to a DuckLake snapshot's COMMIT (DuckLake issue
 * 1985) or to cut a writer off before, or while, Postgres commits.
 *
 * Armed with a {@link Fault}, it breaks the first connection whose statement
 * matches, once. The default statement is the COMMIT that follows an INSERT into
 * `ducklake_snapshot` on the same connection. Both the simple ('Q') and the
 * extended ('P'/'B') protocol are read.
 */

import * as net from "net";

/** What the proxy does to the statement a fault targets. */
export type FaultAction =
   /** Forward it, wait for Postgres's reply, discard the reply, then drop the client: Postgres committed, the writer cannot know. */
   | "lose-reply"
   /** Drop the client without forwarding it: Postgres never sees it. */
   | "drop-before"
   /** Forward it and drop the client at once, without waiting for Postgres. */
   | "drop-after-forward";

export interface Fault {
   action: FaultAction;
   /** The statement to break; by default the COMMIT after a `ducklake_snapshot` INSERT on the same connection. */
   on?: RegExp;
   /** Matching statements to let through first. */
   skip?: number;
   /** Matching statements to break, one connection each (default 1). */
   times?: number;
   /** Holds the statement back from Postgres this long before forwarding it, widening an in-doubt window. */
   forwardDelayMs?: number;
   /** Also destroys every other connection through the proxy when it fires, such as a lock's. */
   dropAllConnections?: boolean;
}

export interface FaultProxy {
   port: number;
   /** The next snapshot commit on any connection is committed, and its reply lost. */
   loseNextSnapshotCommitReply: () => void;
   arm: (fault: Fault) => void;
   /** Every statement seen, as `<connection> <Q|P> <sql>`, and each fault that fired, as `<connection> FIRED <action>`, with its time. */
   log: { at: number; entry: string }[];
   close: () => Promise<void>;
}

const SSL_REQUEST = 80877103;
const GSSENC_REQUEST = 80877104;
const PROTOCOL_3 = 196608;
const SNAPSHOT_INSERT = /INSERT\s+INTO[^;]*\bducklake_snapshot\b/i;
const COMMIT = /\bCOMMIT\b/i;
const TRANSACTION_END = /\b(COMMIT|ROLLBACK|ABORT)\b/i;
// A ReadyForQuery message ('Z', length 5) ends every reply to a Sync or simple query.
const READY_FOR_QUERY = Buffer.from([0x5a, 0, 0, 0, 5]);
// How long a forwarded statement may stay in flight to Postgres once its client is gone.
const UPSTREAM_GRACE_MILLIS = 5000;

/** The NUL-terminated string starting at `from`, and where it ends. */
function cstring(buf: Buffer, from: number): [text: string, end: number] {
   const end = buf.indexOf(0, from);
   return [buf.toString("utf8", from, end), end];
}

export async function startFaultProxy(target: {
   host: string;
   port: number;
}): Promise<FaultProxy> {
   let fault: (Fault & { skipped: number; fired: number }) | undefined;
   const sockets = new Set<net.Socket>();
   const log: FaultProxy["log"] = [];
   let connections = 0;

   const server = net.createServer((client) => {
      const id = ++connections;
      const upstream = net.connect(target.port, target.host);
      sockets.add(client).add(upstream);
      let inbound = Buffer.alloc(0);
      let startup = true;
      let encryptionAsked = false;
      let raw = false;
      let sawSnapshotInsert = false;
      // The action in force on this connection once its fault fired.
      let firing: Fault | undefined;
      // Messages held back from Postgres by a delay, in order.
      let held: Buffer[] | undefined;
      let discarded = Buffer.alloc(0);
      const statements = new Map<string, string>();

      const record = (entry: string) =>
         log.push({ at: Date.now(), entry: `${id} ${entry}` });

      // True when `sql` is the statement the armed fault targets.
      const targeted = (sql: string): boolean => {
         if (SNAPSHOT_INSERT.test(sql)) sawSnapshotInsert = true;
         let hit = false;
         if (fault && fault.fired < (fault.times ?? 1)) {
            hit = fault.on
               ? fault.on.test(sql)
               : sawSnapshotInsert && COMMIT.test(sql);
            if (hit && fault.skipped < (fault.skip ?? 0)) {
               fault.skipped++;
               hit = false;
            }
         }
         if (!hit && TRANSACTION_END.test(sql)) sawSnapshotInsert = false;
         return hit;
      };

      const inspect = (message: Buffer): boolean => {
         const type = String.fromCharCode(message[0]);
         let sql: string | undefined;
         if (type === "Q") {
            sql = cstring(message, 5)[0];
            record(`Q ${sql.slice(0, 200)}`);
         } else if (type === "P") {
            const [name, nameEnd] = cstring(message, 5);
            sql = cstring(message, nameEnd + 1)[0];
            statements.set(name, sql);
            record(`P ${sql.slice(0, 200)}`);
         } else if (type === "B") {
            const [, portalEnd] = cstring(message, 5);
            sql = statements.get(cstring(message, portalEnd + 1)[0]);
         }
         return sql !== undefined && targeted(sql);
      };

      const toUpstream = (message: Buffer) => {
         if (held) held.push(message);
         else if (!upstream.destroyed) upstream.write(message);
      };

      const fire = (): Fault => {
         const armedFault = fault!;
         armedFault.fired++;
         firing = armedFault;
         record(`FIRED ${armedFault.action}`);
         if (armedFault.dropAllConnections) {
            for (const socket of sockets) {
               if (socket !== upstream && socket !== client) socket.destroy();
            }
         }
         if (armedFault.action === "drop-before") {
            client.destroy();
            upstream.destroy();
            return armedFault;
         }
         if (armedFault.forwardDelayMs) {
            held = [];
            setTimeout(() => {
               const queued = held ?? [];
               held = undefined;
               for (const message of queued) toUpstream(message);
            }, armedFault.forwardDelayMs);
         }
         return armedFault;
      };

      const drain = () => {
         for (;;) {
            if (raw) {
               upstream.write(inbound);
               inbound = Buffer.alloc(0);
               return;
            }
            const head = startup ? 0 : 1;
            if (inbound.length < head + 4) return;
            const length = inbound.readInt32BE(head);
            if (inbound.length < head + length) return;
            const message = inbound.subarray(0, head + length);
            inbound = inbound.subarray(head + length);
            if (startup) {
               const code = message.readInt32BE(4);
               if (code === PROTOCOL_3) startup = false;
               if (code === SSL_REQUEST || code === GSSENC_REQUEST) {
                  encryptionAsked = true;
               }
            } else if (!firing && inspect(message)) {
               if (fire().action === "drop-before") return;
            }
            toUpstream(message);
         }
      };

      // After the fired statement and the messages already buffered behind it are forwarded, the client goes.
      const afterDrain = () => {
         if (firing?.action === "drop-after-forward" && !client.destroyed) {
            client.destroy();
            setTimeout(() => upstream.destroy(), UPSTREAM_GRACE_MILLIS).unref();
         }
      };

      client.on("data", (chunk) => {
         inbound = Buffer.concat([inbound, chunk]);
         drain();
         afterDrain();
      });
      upstream.on("data", (chunk) => {
         if (encryptionAsked) {
            encryptionAsked = false;
            // An accepted TLS upgrade is opaque; pass the rest through unread.
            if (chunk[0] === 0x53) raw = true;
         }
         if (firing?.action !== "lose-reply") {
            if (!client.destroyed) client.write(chunk);
            return;
         }
         discarded = Buffer.concat([discarded, chunk]);
         if (discarded.includes(READY_FOR_QUERY)) {
            client.destroy();
            upstream.destroy();
         }
      });
      client.on("close", () => {
         // A fired fault keeps Postgres's side open so it can finish what it was sent.
         if (firing?.action !== "drop-after-forward") upstream.destroy();
      });
      upstream.on("close", () => client.destroy());
      client.on("error", () => undefined);
      upstream.on("error", () => undefined);
   });

   await new Promise<void>((resolve, reject) => {
      server.once("error", reject);
      server.listen(0, "127.0.0.1", () => resolve());
   });
   const { port } = server.address() as net.AddressInfo;
   const arm = (next: Fault) => {
      fault = { ...next, skipped: 0, fired: 0 };
   };
   return {
      port,
      arm,
      loseNextSnapshotCommitReply: () => arm({ action: "lose-reply" }),
      log,
      close: () =>
         new Promise<void>((resolve, reject) => {
            for (const socket of sockets) socket.destroy();
            server.close((err) => (err ? reject(err) : resolve()));
         }),
   };
}
