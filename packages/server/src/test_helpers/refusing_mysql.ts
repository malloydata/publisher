// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import type { ApiConnection } from "../service/connections/types/types";

/**
 * A listener that answers every MySQL login with one error, so a spec meets
 * the real driver's error with no database.
 */
export function refusingMySQL(
   code: number,
   sqlState: string,
   message: string,
): {
   connection: (name: string) => ApiConnection;
   stop: () => void;
} {
   const body = [
      0xff,
      code & 255,
      code >>> 8,
      ...new TextEncoder().encode(`#${sqlState}${message}`),
   ];
   // A packet: its length in three bytes, its number, its body.
   const packet = new Uint8Array([
      body.length & 255,
      body.length >>> 8,
      0,
      0,
      ...body,
   ]);
   const server = Bun.listen({
      hostname: "127.0.0.1",
      port: 0,
      socket: {
         open(socket) {
            socket.write(packet);
            socket.end();
         },
         data() {},
      },
   });
   return {
      connection: (name) => ({
         name,
         type: "mysql",
         mysqlConnection: {
            host: "127.0.0.1",
            port: server.port,
            database: "d",
            user: "u",
            password: "p",
         },
      }),
      stop: () => server.stop(true),
   };
}
