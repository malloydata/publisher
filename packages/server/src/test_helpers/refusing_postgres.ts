// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import type { ApiConnection } from "../service/connections/types/types";

/** What a stand-in answers: at login, or (`statement`) to every statement. */
const REFUSALS = {
   login: ["FATAL", "28P01", 'password authentication failed for user "u"'],
   starting: ["FATAL", "57P03", "the database system is starting up"],
   statement: [
      "ERROR",
      "57014",
      "canceling statement due to statement timeout",
   ],
} as const;

type PostgresRefusal = keyof typeof REFUSALS;

const be32 = (n: number) => [
   (n >>> 24) & 255,
   (n >>> 16) & 255,
   (n >>> 8) & 255,
   n & 255,
];
const message = (type: string, body: number[]) => [
   type.charCodeAt(0),
   ...be32(body.length + 4),
   ...body,
];
const text = (value: string) => [...new TextEncoder().encode(value), 0];
const READY = message("Z", [73]);
const SSL_REQUEST = 80877103;

/**
 * A listener that speaks just enough of Postgres's protocol to refuse, so a
 * spec meets the real driver's error with no database.
 */
export function refusingPostgres(refusal: PostgresRefusal): {
   connection: (name: string) => ApiConnection;
   /** How many logins it has refused or answered. */
   attempts: () => number;
   stop: () => void;
} {
   const [severity, code, words] = REFUSALS[refusal];
   const error = message("E", [
      ...Object.entries({
         S: severity,
         V: severity,
         C: code,
         M: words,
      }).flatMap(([field, value]) => [field.charCodeAt(0), ...text(value)]),
      0,
   ]);
   let attempts = 0;
   const server = Bun.listen<{ started: boolean }>({
      hostname: "127.0.0.1",
      port: 0,
      socket: {
         open(socket) {
            socket.data = { started: false };
         },
         data(socket, bytes) {
            const send = (answer: number[]) =>
               socket.write(new Uint8Array(answer));
            if (!socket.data.started) {
               const request = new DataView(
                  bytes.buffer,
                  bytes.byteOffset,
               ).getInt32(4);
               if (request === SSL_REQUEST) {
                  send(["N".charCodeAt(0)]);
                  return;
               }
               socket.data.started = true;
               attempts++;
               if (refusal === "statement") {
                  send([...message("R", be32(0)), ...READY]);
                  return;
               }
               send(error);
               socket.end();
               return;
            }
            if (String.fromCharCode(bytes[0]!) === "X") socket.end();
            else send([...error, ...READY]);
         },
      },
   });
   return {
      connection: (name) => ({
         name,
         type: "postgres",
         postgresConnection: {
            host: "127.0.0.1",
            port: server.port,
            databaseName: "d",
            userName: "u",
            password: "p",
         },
      }),
      attempts: () => attempts,
      stop: () => server.stop(true),
   };
}
