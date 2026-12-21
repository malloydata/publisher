// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import type { MySQLConnection } from "@malloydata/db-mysql";

/**
 * A mysql2 promise session: its events (`end`, `error`) and the state of the
 * connection under it.
 */
type MySQLSession = {
   connection?: { _fatalError?: unknown; _closing?: boolean };
   on(event: "end" | "error", listener: () => void): unknown;
   destroy(): void;
};

/** The driver's session state, which `getClient` opens and sets up. */
type MySQLSessionHolder = {
   connection?: MySQLSession;
   getClient(): Promise<unknown>;
};

const guarded = new WeakSet<MySQLConnection>();

/** Whether a session can still take a statement. */
function isOpen(session: MySQLSession): boolean {
   const inner = session.connection;
   return !inner?._fatalError && !inner?._closing;
}

/**
 * Make a MySQL connection's sessions fail closed: no statement runs on a
 * session until its setup (the driver's own, then `setupSQL`, which clears
 * NO_BACKSLASH_ESCAPES; connections/types/mysql.ts) has finished, a session whose
 * setup failed is destroyed rather than kept, and a session that has ended or
 * failed is replaced by a new one, which runs the setup again.
 *
 * `@malloydata/db-mysql` stores the session before it runs the setup and
 * never replaces it, so without this a caller arriving during the setup, or
 * any caller after it failed, is handed a session that never ran it, and a
 * session the server closed fails every later statement. Here every caller
 * waits on the one open-and-setup. Once its setup has finished, a session is
 * detached when it emits `end` or `error` (left to mysql2, which fails a
 * statement in flight on it), or detached and destroyed when it is found
 * closed or failed as a statement asks for it; the next statement opens a
 * new one. A failure to open or set up a session rejects
 * with an error naming the connection and `redact`'s reading of the driver's
 * message; the driver's error, redacted the same way, is its `cause`, so it
 * is classified as before.
 *
 * Installed once per connection object, so a cached connection looked up
 * again is not wrapped twice.
 */
export function guardMySQLSessionSetup(
   connection: MySQLConnection,
   name: string,
   redact: (message: string) => string,
): void {
   if (guarded.has(connection)) return;
   guarded.add(connection);
   const holder = connection as unknown as MySQLSessionHolder;
   const open = holder.getClient.bind(connection);
   let pending: Promise<unknown> | undefined;
   // Counts opens, so an open that settles after a newer one began never
   // touches the newer one's session or its pending setup.
   let generation = 0;
   // Whether the current session's setup has finished. A session is never
   // replaced while its setup runs: the driver reads its session field at
   // each setup statement, so the rest of that setup would run on the new one.
   let ready = false;

   /**
    * Detach `session`, so the next statement opens a new one. Only a session
    * with no statement in flight is destroyed: mysql2 fails a statement in
    * flight on a session the server closed only while the session is not
    * already closing, which `destroy()` would mark it.
    */
   const detach = (session: MySQLSession, destroy: boolean) => {
      if (holder.connection !== session) return;
      holder.connection = undefined;
      pending = undefined;
      generation++;
      ready = false;
      if (destroy) session.destroy();
   };

   const failure = (what: string, error: unknown): Error => {
      if (!(error instanceof Error)) {
         return new Error(
            `MySQL connection "${name}" ${what}: ${redact(String(error))}`,
         );
      }
      error.message = redact(error.message);
      return new Error(`MySQL connection "${name}" ${what}: ${error.message}`, {
         cause: error,
      });
   };

   const start = () => {
      const opening = ++generation;
      ready = false;
      return open().then(
         (client) => {
            const session = holder.connection;
            if (session && opening === generation) {
               ready = true;
               // A statement in flight fails on its own; only detach.
               session.on("end", () => detach(session, false));
               session.on("error", () => detach(session, false));
            }
            return client;
         },
         (error: unknown) => {
            const session = holder.connection;
            if (session === undefined || opening !== generation) {
               if (opening === generation) pending = undefined;
               throw failure("could not open a session", error);
            }
            // Every caller waits on this setup, so nothing is in flight.
            detach(session, true);
            throw failure(
               "could not set up its session, so the session was closed",
               error,
            );
         },
      );
   };

   holder.getClient = () => {
      const session = holder.connection;
      // Found closed or failed between statements: nothing is in flight.
      if (session && ready && !isOpen(session)) detach(session, true);
      return (pending ??= start());
   };
}
