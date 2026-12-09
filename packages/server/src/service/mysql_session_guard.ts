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
 * NO_BACKSLASH_ESCAPES; dialects/mysql.ts) has finished, a session whose
 * setup failed is destroyed rather than kept, and a session that has ended or
 * failed is replaced by a new one, which runs the setup again.
 *
 * `@malloydata/db-mysql` stores the session before it runs the setup and
 * never replaces it, so without this a caller arriving during the setup, or
 * any caller after it failed, is handed a session that never ran it, and a
 * session the server closed fails every later statement. Here every caller
 * waits on the one open-and-setup. A session is dropped when it emits `end` or
 * `error`, or is found closed or failed when a statement asks for it; the next
 * statement opens a new one. A failure to open or set up a session rejects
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

   const drop = (session: MySQLSession) => {
      if (holder.connection !== session) return;
      holder.connection = undefined;
      pending = undefined;
      session.destroy();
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

   const start = () =>
      open().then(
         (client) => {
            const session = holder.connection;
            if (session) {
               session.on("end", () => drop(session));
               session.on("error", () => drop(session));
            }
            return client;
         },
         (error: unknown) => {
            pending = undefined;
            const session = holder.connection;
            if (session === undefined) {
               throw failure("could not open a session", error);
            }
            drop(session);
            throw failure(
               "could not set up its session, so the session was closed",
               error,
            );
         },
      );

   holder.getClient = () => {
      const session = holder.connection;
      if (session && !isOpen(session)) drop(session);
      return (pending ??= start());
   };
}
