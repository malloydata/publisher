// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import type { MySQLConnection } from "@malloydata/db-mysql";

/** The driver's session state, which `getClient` opens and sets up. */
type MySQLSessionHolder = {
   connection?: { destroy(): void };
   getClient(): Promise<unknown>;
};

const guarded = new WeakSet<MySQLConnection>();

/**
 * Make a MySQL connection's session fail closed: no statement runs on a
 * session until its setup (the driver's own, then `setupSQL`, which clears
 * NO_BACKSLASH_ESCAPES; dialects/mysql.ts) has finished, and a session whose
 * setup failed is destroyed rather than kept.
 *
 * `@malloydata/db-mysql` stores the session before it runs the setup, so
 * without this a caller arriving during the setup, or any caller after it
 * failed, is handed a session that never ran it. Here every caller waits on
 * the one open-and-setup; a failure destroys that session and rejects with
 * `redact`'s reading of the driver's message, naming the connection, and
 * the next call opens a new session and runs the setup again. A failure to
 * open a session at all is rethrown as it was.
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
   let session: Promise<unknown> | undefined;
   holder.getClient = () =>
      (session ??= open().catch((error: unknown) => {
         session = undefined;
         const opened = holder.connection;
         if (opened === undefined) throw error;
         holder.connection = undefined;
         opened.destroy();
         const message = error instanceof Error ? error.message : String(error);
         throw new Error(
            `MySQL connection "${name}" could not set up its session, so the session was closed: ${redact(message)}`,
         );
      }));
}
