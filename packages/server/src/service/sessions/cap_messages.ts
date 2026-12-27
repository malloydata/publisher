// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/** The words of `sessions-cap-too-small`, shared by the broker and its findings. */

export const SESSIONS_CAP_TOO_SMALL = "sessions-cap-too-small";

/**
 * What a federated build's finding says: `connection`'s build attaches its
 * Postgres source through DuckDB and runs its own statement beside it, two
 * sessions of the connection's `build` pool, whose size is `size`.
 */
export function buildPoolSizeMessage(
   connection: string,
   size: number,
   needed: number,
): string {
   return (
      `Connection '${connection}' is read by a federated build, which attaches its Postgres database through DuckDB ` +
      `and runs its own statement beside the attach: ${needed} sessions of the connection's build pool. ` +
      `Its build pool holds ${size}, so the build is refused. Raise the connection's buildPoolSize, or ` +
      `sessions.buildPoolSize (PUBLISHER_SESSIONS_BUILD_POOL_SIZE) for every connection, to at least ${needed}.`
   );
}

/**
 * What a long-lived attach's finding says: `connection`'s attached Postgres
 * database holds a session for as long as it lasts, and this server's
 * sessions across every connection (`total`) had no room for it.
 */
export function attachTotalMessage(connection: string, total: number): string {
   return (
      `Connection '${connection}' attaches a Postgres database through DuckDB, and an attach holds a session for as ` +
      `long as it lasts. This server's sessions across every connection (sessions.total, ${total}) had no room for ` +
      `it, so it is not attached. Raise sessions.total (PUBLISHER_SESSIONS_TOTAL), or free sessions, and load again.`
   );
}
