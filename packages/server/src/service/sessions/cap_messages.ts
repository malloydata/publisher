// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/** The words of `sessions-cap-too-small` (`cap_findings.ts`), shared with the broker. */

export const SESSIONS_CAP_TOO_SMALL = "sessions-cap-too-small";

export interface SessionCapFinding {
   code: typeof SESSIONS_CAP_TOO_SMALL;
   /** The connection whose attach does not fit. */
   connection: string;
   /** The database's cap now. */
   cap: number;
   /** The long-lived attaches the database's connections declare. */
   attaches: number;
   /** The cap they need. */
   needed: number;
   message: string;
}

/**
 * What a finding says: `connection`'s attach is one of `attaches` long-lived
 * attaches on a database whose cap is `cap`, which has room for fewer, and
 * a cap of `needed` would hold them all.
 */
export function sessionCapMessage(
   connection: string,
   cap: number,
   attaches: number,
   needed: number,
): string {
   return (
      `Connection '${connection}' attaches a Postgres database through DuckDB, and an attach holds one of that ` +
      `database's query sessions for as long as it lasts, from those above the floor kept for direct queries. ` +
      `At a session cap of ${cap} there is no room for ${attaches === 1 ? "it" : `${attaches} such attaches`}, so it is not attached. ` +
      `A cap of ${needed} holds ${attaches === 1 ? "it" : "them all"}: raise sessions.perDatabase ` +
      `(PUBLISHER_SESSIONS_PER_DATABASE), the sessionLimit of the connections that reach that database, and ` +
      `sessions.total where it is lower, to at least ${needed}.`
   );
}

/**
 * What a federated build's finding says: `connection`'s build attaches its
 * Postgres source through DuckDB and runs its own statement beside it, and
 * a database whose cap is `cap` has no room for both beside the floors kept
 * for catalog reads and direct queries; a cap of `needed` does.
 */
export function buildSessionCapMessage(
   connection: string,
   cap: number,
   needed: number,
): string {
   return (
      `Connection '${connection}' is read by a federated build, which attaches its Postgres database through DuckDB ` +
      `and runs its own statement beside the attach: two sessions, beside the floors kept for catalog reads and ` +
      `direct queries. At a session cap of ${cap} there is no room for them, so the build is refused. ` +
      `A cap of ${needed} holds it: raise sessions.perDatabase (PUBLISHER_SESSIONS_PER_DATABASE), the sessionLimit ` +
      `of the connections that reach that database, and sessions.total where it is lower, to at least ${needed}.`
   );
}
