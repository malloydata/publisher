// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/** The words of `sessions-cap-too-small` (`cap_findings.ts`), shared with the broker's status. */

export const SESSIONS_CAP_TOO_SMALL = "sessions-cap-too-small";

/** The fewest sessions a database with a long-lived attach on it needs. */
export const LONG_LIVED_ATTACH_MINIMUM_CAP = 2;

export interface SessionCapFinding {
   code: typeof SESSIONS_CAP_TOO_SMALL;
   /** The connection that attaches the database. */
   connection: string;
   cap: number;
   message: string;
}

/** What a finding says, for the connection `connection` at `cap`. */
export function sessionCapMessage(connection: string, cap: number): string {
   return (
      `Connection '${connection}' attaches a Postgres database through DuckDB, and the attach holds one of that ` +
      `database's sessions for as long as it lasts, but the database's session cap is ${cap}, below the minimum of ` +
      `${LONG_LIVED_ATTACH_MINIMUM_CAP} a long-lived attach needs: queries on that database wait behind it. ` +
      `Raise sessions.perDatabase (PUBLISHER_SESSIONS_PER_DATABASE), the sessionLimit of the connections that reach ` +
      `that database, and sessions.total where it is lower, to at least ${LONG_LIVED_ATTACH_MINIMUM_CAP}.`
   );
}
