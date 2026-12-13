// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * `sessions-cap-too-small`: a long-lived DuckDB attach to Postgres holds one
 * of its database's `query` sessions for as long as it lasts, from those
 * above the query floor (`lanes.ts`, `longLivedAttachesAllowed`), so direct
 * queries keep their floor. An attach past that room is refused at load
 * (the broker's `SessionsCapTooSmallError`); this names it ahead, on each
 * package of the environment, and in the log, with the cap that would hold
 * every attach the database's connections declare.
 */

import type { components } from "../../api";
import { errorCodeOf } from "../../error_code";
import { logger } from "../../logger";
import { sessionBroker } from "./instance";
import { capForLongLivedAttaches, longLivedAttachesAllowed } from "./lanes";
import { postgresDatabaseKey, postgresTarget } from "./postgres_sessions";
import {
   type SessionCapFinding,
   SESSIONS_CAP_TOO_SMALL,
   sessionCapMessage,
} from "./cap_messages";

export type { SessionCapFinding };
export { SESSIONS_CAP_TOO_SMALL };

type ApiConnection = components["schemas"]["Connection"];
type PostgresFields = components["schemas"]["PostgresConnection"];

/** The Postgres databases `connection` attaches for as long as it lives, holding a session of each. */
function longLivedAttaches(connection: ApiConnection): PostgresFields[] {
   const out: PostgresFields[] = [];
   for (const attached of connection.duckdbConnection?.attachedDatabases ??
      []) {
      if (attached.type === "postgres" && attached.postgresConnection) {
         out.push(attached.postgresConnection);
      }
   }
   // A DuckLake catalog in Postgres holds no reservation (dialects/ducklake.ts),
   // so it takes no session from the cap: not one of these.
   return out;
}

/**
 * A finding for each long-lived attach of `connections` past its database's
 * room: the attaches are counted per database, in the order the connections
 * declare them, and those after the room the cap leaves are named.
 */
export function sessionCapFindings(
   connections: readonly ApiConnection[],
): SessionCapFinding[] {
   const byDatabase = new Map<string, string[]>();
   for (const connection of connections) {
      for (const pg of longLivedAttaches(connection)) {
         let key: string;
         try {
            key = postgresDatabaseKey(
               postgresTarget({
                  host: pg.host,
                  port: pg.port,
                  database: pg.databaseName,
                  user: pg.userName,
                  connectionString: pg.connectionString,
               }),
            );
         } catch (err) {
            // The attach itself fails loudly at load; only its forecast is
            // skipped here.
            logger.debug("Session cap finding skipped: attach target unread", {
               connection: connection.name,
               code: errorCodeOf(err),
            });
            continue;
         }
         byDatabase.set(key, [
            ...(byDatabase.get(key) ?? []),
            connection.name ?? "",
         ]);
      }
   }
   const findings: SessionCapFinding[] = [];
   for (const [key, names] of byDatabase) {
      const cap = sessionBroker().capOf(key);
      const room = longLivedAttachesAllowed(cap);
      if (names.length <= room) continue;
      const needed = capForLongLivedAttaches(names.length);
      for (const name of names.slice(room)) {
         findings.push({
            code: SESSIONS_CAP_TOO_SMALL,
            connection: name,
            cap,
            attaches: names.length,
            needed,
            message: sessionCapMessage(name, cap, names.length, needed),
         });
      }
   }
   return findings;
}

/** The environment each environment's Malloy config serves, for its packages' findings. */
const configured = new WeakMap<object, string>();

/**
 * Record which environment `malloyConfig` serves, and log the load-time
 * check: each long-lived attach its connections declare past their
 * database's room, in declaration order (the broker refuses the actual
 * one as it attaches).
 */
export function recordSessionCapConnections(
   malloyConfig: object,
   connections: readonly ApiConnection[],
   environmentName?: string,
): void {
   if (environmentName !== undefined) {
      configured.set(malloyConfig, environmentName);
   }
   for (const finding of sessionCapFindings(connections)) {
      logger.warn("Database session cap too small for a long-lived attach", {
         code: finding.code,
         connection: finding.connection,
         cap: finding.cap,
         attaches: finding.attaches,
         needed: finding.needed,
      });
   }
}

/** A package's config, to the environment config whose connections it serves. */
const inherited = new WeakMap<object, () => object>();

/**
 * Let `malloyConfig` (a package's) report the findings of the environment's
 * config `environmentConfig` returns, read at each lookup, so a connection
 * edit that replaces the environment's config is followed.
 */
export function inheritSessionCapConnections(
   malloyConfig: object,
   environmentConfig: () => object,
): void {
   inherited.set(malloyConfig, environmentConfig);
}

/**
 * The long-lived attaches the broker actually refused for the environment
 * `malloyConfig` serves, read now: the refusal itself, keyed by environment
 * and connection, never a forecast, so another environment's same-named
 * connection is never reported here.
 */
export function sessionCapFindingsOf(
   malloyConfig: object,
): { code: string; connection: string; message: string }[] {
   const environment =
      configured.get(malloyConfig) ??
      configured.get(inherited.get(malloyConfig)?.() ?? {});
   return environment === undefined
      ? []
      : sessionBroker().refusalsFor(environment);
}
