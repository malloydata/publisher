// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * `sessions-cap-too-small`: a long-lived DuckDB attach to Postgres holds one
 * session of its database's `query` lane for as long as it lasts
 * (`lanes.ts`, `attachReservation`). On a database whose cap is below 2 that
 * is every session it has, so the database's own queries wait behind the
 * attach. Never a refusal: a warning on each package of the environment, an
 * entry in `/status` `databases`, and a log line.
 */

import type { components } from "../../api";
import { logger } from "../../logger";
import { sessionBroker } from "./instance";
import { postgresDatabaseKey, postgresTarget } from "./postgres_sessions";
import {
   LONG_LIVED_ATTACH_MINIMUM_CAP,
   type SessionCapFinding,
   SESSIONS_CAP_TOO_SMALL,
   sessionCapMessage,
} from "./cap_messages";

export type { SessionCapFinding };
export { LONG_LIVED_ATTACH_MINIMUM_CAP, SESSIONS_CAP_TOO_SMALL };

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

/** A finding for each of `connections`' long-lived attaches on a database whose cap is below 2. */
export function sessionCapFindings(
   connections: readonly ApiConnection[],
): SessionCapFinding[] {
   const findings: SessionCapFinding[] = [];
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
         } catch {
            continue;
         }
         const cap = sessionBroker().capOf(key);
         if (cap >= LONG_LIVED_ATTACH_MINIMUM_CAP) continue;
         const name = connection.name ?? "";
         findings.push({
            code: SESSIONS_CAP_TOO_SMALL,
            connection: name,
            cap,
            message: sessionCapMessage(name, cap),
         });
      }
   }
   return findings;
}

/** The connections each environment's Malloy config serves, for its packages' findings. */
const configured = new WeakMap<object, readonly ApiConnection[]>();

/** Record what `malloyConfig` serves, logging each finding it has now. */
export function recordSessionCapConnections(
   malloyConfig: object,
   connections: readonly ApiConnection[],
): void {
   configured.set(malloyConfig, connections);
   for (const finding of sessionCapFindings(connections)) {
      logger.warn("Database session cap too small for a long-lived attach", {
         code: finding.code,
         connection: finding.connection,
         cap: finding.cap,
         minimum: LONG_LIVED_ATTACH_MINIMUM_CAP,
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

/** The findings of the connections `malloyConfig` serves, read now. */
export function sessionCapFindingsOf(
   malloyConfig: object,
): SessionCapFinding[] {
   const connections =
      configured.get(malloyConfig) ??
      configured.get(inherited.get(malloyConfig)?.() ?? {});
   return connections ? sessionCapFindings(connections) : [];
}
