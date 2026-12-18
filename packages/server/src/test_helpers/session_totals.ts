// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import type {
   ConnectionStatus,
   DatabaseConnectionRef,
   PoolStatus,
   SessionBroker,
} from "../service/sessions/broker";
import { sessionBroker } from "../service/sessions/instance";

/** One connection's sessions summed over its pools and its catalog connection's. */
export interface SessionTotals {
   connections: DatabaseConnectionRef[];
   open: number;
   inUse: number;
   waiting: number;
   cap: number;
   capEffective: number;
   breaker: "closed" | "open";
}

/**
 * Each connection's `/status.connections` entry, its pools summed: what a
 * spec counting a connection's sessions reads, whichever pool lent them.
 */
export function sessionTotals(
   broker: Pick<SessionBroker, "connectionStatus"> = sessionBroker(),
): SessionTotals[] {
   return broker.connectionStatus().map((entry: ConnectionStatus) => {
      const { query, build, catalog } = entry.sessions;
      const pools: PoolStatus[] = [
         query,
         build,
         ...(catalog ? [catalog.query] : []),
      ];
      const sum = (pick: (pool: PoolStatus) => number) =>
         pools.reduce((total, pool) => total + pick(pool), 0);
      return {
         connections: [
            {
               ...(entry.environment !== undefined
                  ? { environment: entry.environment }
                  : {}),
               connection: entry.connection,
            },
         ],
         open: sum((pool) => pool.open),
         inUse: sum((pool) => pool.inUse),
         waiting: sum((pool) => pool.waiting),
         cap: sum((pool) => pool.size),
         capEffective: sum((pool) => pool.sizeEffective),
         breaker:
            entry.sessions.breaker === "open" || catalog?.breaker === "open"
               ? "open"
               : "closed",
      };
   });
}
