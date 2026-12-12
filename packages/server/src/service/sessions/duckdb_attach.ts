// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The sessions a DuckDB attach to Postgres opens itself, counted against its
 * database's cap in the session broker (docs/database-sessions.md §3): the
 * attach reserves them for as long as it lasts, and DuckDB's own pool for it
 * is capped at the same number (`capPostgresAttachPool`).
 */

import { attachReservation } from "./lanes";
import { sessionBroker } from "./instance";
import { pgConninfoParams } from "../postgres_conninfo";
import { postgresDatabaseKey, postgresTarget } from "./postgres_sessions";
import type { SessionDriver } from "./broker";
import { currentSessionScope, type ReservationGrant } from "./scope";

/** A group no statement is lent from: an attach opens its sessions itself. */
const ATTACH_GROUP = "duckdb-attach";

const NO_SESSIONS: SessionDriver<never> = {
   open: () =>
      Promise.reject(new Error("a DuckDB attach opens its own sessions")),
   reset: async () => undefined,
   lend: async () => undefined,
   cancel: async () => undefined,
   close: () => undefined,
   broken: () => true,
   isRefusal: () => false,
};

/** A reservation held for an attach: its size, and how to give it back. */
export interface AttachReservation {
   /** The sessions DuckDB may open for the attach. */
   sessions: number;
   release(): void;
}

/**
 * Reserve what one attach of `kind` to the Postgres database at `target`
 * (behind a tunnel, its far end) may open, for `connectionName`: a
 * long-lived one 1 from `query`, a build's or an extract's 1 from `build`
 * ({@link attachReservation}), waiting like any other borrower, then
 * answering `CONNECTION_POOL_EXHAUSTED`. A build's own statements on the
 * database then run under its reservation.
 */
export async function reservePostgresAttach(args: {
   connectionName: string;
   /** The connection's fields: its own, or a connection string's. */
   target: {
      host?: string;
      port?: number;
      databaseName?: string;
      userName?: string;
      connectionString?: string;
   };
   kind: "long-lived" | "build";
   sessionLimit?: number;
   /** The environment the attaching connection belongs to, for /status. */
   environment?: string;
}): Promise<AttachReservation> {
   const keys = attachDatabaseKeys(args.target);
   const { lane, k } = attachReservation(args.kind);
   const reservations =
      args.kind === "build" ? currentSessionScope()?.reservations : undefined;
   // One slot on every host the attach may reach, so no host's cap is
   // exceeded whichever libpq dials; all or none.
   const held: {
      key: string;
      release: () => void;
      close: () => Promise<void>;
   }[] = [];
   try {
      for (const databaseKey of keys) {
         const member = sessionBroker().register<never>({
            databaseKey,
            groupKey: ATTACH_GROUP,
            connectionName: args.connectionName,
            ...(args.environment !== undefined
               ? { environment: args.environment }
               : {}),
            ...(args.sessionLimit !== undefined
               ? { sessionLimit: args.sessionLimit }
               : {}),
            reuse: false,
            driver: NO_SESSIONS,
            ...(args.kind === "long-lived"
               ? { longLivedAttach: true as const }
               : {}),
         });
         try {
            const release = await member.reserve(lane, k, "attach");
            held.push({
               key: databaseKey,
               release,
               close: () => member.close(),
            });
         } catch (err) {
            void member.close();
            throw err;
         }
      }
   } catch (err) {
      for (const h of held) {
         h.release();
         void h.close();
      }
      throw err;
   }
   // A build's reservation: its own statements on this database run under
   // it (the broker reads the grant from the build's scope), so the build
   // never waits behind its own attach.
   const grant: ReservationGrant = { k, active: 0 };
   for (const h of held) reservations?.set(h.key, grant);
   let released = false;
   return {
      sessions: k,
      release: () => {
         if (released) return;
         released = true;
         for (const h of held) {
            if (reservations?.get(h.key) === grant) reservations.delete(h.key);
            h.release();
            void h.close();
         }
      },
   };
}

/**
 * The database key of every host an attach's connection may reach: one,
 * or one per entry of a libpq host list (`host=a,b port=5432,5433`), each
 * with its own port or the one port given.
 */
export function attachDatabaseKeys(target: {
   host?: string;
   port?: number;
   databaseName?: string;
   userName?: string;
   connectionString?: string;
}): string[] {
   const resolved = postgresTarget({
      host: target.host,
      port: target.port,
      database: target.databaseName,
      user: target.userName,
      connectionString: target.connectionString,
   });
   const params = target.connectionString
      ? pgConninfoParams(target.connectionString)
      : undefined;
   const hostList = (
      params?.get("hostaddr") ??
      params?.get("host") ??
      target.host ??
      ""
   )
      .split(",")
      .map((h) => h.trim())
      .filter((h) => h !== "");
   if (hostList.length <= 1) return [postgresDatabaseKey(resolved)];
   const portList = (params?.get("port") ?? String(target.port ?? ""))
      .split(",")
      .map((p) => p.trim());
   return hostList.map((host, i) =>
      postgresDatabaseKey({
         host,
         port: Number(portList[i] ?? portList[0]) || 5432,
         database: resolved.database,
      }),
   );
}

/** The environment each DuckDB connection's long-lived attaches are reported under. */
const attachEnvironments = new WeakMap<object, string>();

/** Report `owner`'s long-lived attaches under `environment` in /status. */
export function noteAttachEnvironment(
   owner: object,
   environment: string,
): void {
   attachEnvironments.set(owner, environment);
}

/** The environment `owner`'s attaches are reported under, if any. */
export function attachEnvironmentOf(owner: object): string | undefined {
   return attachEnvironments.get(owner);
}

/** Long-lived attaches' reservations, by the DuckDB connection and catalog name they attach under. */
const held = new WeakMap<object, Map<string, AttachReservation>>();

/** Keep `reservation` for `owner`'s attach `name`, giving back one it replaces. */
export function holdAttachReservation(
   owner: object,
   name: string,
   reservation: AttachReservation,
): void {
   let byName = held.get(owner);
   if (!byName) {
      byName = new Map();
      held.set(owner, byName);
   }
   byName.get(name)?.release();
   byName.set(name, reservation);
}

/** Give back `owner`'s attach `name`'s reservation, or every one it holds. */
export function releaseAttachReservations(owner: object, name?: string): void {
   const byName = held.get(owner);
   if (!byName) return;
   for (const [n, reservation] of [...byName]) {
      if (name !== undefined && n !== name) continue;
      reservation.release();
      byName.delete(n);
   }
}
