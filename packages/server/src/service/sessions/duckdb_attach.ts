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
   // Taken in one order, so two connections that list the same hosts in a
   // different order cannot each hold one and wait on the other.
   const keys = [...attachDatabaseKeys(args.target)].sort();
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
   // The client's own resolution, its defaults included; it cannot read a
   // URI with a host list, so only asked for when the string has none.
   const resolved = () =>
      postgresTarget({
         host: target.host,
         port: target.port,
         database: target.databaseName,
         user: target.userName,
         connectionString: target.connectionString,
      });
   // The string as libpq reads it, a URI's host list and its query
   // parameters included (the last of a keyword wins): the attach dials
   // what libpq does.
   const params = target.connectionString
      ? pgConninfoParams(target.connectionString)
      : undefined;
   const uri =
      target.connectionString && !params
         ? multiHostUri(target.connectionString)
         : undefined;
   let hosts: string[];
   let ports: string[];
   let database: string;
   if (uri) {
      ({ hosts, ports } = uri);
      database = uri.database ?? uri.user ?? target.userName ?? "";
   } else {
      hosts = (
         params?.get("hostaddr") ??
         params?.get("host") ??
         target.host ??
         ""
      ).split(",");
      ports = (params?.get("port") ?? String(target.port ?? "")).split(",");
      // libpq pairs hosts and ports by position, an empty entry (the
      // default host) included: only a true single entry is one host.
      if (hosts.length <= 1) {
         // One host: the client's resolution, which applies the
         // environment's defaults, with what libpq reads from the string
         // over it.
         const one = resolved();
         return [
            postgresDatabaseKey({
               host: hosts[0]?.trim() || one.host,
               port: Number(params?.get("port")) || one.port,
               database: params?.get("dbname") ?? one.database,
            }),
         ];
      }
      database =
         params?.get("dbname") ??
         resolvedDatabase(resolved) ??
         params?.get("user") ??
         target.databaseName ??
         target.userName ??
         "";
   }
   // Positions kept, as libpq pairs them: the i-th host with the i-th port,
   // or the one port given; an empty entry means the default.
   const keys = hosts.map((h, i) =>
      postgresDatabaseKey({
         host: h.trim() || "localhost",
         port:
            Number((ports.length === 1 ? ports[0] : ports[i])?.trim()) || 5432,
         database,
      }),
   );
   // One reservation per database, however often a host is listed.
   return [...new Set(keys)];
}

/** The client's resolved database, or undefined where it cannot read the string. */
function resolvedDatabase(
   resolve: () => { database: string },
): string | undefined {
   try {
      return resolve().database;
   } catch {
      return undefined;
   }
}

/**
 * A `postgres://` URI with a host list in its authority
 * (`postgres://u:p@h1:5432,h2:5433/db`), which libpq and DuckDB accept and
 * the WHATWG URL parser does not. Undefined for any other string.
 */
function multiHostUri(
   text: string,
):
   | { hosts: string[]; ports: string[]; database?: string; user?: string }
   | undefined {
   const m =
      /^postgres(?:ql)?:\/\/(?:([^@/]*)@)?([^/?#]*)(?:\/([^?#]*))?/i.exec(
         text.trim(),
      );
   if (!m || !m[2].includes(",")) return undefined;
   const entries = m[2].split(",");
   const hosts: string[] = [];
   const ports: string[] = [];
   for (const entry of entries) {
      // [v6]:port, host:port, or a bare host.
      const v6 = /^\[([^\]]*)\](?::(\d*))?$/.exec(entry);
      if (v6) {
         hosts.push(v6[1]);
         ports.push(v6[2] ?? "");
         continue;
      }
      const at = entry.lastIndexOf(":");
      hosts.push(decodeURIComponent(at >= 0 ? entry.slice(0, at) : entry));
      ports.push(at >= 0 ? entry.slice(at + 1) : "");
   }
   const user = m[1] ? decodeURIComponent(m[1].split(":")[0]) : undefined;
   const database = m[3] ? decodeURIComponent(m[3]) : undefined;
   return {
      hosts,
      ports,
      ...(database ? { database } : {}),
      ...(user ? { user } : {}),
   };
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

/**
 * Take every reservation `owner` holds off it, returning what gives them
 * back: for a closed connection whose native calls are still running, whose
 * attaches keep their sessions until those calls settle. The function does
 * not reference `owner`.
 */
export function takeAttachReservations(owner: object): () => void {
   const byName = held.get(owner);
   held.delete(owner);
   const reservations = byName ? [...byName.values()] : [];
   return () => {
      for (const reservation of reservations) reservation.release();
   };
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
