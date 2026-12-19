// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The session broker (docs/database-sessions.md): one per process, owning
 * every session Publisher opens on a database it brokers. The connection is
 * the unit of isolation: sessions are pooled per connection, by its identity
 * (its environment and name), and one connection's traffic never waits on
 * another's. Publisher keeps no state per database; the host sizes how many
 * connections, and so how many sessions, each database gets.
 *
 * Each connection has two pools, `query` and `build`, each with a hard size
 * and its own first-in, first-out queue, plus its own login token bucket and
 * refusal breaker. Catalog reads never enter them: each brokered connection
 * registers a second member, its catalog connection (`role: "catalog"`),
 * which logs in exactly as it does and carries only catalog reads, in its
 * own `query` pool. A caller that cannot be served waits in its pool's
 * bounded queue until its deadline, then fails with
 * `CONNECTION_POOL_EXHAUSTED`. `sessions.total` caps the sessions of the
 * whole process, the backstop above every pool.
 *
 * A connection's sessions are grouped by what makes one unlike another
 * (role, credentials, setup: its `groupKey`). An edit that keeps the group
 * keeps the pools; an edit that changes it opens a new generation with full
 * pools at once while the old one drains, never cancelled, so a connection
 * may hold up to twice its sizes until the old statements finish.
 *
 * Driver-neutral: what a session is, and how one logs in, resets, takes a
 * lane's settings and is cancelled, is the {@link SessionDriver}'s
 * (`postgres_sessions.ts` for Postgres, `sqlserver_sessions.ts` for SQL
 * Server).
 */

import {
   ConnectionPoolExhaustedError,
   SessionLoginTimeoutError,
} from "../../errors";
import { logger } from "../../logger";
import { type CancelRecord, currentCancelRecord } from "../statement_cancel";
import {
   buildPoolSizeMessage,
   SESSIONS_CAP_TOO_SMALL,
   attachTotalMessage,
} from "./cap_messages";
import {
   type CloseReason,
   type DatabaseGaugeReading,
   type ExhaustionCause,
   recordSessionClosed,
   recordSessionExhausted,
   recordSessionLogin,
   recordSessionWait,
} from "./metrics";
import {
   currentSessionScope,
   isHolding,
   type Lane,
   type ReservationGrant,
   waitDeadlineOf,
   withSessionScope,
} from "./scope";

/** How one driver opens, resets, configures, cancels and closes a session. */
export interface SessionDriver<S> {
   /** Log in and run the connection's setup. */
   open(): Promise<S>;
   /**
    * Make a returned session like a new one (Postgres: `ROLLBACK`, `DISCARD
    * ALL`, then the setup again, each its own round trip). A throw destroys it.
    */
   reset(session: S): Promise<void>;
   /**
    * Apply `lane`'s settings as the session is lent, for `path`;
    * `statementTimeoutMs` replaces the query lane's statement timeout (a
    * request that asked for its own). A catalog connection's sessions are
    * lent as `metadata`: read-only, with the catalog timeouts.
    */
   lend(
      session: S,
      lane: Lane,
      path: string,
      options?: { statementTimeoutMs?: number },
   ): Promise<void>;
   /** Ask the database to cancel what `session` runs now. Never throws. */
   cancel(session: S): Promise<void>;
   /** Close the session. Never throws, never waits. */
   close(session: S): void;
   /** Whether the session's connection broke under it. */
   broken(session: S): boolean;
   /**
    * Whether a failed {@link open} was the database (or a pooler) refusing for
    * lack of connections: what opens the breaker.
    */
   isRefusal(error: unknown): boolean;
}

/** A connection's two pools. */
export type PoolClass = "query" | "build";

export const POOL_CLASSES: readonly PoolClass[] = ["query", "build"];

/** The limits the broker applies, read on each use. */
export interface BrokerLimits {
   /** A connection's `query` pool, where it sets none of its own. */
   queryPoolSize: number;
   /** A connection's `build` pool, where it sets none of its own. */
   buildPoolSize: number;
   /** The most sessions this process holds across every connection. */
   total: number;
   waitMs: number;
   queueMax: number;
   idleMs: number;
   maxLifetimeMs: number;
   loginsPerSecond: number;
   loginBurst: number;
   breaker: boolean;
}

/**
 * What a member is to its connection: a `user` connection's, which carries
 * queries and builds, or its `catalog` connection's, which carries only
 * catalog reads.
 */
export type ConnectionRole = "user" | "catalog";

/** What one connection registers with the broker. */
export interface MemberSpec<S> {
   /** A digest of what makes this connection's sessions unlike another's. Never logged. */
   groupKey: string;
   /** The connection's name: in messages and metrics, and half its identity. */
   connectionName: string;
   /** The environment that names the connection: the other half of its identity. */
   environment?: string;
   /** `catalog` for a connection's catalog connection; `user` by default. */
   role?: ConnectionRole;
   /** This connection's own pool sizes, over the settings' defaults. */
   poolSizes?: Partial<Record<PoolClass, number>>;
   /** false (`pooler: "transaction"`, a connection test): one session per statement, no lane settings. */
   reuse: boolean;
   /**
    * Behind a transaction-mode pooler: each statement logs in to the pooler,
    * so its logins skip the login rate (the pools and the breaker still hold).
    */
   loginRateExempt?: boolean;
   driver: SessionDriver<S>;
   /**
    * A DuckDB attach's reservation: `build`, a build's or an extract's
    * attach, from the `build` pool of the Postgres connection it reads;
    * `long-lived`, a DuckDB connection's attached Postgres database, under
    * the DuckDB connection's own identity, held to `sessions.total` only.
    */
   attach?: "build" | "long-lived";
   /**
    * A connection test's: a fresh login on its connection's catalog
    * connection's login token, outside every pool, so a test never waits
    * behind the connection's queries, builds or catalog reads; with no
    * token it is refused at once (`login_rate`), so concurrent tests open
    * at most the bucket's burst. A draft connection, which has no catalog
    * connection yet, gets a throwaway one with its own bucket.
    */
   probe?: true;
   /** Only declares the connection, for /status, before its first statement. Opens no session. */
   declared?: true;
   /** Called once no connection uses its group and the group holds no session. */
   onGroupRetired?: () => void;
}

/** A session lent to one caller. */
export interface Lease<S> {
   readonly session: S;
   /** Whether the broker cancelled the statement (an abort or a deadline). */
   readonly cancelled: boolean;
   /** Give the session back; `destroy` closes it instead of reusing it. */
   release(destroy?: boolean): void;
}

/** A reservation held for a DuckDB attach. */
export interface Reservation {
   /** The key a build's scope files its grant under ({@link SessionScope.reservations}). */
   readonly key: string;
   /** The build's own statements on the connection run under it. */
   readonly grant: ReservationGrant;
   release(): void;
}

/** One connection's handle on its pools. */
export interface BrokerMember<S> {
   readonly connectionName: string;
   readonly role: ConnectionRole;
   /** A session for one statement, in the current scope's lane or `lane`. */
   acquire(lane: Lane, path: string): Promise<Lease<S>>;
   /** `fn` with a session held across it; a holder never waits for a second. */
   withLease<T>(
      lane: Lane,
      path: string,
      fn: (session: S) => Promise<T>,
   ): Promise<T>;
   /**
    * `k` sessions held for something that opens them itself (a DuckDB
    * attach), until the returned release.
    */
   reserve(lane: Lane, k: number, path: string): Promise<Reservation>;
   /** Statements of this member's connection waiting now. */
   waiting(): number;
   /**
    * Leave the pool: its waiting statements are refused, its idle sessions
    * close, and busy ones close at their return. Resolves once every session
    * it has lent is back.
    */
   close(): Promise<void>;
}

/** A holder asked for a second lease (docs/database-sessions.md §3, "No nesting"). */
export class NestedSessionLeaseError extends Error {
   constructor(connectionName: string) {
      super(
         `A caller holding a database session asked for another on connection '${connectionName}'; a holder must give its session back before it asks again.`,
      );
      this.name = "NestedSessionLeaseError";
   }
}

/**
 * A catalog read asked a user connection's pools for a session: every
 * catalog read goes to the connection's catalog connection, so this is a
 * caller that skipped the router (docs/database-sessions.md §4).
 */
export class CatalogReadOnUserPoolError extends Error {
   constructor(connectionName: string) {
      super(
         `A catalog read asked connection '${connectionName}''s query or build pool for a session; catalog reads run on its catalog connection.`,
      );
      this.name = "CatalogReadOnUserPoolError";
   }
}

/** A DuckDB attach the broker refused, by its environment and connection. */
interface RefusedAttach {
   environment?: string;
   connection: string;
   /** A federated build's attach, which needs a `build` pool of 2. */
   build?: boolean;
}

/** A connection, by the environment that names it. */
export interface DatabaseConnectionRef {
   /** Absent for a session no environment's connection owns (a connection test's). */
   environment?: string;
   connection: string;
}

/** `sessions-cap-too-small`: an attach the broker refused. */
export interface DatabaseFinding {
   code: string;
   /** The environment of the refused connection, when it has one. */
   environment?: string;
   connection: string;
   cap: number;
   message: string;
}

/**
 * `/status`'s `databases` entry: one per connection now (the name is kept
 * for the deprecation window), its catalog connection's sessions counted in.
 */
export interface DatabaseStatus {
   connections: DatabaseConnectionRef[];
   open: number;
   inUse: number;
   waiting: number;
   cap: number;
   capEffective: number;
   breaker: "closed" | "open";
   findings?: DatabaseFinding[];
}

/** One pool's figures, for `/status`. */
export interface PoolStatus {
   open: number;
   inUse: number;
   waiting: number;
   size: number;
   sizeEffective: number;
}

/** One connection's sessions, for `/status.connections[].sessions`. */
export interface ConnectionSessionsStatus {
   query: PoolStatus;
   build: PoolStatus;
   breaker: "closed" | "open";
   catalog?: {
      query: PoolStatus;
      breaker: "closed" | "open";
   };
   findings?: DatabaseFinding[];
}

/** One connection's entry in `/status.connections`. */
export interface ConnectionStatus extends DatabaseConnectionRef {
   sessions: ConnectionSessionsStatus;
}

interface Entry<S> {
   session: S;
   gen: Gen<S>;
   openedAt: number;
   idleTimer?: ReturnType<typeof setTimeout>;
   /** The waiter this session goes to once its reset ends. */
   claimedBy?: Waiter<S>;
   /** Closed already (its generation left while it was being reset). */
   closed?: boolean;
}

/**
 * One generation of a connection: the sessions of one group (`groupKey`),
 * and the two pools they are lent from. A connection holds one, or two
 * while an edit that changed its group drains the old one.
 */
interface Gen<S> {
   key: string;
   conn: Conn<S>;
   driver: SessionDriver<S>;
   reuse: boolean;
   /** Whether its statements are held to the pools (not a connection test's). */
   pooled: boolean;
   /** Members using it. */
   members: number;
   idle: Entry<S>[];
   /** Sessions given back and being reset now. */
   resetting: Entry<S>[];
   /** Its sessions open now, reserved ones included. */
   open: number;
   /** Logins in flight. */
   opening: number;
   /** Slots taken in each pool: statements, reservations and the room a build's attach holds for its statements. */
   inUse: Record<PoolClass, number>;
   queues: Record<PoolClass, Waiter<S>[]>;
   /** Sessions reserved by DuckDB attaches, within `open`. */
   reserved: number;
   /** Its own pool sizes, from the member that made it current. */
   sizes?: Partial<Record<PoolClass, number>>;
   /** Made by a build's attach before any member of the connection: taken over by its first. */
   attachOnly?: true;
   onRetired?: () => void;
}

/** One connection identity: environment, name and role. */
interface Conn<S> {
   key: string;
   role: ConnectionRole | "attach";
   environment?: string;
   connectionName: string;
   members: Set<Member<S>>;
   gens: Map<string, Gen<S>>;
   /** The generation new statements go to: the newest pool member's. */
   current?: Gen<S>;
   /** A declared connection's own pool sizes, for /status before its first generation. */
   declaredSizes?: Partial<Record<PoolClass, number>>;
   /** Statements in flight. */
   statements: number;
   /** Every session lent now, by its waiter: the exhaustion log's `holders`. */
   holders: Map<object, Holder>;
   tokens: number;
   tokensAt: number;
   tokenTimer?: ReturnType<typeof setTimeout>;
   /**
    * While the breaker is open: the most statement sessions (not
    * reservations) the connection may hold, and the timer that raises it
    * after each cool-down.
    */
   breakerCap?: number;
   breakerTimer?: ReturnType<typeof setTimeout>;
   /** Attaches it refused, kept for /status until the connection goes. */
   refusedAttaches: Map<string, RefusedAttach>;
   loginsHeldUntil?: number;
   loginsHeldTimer?: ReturnType<typeof setTimeout>;
   loginsHeldFailFast?: boolean;
}

interface Waiter<S> {
   conn: Conn<S>;
   gen: Gen<S>;
   member: Member<S>;
   /** The pool it is lent from. */
   cls: PoolClass;
   /** Its lane: the lend's settings, the metrics and the 503's `lane`. */
   lane: Lane;
   path: string;
   k: number;
   reservation: boolean;
   /** The reservation of this connection its build holds, when it runs under it. */
   grant?: ReservationGrant;
   statementTimeoutMs?: number;
   cancelRecord?: CancelRecord;
   probe: boolean;
   enqueuedAt: number;
   loggingIn?: boolean;
   waitRecorded?: boolean;
   blockedOn: ExhaustionCause;
   done: () => boolean;
   serving: boolean;
   signal?: AbortSignal;
   observer?: { waitingForSession: boolean };
   settle: (
      outcome: { lease: InternalLease<S> } | { error: unknown },
   ) => boolean;
   detach: () => void;
}

/** A session held now, for the exhaustion log. */
interface Holder {
   lane: Lane;
   path: string;
   connection: string;
   since: number;
   sessions: number;
   reservation: boolean;
}

const HOLDERS_LOGGED = 10;

interface InternalLease<S> extends Lease<S> {
   entry?: Entry<S>;
}

interface Member<S> extends BrokerMember<S> {
   spec: MemberSpec<S>;
   conn: Conn<S>;
   gen?: Gen<S>;
   closed: boolean;
   active: number;
   drained?: () => void;
}

/** What a build's attach holds of the `build` pool: its attach, and its own statement beside it. */
export const FEDERATED_BUILD_SESSIONS = 2;

/** The key of a connection identity, as a build's scope files its reservations by. */
export function connectionKey(
   environment: string | undefined,
   connectionName: string,
   role: ConnectionRole | "attach" = "user",
): string {
   return `${role}\u0000${environment ?? ""}\u0000${connectionName}`;
}

function abortError(signal: AbortSignal): Error {
   const reason: unknown = signal.reason;
   if (reason instanceof Error) return reason;
   const error = new Error(
      "The statement was cancelled before it got a database session",
   );
   error.name = "AbortError";
   return error;
}

/** A login, reset or lane setting the database did not answer in time. */
export class SessionRoundTripTimeout extends Error {
   constructor(what: string, ms: number) {
      super(`The database did not answer ${what} within ${ms / 1000} s`);
      this.name = "SessionRoundTripTimeout";
   }
}

/**
 * An attach the broker refused (`sessions-cap-too-small`): a federated
 * build whose connection's `build` pool is under 2, or a long-lived attach
 * `sessions.total` had no room for.
 */
export class SessionsCapTooSmallError extends Error {
   readonly code = SESSIONS_CAP_TOO_SMALL;
   constructor(message: string) {
      super(message);
      this.name = "SessionsCapTooSmallError";
   }
}

function closedError(member: { connectionName: string }): Error {
   return new Error(`Connection '${member.connectionName}' is closed`);
}

/** The broker's fixed timings, not settings; a spec shortens them. */
export interface BrokerTimings {
   loginMs: number;
   roundTripMs: number;
   breakerCooldownMs: number;
   refusedLoginBackoffMs: number;
}

const DEFAULT_TIMINGS: BrokerTimings = {
   // Past the driver's own connect timeout (30 s), for the setup after it.
   loginMs: 35_000,
   roundTripMs: 10_000,
   breakerCooldownMs: 5_000,
   refusedLoginBackoffMs: 1_000,
};

/** Whether a nested lease (or a catalog read on a user pool) throws (dev and specs) rather than only logging (production). */
export type NestingPolicy = "throw" | "warn";

/** The pool a lane's statement is lent from. */
function classOf(lane: Lane): PoolClass {
   return lane === "build" ? "build" : "query";
}

export class SessionBroker {
   private readonly conns = new Map<string, Conn<unknown>>();
   private totalOpen = 0;
   private totalOpening = 0;
   private warnedNesting = false;
   private warnedCatalog = false;
   private readonly timings: BrokerTimings;

   constructor(
      private readonly limits: () => BrokerLimits,
      private readonly nesting: NestingPolicy = "throw",
      private readonly now: () => number = () => performance.now(),
      timings: Partial<BrokerTimings> = {},
   ) {
      this.timings = { ...DEFAULT_TIMINGS, ...timings };
   }

   /**
    * Whether any connection still has a generation of group `key`: two
    * connections with the same login share a key, which is retired only
    * when neither uses it.
    */
   groupInUse(key: string): boolean {
      for (const conn of this.conns.values()) {
         if (conn.gens.has(key)) return true;
      }
      return false;
   }

   /** One connection's handle on its pools. */
   register<S>(spec: MemberSpec<S>): BrokerMember<S> {
      const role: Conn<S>["role"] =
         spec.attach === "long-lived"
            ? "attach"
            : spec.probe
              ? "catalog"
              : (spec.role ?? "user");
      let key = connectionKey(spec.environment, spec.connectionName, role);
      if (spec.probe && !this.conns.get(key)?.members.size) {
         // A draft connection under test has no catalog connection: a
         // throwaway one, with its own bucket, gone with the test.
         key = `${key}\u0000${spec.groupKey}`;
      }
      let conn = this.conns.get(key) as Conn<S> | undefined;
      if (!conn) {
         conn = {
            key,
            role,
            ...(spec.environment !== undefined
               ? { environment: spec.environment }
               : {}),
            connectionName: spec.connectionName,
            members: new Set(),
            gens: new Map(),
            statements: 0,
            holders: new Map(),
            tokens: this.limits().loginBurst,
            tokensAt: this.now(),
            refusedAttaches: new Map(),
         };
         this.conns.set(key, conn as Conn<unknown>);
      }
      if (spec.declared) {
         if (spec.poolSizes) conn.declaredSizes = spec.poolSizes;
         else delete conn.declaredSizes;
      }
      const gen = spec.declared ? undefined : this.genFor(conn, spec);
      if (gen) gen.members++;
      const member: Member<S> = {
         spec,
         conn,
         ...(gen ? { gen } : {}),
         closed: false,
         active: 0,
         connectionName: spec.connectionName,
         role: spec.role ?? "user",
         acquire: (lane, path) => this.acquire(member, lane, path, 1, false),
         withLease: async (lane, path, fn) => {
            const lease = await this.acquire(member, lane, path, 1, false);
            let destroy = false;
            try {
               return await withSessionScope({ holding: true }, () =>
                  fn(lease.session),
               );
            } catch (err) {
               destroy = member.gen?.driver.broken(lease.session) ?? true;
               throw err;
            } finally {
               lease.release(destroy);
            }
         },
         reserve: async (lane, k, path) => {
            const lease = await this.acquire(member, lane, path, k, true);
            return {
               key: member.conn.key,
               grant: (lease as { grant?: ReservationGrant }).grant ?? {
                  k,
                  active: 0,
               },
               release: () => lease.release(),
            };
         },
         waiting: () => this.waitingIn(member.conn),
         close: () => this.closeMember(member),
      };
      conn.members.add(member);
      this.pumpAll();
      return member;
   }

   /** The generation a new member joins, made current when it is a pool member's. */
   private genFor<S>(conn: Conn<S>, spec: MemberSpec<S>): Gen<S> {
      // A build's attach reserves from the connection's current pools; a
      // connection that has none yet gets a generation of its own.
      const key =
         spec.attach === "build" && conn.current
            ? conn.current.key
            : spec.groupKey;
      let gen = conn.gens.get(key);
      const adopt = conn.current?.attachOnly ? conn.current : undefined;
      if (!gen && !spec.probe && !spec.attach && adopt) {
         // A build's attach that arrived before the connection's first member
         // made a generation of its own: the connection takes it over, so
         // its reservation and the build's own statements stay in the one
         // `build` pool. It holds no session of its own to carry over.
         conn.gens.delete(adopt.key);
         adopt.key = key;
         adopt.driver = spec.driver;
         adopt.reuse = spec.reuse;
         delete adopt.attachOnly;
         if (spec.onGroupRetired) adopt.onRetired = spec.onGroupRetired;
         conn.gens.set(key, adopt);
         gen = adopt;
      }
      if (!gen) {
         gen = {
            key,
            conn,
            driver: spec.driver,
            reuse: spec.reuse,
            pooled: !spec.probe,
            members: 0,
            idle: [],
            resetting: [],
            open: 0,
            opening: 0,
            inUse: { query: 0, build: 0 },
            queues: { query: [], build: [] },
            reserved: 0,
            ...(spec.poolSizes ? { sizes: spec.poolSizes } : {}),
            ...(spec.onGroupRetired ? { onRetired: spec.onGroupRetired } : {}),
            ...(spec.attach === "build" ? { attachOnly: true as const } : {}),
         };
         conn.gens.set(key, gen);
      }
      if (!spec.probe && !spec.attach) {
         // The newest generation is the one new statements go to; its sizes
         // follow the member that made it current (an edit that keeps the
         // group may change them).
         if (spec.poolSizes) gen.sizes = spec.poolSizes;
         else delete gen.sizes;
         conn.current = gen;
      } else if (spec.attach === "build" && !conn.current) {
         conn.current = gen;
      }
      return gen;
   }

   private closeMember<S>(member: Member<S>): Promise<void> {
      if (!member.closed) {
         member.closed = true;
         const conn = member.conn;
         conn.members.delete(member);
         if (
            !member.spec.attach &&
            !member.spec.probe &&
            ![...conn.members].some((m) => !m.spec.attach && !m.spec.probe)
         ) {
            // The connection is gone, not replaced: its refused federated
            // builds leave /status with it. A replacement registered first
            // keeps them until it is refused, or not, itself.
            for (const [name, r] of [...conn.refusedAttaches]) {
               if (r.build) conn.refusedAttaches.delete(name);
            }
         }
         const gen = member.gen;
         for (const waiter of this.waitersOf(conn)) {
            if (waiter.member !== member) continue;
            waiter.settle({ error: closedError(member) });
         }
         if (gen) {
            gen.members--;
            if (gen.members === 0) {
               for (const entry of gen.idle.splice(0)) {
                  this.closeEntry(entry, "drained");
               }
               // A session being reset has no one to go to: closed now, so
               // the connection leaves with its last member.
               for (const entry of [...gen.resetting]) {
                  if (entry.claimedBy) continue;
                  gen.resetting.splice(gen.resetting.indexOf(entry), 1);
                  this.closeEntry(entry, "drained");
               }
            }
            if (conn.current === gen && gen.members === 0) {
               conn.current = this.newestPoolGen(conn);
            }
            this.retireIfUnused(gen);
         }
         this.forget(conn);
         this.pumpAll();
      }
      if (member.active === 0) return Promise.resolve();
      return new Promise<void>((resolve) => {
         const previous = member.drained;
         member.drained = () => {
            previous?.();
            resolve();
         };
      });
   }

   /** The generation of the newest open pool member, if any. */
   private newestPoolGen<S>(conn: Conn<S>): Gen<S> | undefined {
      let found: Gen<S> | undefined;
      for (const m of conn.members) {
         if (m.gen && !m.spec.probe && !m.spec.attach) found = m.gen;
      }
      return found;
   }

   private waitersOf<S>(conn: Conn<S>): Waiter<S>[] {
      const out: Waiter<S>[] = [];
      for (const gen of conn.gens.values()) {
         out.push(...gen.queues.query, ...gen.queues.build);
      }
      return out;
   }

   private waitingIn<S>(conn: Conn<S>): number {
      return this.waitersOf(conn).length;
   }

   /** A pool's size: the generation's own, else the setting. */
   private sizeOf<S>(
      gen: Gen<S> | undefined,
      cls: PoolClass,
      conn?: Conn<S>,
   ): number {
      // With no generation yet, a declared connection's own sizes.
      const own = gen ? gen.sizes?.[cls] : conn?.declaredSizes?.[cls];
      if (own !== undefined && own >= 1) return own;
      const limits = this.limits();
      return cls === "query" ? limits.queryPoolSize : limits.buildPoolSize;
   }

   /**
    * A pool's size in force: while the connection's breaker is open, its two
    * pools are lowered in proportion so that together they hold no more
    * than the breaker's cap ({@link breakerSplit}).
    */
   private effectiveSize<S>(gen: Gen<S> | undefined, cls: PoolClass): number {
      const conn = gen?.conn;
      // A catalog connection carries no builds: its whole cap is `query`'s.
      const query = this.sizeOf(gen, "query");
      const build = conn?.role === "catalog" ? 0 : this.sizeOf(gen, "build");
      if (conn?.breakerCap === undefined) {
         return cls === "query" ? query : this.sizeOf(gen, "build");
      }
      const split = breakerSplit(conn.breakerCap, query, build);
      return split[cls];
   }

   /** The statement sessions a connection is sized for now: its current generation's two pools. */
   private capacity<S>(conn: Conn<S>): number {
      if (conn.role === "attach") return Number.POSITIVE_INFINITY;
      // A catalog connection opens no build sessions.
      return (
         this.sizeOf(conn.current, "query") +
         (conn.role === "catalog" ? 0 : this.sizeOf(conn.current, "build"))
      );
   }

   // -- /status ------------------------------------------------------------

   /** `/status`'s `databases` block, one entry per connection (kept for the deprecation window). */
   status(): DatabaseStatus[] {
      const out: DatabaseStatus[] = [];
      for (const conn of this.sortedConns()) {
         if (conn.role === "catalog") continue;
         const catalog = this.catalogOf(conn);
         const both = catalog ? [conn, catalog] : [conn];
         const pools = (c: Conn<unknown>) =>
            c.role === "attach"
               ? 0
               : this.sizeOf(c.current, "query") +
                 (c.role === "catalog" ? 0 : this.sizeOf(c.current, "build"));
         const effective = (c: Conn<unknown>) =>
            c.role === "attach"
               ? this.openOf(c)
               : this.effectiveSize(c.current, "query") +
                 (c.role === "catalog"
                    ? 0
                    : this.effectiveSize(c.current, "build"));
         out.push({
            connections: [this.refOf(conn)],
            open: both.reduce((s, c) => s + this.openOf(c), 0),
            inUse: both.reduce((s, c) => s + this.inUseOf(c), 0),
            waiting: both.reduce((s, c) => s + this.waitingIn(c), 0),
            cap:
               conn.role === "attach"
                  ? this.openOf(conn)
                  : both.reduce((s, c) => s + pools(c), 0),
            capEffective: both.reduce((s, c) => s + effective(c), 0),
            breaker: both.some((c) => c.breakerCap !== undefined)
               ? "open"
               : "closed",
            ...this.findingsOf(conn),
         });
      }
      return out;
   }

   /** `/status.connections`: each connection's pools, and its catalog connection's. */
   connectionStatus(): ConnectionStatus[] {
      const out: ConnectionStatus[] = [];
      for (const conn of this.sortedConns()) {
         if (conn.role === "catalog") continue;
         const catalog = this.catalogOf(conn);
         out.push({
            ...this.refOf(conn),
            sessions: {
               query: this.poolStatus(conn, "query"),
               build: this.poolStatus(conn, "build"),
               breaker: conn.breakerCap === undefined ? "closed" : "open",
               ...(catalog
                  ? {
                       catalog: {
                          query: this.poolStatus(catalog, "query"),
                          breaker:
                             catalog.breakerCap === undefined
                                ? "closed"
                                : "open",
                       },
                    }
                  : {}),
               ...this.findingsOf(conn),
            },
         });
      }
      return out;
   }

   private poolStatus<S>(conn: Conn<S>, cls: PoolClass): PoolStatus {
      let inUse = 0;
      let waiting = 0;
      let open = 0;
      for (const gen of conn.gens.values()) {
         inUse += gen.inUse[cls];
         waiting += gen.queues[cls].length;
         if (cls === "query") open += gen.open;
      }
      return {
         // A connection's sessions are one group, lent from either pool:
         // all of them are reported under `query`, reservations included.
         open,
         inUse,
         waiting,
         size:
            conn.role === "attach"
               ? open
               : this.sizeOf(conn.current, cls, conn),
         sizeEffective:
            conn.role === "attach"
               ? open
               : conn.current
                 ? this.effectiveSize(conn.current, cls)
                 : this.sizeOf(undefined, cls, conn),
      };
   }

   private sortedConns(): Conn<unknown>[] {
      return [...this.conns.values()].sort((a, b) =>
         this.refKey(a) < this.refKey(b)
            ? -1
            : this.refKey(a) > this.refKey(b)
              ? 1
              : 0,
      );
   }

   private refKey<S>(conn: Conn<S>): string {
      return `${conn.environment ?? ""}\u0000${conn.connectionName}\u0000${conn.role}`;
   }

   private refOf<S>(conn: Conn<S>): DatabaseConnectionRef {
      return {
         ...(conn.environment !== undefined
            ? { environment: conn.environment }
            : {}),
         connection: conn.connectionName,
      };
   }

   private catalogOf<S>(conn: Conn<S>): Conn<S> | undefined {
      return this.conns.get(
         connectionKey(conn.environment, conn.connectionName, "catalog"),
      ) as Conn<S> | undefined;
   }

   private openOf<S>(conn: Conn<S>): number {
      let n = 0;
      for (const gen of conn.gens.values()) n += gen.open;
      return n;
   }

   private inUseOf<S>(conn: Conn<S>): number {
      let n = 0;
      for (const gen of conn.gens.values()) {
         n += gen.inUse.query + gen.inUse.build;
      }
      return n;
   }

   private findingsOf<S>(conn: Conn<S>): { findings?: DatabaseFinding[] } {
      const standing = this.standingRefusals(conn);
      if (standing.length === 0) return {};
      return { findings: standing.map((r) => this.finding(conn, r)) };
   }

   /** Refusals that still stand: a build's while the `build` pool is under 2; a long-lived attach's until it attaches or its connection goes. */
   private standingRefusals<S>(conn: Conn<S>): RefusedAttach[] {
      return [...conn.refusedAttaches.entries()]
         .filter(([, r]) =>
            r.build
               ? this.sizeOf(conn.current, "build") < FEDERATED_BUILD_SESSIONS
               : true,
         )
         .sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0))
         .map(([, r]) => r);
   }

   private finding<S>(conn: Conn<S>, r: RefusedAttach): DatabaseFinding {
      const cap = r.build
         ? this.sizeOf(conn.current, "build")
         : this.limits().total;
      return {
         code: SESSIONS_CAP_TOO_SMALL,
         ...(r.environment !== undefined ? { environment: r.environment } : {}),
         connection: r.connection,
         cap,
         message: r.build
            ? buildPoolSizeMessage(r.connection, cap, FEDERATED_BUILD_SESSIONS)
            : attachTotalMessage(r.connection, cap),
      };
   }

   /** The refusals that stand for `environment`'s connections: what the broker actually refused, for its packages' warnings. */
   refusalsFor(environment: string): DatabaseFinding[] {
      const out: DatabaseFinding[] = [];
      for (const conn of this.sortedConns()) {
         for (const r of this.standingRefusals(conn)) {
            if (r.environment === environment) out.push(this.finding(conn, r));
         }
      }
      return out;
   }

   /** Forget `connectionName`'s refused attaches: the connection is gone, so /status no longer reports them. */
   forgetRefusedAttaches(connectionName: string, environment?: string): void {
      for (const conn of [...this.conns.values()]) {
         if (
            conn.connectionName !== connectionName ||
            conn.environment !== environment
         ) {
            continue;
         }
         conn.refusedAttaches.clear();
         this.forget(conn);
      }
   }

   /**
    * The gauges' reading at a scrape: one per connection and one per
    * catalog connection, each with its pools.
    */
   gauges(): DatabaseGaugeReading[] {
      const out: DatabaseGaugeReading[] = [];
      for (const conn of this.sortedConns()) {
         if (conn.role === "catalog" && !this.isListedCatalog(conn)) continue;
         const catalog = conn.role === "catalog";
         const classes: PoolClass[] = catalog ? ["query"] : [...POOL_CLASSES];
         out.push({
            connection: conn.connectionName,
            catalog,
            open: this.openOf(conn),
            pools: classes.map((cls) => {
               const p = this.poolStatus(conn, cls);
               return {
                  class: cls,
                  lane: catalog ? "metadata" : cls,
                  inUse: p.inUse,
                  waiting: p.waiting,
                  capEffective: p.sizeEffective,
               };
            }),
         });
      }
      return out;
   }

   /** Whether `conn` is a connection's catalog connection, not a draft test's throwaway one. */
   private isListedCatalog<S>(conn: Conn<S>): boolean {
      return (
         conn.key ===
         connectionKey(conn.environment, conn.connectionName, "catalog")
      );
   }

   // -- the breaker --------------------------------------------------------

   private statementSessionsOpen<S>(conn: Conn<S>): number {
      let n = 0;
      for (const gen of conn.gens.values()) n += gen.open - gen.reserved;
      return n;
   }

   /**
    * A refused login: the connection's statement sessions held to those open
    * now less one, at least one, then raised by one with each login that
    * succeeds and after each cool-down. Only this connection is lowered.
    */
   private openBreaker<S>(conn: Conn<S>): void {
      const cap = Math.max(1, this.statementSessionsOpen(conn) - 1);
      if (conn.breakerCap !== undefined && cap >= conn.breakerCap) return;
      conn.breakerCap = cap;
      logger.warn(
         "Session broker: the database refused a login; lowering this connection's pools",
         { connection: conn.connectionName, capEffective: cap },
      );
      this.armBreakerTimer(conn);
   }

   private armBreakerTimer<S>(conn: Conn<S>): void {
      clearTimeout(conn.breakerTimer);
      conn.breakerTimer = setTimeout(() => {
         conn.breakerTimer = undefined;
         this.raiseBreaker(conn);
         this.pumpAll();
      }, this.timings.breakerCooldownMs);
      (conn.breakerTimer as { unref?: () => void }).unref?.();
   }

   private raiseBreaker<S>(conn: Conn<S>): void {
      if (conn.breakerCap === undefined) return;
      conn.breakerCap++;
      if (conn.breakerCap >= this.capacity(conn)) {
         conn.breakerCap = undefined;
         clearTimeout(conn.breakerTimer);
         conn.breakerTimer = undefined;
      } else {
         this.armBreakerTimer(conn);
      }
   }

   // -- acquiring ----------------------------------------------------------

   private acquire<S>(
      member: Member<S>,
      requestedLane: Lane,
      requestedPath: string,
      k: number,
      reservation: boolean,
   ): Promise<InternalLease<S>> {
      const scope = currentSessionScope();
      if (isHolding(scope)) {
         const error = new NestedSessionLeaseError(member.connectionName);
         if (this.nesting === "throw") return Promise.reject(error);
         if (!this.warnedNesting) {
            this.warnedNesting = true;
            logger.warn("Session broker: a holder asked for a second lease", {
               connection: member.connectionName,
               stack: error.stack,
            });
         }
      }
      const conn = member.conn;
      let lane = reservation ? requestedLane : (scope?.lane ?? requestedLane);
      const path = reservation ? requestedPath : (scope?.path ?? requestedPath);
      // A catalog connection's statements are all catalog reads.
      if (conn.role === "catalog" && !reservation) lane = "metadata";
      if (
         lane === "metadata" &&
         conn.role === "user" &&
         !reservation &&
         !member.spec.probe
      ) {
         // Catalog reads never enter a user connection's pools: a caller
         // that reaches one skipped the router.
         const error = new CatalogReadOnUserPoolError(member.connectionName);
         if (this.nesting === "throw") return Promise.reject(error);
         if (!this.warnedCatalog) {
            this.warnedCatalog = true;
            logger.warn("Session broker: a catalog read reached a user pool", {
               connection: member.connectionName,
               stack: error.stack,
            });
         }
      }
      const cls: PoolClass = reservation
         ? member.spec.attach === "build"
            ? "build"
            : "query"
         : classOf(lane);
      const signal = scope?.signal;
      // Only a wait under way when the run stops gives up: a statement that
      // asks after it (the build's cleanup) waits as before.
      const waitSignal =
         scope?.waitSignal && !scope.waitSignal.aborted
            ? scope.waitSignal
            : undefined;
      const limits = this.limits();
      // A load's, publish's or bind's read waits until its own deadline;
      // every other caller, sessions.waitMs.
      const until = waitDeadlineOf(scope);
      const waitMs =
         until !== undefined
            ? Math.max(0, Math.min(2_147_483_647, until - this.now()))
            : limits.waitMs;
      return new Promise<InternalLease<S>>((resolve, reject) => {
         const gen = member.gen;
         if (member.closed || !gen) {
            reject(closedError(member));
            return;
         }
         if (signal?.aborted) {
            reject(abortError(signal));
            return;
         }
         if (reservation && member.spec.attach === "build") {
            // A federated build holds its attach and its own statement in
            // the `build` pool: one smaller than that is refused, never
            // waited for.
            if (this.sizeOf(gen, "build") < FEDERATED_BUILD_SESSIONS * k) {
               reject(this.refuseFederatedBuild(conn, member));
               return;
            }
         }
         const grant =
            !reservation && cls === "build"
               ? scope?.reservations?.get(conn.key)
               : undefined;
         const queue = gen.queues[cls];
         const wait: { timer?: ReturnType<typeof setTimeout> } = {};
         let onAbort: (() => void) | undefined;
         let onWaitAbort: (() => void) | undefined;
         let settled = false;
         const waiter: Waiter<S> = {
            conn,
            gen,
            member,
            cls,
            lane,
            path,
            k,
            reservation,
            probe: !reservation && member.spec.probe === true,
            enqueuedAt: this.now(),
            blockedOn: "cap",
            serving: false,
            done: () => settled,
            ...(scope?.statementTimeoutMs !== undefined
               ? { statementTimeoutMs: scope.statementTimeoutMs }
               : {}),
            ...(grant && (grant as GrantInternal).gen === gen ? { grant } : {}),
            signal,
            cancelRecord: currentCancelRecord(),
            observer: scope?.observer,
            settle: (outcome) => {
               if (settled) return false;
               settled = true;
               waiter.detach();
               if (waiter.observer) waiter.observer.waitingForSession = false;
               if ("lease" in outcome) resolve(outcome.lease);
               else reject(outcome.error);
               return true;
            },
            detach: () => {
               clearTimeout(wait.timer);
               if (onAbort) signal?.removeEventListener("abort", onAbort);
               if (onWaitAbort)
                  waitSignal?.removeEventListener("abort", onWaitAbort);
               const at = queue.indexOf(waiter);
               if (at >= 0) queue.splice(at, 1);
            },
         };
         queue.push(waiter);
         if (waiter.observer) waiter.observer.waitingForSession = true;
         wait.timer = setTimeout(() => {
            waiter.settle({
               error: waiter.loggingIn
                  ? new SessionLoginTimeoutError(
                       member.connectionName,
                       waitMs,
                       until !== undefined
                          ? "its caller's deadline"
                          : "sessions.waitMs",
                    )
                  : member.spec.attach === "long-lived"
                    ? this.refuseLongLivedAttach(conn, member)
                    : this.exhausted(waiter, waiter.blockedOn),
            });
            this.pump(conn);
         }, waitMs);
         (wait.timer as { unref?: () => void }).unref?.();
         if (signal) {
            onAbort = () => {
               waiter.settle({ error: abortError(signal) });
               this.pump(conn);
            };
            signal.addEventListener("abort", onAbort, { once: true });
         }
         if (waitSignal) {
            // Until the waiter settles with its lease: a login under way is
            // abandoned as a scope signal's is (lendTo gives the lease back).
            onWaitAbort = () => {
               waiter.settle({ error: abortError(waitSignal) });
               this.pump(conn);
            };
            waitSignal.addEventListener("abort", onWaitAbort, { once: true });
         }
         this.pump(conn);
         if (queue.includes(waiter) && queue.length - 1 >= limits.queueMax) {
            waiter.settle({ error: this.exhausted(waiter, "queue_full") });
         }
      });
   }

   private exhausted<S>(
      waiter: Waiter<S>,
      cause: ExhaustionCause,
      options: { immediate?: boolean; retryAfterSeconds?: number } = {},
   ): ConnectionPoolExhaustedError {
      const conn = waiter.conn;
      const waitedMs = options.immediate
         ? 0
         : Math.round(this.now() - waiter.enqueuedAt);
      this.recordWait(waiter, waitedMs);
      recordSessionExhausted(
         conn.connectionName,
         waiter.lane,
         cause,
         waiter.cls,
         conn.role === "catalog",
      );
      const queue = waiter.gen.queues[waiter.cls];
      const detail = {
         connection: waiter.member.connectionName,
         lane: waiter.lane,
         class: waiter.cls,
         ...(conn.role === "catalog"
            ? { catalogConnection: true as const }
            : {}),
         cap: waiter.probe
            ? this.limits().loginBurst
            : this.effectiveSize(waiter.gen, waiter.cls),
         inUse: waiter.gen.inUse[waiter.cls],
         waiting: queue.length,
         waitedMs,
         cause,
      };
      const now = this.now();
      const holders = [...conn.holders.values()]
         .sort((a, b) => a.since - b.since)
         .slice(0, HOLDERS_LOGGED)
         .map((h) => ({
            lane: h.lane,
            path: h.path,
            connection: h.connection,
            ageMs: Math.round(now - h.since),
            ...(h.sessions !== 1 ? { sessions: h.sessions } : {}),
            ...(h.reservation ? { reservation: true } : {}),
         }));
      logger.warn("Database sessions exhausted", {
         ...detail,
         holders,
         ...(conn.holders.size > holders.length
            ? { holdersNotListed: conn.holders.size - holders.length }
            : {}),
      });
      return ConnectionPoolExhaustedError.forSessions(
         detail,
         options.retryAfterSeconds,
      );
   }

   private pumpAll(): void {
      for (const conn of [...this.conns.values()]) this.pump(conn);
   }

   /** Serve every waiter of `conn` that can be served now, each pool first in, first out. */
   private pump<S>(conn: Conn<S>): void {
      this.closeOverCap(conn);
      for (const gen of [...conn.gens.values()]) {
         for (const cls of POOL_CLASSES) {
            const queue = gen.queues[cls];
            // Set once a waiter with no grant is blocked: the waiters with
            // no grant behind it keep their place behind it. A build's own
            // statement under its reservation passes them: its slot was
            // held when its attach was admitted.
            let ungrantedBlocked = false;
            for (let i = 0; i < queue.length; ) {
               const waiter = queue[i];
               if (ungrantedBlocked && waiter.grant === undefined) {
                  i++;
                  continue;
               }
               const outcome = this.tryServe(waiter);
               if (outcome === "served") continue;
               waiter.blockedOn = outcome;
               if (waiter.grant === undefined) ungrantedBlocked = true;
               i++;
            }
         }
      }
   }

   private refuseFederatedBuild<S>(
      conn: Conn<S>,
      member: Member<S>,
   ): SessionsCapTooSmallError {
      conn.refusedAttaches.set(member.connectionName, {
         ...(member.spec.environment !== undefined
            ? { environment: member.spec.environment }
            : {}),
         connection: member.connectionName,
         build: true,
      });
      const size = this.sizeOf(member.gen, "build");
      logger.warn("Connection's build pool too small for a federated build", {
         code: SESSIONS_CAP_TOO_SMALL,
         connection: member.connectionName,
         cap: size,
         needed: FEDERATED_BUILD_SESSIONS,
      });
      return new SessionsCapTooSmallError(
         buildPoolSizeMessage(
            member.connectionName,
            size,
            FEDERATED_BUILD_SESSIONS,
         ),
      );
   }

   private refuseLongLivedAttach<S>(
      conn: Conn<S>,
      member: Member<S>,
   ): SessionsCapTooSmallError {
      conn.refusedAttaches.set(member.connectionName, {
         ...(member.spec.environment !== undefined
            ? { environment: member.spec.environment }
            : {}),
         connection: member.connectionName,
      });
      const total = this.limits().total;
      logger.warn("No room under sessions.total for a long-lived attach", {
         code: SESSIONS_CAP_TOO_SMALL,
         connection: member.connectionName,
         cap: total,
      });
      return new SessionsCapTooSmallError(
         attachTotalMessage(member.connectionName, total),
      );
   }

   /** The slots a waiter takes of its pool. */
   private slots<S>(waiter: Waiter<S>): number {
      if (waiter.grant) return 0;
      if (waiter.reservation && waiter.member.spec.attach === "build") {
         return FEDERATED_BUILD_SESSIONS * waiter.k;
      }
      // A long-lived attach's sessions are its DuckDB connection's, in use
      // for as long as it lasts.
      return waiter.k;
   }

   private tryServe<S>(waiter: Waiter<S>): "served" | ExhaustionCause {
      const conn = waiter.conn;
      const gen = waiter.gen;
      const { cls, k } = waiter;
      const limits = this.limits();
      const breakerHeld = () =>
         conn.breakerCap !== undefined &&
         this.effectiveSize(gen, cls) < this.sizeOf(gen, cls);
      if (waiter.reservation && waiter.member.spec.attach === "build") {
         // The pool may have shrunk (an edit) while it waited.
         if (this.sizeOf(gen, "build") < FEDERATED_BUILD_SESSIONS * k) {
            this.served(waiter);
            waiter.settle({
               error: this.refuseFederatedBuild(conn, waiter.member),
            });
            return "served";
         }
      }
      if (waiter.grant) {
         // A build's own statement under its attach's reservation: in the
         // slot its attach held for it, as many at once as it reserved.
         if (waiter.grant.active >= waiter.grant.k) return "cap";
      } else if (waiter.probe) {
         // Outside every pool: only its login token, the breaker's cool-down
         // and the server's total hold it.
      } else if (gen.pooled && conn.role !== "attach") {
         // Hard sizes: never past the pool's size, nor, across an edit's
         // drain, past twice it for the connection.
         const want = this.slots(waiter);
         if (gen.inUse[cls] + want > this.effectiveSize(gen, cls)) {
            if (
               !waiter.reservation &&
               this.loginsHeld(conn) &&
               conn.loginsHeldFailFast &&
               this.failFastDuringCooldown(waiter)
            ) {
               return "served";
            }
            return breakerHeld() ? "breaker" : "cap";
         }
         // Pooled generations only: a connection test's sessions are
         // outside every pool, held by its token and the server's total.
         let acrossGens = want;
         for (const g of conn.gens.values()) {
            if (g.pooled) acrossGens += g.inUse[cls];
         }
         if (acrossGens > 2 * this.sizeOf(conn.current ?? gen, cls)) {
            return "cap";
         }
      }
      if (
         !waiter.reservation &&
         !waiter.probe &&
         conn.breakerCap !== undefined &&
         conn.statements + k > conn.breakerCap
      ) {
         if (
            this.loginsHeld(conn) &&
            conn.loginsHeldFailFast &&
            this.failFastDuringCooldown(waiter)
         ) {
            return "served";
         }
         return "breaker";
      }
      if (waiter.reservation) {
         // A build's attach is inside its connection's pools: it waits
         // while closing this generation's idle sessions could not keep
         // the connection within query + build (sessions resetting or in
         // use), and is served when one comes back idle.
         const poolCapacity =
            waiter.member.spec.attach === "build" && gen.pooled
               ? this.sizeOf(gen, "query") + this.sizeOf(gen, "build")
               : undefined;
         if (
            poolCapacity !== undefined &&
            gen.open + gen.opening + k - gen.idle.length > poolCapacity
         ) {
            return "cap";
         }
         // Sessions the attach opens itself: room for k under the total.
         const idleAll = [...this.conns.values()].reduce(
            (sum, c) => sum + this.idleCount(c as Conn<unknown>),
            0,
         );
         if (this.totalOpen + this.totalOpening + k - idleAll > limits.total) {
            return "total";
         }
         while (this.totalOpen + this.totalOpening + k > limits.total) {
            if (!this.evictIdleAnywhere(conn)) return "total";
         }
         if (poolCapacity !== undefined) {
            // Its sessions close idle ones first, so the connection's
            // sessions stay within query + build.
            while (gen.open + gen.opening + k > poolCapacity) {
               const entry = gen.idle.shift();
               if (!entry) break;
               this.closeEntry(entry, "evicted");
            }
         }
         gen.open += k;
         gen.reserved += k;
         gen.inUse[cls] += this.slots(waiter);
         this.totalOpen += k;
         if (waiter.member.spec.attach === "long-lived") {
            conn.refusedAttaches.delete(waiter.member.connectionName);
         }
         this.hold(waiter);
         this.served(waiter);
         const lease = this.reservationLease(waiter);
         if (!waiter.settle({ lease })) lease.release();
         return "served";
      }
      let idle = gen.idle.pop();
      while (idle && gen.driver.broken(idle.session)) {
         this.closeEntry(idle, "error");
         idle = gen.idle.pop();
      }
      if (idle) {
         this.take(waiter);
         this.served(waiter);
         void this.lendTo(waiter, idle);
         return "served";
      }
      const resetting = gen.resetting.find((e) => !e.claimedBy);
      if (resetting) {
         this.take(waiter);
         this.served(waiter);
         resetting.claimedBy = waiter;
         return "served";
      }
      if (this.loginsHeld(conn)) {
         if (waiter.probe) {
            // A test never queues: during the cool-down it is told at once,
            // with the cool-down left as its Retry-After.
            return this.refuseProbe(
               waiter,
               "breaker",
               (conn.loginsHeldUntil ?? 0) - this.now(),
            );
         }
         if (!conn.loginsHeldFailFast) return "cap";
         return this.failFastDuringCooldown(waiter) ? "served" : "breaker";
      }
      // Room for a login: a generation's statement sessions stay within its
      // pools, closing one of its idle sessions first when they would not.
      // A catalog connection opens no build sessions (as in capacity()).
      const capacity = gen.pooled
         ? this.sizeOf(gen, "query") +
           (conn.role === "catalog" ? 0 : this.sizeOf(gen, "build"))
         : Number.POSITIVE_INFINITY;
      const overBy = gen.open - gen.reserved + gen.opening + 1 - capacity;
      if (overBy > 0 && gen.idle.length < overBy) return "cap";
      const overTotal =
         this.totalOpen + this.totalOpening + 1 - (overBy > 0 ? 1 : 0) >
         limits.total;
      if (
         overTotal &&
         ![...this.conns.values()].some(
            (c) => this.idleCount(c as Conn<unknown>) > 0,
         )
      ) {
         // A test never queues for the server's total either.
         return waiter.probe ? this.refuseProbe(waiter, "total") : "total";
      }
      if (!waiter.member.spec.loginRateExempt && !this.takeToken(conn)) {
         // A test never queues for a token: refused at once, so tests at
         // once open at most the bucket's burst.
         return waiter.probe
            ? this.refuseProbe(waiter, "login_rate")
            : "login_rate";
      }
      for (let i = 0; i < overBy; i++) this.evictIdle(conn, gen);
      if (this.totalOpen + this.totalOpening + 1 > limits.total) {
         this.evictIdleAnywhere(conn);
      }
      this.take(waiter);
      this.served(waiter);
      void this.login(waiter);
      return "served";
   }

   /** Refuse a connection test at once, never queued; `leftMs` sets its Retry-After. */
   private refuseProbe<S>(
      waiter: Waiter<S>,
      cause: ExhaustionCause,
      leftMs?: number,
   ): "served" {
      this.served(waiter);
      waiter.settle({
         error: this.exhausted(waiter, cause, {
            immediate: true,
            ...(leftMs !== undefined
               ? { retryAfterSeconds: Math.max(1, Math.ceil(leftMs / 1000)) }
               : {}),
         }),
      });
      return "served";
   }

   private holdLogins<S>(conn: Conn<S>, ms: number, failFast: boolean): void {
      conn.loginsHeldUntil = this.now() + ms;
      conn.loginsHeldFailFast = failFast;
      clearTimeout(conn.loginsHeldTimer);
      conn.loginsHeldTimer = setTimeout(() => {
         conn.loginsHeldTimer = undefined;
         this.pump(conn);
      }, ms);
      (conn.loginsHeldTimer as { unref?: () => void }).unref?.();
   }

   private loginsHeld<S>(conn: Conn<S>): boolean {
      if (conn.loginsHeldUntil === undefined) return false;
      if (this.now() < conn.loginsHeldUntil) return true;
      conn.loginsHeldUntil = undefined;
      return false;
   }

   /**
    * During the cool-down, a caller only a new login could serve, its
    * generation holding no session that could come free, is told at once
    * (cause breaker, Retry-After the cool-down left). True when it was told.
    */
   private failFastDuringCooldown<S>(waiter: Waiter<S>): boolean {
      const conn = waiter.conn;
      // An attach's reserved session is never lent: only a statement
      // session that could come free is worth waiting for.
      const gen = waiter.gen;
      if (gen.reuse && gen.open - gen.reserved + gen.opening > 0) {
         return false;
      }
      const left = (conn.loginsHeldUntil ?? 0) - this.now();
      this.served(waiter);
      waiter.settle({
         error: this.exhausted(waiter, "breaker", {
            immediate: true,
            retryAfterSeconds: Math.max(1, Math.ceil(left / 1000)),
         }),
      });
      return true;
   }

   private hold<S>(waiter: Waiter<S>): void {
      waiter.conn.holders.set(waiter, {
         lane: waiter.lane,
         path: waiter.path,
         connection: waiter.member.connectionName,
         since: this.now(),
         sessions: waiter.k,
         reservation: waiter.reservation,
      });
   }

   /** Count a statement waiter's slot as taken. */
   private take<S>(waiter: Waiter<S>): void {
      const conn = waiter.conn;
      this.hold(waiter);
      conn.statements++;
      if (waiter.grant) waiter.grant.active++;
      else waiter.gen.inUse[waiter.cls]++;
   }

   private untake<S>(waiter: Waiter<S>): void {
      const conn = waiter.conn;
      conn.holders.delete(waiter);
      conn.statements--;
      if (waiter.grant) waiter.grant.active--;
      else waiter.gen.inUse[waiter.cls]--;
   }

   private served<S>(waiter: Waiter<S>): void {
      waiter.serving = true;
      const queue = waiter.gen.queues[waiter.cls];
      const at = queue.indexOf(waiter);
      if (at >= 0) queue.splice(at, 1);
      this.recordWait(waiter, this.now() - waiter.enqueuedAt);
   }

   private recordWait<S>(waiter: Waiter<S>, waitedMs: number): void {
      if (waiter.waitRecorded) return;
      waiter.waitRecorded = true;
      recordSessionWait(
         waiter.conn.connectionName,
         waiter.lane,
         waitedMs,
         waiter.cls,
         waiter.conn.role === "catalog",
      );
   }

   private takeToken<S>(conn: Conn<S>): boolean {
      const { loginsPerSecond, loginBurst } = this.limits();
      const now = this.now();
      conn.tokens = Math.min(
         loginBurst,
         conn.tokens + ((now - conn.tokensAt) / 1000) * loginsPerSecond,
      );
      conn.tokensAt = now;
      if (conn.tokens >= 1) {
         conn.tokens -= 1;
         return true;
      }
      if (!conn.tokenTimer) {
         const ms = Math.min(
            2_147_483_647,
            Math.ceil(((1 - conn.tokens) / loginsPerSecond) * 1000),
         );
         conn.tokenTimer = setTimeout(() => {
            conn.tokenTimer = undefined;
            this.pump(conn);
         }, ms);
         (conn.tokenTimer as { unref?: () => void }).unref?.();
      }
      return false;
   }

   private async login<S>(waiter: Waiter<S>): Promise<void> {
      const conn = waiter.conn;
      const gen = waiter.gen;
      gen.opening++;
      this.totalOpening++;
      let session: S;
      waiter.loggingIn = true;
      if (waiter.observer) waiter.observer.waitingForSession = false;
      try {
         session = await this.bounded(
            gen.driver.open(),
            this.timings.loginMs,
            "a login",
            (late) => gen.driver.close(late),
         );
      } catch (err) {
         waiter.loggingIn = false;
         gen.opening--;
         this.totalOpening--;
         const refused = gen.driver.isRefusal(err);
         recordSessionLogin(
            conn.connectionName,
            refused ? "refused" : "failed",
         );
         if (refused) {
            if (this.limits().breaker) {
               this.openBreaker(conn);
               this.holdLogins(conn, this.timings.breakerCooldownMs, true);
               this.armBreakerTimer(conn);
            } else {
               this.holdLogins(conn, this.timings.refusedLoginBackoffMs, false);
            }
            waiter.blockedOn = this.limits().breaker ? "breaker" : "cap";
            this.requeue(waiter, err);
         } else {
            this.untake(waiter);
            // A login that outlived its own bound (a connect, then a setup
            // that never answers) is the database being slow to log in,
            // answered as one whatever the caller's wait: a load's, publish's
            // or bind's deadline outlasts the bound, and the caller retries
            // a login timeout as transient.
            waiter.settle({
               error:
                  err instanceof SessionRoundTripTimeout
                     ? new SessionLoginTimeoutError(
                          conn.connectionName,
                          this.timings.loginMs,
                          "its login timeout",
                       )
                     : err,
            });
         }
         this.retireIfUnused(gen);
         this.forget(conn);
         this.pumpAll();
         return;
      }
      gen.opening--;
      this.totalOpening--;
      gen.open++;
      this.totalOpen++;
      waiter.loggingIn = false;
      recordSessionLogin(conn.connectionName, "ok");
      this.raiseBreaker(conn);
      const entry: Entry<S> = { session, gen, openedAt: this.now() };
      await this.lendTo(waiter, entry);
   }

   private async lendTo<S>(waiter: Waiter<S>, entry: Entry<S>): Promise<void> {
      clearTimeout(entry.idleTimer);
      entry.idleTimer = undefined;
      if (entry.gen.reuse) {
         try {
            await this.bounded(
               entry.gen.driver.lend(
                  entry.session,
                  waiter.lane,
                  waiter.path,
                  waiter.statementTimeoutMs !== undefined
                     ? { statementTimeoutMs: waiter.statementTimeoutMs }
                     : undefined,
               ),
               this.timings.roundTripMs,
               "a session's lane settings",
            );
         } catch (err) {
            const broke =
               err instanceof SessionRoundTripTimeout ||
               entry.gen.driver.broken(entry.session);
            if (broke) {
               this.requeue(waiter, err);
            } else {
               this.untake(waiter);
               waiter.settle({ error: err });
            }
            this.closeEntry(entry, "error");
            this.pumpAll();
            return;
         }
      }
      const lease = this.statementLease(waiter, entry);
      if (waiter.member.closed) {
         waiter.settle({ error: closedError(waiter.member) });
      } else if (waiter.signal?.aborted) {
         waiter.settle({ error: abortError(waiter.signal) });
      }
      if (!waiter.settle({ lease })) lease.release();
   }

   private statementLease<S>(
      waiter: Waiter<S>,
      entry: Entry<S>,
   ): InternalLease<S> {
      const driver = entry.gen.driver;
      let released = false;
      let cancelled = false;
      let closeTimer: ReturnType<typeof setTimeout> | undefined;
      const signal = waiter.signal;
      const onAbort = () => {
         if (released) return;
         cancelled = true;
         if (waiter.cancelRecord)
            waiter.cancelRecord.interruptedAtDriver = true;
         // The cancel is sent before the statement learns of it: Postgres
         // closes the cancel request's socket before the backend sends the
         // statement its error. Closing the session then would cut that error
         // off, and a row stream on it (pg-cursor) waits for an answer that
         // never comes, so its statement never settles and its lease is never
         // given back. The statement gets a round trip to answer the cancel;
         // only one that has not is closed, and release closes the rest.
         void driver.cancel(entry.session).finally(() => {
            if (released) return;
            closeTimer = setTimeout(() => {
               if (!released) driver.close(entry.session);
            }, this.timings.roundTripMs);
            closeTimer.unref?.();
         });
      };
      signal?.addEventListener("abort", onAbort, { once: true });
      waiter.member.active++;
      return {
         session: entry.session,
         entry,
         get cancelled() {
            return cancelled;
         },
         release: (destroy = false) => {
            if (released) return;
            released = true;
            clearTimeout(closeTimer);
            signal?.removeEventListener("abort", onAbort);
            this.untake(waiter);
            this.giveBack(entry, destroy, cancelled);
            this.leaseBack(waiter.member);
         },
      };
   }

   private reservationLease<S>(waiter: Waiter<S>): InternalLease<S> & {
      grant: ReservationGrant;
   } {
      const gen = waiter.gen;
      let released = false;
      waiter.member.active++;
      const slots = this.slots(waiter);
      const grant: GrantInternal = { k: waiter.k, active: 0, gen };
      return {
         session: undefined as unknown as S,
         cancelled: false,
         grant,
         release: () => {
            if (released) return;
            released = true;
            gen.inUse[waiter.cls] -= slots;
            waiter.conn.holders.delete(waiter);
            gen.open -= waiter.k;
            gen.reserved -= waiter.k;
            this.totalOpen -= waiter.k;
            this.retireIfUnused(gen);
            this.forget(waiter.conn);
            this.leaseBack(waiter.member);
            this.pumpAll();
         },
      };
   }

   private leaseBack<S>(member: Member<S>): void {
      member.active--;
      if (member.closed && member.active === 0) {
         const drained = member.drained;
         member.drained = undefined;
         drained?.();
      }
   }

   private giveBack<S>(
      entry: Entry<S>,
      destroy: boolean,
      cancelled: boolean,
   ): void {
      const gen = entry.gen;
      const driver = gen.driver;
      if (cancelled) {
         this.closeEntry(entry, "cancel");
      } else if (destroy || driver.broken(entry.session)) {
         this.closeEntry(entry, "error");
      } else if (!gen.reuse) {
         this.closeEntry(entry, "no_reuse");
      } else if (gen.members === 0) {
         this.closeEntry(entry, "drained");
      } else if (this.retires(entry)) {
         this.closeEntry(
            entry,
            this.limits().idleMs === 0 ? "idle" : "lifetime",
         );
      } else {
         gen.resetting.push(entry);
         this.bounded(
            driver.reset(entry.session),
            this.timings.roundTripMs,
            "a session's reset",
         ).then(
            () => this.resetDone(entry, true),
            () => this.resetDone(entry, false),
         );
         this.pumpAll();
         return;
      }
      this.pumpAll();
   }

   private bounded<T>(
      work: Promise<T>,
      ms: number,
      what: string,
      late?: (value: T) => void,
   ): Promise<T> {
      let timedOut = false;
      let timer: ReturnType<typeof setTimeout> | undefined;
      return Promise.race([
         work.then((value) => {
            if (timedOut) late?.(value);
            return value;
         }),
         new Promise<never>((_, reject) => {
            timer = setTimeout(() => {
               timedOut = true;
               reject(new SessionRoundTripTimeout(what, ms));
            }, ms);
            (timer as { unref?: () => void }).unref?.();
         }),
      ]).finally(() => clearTimeout(timer));
   }

   private resetDone<S>(entry: Entry<S>, ok: boolean): void {
      if (entry.closed) return;
      const gen = entry.gen;
      const at = gen.resetting.indexOf(entry);
      if (at >= 0) gen.resetting.splice(at, 1);
      const waiter = entry.claimedBy;
      entry.claimedBy = undefined;
      if (!ok || gen.driver.broken(entry.session)) {
         if (waiter) this.requeue(waiter);
         this.closeEntry(entry, ok ? "error" : "reset_failed");
      } else if (waiter) {
         void this.lendTo(waiter, entry);
      } else {
         this.keep(entry);
      }
      this.pumpAll();
   }

   /** A waiter whose claimed session failed: first in its queue again. */
   private requeue<S>(waiter: Waiter<S>, error?: unknown): void {
      this.untake(waiter);
      if (waiter.member.closed) {
         waiter.settle({ error: error ?? closedError(waiter.member) });
         return;
      }
      if (waiter.signal?.aborted) {
         waiter.settle({ error: abortError(waiter.signal) });
         return;
      }
      if (waiter.done()) return;
      waiter.serving = false;
      const queue = waiter.gen.queues[waiter.cls];
      if (
         this.loginsHeld(waiter.conn) &&
         waiter.conn.loginsHeldFailFast &&
         this.failFastDuringCooldown(waiter)
      ) {
         return;
      }
      if (queue.length >= this.limits().queueMax) {
         waiter.settle({ error: this.exhausted(waiter, "queue_full") });
         return;
      }
      queue.unshift(waiter);
   }

   private retires<S>(entry: Entry<S>): boolean {
      const limits = this.limits();
      return (
         limits.idleMs === 0 ||
         (limits.maxLifetimeMs > 0 &&
            this.now() - entry.openedAt >= limits.maxLifetimeMs)
      );
   }

   private keep<S>(entry: Entry<S>): void {
      const limits = this.limits();
      const gen = entry.gen;
      if (gen.driver.broken(entry.session)) {
         return this.closeEntry(entry, "error");
      }
      if (
         limits.maxLifetimeMs > 0 &&
         this.now() - entry.openedAt >= limits.maxLifetimeMs
      ) {
         return this.closeEntry(entry, "lifetime");
      }
      if (gen.members === 0) return this.closeEntry(entry, "drained");
      if (this.overCap(gen.conn)) return this.closeEntry(entry, "over_cap");
      if (limits.idleMs === 0) return this.closeEntry(entry, "idle");
      gen.idle.push(entry);
      entry.idleTimer = setTimeout(() => {
         const at = gen.idle.indexOf(entry);
         if (at < 0) return;
         gen.idle.splice(at, 1);
         this.closeEntry(entry, "idle");
         this.pumpAll();
      }, limits.idleMs);
      (entry.idleTimer as { unref?: () => void }).unref?.();
   }

   private closeEntry<S>(entry: Entry<S>, reason: CloseReason): void {
      if (entry.closed) return;
      entry.closed = true;
      clearTimeout(entry.idleTimer);
      entry.idleTimer = undefined;
      const gen = entry.gen;
      gen.driver.close(entry.session);
      gen.open--;
      this.totalOpen--;
      recordSessionClosed(gen.conn.connectionName, reason);
      this.retireIfUnused(gen);
      this.forget(gen.conn);
   }

   /** Drop a generation no member uses and no session or waiter is left in. */
   private retireIfUnused<S>(gen: Gen<S>): void {
      if (
         gen.members > 0 ||
         gen.open > 0 ||
         gen.opening > 0 ||
         gen.queues.query.length > 0 ||
         gen.queues.build.length > 0
      ) {
         return;
      }
      const conn = gen.conn;
      if (conn.gens.get(gen.key) !== gen) return;
      conn.gens.delete(gen.key);
      if (conn.current === gen) conn.current = this.newestPoolGen(conn);
      gen.onRetired?.();
   }

   private idleCount<S>(conn: Conn<S>): number {
      let n = 0;
      for (const gen of conn.gens.values()) n += gen.idle.length;
      return n;
   }

   /** Close one idle session of `conn` (another generation's first), to make room. */
   private evictIdle<S>(conn: Conn<S>, prefer?: Gen<S>): boolean {
      const gens = [...conn.gens.values()].sort(
         (a, b) => Number(a === prefer) - Number(b === prefer),
      );
      for (const gen of gens) {
         const entry = gen.idle.shift();
         if (entry) {
            this.closeEntry(entry, "evicted");
            return true;
         }
      }
      return false;
   }

   /** Close one idle session of any connection, `conn`'s last, under the server-wide cap. */
   private evictIdleAnywhere<S>(conn: Conn<S>): boolean {
      const all = [...this.conns.values()];
      const self = conn as unknown as Conn<unknown>;
      for (const other of [...all.filter((c) => c !== self), self]) {
         if (this.evictIdle(other)) return true;
      }
      return false;
   }

   /** Whether the connection holds more statement sessions than its breaker allows. */
   private overCap<S>(conn: Conn<S>): boolean {
      return (
         conn.breakerCap !== undefined &&
         this.statementSessionsOpen(conn) > conn.breakerCap
      );
   }

   private closeOverCap<S>(conn: Conn<S>): void {
      while (this.overCap(conn) && this.evictIdle(conn)) {
         // evictIdle closed one
      }
   }

   /** Drop a connection no member uses and no session holds. */
   private forget<S>(conn: Conn<S>): void {
      if (
         conn.members.size === 0 &&
         conn.refusedAttaches.size === 0 &&
         conn.gens.size === 0
      ) {
         clearTimeout(conn.tokenTimer);
         clearTimeout(conn.breakerTimer);
         clearTimeout(conn.loginsHeldTimer);
         if (this.conns.get(conn.key) === conn) this.conns.delete(conn.key);
      }
   }
}

/**
 * A connection's two pool sizes lowered to `cap` in proportion, their sum
 * never past it: `build` keeps its share, rounded down, at least 1 while the
 * cap leaves `query` one too; `query` takes the rest. Neither exceeds its
 * own size. At a cap of 1 only `query` has a session.
 */
export function breakerSplit(
   cap: number,
   query: number,
   build: number,
): Record<PoolClass, number> {
   if (cap >= query + build) return { query, build };
   const c = Math.max(1, cap);
   const buildShare =
      build === 0 || c < 2
         ? 0
         : Math.min(
              build,
              Math.max(1, Math.floor((c * build) / (query + build))),
           );
   return { query: Math.min(query, c - buildShare), build: buildShare };
}

/** A grant, with the generation whose `build` pool holds its slot. */
interface GrantInternal extends ReservationGrant {
   gen?: unknown;
}
