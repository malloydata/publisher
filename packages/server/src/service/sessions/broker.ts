// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The session broker (docs/database-sessions.md): one per process, owning
 * every session Publisher opens on a database it brokers. Sessions are
 * pooled per database (host, port and database name; behind an SSH tunnel
 * the database at the far end), and grouped inside it by what makes one
 * session unlike another (role, credentials, setup). Every group counts
 * against the database's one cap, which every connection that names the
 * database shares, in any environment.
 *
 * A statement is admitted by lane (`lanes.ts`) and by the database's
 * statement caps, then gets an idle session of its group, or a new one
 * through the database's login token bucket. A caller that cannot be served
 * waits in a bounded queue, per database and lane, until its deadline, then
 * fails with `CONNECTION_POOL_EXHAUSTED`. A session goes back to its group
 * after use, reset, and is destroyed only on a connection error, a cancel,
 * or a failed reset.
 *
 * Driver-neutral: what a session is, and how one logs in, resets, takes a
 * lane's settings and is cancelled, is the {@link SessionDriver}'s
 * (`postgres_sessions.ts` for Postgres).
 */

import {
   ConnectionPoolExhaustedError,
   SessionLoginTimeoutError,
} from "../../errors";
import { logger } from "../../logger";
import { type CancelRecord, currentCancelRecord } from "../statement_cancel";
import {
   capForLongLivedAttaches,
   buildAttachAdmits,
   FEDERATED_BUILD_MIN_CAP,
   grantAdmits,
   laneAdmits,
   laneLimits,
   longLivedAttachesAllowed,
   METADATA_STATEMENT_LIMIT,
   PROBE_STATEMENT_LIMIT,
   probeAdmits,
} from "./lanes";
import {
   buildSessionCapMessage,
   SESSIONS_CAP_TOO_SMALL,
   sessionCapMessage,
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
   LANES,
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
    * request that asked for its own).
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

/** The limits the broker applies, read on each use. */
export interface BrokerLimits {
   perDatabase: number;
   total: number;
   waitMs: number;
   queueMax: number;
   idleMs: number;
   maxLifetimeMs: number;
   loginsPerSecond: number;
   loginBurst: number;
   /** undefined: the database's session cap. */
   statementsPerDatabase: number | undefined;
   breaker: boolean;
}

/** What one connection registers with the broker. */
export interface MemberSpec<S> {
   /** The database: host, port and name (the far end, behind a tunnel). Never logged. */
   databaseKey: string;
   /** A digest of what makes this connection's sessions unlike another's. Never logged. */
   groupKey: string;
   /** The connection's name: in messages and metrics. */
   connectionName: string;
   /** The environment that names the connection, for /status. */
   environment?: string;
   /** The connection's `sessionLimit`, if it sets one. */
   sessionLimit?: number;
   /** false (`pooler: "transaction"`, a connection test): one session per statement, no lane settings. */
   reuse: boolean;
   /**
    * Behind a transaction-mode pooler: each statement logs in to the pooler,
    * so its logins skip the login rate (the cap and the breaker still hold).
    */
   loginRateExempt?: boolean;
   driver: SessionDriver<S>;
   /** A long-lived DuckDB attach's reservation ({@link DatabaseStatus} findings). */
   longLivedAttach?: true;
   /**
    * A connection test's: its statements take the probe allowance
    * (`PROBE_STATEMENT_LIMIT`), beside the `metadata` lane's ceiling and
    * catalog statement limit, and never wait behind catalog reads those
    * hold; a freed session still goes to a catalog read that may take it.
    */
   probe?: true;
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

/** One connection's handle on its database's pool. */
export interface BrokerMember<S> {
   readonly connectionName: string;
   /** A session for one statement, in the current scope's lane or `lane`. */
   acquire(lane: Lane, path: string): Promise<Lease<S>>;
   /** `fn` with a session held across it; a holder never waits for a second. */
   withLease<T>(
      lane: Lane,
      path: string,
      fn: (session: S) => Promise<T>,
   ): Promise<T>;
   /**
    * `k` sessions of the database held for something that opens them itself
    * (a DuckDB attach), from `lane`, until the returned release.
    */
   reserve(lane: Lane, k: number, path: string): Promise<() => void>;
   /** Statements of this member's database waiting now. */
   waiting(): number;
   /** Its database's session cap in force now. */
   cap(): number;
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

/** `/status`'s `databases` entry for one database. */
/** A long-lived attach the broker refused, by its environment and connection. */
interface RefusedAttach {
   environment?: string;
   connection: string;
   /** The attaches the database's connections then declared, this one included. */
   attaches: number;
   /** A federated build's attach, which needs FEDERATED_BUILD_MIN_CAP. */
   build?: boolean;
}

/** The refusal map's key: environment and connection, never confused across environments. */
function refusalKey(
   environment: string | undefined,
   connection: string,
): string {
   return `${environment ?? ""}\u0000${connection}`;
}

/** A connection that reaches a database, by the environment that names it. */
export interface DatabaseConnectionRef {
   /** Absent for a session no environment's connection owns (a connection test's, a build's own attach). */
   environment?: string;
   connection: string;
}

/** `sessions-cap-too-small`: a long-lived attach the broker refused. */
export interface DatabaseFinding {
   code: string;
   /** The environment of the refused connection, when it has one. */
   environment?: string;
   connection: string;
   cap: number;
   message: string;
}

export interface DatabaseStatus {
   /**
    * Every connection that reaches this physical database now, with its
    * environment: the cap is per database, shared by all of them.
    */
   connections: DatabaseConnectionRef[];
   open: number;
   inUse: number;
   waiting: number;
   cap: number;
   capEffective: number;
   breaker: "closed" | "open";
   /**
    * `sessions-cap-too-small`: each connection whose long-lived DuckDB attach
    * holds a session of a database whose cap is below 2. Absent when none.
    */
   findings?: DatabaseFinding[];
}

interface Entry<S> {
   session: S;
   group: Group<S>;
   openedAt: number;
   idleTimer?: ReturnType<typeof setTimeout>;
   /** The waiter this session goes to once its reset ends. */
   claimedBy?: Waiter<S>;
}

interface Group<S> {
   key: string;
   driver: SessionDriver<S>;
   reuse: boolean;
   members: number;
   idle: Entry<S>[];
   /** Sessions given back and being reset now. */
   resetting: Entry<S>[];
   /** Its sessions open now (and logins in flight). */
   open: number;
   onRetired?: () => void;
}

interface Waiter<S> {
   db: Database<S>;
   member: Member<S>;
   group: Group<S>;
   lane: Lane;
   path: string;
   k: number;
   reservation: boolean;
   /** The reservation of this database the caller's build holds, if any. */
   grant?: ReservationGrant;
   /** Its scope's own statement timeout (a request's), if any. */
   statementTimeoutMs?: number;
   /** Its query's cancel record, read where it asked: its abort is dispatched elsewhere. */
   cancelRecord?: CancelRecord;
   /** A connection test's statement: admitted by the probe allowance ({@link MemberSpec.probe}). */
   probe: boolean;
   enqueuedAt: number;
   /** Whether its own login is running now: a deadline then answers it as the database's slowness, not a full pool. */
   loggingIn?: boolean;
   /** Whether its wait went into the wait histogram: once per caller. */
   waitRecorded?: boolean;
   blockedOn: ExhaustionCause;
   /** Whether the caller was answered already. */
   done: () => boolean;
   /**
    * Out of the queue and being served (a login, a reset it claimed, or its
    * lane's settings): its deadline and abort no longer answer it.
    */
   serving: boolean;
   signal?: AbortSignal;
   observer?: { waitingForSession: boolean };
   /** Answer the caller; false when it was answered already (then a lease is the caller's to give back). */
   settle: (
      outcome: { lease: InternalLease<S> } | { error: unknown },
   ) => boolean;
   detach: () => void;
}

/**
 * A session held now, for the exhaustion log: its lane, the path that sent
 * it (a fixed label such as `schema` or `build`, never SQL), the connection,
 * when it was taken, and how many sessions (a reservation's `k`).
 */
interface Holder {
   lane: Lane;
   path: string;
   connection: string;
   since: number;
   sessions: number;
   reservation: boolean;
}

/** The most holders one "Database sessions exhausted" line lists, oldest first. */
const HOLDERS_LOGGED = 10;

interface InternalLease<S> extends Lease<S> {
   entry?: Entry<S>;
}

interface Database<S> {
   key: string;
   label: string;
   members: Set<Member<S>>;
   groups: Map<string, Group<S>>;
   /** Sessions open: in use, idle, resetting, and reserved. */
   open: number;
   /** Logins in flight. */
   opening: number;
   inUse: Record<Lane, number>;
   /** Statements in flight (not reservations). */
   statements: number;
   metadataStatements: number;
   /**
    * Connection tests' probe statements in flight: their sessions, outside
    * `inUse` and `metadataStatements`, so a probe never takes a catalog
    * read's slot under the lane's ceiling or floor. They count against the cap.
    */
   probeStatements: number;
   /** Every session lent now, statements and reservations, by its waiter: the exhaustion log's `holders`. */
   holders: Map<object, Holder>;
   queues: Record<Lane, Waiter<S>[]>;
   tokens: number;
   tokensAt: number;
   tokenTimer?: ReturnType<typeof setTimeout>;
   /** Sessions reserved by DuckDB attaches, within `open`. */
   reserved: number;
   /**
    * While the breaker is open: the most statement sessions (not
    * reservations) the database may hold, and the timer that raises it after
    * each cool-down.
    */
   breakerCap?: number;
   breakerTimer?: ReturnType<typeof setTimeout>;
   /** Of `inUse.build`, builds' own statements under their reservations. */
   grantedBuild: number;
   /** Sessions long-lived attaches hold, within `reserved`. */
   longLived: number;
   /** Connections whose long-lived attach found no room, to the attaches then declared. */
   refusedAttaches: Map<string, RefusedAttach>;
   /** After a refused login, no other is tried before this (the cool-down). */
   loginsHeldUntil?: number;
   /** Wakes the waiters the cool-down held, as it ends, whatever the breaker does meanwhile. */
   loginsHeldTimer?: ReturnType<typeof setTimeout>;
   /** Whether the hold is the breaker's cool-down, whose callers with nothing to wait for fail at once. */
   loginsHeldFailFast?: boolean;
}

interface Member<S> extends BrokerMember<S> {
   spec: MemberSpec<S>;
   closed: boolean;
   /** Leases it holds now. */
   active: number;
   /** Called as its last lease comes back, once it is closed. */
   drained?: () => void;
}

/** The error an aborted wait rejects with: the signal's reason when it is one. */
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
 * A long-lived DuckDB attach on a database whose cap has no room for it
 * above the query floor (`sessions-cap-too-small`): refused at once, never
 * waited for, so the attach fails at load with its message.
 */
export class SessionsCapTooSmallError extends Error {
   readonly code = SESSIONS_CAP_TOO_SMALL;
   constructor(message: string) {
      super(message);
      this.name = "SessionsCapTooSmallError";
   }
}

/** A statement of a connection that closed while it waited. */
function closedError(member: { connectionName: string }): Error {
   return new Error(`Connection '${member.connectionName}' is closed`);
}

/** The broker's fixed timings, not settings; a spec shortens them. */
export interface BrokerTimings {
   /** The most a login (connect, authenticate, setup) may take. */
   loginMs: number;
   /** The most a session's reset or its lane settings may take. */
   roundTripMs: number;
   /**
    * How long the breaker holds a lowered cap before it lets one more
    * session try: the cool-down of docs/database-sessions.md §5.
    */
   breakerCooldownMs: number;
   /**
    * With the breaker off, how long a refused login still holds the next
    * one back, so a database that refuses is not asked again in a loop.
    */
   refusedLoginBackoffMs: number;
}

const DEFAULT_TIMINGS: BrokerTimings = {
   // Past the driver's own connect timeout (30 s), for the setup after it.
   loginMs: 35_000,
   roundTripMs: 10_000,
   breakerCooldownMs: 5_000,
   refusedLoginBackoffMs: 1_000,
};

/** Whether a nested lease throws (dev and specs) rather than only logging (production). */
export type NestingPolicy = "throw" | "warn";

export class SessionBroker {
   private readonly databases = new Map<string, Database<unknown>>();
   private totalOpen = 0;
   private totalOpening = 0;
   private warnedNesting = false;

   constructor(
      private readonly limits: () => BrokerLimits,
      private readonly nesting: NestingPolicy = "throw",
      private readonly now: () => number = () => performance.now(),
      timings: Partial<BrokerTimings> = {},
   ) {
      this.timings = { ...DEFAULT_TIMINGS, ...timings };
   }

   private readonly timings: BrokerTimings;

   /** One connection's handle on its database's pool. */
   register<S>(spec: MemberSpec<S>): BrokerMember<S> {
      let db = this.databases.get(spec.databaseKey) as Database<S> | undefined;
      if (!db) {
         const limits = this.limits();
         db = {
            key: spec.databaseKey,
            label: spec.connectionName,
            members: new Set(),
            groups: new Map(),
            open: 0,
            opening: 0,
            reserved: 0,
            longLived: 0,
            refusedAttaches: new Map(),
            inUse: { query: 0, metadata: 0, build: 0 },
            grantedBuild: 0,
            statements: 0,
            metadataStatements: 0,
            probeStatements: 0,
            holders: new Map(),
            queues: { query: [], metadata: [], build: [] },
            tokens: limits.loginBurst,
            tokensAt: this.now(),
         };
         this.databases.set(spec.databaseKey, db as Database<unknown>);
      }
      let group = db.groups.get(spec.groupKey);
      if (!group) {
         group = {
            key: spec.groupKey,
            driver: spec.driver,
            reuse: spec.reuse,
            members: 0,
            idle: [],
            resetting: [],
            open: 0,
            ...(spec.onGroupRetired ? { onRetired: spec.onGroupRetired } : {}),
         };
         db.groups.set(spec.groupKey, group);
      }
      group.members++;
      const database = db;
      const owning = group;
      const member: Member<S> = {
         spec,
         closed: false,
         active: 0,
         connectionName: spec.connectionName,
         acquire: (lane, path) =>
            this.acquire(database, member, owning, lane, path, 1, false),
         withLease: async (lane, path, fn) => {
            const lease = await this.acquire(
               database,
               member,
               owning,
               lane,
               path,
               1,
               false,
            );
            let destroy = false;
            try {
               return await withSessionScope({ holding: true }, () =>
                  fn(lease.session),
               );
            } catch (err) {
               destroy = owning.driver.broken(lease.session);
               throw err;
            } finally {
               lease.release(destroy);
            }
         },
         reserve: async (lane, k, path) => {
            const lease = await this.acquire(
               database,
               member,
               owning,
               lane,
               path,
               k,
               true,
            );
            return () => lease.release();
         },
         waiting: () =>
            LANES.reduce((sum, l) => sum + database.queues[l].length, 0),
         cap: () => this.effectiveCap(database),
         close: () => {
            if (!member.closed) {
               member.closed = true;
               database.members.delete(member);
               owning.members--;
               // The database's name in /status and metrics: a connection
               // that still reaches it, once the one it was named for left.
               const names = [...database.members]
                  .map((m) => m.connectionName)
                  .sort();
               if (names.length > 0 && !names.includes(database.label)) {
                  database.label = names[0];
               }
               // Its waiting statements have no connection to run on.
               for (const lane of LANES) {
                  for (const waiter of [...database.queues[lane]]) {
                     if (waiter.member !== member) continue;
                     waiter.settle({ error: closedError(member) });
                  }
               }
               if (owning.members === 0) {
                  for (const entry of owning.idle.splice(0)) {
                     this.closeEntry(database, entry, "drained");
                  }
                  this.retireIfUnused(database, owning);
               }
               this.forget(database);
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
         },
      };
      db.members.add(member);
      this.pumpAll();
      return member;
   }

   /** `/status`'s `databases` block. */
   status(): DatabaseStatus[] {
      return [...this.databases.values()].map((db) => ({
         connections: connectionRefs(db.members),
         open: db.open,
         inUse: this.inUseTotal(db),
         waiting: LANES.reduce((sum, l) => sum + db.queues[l].length, 0),
         cap: this.configuredCap(db),
         capEffective: this.effectiveCap(db),
         breaker: db.breakerCap === undefined ? "closed" : "open",
         ...this.findings(db),
      }));
   }

   private findings<S>(db: Database<S>): Pick<DatabaseStatus, "findings"> {
      const cap = this.attachCap(db);
      const standing = this.standingRefusals(db);
      if (standing.length === 0) return {};
      return {
         findings: standing.map((r) => this.finding(r, cap)),
      };
   }

   /**
    * Refusals that still stand: the cap still has no room for them (raised
    * since, the attach is made at its next load). In a stable order.
    */
   private standingRefusals<S>(db: Database<S>): RefusedAttach[] {
      const cap = this.attachCap(db);
      // Read against the attaches held now: one whose room came free (its
      // neighbour removed) needs only another load, not a larger cap.
      const attachesNow = db.longLived + 1;
      return [...db.refusedAttaches.entries()]
         .filter(([, r]) =>
            r.build
               ? cap < FEDERATED_BUILD_MIN_CAP
               : attachesNow > longLivedAttachesAllowed(cap),
         )
         .sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0))
         .map(([, r]) => (r.build ? r : { ...r, attaches: attachesNow }));
   }

   private finding(r: RefusedAttach, cap: number): DatabaseFinding {
      return {
         code: SESSIONS_CAP_TOO_SMALL,
         ...(r.environment !== undefined ? { environment: r.environment } : {}),
         connection: r.connection,
         cap,
         message: r.build
            ? buildSessionCapMessage(r.connection, cap, FEDERATED_BUILD_MIN_CAP)
            : sessionCapMessage(
                 r.connection,
                 cap,
                 r.attaches,
                 capForLongLivedAttaches(r.attaches),
              ),
      };
   }

   /**
    * The refusals that stand for `environment`'s connections, on every
    * database: what the broker actually refused, for its packages' warnings.
    */
   refusalsFor(environment: string): DatabaseFinding[] {
      const out: DatabaseFinding[] = [];
      for (const db of this.databases.values()) {
         const cap = this.attachCap(db);
         for (const r of this.standingRefusals(db)) {
            if (r.environment === environment) out.push(this.finding(r, cap));
         }
      }
      return out;
   }

   /** The cap long-lived attaches are measured against: the database's, or the server's where lower. */
   private attachCap<S>(db: Database<S>): number {
      return Math.min(this.configuredCap(db), this.limits().total);
   }

   /**
    * Forget `connectionName`'s refused long-lived attaches: the connection
    * is gone, so /status no longer reports them.
    */
   forgetRefusedAttaches(connectionName: string, environment?: string): void {
      for (const db of [...this.databases.values()]) {
         db.refusedAttaches.delete(refusalKey(environment, connectionName));
         // Kept only for its refusals: gone with them.
         this.forget(db);
      }
   }

   /**
    * The cap of the database `databaseKey` names: the lowest of
    * `sessions.perDatabase` and its connections' `sessionLimit`, as it would
    * be now, whether or not anything holds a session there yet.
    */
   capOf(databaseKey: string): number {
      const db = this.databases.get(databaseKey);
      const limits = this.limits();
      return Math.min(
         db ? this.configuredCap(db) : limits.perDatabase,
         limits.total,
      );
   }

   /** The gauges' reading at a scrape. */
   gauges(): DatabaseGaugeReading[] {
      return [...this.databases.values()].map((db) => ({
         connection: db.label,
         open: db.open,
         capEffective: this.effectiveCap(db),
         // A probe's session is a metadata-lane statement to an operator.
         inUse: {
            ...db.inUse,
            metadata: db.inUse.metadata + db.probeStatements,
         },
         waiting: {
            query: db.queues.query.length,
            metadata: db.queues.metadata.length,
            build: db.queues.build.length,
         },
      }));
   }

   private configuredCap<S>(db: Database<S>): number {
      let cap = this.limits().perDatabase;
      for (const m of db.members) {
         const limit = m.spec.sessionLimit;
         if (limit !== undefined && limit >= 1) cap = Math.min(cap, limit);
      }
      return cap;
   }

   /**
    * The cap in force: the configured cap, or the server's total where that
    * is lower, or while the breaker is open its cap on statement sessions
    * plus the sessions attaches hold.
    */
   private effectiveCap<S>(db: Database<S>): number {
      const cap = this.attachCap(db);
      return db.breakerCap === undefined
         ? cap
         : Math.min(cap, db.breakerCap + db.reserved);
   }

   /**
    * A refused login: statement sessions held to those open now less one, at
    * least one, then raised by one with each login that succeeds and after
    * each cool-down, so a database that takes logins again is reached again
    * even when no login can run under the lowered cap.
    */
   private openBreaker<S>(db: Database<S>): void {
      const statementSessions = db.open - db.reserved;
      const cap = Math.max(1, statementSessions - 1);
      if (db.breakerCap !== undefined && cap >= db.breakerCap) return;
      db.breakerCap = cap;
      logger.warn(
         "Session broker: the database refused a login; lowering its session cap",
         { connection: db.label, capEffective: this.effectiveCap(db) },
      );
      this.armBreakerTimer(db);
   }

   private armBreakerTimer<S>(db: Database<S>): void {
      clearTimeout(db.breakerTimer);
      db.breakerTimer = setTimeout(() => {
         db.breakerTimer = undefined;
         this.raiseBreaker(db);
         this.pumpAll();
      }, this.timings.breakerCooldownMs);
      (db.breakerTimer as { unref?: () => void }).unref?.();
   }

   /** One step back up; the breaker closes once the configured cap is reached. */
   private raiseBreaker<S>(db: Database<S>): void {
      if (db.breakerCap === undefined) return;
      db.breakerCap++;
      if (db.breakerCap + db.reserved >= this.attachCap(db)) {
         db.breakerCap = undefined;
         clearTimeout(db.breakerTimer);
         db.breakerTimer = undefined;
      } else {
         this.armBreakerTimer(db);
      }
   }

   private acquire<S>(
      db: Database<S>,
      member: Member<S>,
      group: Group<S>,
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
      const lane = reservation ? requestedLane : (scope?.lane ?? requestedLane);
      const path = reservation ? requestedPath : (scope?.path ?? requestedPath);
      const signal = scope?.signal;
      const limits = this.limits();
      return new Promise<InternalLease<S>>((resolve, reject) => {
         if (member.closed) {
            reject(closedError(member));
            return;
         }
         if (signal?.aborted) {
            reject(abortError(signal));
            return;
         }
         if (reservation && lane === "build") {
            // A federated build needs its attach and its own statement
            // beside the floors: below that cap it is refused, never waited.
            const cap = this.attachCap(db);
            if (cap < FEDERATED_BUILD_MIN_CAP) {
               reject(this.refuseFederatedBuild(db, member, cap));
               return;
            }
         }
         if (reservation && member.spec.longLivedAttach) {
            // Only the query sessions above the floor: never waited for.
            // Attaches still queued count, so two at once cannot both fit.
            const queued = db.queues.query
               .filter((w) => w.reservation && w.member.spec.longLivedAttach)
               .reduce((sum, w) => sum + w.k, 0);
            const attaches = db.longLived + queued + k;
            const cap = this.attachCap(db);
            if (attaches > longLivedAttachesAllowed(cap)) {
               db.refusedAttaches.set(
                  refusalKey(member.spec.environment, member.connectionName),
                  {
                     ...(member.spec.environment !== undefined
                        ? { environment: member.spec.environment }
                        : {}),
                     connection: member.connectionName,
                     attaches,
                  },
               );
               const needed = capForLongLivedAttaches(attaches);
               const message = sessionCapMessage(
                  member.connectionName,
                  cap,
                  attaches,
                  needed,
               );
               logger.warn(
                  "Database session cap too small for a long-lived attach",
                  {
                     code: SESSIONS_CAP_TOO_SMALL,
                     connection: member.connectionName,
                     cap,
                     attaches,
                     needed,
                  },
               );
               reject(new SessionsCapTooSmallError(message));
               return;
            }
         }
         const queue = db.queues[lane];
         const wait: { timer?: ReturnType<typeof setTimeout> } = {};
         let onAbort: (() => void) | undefined;
         let settled = false;
         const waiter: Waiter<S> = {
            db,
            member,
            group,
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
            ...(!reservation && scope?.reservations?.has(db.key)
               ? { grant: scope.reservations.get(db.key)! }
               : {}),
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
               const at = queue.indexOf(waiter);
               if (at >= 0) queue.splice(at, 1);
            },
         };
         queue.push(waiter);
         if (waiter.observer) waiter.observer.waitingForSession = true;
         // The caller is answered at its deadline even while a login or a
         // reset is under way for it: the session that comes of it then goes
         // back to the pool, and its slot stays taken until it does.
         // A waiter that leaves the queue may have been what held the ones
         // behind it, so they are tried again.
         wait.timer = setTimeout(() => {
            waiter.settle({
               error: waiter.loggingIn
                  ? new SessionLoginTimeoutError(
                       member.connectionName,
                       limits.waitMs,
                    )
                  : this.exhausted(waiter, waiter.blockedOn),
            });
            this.pump(db);
         }, limits.waitMs);
         (wait.timer as { unref?: () => void }).unref?.();
         if (signal) {
            onAbort = () => {
               waiter.settle({
                  error: abortError(signal),
               });
               this.pump(db);
            };
            signal.addEventListener("abort", onAbort, { once: true });
         }
         this.pump(db);
         // Served at once (an idle session, a login, a reset to claim), it
         // never waited. Left waiting past the queue's bound, it is refused:
         // probes and the lane's other waiters each count only their own
         // kind, so many tests never fill a catalog read's queue, nor the
         // reverse.
         const ahead = queue.filter((w) => w.probe === waiter.probe).length;
         if (queue.includes(waiter) && ahead - 1 >= limits.queueMax) {
            waiter.settle({ error: this.exhausted(waiter, "queue_full") });
         }
      });
   }

   private statementRoom<S>(waiter: Waiter<S>): boolean {
      const db = waiter.db;
      const cap = this.effectiveCap(db);
      const limit = this.limits().statementsPerDatabase ?? cap;
      if (db.statements + 1 > limit) return false;
      return !(
         waiter.lane === "metadata" &&
         !waiter.probe &&
         db.metadataStatements >= METADATA_STATEMENT_LIMIT
      );
   }

   private exhausted<S>(
      waiter: Waiter<S>,
      cause: ExhaustionCause,
      options: { immediate?: boolean; retryAfterSeconds?: number } = {},
   ): ConnectionPoolExhaustedError {
      const db = waiter.db;
      const waitedMs = options.immediate
         ? 0
         : Math.round(this.now() - waiter.enqueuedAt);
      this.recordWait(waiter, waitedMs);
      recordSessionExhausted(db.label, waiter.lane, cause);
      const detail = {
         connection: waiter.member.connectionName,
         lane: waiter.lane,
         cap: this.effectiveCap(db),
         inUse: this.inUseTotal(db),
         waiting: LANES.reduce((sum, l) => sum + db.queues[l].length, 0),
         waitedMs,
         cause,
      };
      // Who holds the database's sessions, oldest first, for the log only:
      // never in the 503's `pool`, which goes to the caller.
      const now = this.now();
      const holders = [...db.holders.values()]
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
         ...(db.holders.size > holders.length
            ? { holdersNotListed: db.holders.size - holders.length }
            : {}),
      });
      return ConnectionPoolExhaustedError.forSessions(
         detail,
         options.retryAfterSeconds,
      );
   }

   private pumpAll(): void {
      for (const db of [...this.databases.values()]) this.pump(db);
   }

   /** Serve every waiter of `db` that can be served now, by lane priority. */
   private pump<S>(db: Database<S>): void {
      this.closeOverCap(db);
      for (const lane of LANES) {
         const queue = db.queues[lane];
         // Set once a waiter with no grant is blocked: the waiters with no
         // grant behind it keep their place behind it.
         let ungrantedBlocked = false;
         for (let i = 0; i < queue.length; ) {
            const waiter = queue[i];
            if (
               waiter.probe ||
               (ungrantedBlocked && waiter.grant === undefined)
            ) {
               i++;
               continue;
            }
            const outcome = this.tryServe(waiter);
            if (outcome === "served") continue; // it left the queue
            waiter.blockedOn = outcome;
            if (waiter.grant === undefined && outcome === "lane") {
               // A statement of a build that holds a reservation passes the
               // waiters without one (another build's attach, say). It does
               // take a session, but one its build's reservation already
               // counted when its attach was admitted, so it delays none of
               // them; waiting behind them could outlast its own build.
               ungrantedBlocked = true;
               i++;
               continue;
            }
            // The lane is full for every waiter in it: the rest wait too.
            // Not when the waiter is held by its own build's reservation,
            // full with that build's statements: the waiters behind it are
            // other builds, or other statements of this one.
            const ownGrantFull =
               waiter.grant !== undefined && outcome === "lane";
            // Strictly first in, first out otherwise: a waiter held for the
            // login rate or the server's total keeps its place, and the
            // token's timer or a session coming free wakes it.
            if (!ownGrantFull) break;
            i++;
         }
         // A connection test's probe has its own allowance: never held
         // behind the lane's other waiters, nor holding them. Tried after
         // them, so a session a waiting catalog read may take goes to it
         // first, and successive tests never starve an older read.
         for (const waiter of queue.filter((w) => w.probe)) {
            const outcome = this.tryServe(waiter);
            if (outcome !== "served") waiter.blockedOn = outcome;
         }
      }
   }

   /** Record, log and answer a federated build's attach on a database whose cap is below {@link FEDERATED_BUILD_MIN_CAP}. */
   private refuseFederatedBuild<S>(
      db: Database<S>,
      member: Member<S>,
      cap: number,
   ): SessionsCapTooSmallError {
      db.refusedAttaches.set(
         refusalKey(member.spec.environment, member.connectionName),
         {
            ...(member.spec.environment !== undefined
               ? { environment: member.spec.environment }
               : {}),
            connection: member.connectionName,
            attaches: 1,
            build: true,
         },
      );
      logger.warn("Database session cap too small for a federated build", {
         code: SESSIONS_CAP_TOO_SMALL,
         connection: member.connectionName,
         cap,
         needed: FEDERATED_BUILD_MIN_CAP,
      });
      return new SessionsCapTooSmallError(
         buildSessionCapMessage(
            member.connectionName,
            cap,
            FEDERATED_BUILD_MIN_CAP,
         ),
      );
   }

   private tryServe<S>(waiter: Waiter<S>): "served" | ExhaustionCause {
      const db = waiter.db;
      const cap = this.effectiveCap(db);
      const { lane, k } = waiter;
      // A federated build's attach still has its minimum: the cap may have
      // dropped (a new sessionLimit) while it waited.
      if (waiter.reservation && lane === "build") {
         const attachCap = this.attachCap(db);
         if (attachCap < FEDERATED_BUILD_MIN_CAP) {
            this.served(waiter);
            waiter.settle({
               error: this.refuseFederatedBuild(db, waiter.member, attachCap),
            });
            return "served";
         }
      }
      // A long-lived attach still has room above the query floor: the
      // cap may have dropped (a new sessionLimit) while it waited.
      if (waiter.reservation && waiter.member.spec.longLivedAttach) {
         const allowed = longLivedAttachesAllowed(this.attachCap(db));
         if (db.longLived + k > allowed) {
            const attaches = db.longLived + k;
            db.refusedAttaches.set(
               refusalKey(
                  waiter.member.spec.environment,
                  waiter.member.connectionName,
               ),
               {
                  ...(waiter.member.spec.environment !== undefined
                     ? { environment: waiter.member.spec.environment }
                     : {}),
                  connection: waiter.member.connectionName,
                  attaches,
               },
            );
            const cap = this.attachCap(db);
            this.served(waiter);
            waiter.settle({
               error: new SessionsCapTooSmallError(
                  sessionCapMessage(
                     waiter.member.connectionName,
                     cap,
                     attaches,
                     capForLongLivedAttaches(attaches),
                  ),
               ),
            });
            return "served";
         }
      }
      if (waiter.grant) {
         // A build's own statement on a database it holds a reservation on:
         // admitted under the reservation, as many at once as it reserved,
         // whatever its lane's ceiling; a real session, so still under the
         // cap.
         if (waiter.grant.active >= waiter.grant.k) return "lane";
         // Never the slots held for catalog reads' floor and for direct
         // queries: both always find theirs beside a build's statements.
         if (!grantAdmits(k, cap, db.inUse, db.longLived, db.probeStatements)) {
            return "lane";
         }
      } else if (waiter.probe) {
         // A connection test's probe: its own allowance, beside the
         // metadata lane's ceiling, under the cap.
         if (db.probeStatements + k > PROBE_STATEMENT_LIMIT) {
            return "statements";
         }
         if (
            !probeAdmits(
               k,
               cap,
               db.inUse,
               db.longLived,
               db.grantedBuild,
               db.probeStatements,
            )
         ) {
            // In the breaker's cool-down, a probe only a login could serve
            // is told at once, with the cool-down left as its Retry-After.
            if (
               this.loginsHeld(db) &&
               db.loginsHeldFailFast &&
               this.failFastDuringCooldown(waiter)
            ) {
               return "served";
            }
            if (this.inUseTotal(db) + k > cap) {
               return cap < this.attachCap(db) ? "breaker" : "cap";
            }
            return "lane";
         }
      } else if (
         waiter.reservation && lane === "build"
            ? // A federated build's attach: only with room for its statement.
              !buildAttachAdmits(
                 k,
                 cap,
                 db.inUse,
                 db.longLived,
                 db.grantedBuild,
                 db.probeStatements,
              )
            : !laneAdmits(
                 lane,
                 k,
                 cap,
                 db.inUse,
                 db.longLived,
                 waiter.reservation &&
                    waiter.member.spec.longLivedAttach === true,
                 db.grantedBuild,
                 db.probeStatements,
              )
      ) {
         if (
            !waiter.reservation &&
            this.loginsHeld(db) &&
            db.loginsHeldFailFast &&
            this.failFastDuringCooldown(waiter)
         ) {
            return "served";
         }
         if (
            this.inUseTotal(db) + k > cap ||
            laneLimits(cap).ceiling[lane] < k
         ) {
            return cap < this.attachCap(db) ? "breaker" : "cap";
         }
         return "lane";
      }
      const limits = this.limits();
      if (waiter.reservation) {
         // Sessions the attach opens itself: room for k under the caps.
         // Checked before any idle session is closed, so one that cannot
         // make room closes nothing a statement could have reused.
         const idleHere = this.idleCount(db);
         const idleAll = [...this.databases.values()].reduce(
            (sum, d) => sum + this.idleCount(d as Database<unknown>),
            0,
         );
         if (db.open + db.opening + k - idleHere > cap) return "cap";
         if (this.totalOpen + this.totalOpening + k - idleAll > limits.total) {
            return "total";
         }
         while (db.open + db.opening + k > cap) {
            if (!this.evictIdle(db)) return "cap";
         }
         while (this.totalOpen + this.totalOpening + k > limits.total) {
            if (!this.evictIdleAnywhere(db)) return "total";
         }
         db.open += k;
         db.reserved += k;
         if (waiter.member.spec.longLivedAttach) {
            db.longLived += k;
            db.refusedAttaches.delete(
               refusalKey(
                  waiter.member.spec.environment,
                  waiter.member.connectionName,
               ),
            );
         }
         this.totalOpen += k;
         db.inUse[lane] += k;
         this.hold(waiter);
         this.served(waiter);
         const lease = this.reservationLease(waiter);
         if (!waiter.settle({ lease })) lease.release();
         return "served";
      }
      if (!waiter.grant && !this.statementRoom(waiter)) return "statements";
      // A build's own catalog read is held to the catalog lane's ceiling of
      // concurrent statements too; only sessions.statementsPerDatabase
      // exempts it.
      if (
         waiter.grant &&
         lane === "metadata" &&
         db.metadataStatements >= METADATA_STATEMENT_LIMIT
      ) {
         return "statements";
      }
      let idle = waiter.group.idle.pop();
      // One the database ended while it sat idle is closed, never lent.
      while (idle && waiter.group.driver.broken(idle.session)) {
         this.closeEntry(db, idle, "error");
         idle = waiter.group.idle.pop();
      }
      if (idle) {
         this.take(waiter);
         this.served(waiter);
         void this.lendTo(waiter, idle);
         return "served";
      }
      // A session of its group being reset comes free in a round trip or
      // three: wait for it rather than log in again.
      const resetting = waiter.group.resetting.find((e) => !e.claimedBy);
      if (resetting) {
         this.take(waiter);
         this.served(waiter);
         resetting.claimedBy = waiter;
         return "served";
      }
      // A refused login holds the next one back: for the breaker's
      // cool-down, or with the breaker off for a short back-off.
      if (this.loginsHeld(db)) {
         if (!db.loginsHeldFailFast) return "cap";
         return this.failFastDuringCooldown(waiter) ? "served" : "breaker";
      }
      // Room for a login: under the caps, or by closing an idle session,
      // checked first and closed only once the login may run, so a login
      // the token bucket holds back closes nothing.
      // Over a lowered cap by more than one, as many idle sessions must
      // close as it is over.
      const overBy = db.open + db.opening + 1 - cap;
      const overCap = overBy > 0;
      if (overCap && this.idleCount(db) < overBy) {
         return cap < this.attachCap(db) ? "breaker" : "cap";
      }
      const overTotal =
         this.totalOpen + this.totalOpening + 1 - (overCap ? 1 : 0) >
         limits.total;
      if (
         overTotal &&
         ![...this.databases.values()].some((d) =>
            this.idleIn(d as Database<unknown>),
         )
      ) {
         return "total";
      }
      // A connection behind a transaction-mode pooler logs in to the pooler,
      // once per statement: the login rate would cap its statements, so it
      // skips the bucket. The cap and the breaker still hold.
      if (!waiter.member.spec.loginRateExempt && !this.takeToken(db)) {
         return "login_rate";
      }
      for (let i = 0; i < overBy; i++) this.evictIdle(db, waiter.group);
      if (this.totalOpen + this.totalOpening + 1 > limits.total) {
         this.evictIdleAnywhere(db);
      }
      this.take(waiter);
      this.served(waiter);
      void this.login(waiter);
      return "served";
   }

   /**
    * Hold logins back for the cool-down, and wake the waiters it held as it
    * ends: a login that succeeds meanwhile can close the breaker and its
    * timer, and a waiter held only by the cool-down must still try again.
    */
   private holdLogins<S>(db: Database<S>, ms: number, failFast: boolean): void {
      db.loginsHeldUntil = this.now() + ms;
      db.loginsHeldFailFast = failFast;
      clearTimeout(db.loginsHeldTimer);
      db.loginsHeldTimer = setTimeout(() => {
         db.loginsHeldTimer = undefined;
         this.pump(db);
      }, ms);
      (db.loginsHeldTimer as { unref?: () => void }).unref?.();
   }

   /** Whether a refused login's cool-down holds logins back now. */
   private loginsHeld<S>(db: Database<S>): boolean {
      if (db.loginsHeldUntil === undefined) return false;
      if (this.now() < db.loginsHeldUntil) return true;
      db.loginsHeldUntil = undefined;
      return false;
   }

   /**
    * During the cool-down, a caller that only a new login could serve, its
    * group holding no session that could come free, is told at once
    * (CONNECTION_POOL_EXHAUSTED, cause breaker, Retry-After the cool-down
    * left). One whose group holds sessions waits for one to come free,
    * unless its group is behind a transaction-mode pooler: its sessions are
    * never lent again, so only a login could serve it.
    * True when it was told.
    */
   private failFastDuringCooldown<S>(waiter: Waiter<S>): boolean {
      const db = waiter.db;
      if (waiter.group.reuse && waiter.group.open > 0) return false;
      const left = (db.loginsHeldUntil ?? 0) - this.now();
      this.served(waiter);
      waiter.settle({
         error: this.exhausted(waiter, "breaker", {
            immediate: true,
            retryAfterSeconds: Math.max(1, Math.ceil(left / 1000)),
         }),
      });
      return true;
   }

   /** Sessions lent now: every lane's, and connection tests' probes. */
   private inUseTotal<S>(db: Database<S>): number {
      return (
         LANES.reduce((sum, l) => sum + db.inUse[l], 0) + db.probeStatements
      );
   }

   /** Record `waiter` as holding its sessions from now, for the exhaustion log. */
   private hold<S>(waiter: Waiter<S>): void {
      waiter.db.holders.set(waiter, {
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
      const db = waiter.db;
      this.hold(waiter);
      db.statements++;
      if (waiter.probe) db.probeStatements++;
      else {
         db.inUse[waiter.lane]++;
         if (waiter.lane === "metadata") db.metadataStatements++;
      }
      if (waiter.grant) {
         waiter.grant.active++;
         if (waiter.lane === "build") db.grantedBuild++;
      }
   }

   /** Give back a statement's slot. */
   private untake<S>(waiter: Waiter<S>): void {
      const db = waiter.db;
      db.holders.delete(waiter);
      db.statements--;
      if (waiter.probe) db.probeStatements--;
      else {
         db.inUse[waiter.lane]--;
         if (waiter.lane === "metadata") db.metadataStatements--;
      }
      if (waiter.grant) {
         waiter.grant.active--;
         if (waiter.lane === "build") db.grantedBuild--;
      }
   }

   private served<S>(waiter: Waiter<S>): void {
      waiter.serving = true;
      const at = waiter.db.queues[waiter.lane].indexOf(waiter);
      if (at >= 0) waiter.db.queues[waiter.lane].splice(at, 1);
      this.recordWait(waiter, this.now() - waiter.enqueuedAt);
   }

   /**
    * Record how long `waiter` waited, once: a caller served for a login that
    * is refused, then served again, or told at once after being served,
    * waited one wait.
    */
   private recordWait<S>(waiter: Waiter<S>, waitedMs: number): void {
      if (waiter.waitRecorded) return;
      waiter.waitRecorded = true;
      recordSessionWait(waiter.db.label, waiter.lane, waitedMs);
   }

   private takeToken<S>(db: Database<S>): boolean {
      const { loginsPerSecond, loginBurst } = this.limits();
      const now = this.now();
      db.tokens = Math.min(
         loginBurst,
         db.tokens + ((now - db.tokensAt) / 1000) * loginsPerSecond,
      );
      db.tokensAt = now;
      if (db.tokens >= 1) {
         db.tokens -= 1;
         return true;
      }
      if (!db.tokenTimer) {
         // Bounded to the longest timer the runtime keeps: a longer one fires
         // at once, and a tiny rate would spin.
         const ms = Math.min(
            2_147_483_647,
            Math.ceil(((1 - db.tokens) / loginsPerSecond) * 1000),
         );
         db.tokenTimer = setTimeout(() => {
            db.tokenTimer = undefined;
            this.pump(db);
         }, ms);
         (db.tokenTimer as { unref?: () => void }).unref?.();
      }
      return false;
   }

   private async login<S>(waiter: Waiter<S>): Promise<void> {
      const db = waiter.db;
      const group = waiter.group;
      db.opening++;
      this.totalOpening++;
      group.open++;
      let session: S;
      waiter.loggingIn = true;
      // Its own login, not a wait for a session: a deadline that falls now
      // is the database's slowness, not a full pool.
      if (waiter.observer) waiter.observer.waitingForSession = false;
      try {
         session = await this.bounded(
            group.driver.open(),
            this.timings.loginMs,
            "a login",
            // A login that answers after its deadline is closed at once.
            (late) => group.driver.close(late),
         );
      } catch (err) {
         waiter.loggingIn = false;
         db.opening--;
         this.totalOpening--;
         group.open--;
         this.retireIfUnused(db, group);
         const refused = group.driver.isRefusal(err);
         recordSessionLogin(db.label, refused ? "refused" : "failed");
         if (refused) {
            if (this.limits().breaker) {
               this.openBreaker(db);
               this.holdLogins(db, this.timings.breakerCooldownMs, true);
               this.armBreakerTimer(db);
            } else {
               this.holdLogins(db, this.timings.refusedLoginBackoffMs, false);
            }
            // The database has no room now: the caller goes back to the
            // queue rather than logging in again. During the cool-down it
            // waits, until its deadline, only for a session of its group to
            // come free; with none that could, it is told at once
            // (failFastDuringCooldown).
            waiter.blockedOn = this.limits().breaker ? "breaker" : "cap";
            this.requeue(waiter, err);
         } else {
            this.untake(waiter);
            waiter.settle({ error: err });
         }
         // The last member may have closed during the login: nothing left.
         this.forget(db);
         this.pumpAll();
         return;
      }
      db.opening--;
      this.totalOpening--;
      db.open++;
      this.totalOpen++;
      waiter.loggingIn = false;
      recordSessionLogin(db.label, "ok");
      this.raiseBreaker(db);
      const entry: Entry<S> = { session, group, openedAt: this.now() };
      await this.lendTo(waiter, entry);
   }

   /** Lend `entry` to `waiter`, with its lane's settings. */
   private async lendTo<S>(waiter: Waiter<S>, entry: Entry<S>): Promise<void> {
      const db = waiter.db;
      clearTimeout(entry.idleTimer);
      entry.idleTimer = undefined;
      if (entry.group.reuse) {
         try {
            await this.bounded(
               entry.group.driver.lend(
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
               entry.group.driver.broken(entry.session);
            if (broke) {
               // Its connection went under it: the waiter asks again.
               this.requeue(waiter, err);
            } else {
               this.untake(waiter);
               waiter.settle({ error: err });
            }
            this.closeEntry(db, entry, "error");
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
      // Answered already (its deadline, an abort, its connection closed):
      // the session goes back.
      if (!waiter.settle({ lease })) lease.release();
   }

   private statementLease<S>(
      waiter: Waiter<S>,
      entry: Entry<S>,
   ): InternalLease<S> {
      const db = waiter.db;
      const driver = entry.group.driver;
      let released = false;
      let cancelled = false;
      const signal = waiter.signal;
      const onAbort = () => {
         if (released) return;
         cancelled = true;
         // For publisher_query_cancelled_total's cancelled_at_driver.
         if (waiter.cancelRecord)
            waiter.cancelRecord.interruptedAtDriver = true;
         // Cancel on the database, then destroy the session, whether the
         // cancel landed or not: its state is no longer known.
         void driver.cancel(entry.session).finally(() => {
            if (!released) driver.close(entry.session);
         });
      };
      signal?.addEventListener("abort", onAbort, { once: true });
      waiter.member.active++;
      const lease: InternalLease<S> = {
         session: entry.session,
         entry,
         get cancelled() {
            return cancelled;
         },
         release: (destroy = false) => {
            if (released) return;
            released = true;
            signal?.removeEventListener("abort", onAbort);
            this.untake(waiter);
            this.giveBack(db, entry, destroy, cancelled);
            this.leaseBack(waiter.member);
         },
      };
      return lease;
   }

   private reservationLease<S>(waiter: Waiter<S>): InternalLease<S> {
      const db = waiter.db;
      let released = false;
      waiter.member.active++;
      return {
         session: undefined as unknown as S,
         cancelled: false,
         release: () => {
            if (released) return;
            released = true;
            db.inUse[waiter.lane] -= waiter.k;
            db.holders.delete(waiter);
            db.open -= waiter.k;
            db.reserved -= waiter.k;
            if (waiter.member.spec.longLivedAttach) db.longLived -= waiter.k;
            this.totalOpen -= waiter.k;
            this.forget(db);
            this.leaseBack(waiter.member);
            this.pumpAll();
         },
      };
   }

   /** A member's lease came back; a closed member's last one ends its close. */
   private leaseBack<S>(member: Member<S>): void {
      member.active--;
      if (member.closed && member.active === 0) {
         const drained = member.drained;
         member.drained = undefined;
         drained?.();
      }
   }

   /** A statement's session back: reset and kept, or closed. */
   private giveBack<S>(
      db: Database<S>,
      entry: Entry<S>,
      destroy: boolean,
      cancelled: boolean,
   ): void {
      const group = entry.group;
      const driver = group.driver;
      if (cancelled) {
         this.closeEntry(db, entry, "cancel");
      } else if (destroy || driver.broken(entry.session)) {
         this.closeEntry(db, entry, "error");
      } else if (!group.reuse) {
         this.closeEntry(db, entry, "no_reuse");
      } else if (group.members === 0) {
         // Its connections are gone: nobody to reset it for.
         this.closeEntry(db, entry, "drained");
      } else if (this.retires(entry)) {
         // Past its life, or closed as it comes back: never handed on.
         this.closeEntry(
            db,
            entry,
            this.limits().idleMs === 0 ? "idle" : "lifetime",
         );
      } else {
         group.resetting.push(entry);
         this.bounded(
            driver.reset(entry.session),
            this.timings.roundTripMs,
            "a session's reset",
         ).then(
            () => this.resetDone(db, entry, true),
            () => this.resetDone(db, entry, false),
         );
         this.pumpAll();
         return;
      }
      this.pumpAll();
   }

   /**
    * `work`, or a {@link SessionRoundTripTimeout} after `ms`: a round trip
    * the database never answers (a silent failover) gives its slot back
    * rather than holding it. What `work` answers after the deadline goes to
    * `late`.
    */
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

   /** A reset ended: the session goes to the waiter that claimed it, or is kept. */
   private resetDone<S>(db: Database<S>, entry: Entry<S>, ok: boolean): void {
      const group = entry.group;
      const at = group.resetting.indexOf(entry);
      if (at >= 0) group.resetting.splice(at, 1);
      const waiter = entry.claimedBy;
      entry.claimedBy = undefined;
      if (!ok || group.driver.broken(entry.session)) {
         if (waiter) this.requeue(waiter);
         this.closeEntry(db, entry, ok ? "error" : "reset_failed");
      } else if (waiter) {
         void this.lendTo(waiter, entry);
      } else {
         this.keep(db, entry);
      }
      this.pumpAll();
   }

   /** A waiter whose claimed session failed: first in its lane's queue again. */
   private requeue<S>(waiter: Waiter<S>, error?: unknown): void {
      this.untake(waiter);
      if (waiter.member.closed) {
         // Its connection closed meanwhile: nothing to ask again on.
         waiter.settle({ error: error ?? closedError(waiter.member) });
         return;
      }
      if (waiter.signal?.aborted) {
         waiter.settle({ error: abortError(waiter.signal) });
         return;
      }
      // Its deadline's timer still runs: it answers this wait as well.
      if (waiter.done()) return;
      waiter.serving = false;
      const queue = waiter.db.queues[waiter.lane];
      // In the breaker's cool-down, one only a login could serve is told so
      // (cause breaker, with its Retry-After) before any queue_full.
      if (
         this.loginsHeld(waiter.db) &&
         waiter.db.loginsHeldFailFast &&
         this.failFastDuringCooldown(waiter)
      ) {
         return;
      }
      // Back in a queue that is already full: refused, as on arrival.
      const ahead = queue.filter((w) => w.probe === waiter.probe).length;
      if (ahead >= this.limits().queueMax) {
         waiter.settle({ error: this.exhausted(waiter, "queue_full") });
         return;
      }
      queue.unshift(waiter);
   }

   /** Whether a returned session closes rather than being kept or handed on. */
   private retires<S>(entry: Entry<S>): boolean {
      const limits = this.limits();
      return (
         limits.idleMs === 0 ||
         (limits.maxLifetimeMs > 0 &&
            this.now() - entry.openedAt >= limits.maxLifetimeMs)
      );
   }

   /** A reset session: idle in its group, or closed when it should not stay. */
   private keep<S>(db: Database<S>, entry: Entry<S>): void {
      const limits = this.limits();
      const group = entry.group;
      if (group.driver.broken(entry.session)) {
         return this.closeEntry(db, entry, "error");
      }
      if (
         limits.maxLifetimeMs > 0 &&
         this.now() - entry.openedAt >= limits.maxLifetimeMs
      ) {
         return this.closeEntry(db, entry, "lifetime");
      }
      if (group.members === 0) return this.closeEntry(db, entry, "drained");
      if (db.open > this.effectiveCap(db)) {
         return this.closeEntry(db, entry, "over_cap");
      }
      if (limits.idleMs === 0) return this.closeEntry(db, entry, "idle");
      group.idle.push(entry);
      entry.idleTimer = setTimeout(() => {
         const at = group.idle.indexOf(entry);
         if (at < 0) return;
         group.idle.splice(at, 1);
         this.closeEntry(db, entry, "idle");
         this.pumpAll();
      }, limits.idleMs);
      (entry.idleTimer as { unref?: () => void }).unref?.();
   }

   private closeEntry<S>(
      db: Database<S>,
      entry: Entry<S>,
      reason: CloseReason,
   ): void {
      clearTimeout(entry.idleTimer);
      entry.idleTimer = undefined;
      entry.group.driver.close(entry.session);
      db.open--;
      this.totalOpen--;
      entry.group.open--;
      recordSessionClosed(db.label, reason);
      this.retireIfUnused(db, entry.group);
      this.forget(db);
   }

   /** Drop a group no connection uses and no session is left in. */
   private retireIfUnused<S>(db: Database<S>, group: Group<S>): void {
      if (group.members > 0 || group.open > 0) return;
      if (db.groups.get(group.key) !== group) return;
      db.groups.delete(group.key);
      group.onRetired?.();
   }

   /** Whether `db` holds an idle session that could be closed to make room. */
   private idleCount<S>(db: Database<S>): number {
      let n = 0;
      for (const group of db.groups.values()) n += group.idle.length;
      return n;
   }

   private idleIn<S>(db: Database<S>): boolean {
      for (const group of db.groups.values()) {
         if (group.idle.length > 0) return true;
      }
      return false;
   }

   /** Close one idle session of `db` (another group's first), to make room. */
   private evictIdle<S>(db: Database<S>, prefer?: Group<S>): boolean {
      const groups = [...db.groups.values()].sort(
         (a, b) => Number(a === prefer) - Number(b === prefer),
      );
      for (const group of groups) {
         const entry = group.idle.shift();
         if (entry) {
            this.closeEntry(db, entry, "evicted");
            return true;
         }
      }
      return false;
   }

   /** Close one idle session of any database, `db`'s last, under the server-wide cap. */
   private evictIdleAnywhere<S>(db: Database<S>): boolean {
      const all = [...this.databases.values()] as Database<unknown>[];
      const self = db as unknown as Database<unknown>;
      for (const other of [...all.filter((d) => d !== self), self]) {
         if (this.evictIdle(other)) return true;
      }
      return false;
   }

   /** Close idle sessions over a lowered cap. */
   private closeOverCap<S>(db: Database<S>): void {
      while (db.open > this.effectiveCap(db) && this.evictIdle(db)) {
         // evictIdle closed one
      }
   }

   /** Drop a database no connection reaches and no session holds. */
   private forget<S>(db: Database<S>): void {
      if (
         db.members.size === 0 &&
         db.refusedAttaches.size === 0 &&
         db.open === 0 &&
         db.opening === 0 &&
         LANES.every((l) => db.queues[l].length === 0)
      ) {
         clearTimeout(db.tokenTimer);
         clearTimeout(db.breakerTimer);
         clearTimeout(db.loginsHeldTimer);
         if (this.databases.get(db.key) === db) this.databases.delete(db.key);
      }
   }
}

/** Each environment and connection of `members`, once, in a stable order. */
function connectionRefs(
   members: Iterable<{
      connectionName: string;
      spec: { environment?: string };
   }>,
): DatabaseConnectionRef[] {
   const byKey = new Map<string, DatabaseConnectionRef>();
   for (const m of members) {
      const environment = m.spec.environment;
      byKey.set(`${environment ?? ""}\u0000${m.connectionName}`, {
         ...(environment !== undefined ? { environment } : {}),
         connection: m.connectionName,
      });
   }
   return [...byKey.entries()]
      .sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0))
      .map(([, ref]) => ref);
}
