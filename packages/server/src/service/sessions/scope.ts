// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What a statement is for, carried through the async call chain to the
 * session broker (`broker.ts`) without threading it through every driver
 * call: its lane, the path that sent it (for `application_name`), the signal
 * that cancels it, and whether the caller already holds a session.
 */

import { AsyncLocalStorage } from "node:async_hooks";

/**
 * The kind of work a statement does (docs/database-sessions.md §4): `query`,
 * a user's query, lent from its connection's `query` pool; `build`, a
 * materialization or extract build, lent from its `build` pool; `metadata`,
 * a catalog read (a schema, catalog or collation read, or a connection
 * test), which the connection's facade routes to its catalog connection and
 * never to the user connection's pools.
 */
export type Lane = "query" | "metadata" | "build";

/** Every lane. */
export const LANES: readonly Lane[] = ["query", "metadata", "build"];

/** A reservation a build holds: its size, and its own statements running under it now. */
export interface ReservationGrant {
   k: number;
   active: number;
}

export interface SessionScope {
   lane?: Lane;
   /** What sent the statement, as `application_name` names it: `collation`, `upstream`. */
   path?: string;
   /** Aborted: a statement waiting for a session stops waiting, and one running is cancelled on the database. */
   signal?: AbortSignal;
   /**
    * A wait-only abort, a build's run signal: aborted, a statement of this
    * scope still queued for a session gives up its wait, failing with the
    * signal's reason. Unlike {@link signal}, it never cancels a statement
    * already lent a session, and a statement that asks after the abort
    * waits as before, so a stopped build's cleanup still gets its session.
    */
   waitSignal?: AbortSignal;
   /**
    * Set while the caller holds a lease: a holder never waits for a second
    * one. A flag object for a lease held past the call that took it (a row
    * stream), cleared as the lease comes back.
    */
   holding?: boolean | { active: boolean };
   /**
    * A build's reservations, by connection: the `build`-pool slots its
    * DuckDB attaches hold. The build's own statements on such a connection
    * run in the slot its attach held for them, so the build never waits
    * behind its own attach (docs/database-sessions.md §6).
    */
   reservations?: Map<string, ReservationGrant>;
   /**
    * The environment a build runs in: its DuckDB attach reserves from the
    * `build` pool of the connection of that name in this environment.
    */
   environment?: string;
   /**
    * The query lane's `statement_timeout` for this scope's statements, in
    * place of `sessions.queryStatementTimeoutMs`: a request that asked for
    * its own timeout.
    */
   statementTimeoutMs?: number;
   /** Set by the broker while a statement of this scope waits for a session. */
   observer?: { waitingForSession: boolean };
   /**
    * A load's, a publish's or a bind's own deadline, as `performance.now()`
    * reads it: a statement of this scope waits for a session until then,
    * in place of `sessions.waitMs` (docs/database-sessions.md §4), so a
    * catalog read that waits behind other catalog reads fails at its
    * caller's deadline, never at the interactive wait. A function is read
    * as each statement asks: a load's deadline is set only once it starts.
    */
   waitUntil?: number | (() => number | undefined);
   /**
    * A build's: told, and awaited, as each Postgres session is lent to one
    * of its statements, before the statement is sent, which backend will run
    * it, so a boot after a crash can cancel a statement a dead process left
    * running ({@link BuildBackend}). A throw fails the statement unsent.
    */
   onBuildSession?: (backend: BuildBackend) => Promise<void>;
}

/** A Postgres backend a build's statement runs on, as `pg_stat_activity` names it. */
export interface BuildBackend {
   pid: number;
   /** `backend_start` as text: with `pid`, what names this backend and no later one. */
   backendStart: string;
   applicationName: string;
}

const scopes = new AsyncLocalStorage<SessionScope>();

/** The scope the current call runs in, if any. */
export function currentSessionScope(): SessionScope | undefined {
   return scopes.getStore();
}

/** Whether `scope` is one in which a lease is held now. */
export function isHolding(scope: SessionScope | undefined): boolean {
   const holding = scope?.holding;
   return holding === true || (typeof holding === "object" && holding.active);
}

/**
 * Lay `patch` over the current scope for the rest of the caller's own
 * execution, not only a callback: for a lease a caller holds after the call
 * that lent it returns (a row stream). Call it synchronously, before that
 * call's first await, so the caller's continuation carries it.
 */
export function enterSessionScope(patch: SessionScope): void {
   scopes.enterWith({ ...scopes.getStore(), ...patch });
}

/** `fn` with `patch` laid over the current scope. */
export function withSessionScope<T>(
   patch: SessionScope,
   fn: () => Promise<T>,
): Promise<T> {
   return scopes.run({ ...scopes.getStore(), ...patch }, fn);
}

/** `fn` with `signal`, and the scope's own if any, cancelling its statement on the database; the build scope carries none so its cleanup still gets a session. */
export function withCancelSignal<T>(
   signal: AbortSignal | undefined,
   fn: () => Promise<T>,
): Promise<T> {
   if (!signal) return fn();
   const outer = scopes.getStore()?.signal;
   return withSessionScope(
      { signal: outer ? AbortSignal.any([outer, signal]) : signal },
      fn,
   );
}

/** `fn` with its statements in `lane`, sent by `path`. */
export function withSessionLane<T>(
   lane: Lane,
   path: string,
   fn: () => Promise<T>,
): Promise<T> {
   return withSessionScope({ lane, path }, fn);
}

/**
 * `fn` with its statements in the `metadata` lane, a catalog read, sent by
 * the caller's path when it already reads in that lane, else by `path`: a
 * brokered connection runs them on its catalog connection, never in its own
 * `query` or `build` pool.
 */
export function inMetadataLane<T>(
   path: string,
   fn: () => Promise<T>,
): Promise<T> {
   const scope = scopes.getStore();
   return withSessionLane(
      "metadata",
      scope?.lane === "metadata" && scope.path ? scope.path : path,
      fn,
   );
}

/**
 * How long past a caller's own deadline its wait for a session may run, so
 * the caller's deadline (which aborts the wait) answers first, as its own
 * timeout, rather than the broker's.
 */
export const WAIT_DEADLINE_GRACE_MS = 1_000;

/**
 * `fn` with its statements waiting for a session until `ms` from now, its
 * caller's own deadline, in place of `sessions.waitMs`; an earlier deadline
 * the scope already carries wins. A caller that also bounds itself at `ms`
 * (withStatementDeadline) passes `grace` so its own timeout answers first.
 */
export function withSessionWaitDeadline<T>(
   ms: number,
   fn: () => Promise<T>,
   grace = 0,
): Promise<T> {
   const until = performance.now() + ms + grace;
   const outer = waitDeadlineOf(scopes.getStore());
   return withSessionScope(
      { waitUntil: outer !== undefined ? Math.min(outer, until) : until },
      fn,
   );
}

/** The instant `scope`'s statements wait for a session until, if it sets one. */
export function waitDeadlineOf(
   scope: SessionScope | undefined,
): number | undefined {
   const until = scope?.waitUntil;
   return typeof until === "function" ? until() : until;
}

/** `fn`, synchronously, with `patch` laid over the current scope. */
export function withSessionScopeSync<T>(patch: SessionScope, fn: () => T): T {
   return scopes.run({ ...scopes.getStore(), ...patch }, fn);
}

/**
 * `op` bounded by `ms`: at the deadline its scope's signal aborts, which makes
 * the session broker cancel a statement it is running on the database (and
 * destroy that session) or stop a wait for a session, and the returned
 * promise rejects with `timeout`, told whether the statement was still
 * waiting for a session then. A driver the broker does not hold (DuckDB,
 * BigQuery) only stops being waited on, as before.
 */
export async function withStatementDeadline<T>(
   ms: number,
   op: () => Promise<T>,
   timeout: (waitingForSession: boolean) => Error,
): Promise<T> {
   const controller = new AbortController();
   const outer = scopes.getStore()?.signal;
   const onOuter = () => controller.abort(outer?.reason);
   if (outer?.aborted) onOuter();
   else outer?.addEventListener("abort", onOuter, { once: true });
   const observer = { waitingForSession: false };
   let timer: ReturnType<typeof setTimeout> | undefined;
   try {
      return await Promise.race([
         withSessionScope({ signal: controller.signal, observer }, op),
         new Promise<never>((_, reject) => {
            timer = setTimeout(() => {
               const error = timeout(observer.waitingForSession);
               reject(error);
               controller.abort(error);
            }, ms);
         }),
      ]);
   } finally {
      clearTimeout(timer);
      outer?.removeEventListener("abort", onOuter);
   }
}
