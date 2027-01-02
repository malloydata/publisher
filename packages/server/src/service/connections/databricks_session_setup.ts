// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { DatabricksConnection } from "@malloydata/db-databricks";
import { AsyncLocalStorage } from "async_hooks";
import { ConnectionError, databaseAccessFailure } from "../../errors";

/** What of the connector's private state its session's setup uses. */
type SessionHolder = {
   session?: { close(): Promise<unknown> };
   client?: { close(): Promise<unknown> };
   connectPromise?: Promise<void>;
   doConnect(): Promise<void>;
   ensureConnected(): Promise<void>;
   runRawSQL(sql: string, abortSignal?: AbortSignal): Promise<unknown>;
   close(): Promise<void>;
};

/** A session's open and setup: one for every statement that waits on it. */
type Opening = { ready: Promise<void>; settled: boolean };

/** The connection whose setup the current async chain runs. */
const settingUp = new AsyncLocalStorage<SessionHolder>();

/** Closes what `holder` has open and forgets it, without waiting on the database. */
function discardSession(holder: SessionHolder): void {
   const { session, client } = holder;
   holder.session = undefined;
   holder.client = undefined;
   holder.connectPromise = undefined;
   void (async () => {
      await session?.close().catch(() => undefined);
      await client?.close().catch(() => undefined);
   })();
}

/** `ready`, or the connector's own refusal once `signal` aborts. */
async function readyOrAborted(
   ready: Promise<void>,
   signal: AbortSignal | undefined,
): Promise<void> {
   if (!signal) return ready;
   let onAbort: (() => void) | undefined;
   const aborted = new Promise<never>((_resolve, reject) => {
      onAbort = () =>
         reject(new Error("Databricks query was aborted before it started."));
      if (signal.aborted) onAbort();
      else signal.addEventListener("abort", onAbort, { once: true });
   });
   try {
      await Promise.race([ready, aborted]);
   } finally {
      if (onAbort) signal.removeEventListener("abort", onAbort);
   }
}

/**
 * Makes a Databricks connection's session fail closed: no statement runs on it
 * until its setup (UTC, the default catalog and schema, then `setupSQL`) has
 * finished, and a session whose setup failed is closed and forgotten.
 *
 * The connector stores the session before it runs the setup and lets every
 * statement through that finds one, so without this a statement that arrives
 * during the setup, or any after it failed, runs without the rest of it. Here
 * every statement waits on the one open and setup. When that fails, each of
 * them fails with its error, and the next statement opens a new session, which
 * runs the whole setup.
 *
 * A failure to open or set up a session is the connection's, so `runRawSQL`
 * answers it as a {@link ConnectionError}, never as the statement's own.
 */
function holdStatementsUntilSetUp(connector: { prototype: object }): void {
   // MALLOY-GAP(unfiled): a DatabricksConnection that runs no statement before its session's setup has finished, in place of wrapping its private ensureConnected, doConnect and runRawSQL
   const prototype = connector.prototype as SessionHolder;
   const { runRawSQL, close } = prototype;
   const openings = new WeakMap<SessionHolder, Opening>();
   // A setup that was running when its connection was closed. It reads the
   // connector's session at each statement, so the next open waits it out.
   const leftBehind = new WeakMap<SessionHolder, Promise<void>>();

   const open = (holder: SessionHolder): Opening => {
      const opening: Opening = { settled: false, ready: Promise.resolve() };
      const closed = () => openings.get(holder) !== opening;
      opening.ready = (async () => {
         // Also lets the caller record this opening first.
         await leftBehind.get(holder)?.catch(() => undefined);
         try {
            if (!closed()) {
               await settingUp.run(holder, () => holder.doConnect());
            }
            if (closed()) throw new Error("closed");
         } catch (error) {
            const wasClosed = closed();
            if (!wasClosed) openings.delete(holder);
            discardSession(holder);
            throw wasClosed
               ? new Error(
                    "The connection was closed before its session was set up.",
                 )
               : error;
         } finally {
            opening.settled = true;
         }
      })();
      // Every statement waiting on it may have been aborted.
      opening.ready.catch(() => undefined);
      return opening;
   };

   prototype.ensureConnected = function (this: SessionHolder) {
      if (settingUp.getStore() === this) return Promise.resolve();
      let opening = openings.get(this);
      if (!opening) {
         opening = open(this);
         openings.set(this, opening);
      }
      return opening.ready;
   };

   prototype.runRawSQL = async function (this: SessionHolder, sql, signal) {
      try {
         await readyOrAborted(this.ensureConnected(), signal);
      } catch (error) {
         // In the connector's own words for a statement that failed.
         const failure = new Error(
            `Databricks SQL error: ${error instanceof Error ? error.message : String(error)}`,
            { cause: error },
         );
         if (signal?.aborted) throw failure;
         if (error instanceof ConnectionError) throw error;
         throw (
            databaseAccessFailure(error) ??
            Object.assign(new ConnectionError(failure.message), {
               cause: error,
            })
         );
      }
      return runRawSQL.call(this, sql, signal);
   };

   prototype.close = async function (this: SessionHolder) {
      const opening = openings.get(this);
      openings.delete(this);
      if (!opening || opening.settled) return close.call(this);
      leftBehind.set(this, opening.ready);
      discardSession(this);
   };
}

holdStatementsUntilSetUp(DatabricksConnection);
