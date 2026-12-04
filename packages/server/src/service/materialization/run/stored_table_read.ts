// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A bind's read of its `storage=` tables, as their builds' sessions read
 * them, so each is held to the column contract its build recorded: on a
 * destination session of its own, read-only, the catalog as it is now.
 *
 * Never through the shared serve connection. Reading there right after a
 * build met a DuckLake attach made before the build's commit: `DESCRIBE
 * "lake"."<new table>"` failed with "Invalid Input Error: No snapshot found
 * in DuckLake", and the next `DESCRIBE` on that connection crashed Bun with a
 * segmentation fault (tests/component/materialization_storage_stacking
 * .component.spec.ts, its file-catalog fixture's serve connection, on the
 * first build's bind). A fresh read-only session sees the catalog as
 * committed and is closed with the read, so it never reaches that state.
 */

import { createHash } from "crypto";
import type { Connection } from "@malloydata/malloy";
import type { components } from "../../../api";
import { logger } from "../../../logger";
import { isTransientDatabaseError } from "../../../transient_database_errors";
import { errMessage } from "../../../utils";
import type { ObservedColumns } from "../domain/types";
import {
   BIND_READ_TIMEOUT_MS,
   CatalogReadTimeout,
   readDuckLakeCollations,
   readTableCollations,
   readTableColumns,
   withCollations,
} from "./database_column_read";
import {
   type IsolatedSessionConnection,
   isCatalogDestination,
   withDestinationSession,
} from "./materialization_build_session";
import { runAsInternalStatement } from "../../duckdb_lockdown";
import {
   destinationSchemaOf,
   storageTablePath,
} from "../domain/storage_table_path";
import type { ManifestEntry } from "../domain/types";

type ReadConnection = Pick<Connection, "runSQL" | "dialectName">;

type ApiConnection = components["schemas"]["Connection"];

/** Where a bind reads a `storage=` destination's tables from (the environment). */
export interface StoredTableSite {
   getStorageDestination(destinationName: string): ApiConnection;
   getEnvironmentPath(): string;
}

/**
 * {@link readStoredTables} for manifest entries, by their key: each
 * `storage=` entry's table at its path in its destination (its schema, if
 * the destination names one). An entry with no destination is not read.
 */
export function readStoredEntries(
   site: StoredTableSite,
   entries: Readonly<Record<string, ManifestEntry>>,
   /** A spec's shorter bounds. */
   bounds: {
      /** See {@link STORED_READ_BUDGET_MS}. */
      budgetMs?: number;
      /** Each statement's own bound (`BIND_READ_TIMEOUT_MS`). */
      statementTimeoutMs?: number;
      /** See {@link STILL_CLOSING_WARN_MS}. */
      stillClosingWarnMs?: number;
   } = {},
): Promise<Map<string, ObservedColumns>> {
   return readStoredTables(
      site,
      Object.entries(entries).flatMap(([key, entry]) => {
         const destinationName = entry.storageDestinationName;
         if (!destinationName) return [];
         let schema: string | undefined;
         try {
            schema = destinationSchemaOf(
               site.getStorageDestination(destinationName),
            );
         } catch {
            schema = undefined;
         }
         return [
            {
               key,
               destinationName,
               tablePath: storageTablePath(
                  destinationName,
                  entry.physicalTableName,
                  schema,
               ),
            },
         ];
      }),
      bounds.budgetMs ?? STORED_READ_BUDGET_MS,
      bounds.statementTimeoutMs,
      bounds.stillClosingWarnMs ?? STILL_CLOSING_WARN_MS,
   );
}

/**
 * How long one bind's read of its `storage=` tables may take, every
 * destination's together. Past it, a table not yet read is unread
 * (`timed_out`): its sources answer live, and the bind's retry reads it
 * again. Well under the minute a host gives a rebind request.
 */
export const STORED_READ_BUDGET_MS = 30_000;

/**
 * Each `storage=` table's columns and collations, read as its build's
 * session read them: on a destination session of its own (one per
 * destination, read-only), its `DESCRIBE` with no DuckLake rewrite, and its
 * collations. A table whose read fails, or whose destination does not open,
 * is unread, never judged.
 *
 * One destination's tables are read inside one read-only transaction, so
 * every read sees one snapshot of its catalog. Read one statement at a time
 * instead, each is a DuckLake transaction of its own, which fetches the
 * latest snapshot from the catalog database and, when a commit anywhere in
 * the catalog moved it, the whole catalog again: a bind over a catalog that
 * builds commit to took minutes. A statement that fails ends the
 * transaction (DuckDB refuses the rest of it), so the read rolls back and
 * pins a new one before the next.
 *
 * A DuckLake table's collations are not read from its definition
 * ({@link readDuckLakeCollations}); a DuckDB file destination's are.
 */
async function readStoredTables(
   site: StoredTableSite,
   tables: readonly {
      key: string;
      destinationName: string;
      tablePath: string;
   }[],
   budgetMs: number,
   statementTimeoutMs: number | undefined,
   stillClosingWarnMs: number,
): Promise<Map<string, ObservedColumns>> {
   const out = new Map<string, ObservedColumns>();
   const deadline = Date.now() + budgetMs;
   const byDestination = new Map<string, typeof tables>();
   for (const t of tables) {
      byDestination.set(t.destinationName, [
         ...(byDestination.get(t.destinationName) ?? []),
         t,
      ]);
   }
   for (const [destinationName, own] of byDestination) {
      if (Date.now() >= deadline) {
         for (const t of own) out.set(t.key, OUT_OF_TIME);
         continue;
      }
      let abandonKey: string;
      try {
         abandonKey = destinationKey(
            site.getEnvironmentPath(),
            destinationName,
            site.getStorageDestination(destinationName),
         );
      } catch {
         abandonKey = destinationKey(
            site.getEnvironmentPath(),
            destinationName,
            undefined,
         );
      }
      if (stillClosing.has(abandonKey)) {
         logger.info(
            "Not reading a storage destination's tables at this bind: an earlier read of it is still waiting on its catalog; they answer live, and the retry reads them",
            { destinationName, tableCount: own.length },
         );
         for (const t of own) out.set(t.key, STILL_CLOSING);
         continue;
      }
      // Read into a map of this destination's own, copied out only when the
      // read finishes in time: one that ends after the bound writes nothing.
      const read = new Map<string, ObservedColumns>();
      let session: IsolatedSessionConnection | undefined;
      const work = (async () => {
         const destinationConnection =
            site.getStorageDestination(destinationName);
         await withDestinationSession(
            {
               destinationName,
               destinationConnection,
               environmentPath: site.getEnvironmentPath(),
            },
            { purpose: "bind", readOnly: true },
            async (s) => {
               session = s;
               const reading = own.map((t) => ({
                  key: t.key,
                  connectionName: "d",
                  tableName: t.tablePath,
               }));
               // Each statement's own bound is the snapshot's to keep, from
               // when it is sent: a statement waits first for one that
               // outlived its bound to end. The readers are bounded only by
               // the deadline.
               const snapshot = await pinSnapshot(s, {
                  timeoutMs: statementTimeoutMs ?? BIND_READ_TIMEOUT_MS,
                  deadline,
               });
               const timeoutMs = budgetMs;
               try {
                  const open = async () => snapshot.connection;
                  const columns = await readTableColumns({
                     tables: reading,
                     connection: open,
                     asDescribed: true,
                     concurrency: 1,
                     deadline,
                     timeoutMs,
                  });
                  const collations = isCatalogDestination(destinationConnection)
                     ? await readDuckLakeCollations({
                          connection: snapshot.connection,
                          columns,
                          deadline,
                          timeoutMs,
                       })
                     : await readTableCollations({
                          tables: reading,
                          connection: open,
                          concurrency: 1,
                          deadline,
                          timeoutMs,
                       });
                  for (const [key, o] of withCollations(
                     reading,
                     columns,
                     collations,
                  )) {
                     read.set(key, o);
                  }
               } finally {
                  await snapshot.release();
               }
            },
         );
      })();
      let finished: boolean;
      try {
         finished = await beforeDeadline(work, deadline);
      } catch (err) {
         // A session the destination's catalog had no room for is transient,
         // as a column read's own failure is (readTableColumns).
         const transient = isTransientDatabaseError(err)
            ? { transient: true as const }
            : {};
         for (const t of own) {
            out.set(t.key, {
               unread: "connection_failed",
               detail: errMessage(err),
               ...transient,
            });
         }
         continue;
      }
      if (finished) {
         for (const [key, o] of read) out.set(key, o);
         continue;
      }
      // Out of time with a statement still running (a catalog that does not
      // answer): stop it at DuckDB's next poll, and let the session close
      // behind the bind, once the statement ends, rather than wait on it.
      // Until it has, a later read of this destination opens no session of
      // its own: an interrupt does not stop a catalog read blocked in
      // Postgres, so each would add a blocked catalog backend and a DuckDB
      // instance for as long as the catalog stalls.
      (session as IsolatedSessionConnection | undefined)?.interrupt();
      markStillClosing(abandonKey, destinationName, work, stillClosingWarnMs);
      for (const t of own) out.set(t.key, OUT_OF_TIME);
   }
   return out;
}

/**
 * The destinations, in this process, whose last read ran out of time with a
 * statement still running, by {@link destinationKey}: each until that read's
 * session has closed, with that close (which removes it).
 */
const stillClosing = new Map<string, Promise<void>>();

/**
 * Wait for every abandoned read's session to close, which clears its mark
 * and its timer: a spec's `afterEach`, so a read one spec abandons never
 * holds a destination the next reads (marks are per process, and a session
 * can take longer to close on some platforms than a spec waits).
 */
export async function settleAbandonedReadsForTests(): Promise<void> {
   while (stillClosing.size > 0) {
      await Promise.all([...stillClosing.values()]);
   }
}

/**
 * How long a destination may stay {@link stillClosing} before it is warned
 * of again: a catalog statement that never returns (a connection into a
 * network black hole) holds it until a restart or a change to the
 * destination's configuration.
 */
const STILL_CLOSING_WARN_MS = 5 * 60_000;

/**
 * Mark the destination `key` still closing until `work` (the abandoned
 * read) settles. Warned of when marked and again if still marked after
 * `warnMs`, by the destination's name, never its configuration.
 */
function markStillClosing(
   key: string,
   destinationName: string,
   work: Promise<void>,
   warnMs: number,
): void {
   logger.warn(
      "A bind's read of a storage destination ran out of time with a catalog statement still running; until it ends, binds read none of this destination's tables, which answer live",
      { destinationName },
   );
   const since = Date.now();
   const timer = setTimeout(() => {
      if (!stillClosing.has(key)) return;
      logger.warn(
         "A storage destination's abandoned read is still waiting on its catalog; binds still read none of its tables. A restart, or a change to the destination's configuration, clears it",
         { destinationName, waitingMs: Date.now() - since },
      );
   }, warnMs);
   (timer as { unref?: () => void }).unref?.();
   // Set before the close is chained, so a read that has already settled
   // still clears its mark, on the next turn.
   stillClosing.set(
      key,
      work
         .catch(() => undefined)
         .finally(() => {
            clearTimeout(timer);
            stillClosing.delete(key);
         }),
   );
}

/**
 * A destination as a read reaches it: its environment, its name, and a
 * digest of its configuration, so a destination moved to another catalog
 * under the same name is another destination.
 */
function destinationKey(
   environmentPath: string,
   destinationName: string,
   config: unknown,
): string {
   return createHash("sha256")
      .update(
         JSON.stringify([environmentPath, destinationName, config ?? null]),
      )
      .digest("hex");
}

/** A table not read because an earlier read of its destination is still closing. */
const STILL_CLOSING: ObservedColumns = {
   unread: "timed_out",
   detail:
      "an earlier read of its destination is still waiting on the catalog; no new session is opened until it ends",
};

/** A table the read's overall bound ran out before it read. */
const OUT_OF_TIME: ObservedColumns = {
   unread: "timed_out",
   detail: "the bind's read of its tables ran out of time",
};

/** Whether `work` settles before `deadline` (epoch ms); rethrows its failure. */
async function beforeDeadline(
   work: Promise<void>,
   deadline: number,
): Promise<boolean> {
   let timer: ReturnType<typeof setTimeout> | undefined;
   try {
      return await Promise.race([
         work.then(() => true),
         new Promise<boolean>((resolve) => {
            timer = setTimeout(
               () => resolve(false),
               Math.max(0, deadline - Date.now()),
            );
         }),
      ]);
   } finally {
      clearTimeout(timer);
   }
}

const BEGIN_READ_ONLY = "BEGIN TRANSACTION READ ONLY";

/**
 * Open one read-only transaction on `session`, so the statements sent
 * through `connection` read one snapshot, one at a time, each bounded by
 * `timeoutMs` and by what is left before `deadline`.
 *
 * - A statement that fails rolls the transaction back and opens another, so
 *   the next statement runs (on a snapshot of its own).
 * - A statement that outlives its bound is interrupted, and answers
 *   {@link CatalogReadTimeout}. The next statement waits until it has
 *   ended, then for the rollback and the new transaction, so a statement
 *   that fails after its bound never ends the transaction a later read
 *   runs in.
 * - A transaction that does not open leaves each statement in a
 *   transaction of its own, as before.
 *
 * `release` ends the transaction.
 */
async function pinSnapshot(
   session: IsolatedSessionConnection,
   bounds: { timeoutMs: number; deadline: number },
): Promise<{
   connection: ReadConnection;
   release(): Promise<void>;
}> {
   const own = (sql: string) =>
      runAsInternalStatement(sql, () => session.runSQL(sql));
   let open = false;
   const begin = async () => {
      try {
         await own(BEGIN_READ_ONLY);
         open = true;
      } catch {
         open = false;
      }
   };
   const end = async (sql: "COMMIT" | "ROLLBACK") => {
      if (!open) return;
      open = false;
      try {
         await own(sql);
      } catch {
         // The session rolls back whatever is left open when it closes.
      }
   };
   const repin = async () => {
      if (open) {
         await end("ROLLBACK");
         await begin();
      }
   };
   /** Settles once the last statement and any re-pin after it are done. */
   let settled: Promise<unknown> = Promise.resolve();
   await begin();
   return {
      connection: {
         dialectName: session.dialectName,
         runSQL: async (sql, options) => {
            await settled;
            const left = bounds.deadline - Date.now();
            const ms = Math.min(bounds.timeoutMs, Math.max(0, left));
            if (ms <= 0) throw new CatalogReadTimeout(0);
            const running = session.runSQL(sql, options);
            let timer: ReturnType<typeof setTimeout> | undefined;
            const outcome = await Promise.race([
               running.then(
                  (result) => ({ result }),
                  (error: unknown) => ({ error }),
               ),
               new Promise<"timed_out">((resolve) => {
                  timer = setTimeout(() => resolve("timed_out"), ms);
               }),
            ]);
            clearTimeout(timer);
            if (outcome === "timed_out") {
               session.interrupt();
               settled = running.then(repin, repin);
               throw new CatalogReadTimeout(ms);
            }
            if ("error" in outcome) {
               settled = repin();
               await settled;
               throw outcome.error;
            }
            return outcome.result;
         },
      },
      release: async () => {
         await settled;
         await end("COMMIT");
      },
   };
}
