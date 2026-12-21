// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A Snowflake describe's session: one pooled session of the connection's
 * own, with Malloy's session settings (UTC, Sunday weeks, case-sensitive
 * quoted identifiers: `@malloydata/db-snowflake`'s executor sets them on
 * every session it hands out), every statement on that one session.
 *
 * Each statement goes to snowflake-sdk directly (`conn.execute`), not
 * through the executor's `_execute`, for what that path does not give:
 *
 *  - **One statement only.** Each carries `MULTI_STATEMENT_COUNT = 1` as a
 *    statement parameter, which wins over a session's or an account's
 *    setting: text that smuggles a second statement after a `;` is refused
 *    by Snowflake, never run.
 *  - **Describe only.** The driver's `describeOnly` compiles a statement
 *    and returns its result's row type without running it: the only way
 *    the caller's text reaches Snowflake.
 *  - **A backstop.** A statement cancelled at its time that does not
 *    confirm within {@link CANCEL_GRACE_MS} rejects anyway, so `pool.use`
 *    destroys its session.
 *  - **Its own time.** Each is cancelled at what remains of the describe's
 *    deadline, and none is issued once it has passed.
 *
 * A session the describe gave up on is destroyed at its deadline, never
 * released to the pool: it may still be running a statement.
 *
 * Reaches into the executor (`pool_`, `ensureSessionInitialized`), which
 * `@malloydata/db-snowflake` does not export; `snowflake_session.spec.ts`
 * pins their shapes on a real connection.
 */

import type { Connection } from "@malloydata/malloy";
import {
   type DescribeDeadline,
   DescribeTimeoutError,
} from "../../extracts/describe_timeout";

/**
 * One column of a result's row type, as snowflake-sdk reports it
 * (`Column.getType()`, `getPrecision()`, `getScale()`): `fixed`, `real`,
 * `text`, `timestamp_ntz`, `geography`, … For a timestamp or a time, the
 * scale is its fractional-second digits.
 */
export interface SnowflakeResultColumn {
   readonly name: string;
   readonly type: string;
   readonly precision?: number | null;
   readonly scale?: number | null;
}

/**
 * What one statement answered: its rows, keyed as Snowflake names its
 * columns, its query id, and, for a describe-only statement, its result's
 * row type.
 */
export interface SnowflakeStatementResult {
   readonly rows: Record<string, unknown>[];
   readonly queryId: string;
   readonly columns?: readonly SnowflakeResultColumn[];
}

/**
 * One session of a Snowflake connection. Each call runs `sql` as exactly
 * one statement (`MULTI_STATEMENT_COUNT = 1`, so text that smuggles a second
 * statement after a `;` is refused by Snowflake, never run), with `binds`,
 * cancelled after `timeoutMs`.
 */
export interface SnowflakeDescribeSession {
   query(
      sql: string,
      binds: readonly string[] | undefined,
      timeoutMs: number,
      /** Compile the statement and return its shape without running it (the driver's `describeOnly`). */
      describeOnly?: boolean,
   ): Promise<SnowflakeStatementResult>;
}

/** A column of a snowflake-sdk result's row type. */
interface SdkColumn {
   getName(): string;
   getType(): string;
   getPrecision(): number | null | undefined;
   getScale(): number | null | undefined;
}

/**
 * How long a cancelled statement may take to confirm before it is given up
 * on: then it rejects, so the pool destroys its session even when
 * Snowflake never answers the cancel.
 */
export const CANCEL_GRACE_MS = 2_000;

/** The part of a snowflake-sdk connection a describe uses. */
interface SdkConnection {
   execute(options: {
      sqlText: string;
      binds?: readonly string[];
      describeOnly?: boolean;
      parameters?: Record<string, unknown>;
      complete: (
         err: Error | undefined,
         stmt: {
            getQueryId(): string;
            getColumns?(): SdkColumn[] | undefined;
            cancel(cb?: () => void): void;
         },
         rows: Record<string, unknown>[] | undefined,
      ) => void;
   }): { cancel(cb?: () => void): void };
}

/** The part of `@malloydata/db-snowflake`'s executor a describe uses. */
export interface SnowflakeExecutorPart {
   pool_?: { use<T>(run: (conn: unknown) => Promise<T>): Promise<T> };
   ensureSessionInitialized?: (
      conn: unknown,
      options: undefined,
      timeoutMs: number,
   ) => Promise<void>;
}

/** The executor's pool and session setup, or why the connection has none. */
export function snowflakeExecutorOf(connection: Connection): {
   executor: SnowflakeExecutorPart;
   pool: NonNullable<SnowflakeExecutorPart["pool_"]>;
   init: NonNullable<SnowflakeExecutorPart["ensureSessionInitialized"]>;
} {
   const executor = (
      connection as unknown as { executor?: SnowflakeExecutorPart }
   ).executor;
   const pool = executor?.pool_;
   const init = executor?.ensureSessionInitialized;
   if (
      !executor ||
      !pool ||
      typeof pool.use !== "function" ||
      typeof init !== "function"
   ) {
      throw new Error("the connection holds no Snowflake session pool");
   }
   return { executor, pool, init };
}

/** Errors that ended a statement because its own time ran out. */
const timedOutStatements = new WeakSet<object>();

/** `sql` run on `conn` as exactly one statement, cancelled after `timeoutMs`. */
export function executeOne(
   conn: SdkConnection,
   sql: string,
   binds: readonly string[] | undefined,
   timeoutMs: number,
   describeOnly = false,
   graceMs = CANCEL_GRACE_MS,
): Promise<SnowflakeStatementResult> {
   return new Promise((resolve, reject) => {
      // The timer is set once execute returns; a statement that completed
      // before then (synchronously) needs none.
      const timer: {
         id?: ReturnType<typeof setTimeout>;
         backstop?: ReturnType<typeof setTimeout>;
         done?: true;
         cancelling?: true;
      } = {};
      const statement = conn.execute({
         sqlText: sql,
         ...(binds !== undefined ? { binds } : {}),
         ...(describeOnly ? { describeOnly: true } : {}),
         parameters: { MULTI_STATEMENT_COUNT: 1 },
         complete: (err, stmt, rows) => {
            if (timer.done) return;
            timer.done = true;
            clearTimeout(timer.id);
            clearTimeout(timer.backstop);
            if (err) {
               if (timer.cancelling && typeof err === "object") {
                  timedOutStatements.add(err);
               }
               reject(err);
               return;
            }
            const columns = describeOnly
               ? (stmt.getColumns?.() ?? []).map((c) => ({
                    name: c.getName(),
                    type: c.getType(),
                    precision: c.getPrecision(),
                    scale: c.getScale(),
                 }))
               : undefined;
            resolve({
               rows: rows ?? [],
               queryId: stmt.getQueryId(),
               ...(columns !== undefined ? { columns } : {}),
            });
         },
      });
      if (!timer.done) {
         timer.id = setTimeout(
            () => {
               timer.cancelling = true;
               statement.cancel();
               // A cancel Snowflake never confirms still ends the statement
               // here, so the session is destroyed rather than held.
               timer.backstop = setTimeout(() => {
                  if (timer.done) return;
                  timer.done = true;
                  reject(
                     new Error(
                        `the statement did not confirm its cancel within ${graceMs} ms`,
                     ),
                  );
               }, graceMs);
            },
            Math.max(1, timeoutMs),
         );
      }
   });
}

/**
 * `run` on one pooled session of `connection`'s own, within `deadline`.
 * The session's setup runs within it too. When the deadline passes, the
 * describe answers {@link DescribeTimeoutError} at once, and the work given
 * to `pool.use` rejects at the same moment, so the pool destroys the
 * session then, while its statement may still be in flight: a session the
 * describe gave up on is never handed out again. The statement's own cancel
 * (and its backstop) end the statement; the session does not wait on them.
 */
export async function withSnowflakeSession<T>(
   connection: Connection,
   deadline: DescribeDeadline,
   run: (session: SnowflakeDescribeSession) => Promise<T>,
): Promise<T> {
   const { executor, pool, init } = snowflakeExecutorOf(connection);
   return deadline.bound(
      "the describe",
      pool.use((conn) => deadline.bound("the describe", onSession(conn))),
   );

   async function onSession(conn: unknown): Promise<T> {
      await deadline.bound(
         "the session's setup",
         init.call(
            executor,
            conn,
            undefined,
            deadline.left("the session's setup"),
         ),
      );
      const result = await run({
         query: async (sql, binds, timeoutMs, describeOnly) => {
            // A statement given the whole of what the deadline had left is
            // cancelled at the deadline, and its cancel can reach here a
            // tick before the deadline's own timer does. Either way the
            // describe ran out of time, so it answers that, not the cancel.
            const wholeDeadline = timeoutMs >= deadline.remaining();
            try {
               return await executeOne(
                  conn as SdkConnection,
                  sql,
                  binds,
                  timeoutMs,
                  describeOnly,
               );
            } catch (err) {
               if (
                  wholeDeadline &&
                  typeof err === "object" &&
                  err !== null &&
                  timedOutStatements.has(err)
               ) {
                  throw new DescribeTimeoutError("the describe", deadline.ms);
               }
               throw err;
            }
         },
      });
      // A describe that finished only past its deadline throws too, so
      // the pool destroys the session rather than handing it out again.
      if (deadline.remaining() <= 0) {
         throw new DescribeTimeoutError("the describe", deadline.ms);
      }
      return result;
   }
}
