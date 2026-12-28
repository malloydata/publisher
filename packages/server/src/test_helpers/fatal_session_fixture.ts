// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Run as a child process by materialization_build_session.spec.ts and
 * loads.integration.spec.ts: a case that would abort the whole process (exit
 * 134, as DuckDB 1.5 did closing a dead DuckLake instance) if a close went
 * wrong, so it cannot run in the test process. Prints one `RESULT <json>` line and exits 0.
 *
 * - no argument: a fatal DuckDB error inside a DuckLake transaction on a local
 *   catalog. The trigger is duckdb#27726 (open on 2.0.1): with the
 *   `projection_pullup` optimizer off, a join whose condition is a correlated
 *   subquery raises an INTERNAL error the first time it runs.
 * - `postgres fatal <table>` | `postgres dead <table>`: the same on a table
 *   (named in full) of a Postgres-catalog DuckLake `lake`, or a session
 *   disposed with its transaction open after its metadata connection died. The
 *   conninfo is in the environment, out of `ps`.
 * - `serving duckdb|lake [txn] [rounds]`: a real invalidation of a serving
 *   instance, built through the environment path (the parent sets
 *   PUBLISHER_ALLOW_DUCKDB_SETUP_SQL in the child's environment, since a child
 *   ignores in-process settings overrides). Each round fires the fatal error,
 *   looks the connection up again and reads the committed rows; `txn` fires it
 *   inside BEGIN…COMMIT (on `duckdb`, after an uncommitted write).
 * - `memlake`: the same, five times, on in-memory instances that each attached
 *   a DuckLake: each dead instance is closed, a new wrapper on the last one's
 *   config opens, and another catalog opens fresh. Each instance holds a
 *   ~64 MB table (about 50 MiB of buffer pool, compressed) under a 512MB
 *   memory_limit, and each round records the buffer before the death and the
 *   process's RSS and threads after it, against a baseline; `after` is both
 *   once every instance is closed and collected.
 * - `sibling`: the same on a plain file while a sibling wrapper on its instance
 *   runs a statement that would take minutes, which the death interrupts
 *   before it disconnects the sibling's handle; a third wrapper leaves a stream
 *   on a row, which the death returns so the instance still closes.
 * - `cut-stream`: the same on a plain file after two streams were read short (a
 *   row cap, a reader that stopped): the file's replacement opens with no
 *   handle of this process still on it.
 * - `catalog-sibling`: the same on an in-memory instance that attached a
 *   DuckLake, with a second wrapper leaving a stream on a row: the death
 *   returns it, its next pull is refused, the instance closes, and a full GC
 *   after the wrappers close must not abort the process.
 * - `store [txn]`: the same invalidation on the publisher.db store; `txn` fires it
 *   inside `transaction()`, after an uncommitted write.
 * - `invalidated-text [txn]`: the trigger on a bare instance (with `txn`,
 *   inside BEGIN), and what the next statement on it answers.
 * - `probe-connect [txn]`: the same, then a fresh native connection to the
 *   invalidated instance: what its connect and its `SELECT 1` answer, and that
 *   the process survives to print.
 * - `survives`: the trigger on a wrapper opened with invalidation off, which
 *   DuckDB survives: the error answers as itself, nothing is abandoned, and
 *   the next query returns 42.
 *
 * Both new modes work under FATAL_FIXTURE_DIR, which the parent removes once
 * the child has exited: Windows holds DuckDB's files past a close, and an
 * abandoned instance holds them by design.
 */
import { DuckDBInstance } from "@duckdb/node-api";
import { DuckDBConnection as MalloyDuckDBConnection } from "@malloydata/db-duckdb";
import {
   existsSync,
   mkdirSync,
   mkdtempSync,
   readdirSync,
   readlinkSync,
   rmSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import {
   attachDuckLakeReadWrite,
   buildEnvironmentMalloyConfig,
} from "../service/connections/connection";
import {
   abandonedDuckDBInstanceCount,
   deadInstanceClosed,
   isInvalidatedDuckDBConnection,
} from "../service/duckdb/duckdb_hard_close";
import {
   heldDownConnections,
   withDuckDBIsolationScope,
} from "../service/duckdb/duckdb_instance_sharing";
import { isStoreUnrecoverable } from "../liveness";
import { threadCount } from "./thread_count";
import { runAsInternalStatement } from "../service/duckdb/duckdb_lockdown";
import {
   createIsolatedBuildSession,
   inTransaction,
   type IsolatedSessionConnection,
   withIsolatedSession,
} from "../service/materialization/run/materialization_build_session";
import { DuckDBConnection as StoreConnection } from "../storage/duckdb/DuckDBConnection";

async function count(
   session: IsolatedSessionConnection,
   table: string,
): Promise<number> {
   const { rows } = await session.runSQL(`SELECT count(*) AS n FROM ${table}`);
   return Number((rows[0] as { n: unknown }).n);
}

/** An error's first line: DuckDB's INTERNAL errors carry a native stack trace. */
const message = (e: unknown): string =>
   (e instanceof Error ? e.message : String(e)).split("\n")[0];

/** What a later statement on the session answers, and whether its cause is the fatal error. */
async function refusal(session: IsolatedSessionConnection) {
   const error = await session.runSQL("SELECT 1").then(
      () => undefined,
      (e) => e as Error,
   );
   return {
      message: error ? message(error) : null,
      causeIsInternal:
         error?.cause instanceof Error &&
         error.cause.message.includes("INTERNAL Error"),
   };
}

async function local() {
   const dir = mkdtempSync(join(tmpdir(), "fatal-session-"));
   const data = join(dir, "data");
   mkdirSync(data);

   async function attach(session: IsolatedSessionConnection): Promise<void> {
      await session.runSQL("INSTALL ducklake");
      await session.runSQL("LOAD ducklake");
      await session.runSQL(
         `ATTACH 'ducklake:${join(dir, "catalog.ducklake")}' AS lake ` +
            `(DATA_PATH '${data}/', DATA_INLINING_ROW_LIMIT 0)`,
      );
   }

   async function scenario(swallow: boolean) {
      const out: Record<string, unknown> = {};
      await withIsolatedSession("fatal_fixture", async (session) => {
         await attach(session);
         await session.runSQL("CREATE TABLE IF NOT EXISTS lake.t(id INTEGER)");
         if ((await count(session, "lake.t")) === 0) {
            await session.runSQL("INSERT INTO lake.t VALUES (1), (2), (3)");
            for (const sql of triggerTableSQL("lake.trig")) {
               await session.runSQL(sql);
            }
         }
         await session.runSQL(TRIGGER_OPTIMIZERS);
         const body = async () => {
            await session.runSQL("INSERT INTO lake.t VALUES (99)");
            await session.runSQL("SELECT * FROM lake.t");
            try {
               await session.runSQL(triggerOn("lake.trig"));
            } catch (e) {
               out.triggerError = message(e);
               if (!swallow) throw e;
            }
            if (swallow) {
               try {
                  await session.runSQL("INSERT INTO lake.t VALUES (100)");
                  out.insertAfterFatal = "ran";
               } catch (e) {
                  out.insertAfterFatal = message(e);
               }
            }
         };
         try {
            await inTransaction(session, "lake.t", body);
            out.transaction = "committed";
         } catch (e) {
            out.transaction = message(e);
         }
         out.later = await refusal(session);
      });
      out.disposed = true;
      // Whether the catalog file kept its write-ahead log instead of checkpointing on close.
      out.walKept = existsSync(join(dir, "catalog.ducklake.wal"));
      return out;
   }

   try {
      const propagated = await scenario(false);
      const swallowed = await scenario(true);
      const unchanged = await withIsolatedSession(
         "fatal_fixture",
         async (s) => {
            await attach(s);
            return count(s, "lake.t");
         },
      );
      return { propagated, swallowed, unchanged };
   } finally {
      rmSync(dir, { recursive: true, force: true });
   }
}

/** A write session on the Postgres catalog `lake`, whose table the parent made. */
async function attachPostgres() {
   const connectionString = process.env.FATAL_FIXTURE_CONNINFO;
   if (!connectionString) throw new Error("FATAL_FIXTURE_CONNINFO is not set");
   const made = createIsolatedBuildSession("fatal_fixture_pg");
   try {
      await attachDuckLakeReadWrite(made.session, "lake", {
         catalog: {
            postgresConnection: { connectionString },
            metadataSchema: "lake",
         },
      } as Parameters<typeof attachDuckLakeReadWrite>[2]);
   } catch (error) {
      await made.dispose();
      throw error;
   }
   return made;
}

async function postgresFatal(table: string) {
   const { session, dispose } = await attachPostgres();
   const out: Record<string, unknown> = {};
   try {
      // Beside the parent's table, in its catalog, so the dying statement reads the lake.
      const trigger = `${table}_trigger`;
      for (const sql of triggerTableSQL(trigger)) await session.runSQL(sql);
      await session.runSQL(TRIGGER_OPTIMIZERS);
      try {
         await inTransaction(session, table, async () => {
            await session.runSQL(`INSERT INTO ${table} VALUES (99, 'x')`);
            await session.runSQL(`SELECT * FROM ${table}`);
            await session.runSQL(triggerOn(trigger));
         });
         out.transaction = "committed";
      } catch (e) {
         out.transaction = message(e);
      }
   } finally {
      await dispose();
   }
   return out;
}

/** Leaves a transaction open, tells the parent, and disposes once it has killed the backends. */
async function postgresDead(table: string) {
   const { session, dispose } = await attachPostgres();
   await session.runSQL("BEGIN TRANSACTION");
   await session.runSQL(`INSERT INTO ${table} VALUES (99, 'x')`);
   console.log("OPEN");
   await new Promise<void>((resolve) =>
      process.stdin.once("data", () => resolve()),
   );
   await dispose();
   return { disposed: true };
}

/** A path as DuckDB SQL reads it on every platform. */
const sqlPath = (p: string): string => p.replace(/\\/g, "/");

type ServingKind = "duckdb" | "lake";

/**
 * The fatal trigger, duckdb#27726 (open on DuckDB 2.0.1): with this optimizer
 * off, {@link triggerOn} raises "INTERNAL Error: Vector::Reference used on
 * vector of different type" on its first run, and DuckDB invalidates the
 * instance. A locked instance refuses the SET, so a serving connection takes
 * it in its setupSQL. The sharing spec's "the trigger still raises" case is
 * the canary for an upstream fix.
 */
const TRIGGER_OPTIMIZERS = "SET disabled_optimizers = 'projection_pullup'";

/** The statements that make the trigger's table `t`, one row of the column types it needs. */
const triggerTableSQL = (t: string): string[] => [
   `CREATE TABLE IF NOT EXISTS ${t}(a INTEGER, b DOUBLE)`,
   `INSERT INTO ${t} VALUES (1, 2)`,
];

/** The trigger's statement over table `t`. */
const triggerOn = (t: string): string =>
   `SELECT y.a FROM ${t} x CROSS JOIN ${t} y FULL JOIN ${t} z ON (SELECT x.b + y.b + z.b) > 0`;

/** The trigger over the serving kind's table: in the DuckLake, or in the connection's own database. */
const triggerSQL = (kind: ServingKind): string =>
   triggerOn(kind === "lake" ? "lake.trig" : "trig");

/** The committed rows: in the DuckLake, or in the connection's own file database. */
const rowsSQL = (kind: ServingKind): string =>
   kind === "lake"
      ? "SELECT id FROM lake.t ORDER BY id"
      : "SELECT id FROM kept ORDER BY id";

/**
 * Run the trigger. Null when it does not raise (DuckDB fixed it), which the
 * parent's assertions report, rather than a child that exits 1.
 */
async function fire(
   connection: MalloyDuckDBConnection,
   sql: string,
   txn: boolean,
   write: string,
): Promise<Error | null> {
   // Publisher's own BEGIN…COMMIT script, as database_build_strategy.ts runs a swap.
   const script = `BEGIN TRANSACTION; ${write}${sql}; COMMIT`;
   try {
      await (txn
         ? runAsInternalStatement(script, () => connection.runSQL(script))
         : connection.runSQL(sql));
   } catch (error) {
      return error as Error;
   }
   return null;
}

/** A directory under the parent's FATAL_FIXTURE_DIR, which the parent removes. */
const scratchDir = (prefix: string): string =>
   mkdtempSync(join(process.env.FATAL_FIXTURE_DIR ?? tmpdir(), prefix));

/** The setupSQL that attaches a local DuckLake under `dir` and arms the trigger. */
async function lakeSetupSQL(dir: string, data: string): Promise<string> {
   // A locked instance cannot fetch the extension Publisher then preloads.
   const installer = await DuckDBInstance.create(":memory:");
   await installer.connect().then((c) => c.run("INSTALL ducklake"));
   installer.closeSync();
   return (
      `ATTACH 'ducklake:${sqlPath(join(dir, "catalog.ducklake"))}' AS lake ` +
      `(DATA_PATH '${sqlPath(data)}/', DATA_INLINING_ROW_LIMIT 0); ` +
      TRIGGER_OPTIMIZERS
   );
}

/** An environment with one `duckdb` connection `c` whose setupSQL arms the trigger, and the data it reads. */
async function servingEnvironment(kind: ServingKind) {
   const dir = scratchDir("serving-");
   const data = join(dir, "data");
   mkdirSync(data);
   const setupSQL =
      kind === "lake" ? await lakeSetupSQL(dir, data) : TRIGGER_OPTIMIZERS;
   const environment = buildEnvironmentMalloyConfig(
      [{ name: "c", type: "duckdb", duckdbConnection: { setupSQL } }],
      dir,
   );
   const lookup = () =>
      environment.malloyConfig.connections.lookupConnection(
         "c",
      ) as Promise<MalloyDuckDBConnection>;
   const first = await lookup();
   await first.runSQL("SELECT 1");
   // Past the caller gate, which refuses DDL on a configured instance.
   const raw = (sql: string) =>
      (
         first as unknown as { runRawSQL(sql: string): Promise<unknown> }
      ).runRawSQL(sql);
   const table = kind === "lake" ? "lake.t" : "kept";
   await raw(`CREATE TABLE IF NOT EXISTS ${table}(id INTEGER)`);
   await raw(`INSERT INTO ${table} VALUES (1), (2), (3)`);
   for (const sql of triggerTableSQL(kind === "lake" ? "lake.trig" : "trig")) {
      await raw(sql);
   }
   return { environment, lookup, first };
}

/** What is lost right now, as the specs read it: `process` once the store is, else `connection` while the sharing module holds any connection down, else null. */
function faultNow(): "process" | "connection" | null {
   if (isStoreUnrecoverable()) return "process";
   return heldDownConnections().length > 0 ? "connection" : null;
}

/** The ids the committed data holds, read on `connection`. */
async function committedIds(
   connection: MalloyDuckDBConnection,
   kind: ServingKind,
): Promise<number[]> {
   const { rows } = await connection.runSQL(rowsSQL(kind));
   return rows.map((row) => Number((row as { id: unknown }).id));
}

/**
 * A real invalidation of a serving instance, `rounds` times over. Each round
 * looks the connection up again and reads the committed rows, or reports the
 * refusal when it cannot. With `txn` the fatal error lands inside a
 * transaction, which a plain file recovers from as without one. An instance
 * that is abandoned (its native state unknown) keeps its file held, so a
 * later round is then a connection of its own.
 */
async function serving(kind: ServingKind, txn: boolean, rounds: number) {
   const out: Record<string, unknown>[] = [];
   let current = await servingEnvironment(kind);
   const environments = [current.environment];
   let connection = current.first;
   // An uncommitted write, which a recovered round must have lost.
   const write = kind === "duckdb" ? "INSERT INTO kept VALUES (9); " : "";
   for (let round = 0; round < rounds; round++) {
      const { lookup } = current;
      const error = await fire(connection, triggerSQL(kind), txn, write);
      const result: Record<string, unknown> = {
         error: error && message(error),
         invalidated: isInvalidatedDuckDBConnection(connection),
      };
      if (txn) {
         result.rollback = await connection.runSQL("ROLLBACK").then(
            () => "ok",
            (e) => message(e),
         );
         result.abandoned = abandonedDuckDBInstanceCount();
         result.unrecoverable = faultNow();
      }
      result.refusal = null;
      let fresh: Awaited<ReturnType<typeof lookup>> | undefined;
      try {
         fresh = await lookup();
         result.freshWrapper = fresh !== connection;
         result.freshInvalidated = isInvalidatedDuckDBConnection(fresh);
         result.rows = await committedIds(fresh, kind);
      } catch (e) {
         // A connection held down for good is refused by the lookup itself.
         result.refusedAt = fresh ? "query" : "lookup";
         result.refusal = (e as Error).name;
      }
      if (!txn) {
         result.abandoned = abandonedDuckDBInstanceCount();
         result.unrecoverable = faultNow();
      }
      if (result.refusal !== null && round + 1 < rounds) {
         current = await servingEnvironment(kind);
         environments.push(current.environment);
         connection = current.first;
      } else if (fresh) {
         connection = fresh;
      }
      out.push(result);
   }
   for (const environment of environments) {
      await environment.releaseConnections();
   }
   return {
      rounds: out,
      abandoned: abandonedDuckDBInstanceCount(),
      unrecoverable: faultNow(),
   };
}

/** An in-memory connection `c` that attached its own DuckLake, scoped as an environment's, with rows 1, 2, 3 in `lake.t`; `open` builds another wrapper on the same config. */
async function memoryLake() {
   const dir = scratchDir("memlake-");
   const data = join(dir, "data");
   mkdirSync(data);
   const setupSQL = await lakeSetupSQL(dir, data);
   const open = () =>
      withDuckDBIsolationScope(
         { owner: "environment", root: dir, kind: "ducklake" },
         () =>
            new MalloyDuckDBConnection({
               name: "c",
               databasePath: ":memory:",
               workingDirectory: dir,
               setupSQL,
            }),
      );
   const first = open();
   const raw = (sql: string) =>
      (
         first as unknown as { runRawSQL(sql: string): Promise<unknown> }
      ).runRawSQL(sql);
   await raw("CREATE TABLE lake.t(id INTEGER)");
   await raw("INSERT INTO lake.t VALUES (1), (2), (3)");
   for (const sql of triggerTableSQL("lake.trig")) await raw(sql);
   return { open, first };
}

/** A stream on `connection` read to its first row, so it sits paused at a `yield` that nobody resumes. */
async function pausedRead(
   connection: MalloyDuckDBConnection,
): Promise<AsyncIterator<unknown>> {
   const stream = connection
      .runSQLStream("SELECT i FROM range(10000) t(i)", { rowLimit: 10000 })
      [Symbol.asyncIterator]();
   await stream.next();
   return stream;
}

/** What a paused stream's next pull answers: the error's name, or `row`. */
const pullOutcome = (stream: AsyncIterator<unknown>): Promise<string> =>
   stream.next().then(
      () => "row",
      (e: unknown) => (e as Error).name,
   );

/** A real invalidation of an in-memory instance that attached a DuckLake while a second wrapper on it has a stream paused: the death returns the stream, the instance closes, and collecting the handles afterwards must not abort the process. */
async function catalogSibling() {
   const dir = scratchDir("catsib-");
   const data = join(dir, "data");
   mkdirSync(data);
   // Plain wrappers with equal options share one instance, which the lake's setup SQL, run by hand, then attaches.
   const open = () =>
      new MalloyDuckDBConnection({
         name: "c",
         databasePath: ":memory:",
         workingDirectory: dir,
      });
   const failing = open();
   for (const statement of (await lakeSetupSQL(dir, data)).split("; ")) {
      await failing.runSQL(statement);
   }
   const activeDB = (
      MalloyDuckDBConnection as unknown as { activeDBs: Record<string, never> }
   ).activeDBs[(failing as unknown as { shareKey: string }).shareKey];
   await failing.runSQL("CREATE TABLE lake.t(id INTEGER)");
   await failing.runSQL("INSERT INTO lake.t VALUES (1), (2), (3)");
   for (const sql of triggerTableSQL("lake.trig")) await failing.runSQL(sql);
   const reader = open();
   await reader.runSQL("SELECT 1");
   const paused = await pausedRead(reader);
   const error = await fire(failing, triggerSQL("lake"), false, "");
   const pausedNext = await pullOutcome(paused);
   const result = {
      error: error && message(error),
      invalidated: isInvalidatedDuckDBConnection(reader),
      pausedNext,
      closed: await deadInstanceClosed(activeDB),
      abandoned: abandonedDuckDBInstanceCount(),
   };
   await failing.close();
   await reader.close();
   // A collection that touched a handle on the dead instance would abort here.
   Bun.gc(true);
   await new Promise((resolve) => setTimeout(resolve, 100));
   Bun.gc(true);
   return result;
}

/** Loads a ~64 MB table into `connection`'s instance under a 512MB limit and returns its buffer pool bytes. */
async function ballast(connection: MalloyDuckDBConnection): Promise<number> {
   const raw = (sql: string) =>
      (
         connection as unknown as {
            runRawSQL(
               sql: string,
            ): Promise<{ rows: Record<string, unknown>[] }>;
         }
      ).runRawSQL(sql);
   await raw("SET memory_limit = '512MB'");
   await raw(
      "CREATE TABLE ballast AS SELECT range, md5(range::VARCHAR) AS h FROM range(1000000)",
   );
   const { rows } = await raw(
      "SELECT sum(memory_usage_bytes)::BIGINT AS bytes FROM duckdb_memory()",
   );
   return Number(rows[0].bytes);
}

/** The lowest of a second's thread counts: the instance that set the lake up frees its own threads a moment after it closes. */
async function settledThreadCount(): Promise<number | null> {
   let lowest = threadCount();
   for (let i = 0; lowest !== undefined && i < 10; i++) {
      await new Promise((resolve) => setTimeout(resolve, 100));
      lowest = Math.min(lowest, threadCount() ?? lowest);
   }
   return lowest ?? null;
}

/** Five real deaths of in-memory catalog instances, each closed; the last config reopens, and the process's threads and memory come back once they are collected. */
async function memoryLakes() {
   const rounds: Record<string, unknown>[] = [];
   let last!: Awaited<ReturnType<typeof memoryLake>>["open"];
   // The threads with only the first instance alive.
   let oneLive: number | null = null;
   const baseline = { rss: process.memoryUsage().rss, threads: threadCount() };
   for (let death = 1; death <= 5; death++) {
      const { open, first } = await memoryLake();
      const buffer = await ballast(first);
      if (death === 1) oneLive = await settledThreadCount();
      const error = await fire(first, triggerSQL("lake"), false, "");
      rounds.push({
         error: error && message(error),
         invalidated: isInvalidatedDuckDBConnection(first),
         abandoned: abandonedDuckDBInstanceCount(),
         unrecoverable: faultNow(),
         heldDown: heldDownConnections(),
         buffer,
         rss: process.memoryUsage().rss,
         threads: threadCount(),
      });
      last = open;
   }
   const reopened = last();
   const refusal = await reopened.runSQL("SELECT 1").then(
      () => null,
      (e: unknown) => (e as Error).name,
   );
   await reopened.close();
   // Another catalog is another connection.
   const { first: fresh } = await memoryLake();
   const rows = await committedIds(fresh, "lake");
   await fresh.close();
   Bun.gc(true);
   await new Promise((resolve) => setTimeout(resolve, 1000));
   Bun.gc(true);
   return {
      rounds,
      baseline,
      oneLive,
      after: { rss: process.memoryUsage().rss, threads: threadCount() },
      refusal,
      rows,
      abandoned: abandonedDuckDBInstanceCount(),
      unrecoverable: faultNow(),
      heldDown: heldDownConnections(),
   };
}

/** The handles this process holds on `file` and its sidecars, where /proc says (Linux); null elsewhere. */
function openHandlesOn(file: string): number | null {
   let fds: string[];
   try {
      fds = readdirSync("/proc/self/fd");
   } catch {
      return null;
   }
   let held = 0;
   for (const fd of fds) {
      try {
         if (readlinkSync(`/proc/self/fd/${fd}`).startsWith(file)) held++;
      } catch {
         // The directory listing's own descriptor is gone by now.
      }
   }
   return held;
}

/** A real invalidation of a plain file instance while a sibling wrapper on it runs a statement that would take minutes: the death interrupts it, closes the instance, and the file reopens with its rows. */
async function sibling() {
   const dir = scratchDir("sibling-");
   // Plain wrappers with equal options share one instance; an environment's would rerun a setupSQL SET the locked instance refuses.
   const open = () =>
      new MalloyDuckDBConnection({
         name: "c",
         databasePath: join(dir, "f.duckdb"),
      });
   const failing = open();
   await failing.runSQL(TRIGGER_OPTIMIZERS);
   await failing.runSQL("CREATE TABLE kept AS SELECT * FROM range(1, 4) t(id)");
   for (const sql of triggerTableSQL("trig")) await failing.runSQL(sql);
   const activeDB = (
      MalloyDuckDBConnection as unknown as { activeDBs: Record<string, never> }
   ).activeDBs[(failing as unknown as { shareKey: string }).shareKey];
   const running = open();
   await running.runSQL("SELECT 1");
   const reader = open();
   await reader.runSQL("SELECT 1");
   const paused = await pausedRead(reader);
   const long = running
      .runSQL("SELECT sum(i * 2) AS n FROM range(1000000000000) t(i)")
      .then(
         () => ({ outcome: "finished", cause: null as string | null }),
         (e: unknown) => ({
            outcome: (e as Error).name,
            cause: message((e as Error).cause ?? e).split(":")[0],
         }),
      );
   // So the statement is running natively when the trigger kills the instance; if the death misses it, it outlasts the child's timeout.
   await new Promise((resolve) => setTimeout(resolve, 200));
   const error = await fire(failing, triggerSQL("duckdb"), false, "");
   const siblingResult = await long;
   const closed = await deadInstanceClosed(activeDB);
   const pausedNext = await pullOutcome(paused);
   const handlesAtReopen = openHandlesOn(join(dir, "f.duckdb"));
   const fresh = open();
   const rows = await committedIds(fresh, "duckdb").catch(
      (e: unknown) => (e as Error).name,
   );
   await fresh.close();
   return {
      error: error && message(error),
      siblingInvalidated: isInvalidatedDuckDBConnection(running),
      sibling: siblingResult,
      pausedNext,
      closed,
      handlesAtReopen,
      rows,
      abandoned: abandonedDuckDBInstanceCount(),
      unrecoverable: faultNow(),
   };
}

/** Streams read short on a plain file instance, then its real invalidation: the replacement opens the file with none still held, and reads the committed rows. */
async function cutStream() {
   const dir = scratchDir("cut-");
   const open = () =>
      new MalloyDuckDBConnection({
         name: "c",
         databasePath: join(dir, "f.duckdb"),
      });
   const failing = open();
   await failing.runSQL(TRIGGER_OPTIMIZERS);
   await failing.runSQL("CREATE TABLE kept AS SELECT * FROM range(1, 4) t(id)");
   for (const sql of triggerTableSQL("trig")) await failing.runSQL(sql);
   const activeDB = (
      MalloyDuckDBConnection as unknown as { activeDBs: Record<string, never> }
   ).activeDBs[(failing as unknown as { shareKey: string }).shareKey];
   const capped = open();
   const stopped = open();
   const wide = "SELECT i FROM range(5000000) t(i)";
   let cappedRows = 0;
   for await (const row of capped.runSQLStream(wide, { rowLimit: 3 })) {
      void row;
      cappedRows++;
   }
   for await (const row of stopped.runSQLStream(wide, { rowLimit: 5000000 })) {
      void row;
      break;
   }
   const error = await fire(failing, triggerSQL("duckdb"), false, "");
   const closed = await deadInstanceClosed(activeDB);
   const handlesAtReopen = openHandlesOn(join(dir, "f.duckdb"));
   const fresh = open();
   const rows = await committedIds(fresh, "duckdb").catch(
      (e: unknown) => (e as Error).name,
   );
   await fresh.close();
   return {
      error: error && message(error),
      cappedRows,
      closed,
      handlesAtReopen,
      rows,
      abandoned: abandonedDuckDBInstanceCount(),
      unrecoverable: faultNow(),
   };
}

/** The publisher.db store hit by the same invalidation: it reopens with its committed rows, and without a write a transaction had not committed. */
async function store(txn: boolean) {
   const dir = scratchDir("store-");
   const db = new StoreConnection(join(dir, "publisher.db"));
   await db.initialize();
   await db.run(TRIGGER_OPTIMIZERS);
   await db.run("CREATE TABLE kept(id INTEGER)");
   await db.run("INSERT INTO kept VALUES (1), (2), (3)");
   for (const statement of triggerTableSQL("trig")) await db.run(statement);
   const sql = triggerSQL("duckdb");
   // With `txn`, one transaction holds the write and the error, as a swap does.
   const error = await (
      txn
         ? db.transaction(async (tx) => {
              await tx.run("INSERT INTO kept VALUES (9)");
              await tx.all(sql);
           })
         : db.all(sql)
   ).then(
      () => undefined,
      (e) => e as Error,
   );
   const ids = async () =>
      (await db.all<{ id: number }>("SELECT id FROM kept ORDER BY id")).map(
         (row) => Number(row.id),
      );
   const rows = await ids();
   await db.run("INSERT INTO kept VALUES (4)");
   const rowsAfterWrite = await ids();
   await db.close();
   return {
      error: error ? message(error) : null,
      cause: error?.cause ? message(error.cause) : null,
      rows,
      rowsAfterWrite,
      unrecoverable: faultNow(),
   };
}

/** A bare instance after the trigger's error, `txn` inside BEGIN: its first fatal error. */
async function invalidatedInstance(txn: boolean) {
   const instance = await DuckDBInstance.create(":memory:");
   const connection = await instance.connect();
   await connection.run(TRIGGER_OPTIMIZERS);
   for (const sql of triggerTableSQL("trig")) await connection.run(sql);
   if (txn) await connection.run("BEGIN TRANSACTION");
   const error: unknown = await connection.run(triggerSQL("duckdb")).then(
      () => null,
      (e: unknown) => e,
   );
   return { instance, connection, error: error ? message(error) : null };
}

/** The engine's own answers, on a bare instance: the trigger's error, then what the next statement on the dead instance says. */
async function invalidatedText(txn: boolean) {
   const { connection, error } = await invalidatedInstance(txn);
   const after = await connection.run("SELECT 1").then(
      () => null,
      (e: unknown) => message(e),
   );
   return { error, after };
}

/** What a fresh native connection to a really invalidated instance answers: its connect, its `SELECT 1`, and its disconnect. The child printing at all means none of them crashed the process. */
async function probeConnect(txn: boolean) {
   const { instance, error } = await invalidatedInstance(txn);
   let fresh: Awaited<ReturnType<typeof instance.connect>> | undefined;
   const connect = await instance.connect().then(
      (c) => {
         fresh = c;
         return null;
      },
      (e: unknown) => message(e),
   );
   const select = fresh
      ? await fresh.run("SELECT 1").then(
           () => null,
           (e: unknown) => message(e),
        )
      : null;
   let disconnect: string | null = null;
   try {
      fresh?.disconnectSync();
   } catch (e) {
      disconnect = message(e);
   }
   return { error, connect, select, disconnect };
}

/** The trigger on a wrapper opened with invalidation off: DuckDB survives it, as it does a catalog-side INTERNAL error, so the hard close's probe finds the instance alive, the error is its own and the next query runs. */
async function survives() {
   type Options = { buildInstanceOptions(): Record<string, string> };
   class InvalidationOff extends MalloyDuckDBConnection {}
   const base = MalloyDuckDBConnection.prototype as unknown as Options;
   (InvalidationOff.prototype as unknown as Options).buildInstanceOptions =
      function (this: MalloyDuckDBConnection) {
         return {
            ...base.buildInstanceOptions.call(this),
            disable_database_invalidation: "true",
         };
      };
   const dir = scratchDir("survives-");
   const connection = new InvalidationOff({
      name: "c",
      databasePath: ":memory:",
      workingDirectory: dir,
   });
   await connection.runSQL(TRIGGER_OPTIMIZERS);
   for (const sql of triggerTableSQL("trig")) await connection.runSQL(sql);
   const error = await fire(connection, triggerSQL("duckdb"), false, "");
   const next = await connection.runSQL("SELECT 42 AS n").then(
      ({ rows }) => Number((rows[0] as { n: unknown }).n),
      (e: unknown) => message(e),
   );
   return {
      error: error && message(error),
      invalidated: isInvalidatedDuckDBConnection(connection),
      abandoned: abandonedDuckDBInstanceCount(),
      unrecoverable: faultNow(),
      next,
   };
}

const [mode, scenarioName, table] = process.argv.slice(2);
const result =
   mode === undefined
      ? await local()
      : mode === "postgres" && scenarioName === "fatal"
        ? await postgresFatal(table)
        : mode === "postgres" && scenarioName === "dead"
          ? await postgresDead(table)
          : mode === "serving" &&
              (scenarioName === "duckdb" || scenarioName === "lake")
            ? await serving(
                 scenarioName,
                 process.argv.includes("txn"),
                 Number(process.argv.find((arg) => /^\d+$/.test(arg)) ?? 1),
              )
            : mode === "memlake"
              ? await memoryLakes()
              : mode === "catalog-sibling"
                ? await catalogSibling()
                : mode === "sibling"
                  ? await sibling()
                  : mode === "cut-stream"
                    ? await cutStream()
                    : mode === "store"
                      ? await store(scenarioName === "txn")
                      : mode === "invalidated-text"
                        ? await invalidatedText(scenarioName === "txn")
                        : mode === "probe-connect"
                          ? await probeConnect(scenarioName === "txn")
                          : mode === "survives"
                            ? await survives()
                            : (() => {
                                 throw new Error(
                                    `Unknown fixture scenario: ${mode} ${scenarioName}`,
                                 );
                              })();
console.log(`RESULT ${JSON.stringify(result)}`);
process.exit(0);
