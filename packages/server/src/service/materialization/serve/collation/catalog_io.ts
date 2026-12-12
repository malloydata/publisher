// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What a collation read goes through: the I/O of one connection
 * ({@link catalogIO}), each catalog read admitted past a locked DuckDB
 * instance's gate, and the answer every read gives. A reader in this
 * directory sends SQL and reads rows through it and never holds a
 * connection itself.
 */

import type { Connection } from "@malloydata/malloy";
import {
   runAsInternalStatement,
   runInternalSQL,
} from "../../../duckdb_lockdown";
import {
   bigqueryTableGet,
   type BigQueryTableResource,
} from "../../../bigquery_table_get";
import type { Collation } from "../../domain/collation";

export type { Collation };

/** Most rows one complete catalog read takes; a read that fills it proves nothing. */
export const CATALOG_ROW_LIMIT = 100_000;

/** One connection's I/O, as the collation reads use it. */
export interface CatalogIO {
   /** The connection's Malloy dialect, which quotes a name it reads. */
   readonly dialectName: string;
   /**
    * Rows of Publisher's own catalog read, admitted past a locked DuckDB
    * instance's gate (which refuses settings reads to caller and author SQL):
    * every row, or a throw past `runInternalSQL`'s bound.
    */
   rows(sql: string): Promise<Record<string, unknown>[]>;
   /**
    * Every row of a catalog read, or a throw (the check then answers live).
    * Malloy's BigQuery connection reads one results page: 10 rows unless a
    * `rowLimit` asks for more, and BigQuery ends a page at about 10 MB
    * whatever it asks for. So this asks for {@link CATALOG_ROW_LIMIT} rows
    * and answers only when the read is provably whole: fewer rows than that,
    * and every row its `totalRows` reports.
    */
   completeRows(sql: string): Promise<Record<string, unknown>[]>;
   /**
    * BigQuery: the locations of project `project`'s datasets, through the
    * client the connection holds (`datasets.list`, a metadata call, which
    * lists only the datasets the caller may get). Throws when the
    * connection holds no client, or a dataset names no location.
    */
   datasetLocations(project: string): Promise<string[]>;
   /**
    * BigQuery: what the connection runs jobs as, its projects (none when a
    * project is not resolved yet) and its location, lower-cased.
    */
   jobContext(): { projects: string[]; location: string | undefined };
   /**
    * BigQuery: `tables.get` of the table `parts` names, through the client
    * the connection holds (`service/bigquery_table_get.ts`), which needs
    * only `bigquery.tables.get`, so an account refused a dataset's
    * `INFORMATION_SCHEMA` may still read it; `bigqueryTableGetColumns`
    * (`domain/collation.ts`) reads its answer with the identities the
    * catalog reads give. The collation verdicts read the catalog and do not
    * call it. Absent on a stand-in I/O.
    */
   tableGet?(parts: readonly string[]): Promise<BigQueryTableResource>;
   /**
    * BigQuery: the query statistics of the job a dry run of `sql` makes
    * (`jobs.insert` with `dryRun`, which reads no rows and bills no bytes),
    * through the connection's own `dryRunSQLQuery`, so it runs in the
    * connection's location as a live query does; undefined when the job
    * holds none. Throws when the connection runs none. Absent on a stand-in
    * I/O.
    */
   dryRun?(sql: string): Promise<DryRunStatistics | undefined>;
   /**
    * BigQuery: whether the connection prepends setup SQL to every statement,
    * which makes a dry run a script that lists no table. Absent on a
    * stand-in I/O.
    */
   hasSetupSQL?(): boolean;
}

/**
 * A BigQuery dry run's query statistics, as the job reports them (each value
 * unchecked): its statement type, the tables it references (each by its
 * project, dataset and table), the routines it references, and its result
 * schema.
 */
export interface DryRunStatistics {
   readonly statementType?: unknown;
   /** Each table's project, dataset and name; undefined: the job lists none. */
   readonly referencedTables?: readonly {
      readonly project: unknown;
      readonly dataset?: unknown;
      readonly table?: unknown;
   }[];
   readonly referencedRoutines?: unknown;
   readonly schema?: unknown;
}

/** One dialect's collation reads, each through a {@link CatalogIO}. */
export interface CollationReader {
   /**
    * How a query's strings are read: `instance`, once over the whole
    * instance and the query's SQL; `column`, per string column the gates and
    * scopes compare. (BigQuery's reader is `dataset`: from the catalog of
    * every table the query reads.) It agrees with the dialect's
    * `stringCollation` fact (`domain/dialect.ts`), which a spec checks.
    */
   readonly scope: "instance" | "column";
   /**
    * What the strings of a source compare under, read from SQL that
    * selects them (as `probe_value`, through the author's compile).
    */
   sourceColumns(io: CatalogIO, sql: string): Promise<Collation>;
   /** What the strings of a stored table compare under, by its path. */
   storedTable(io: CatalogIO, tablePath: string): Promise<Collation>;
   /** Whether the catalog lists the table at `tablePath`. */
   tableListed(io: CatalogIO, tablePath: string): Promise<boolean>;
}

type Rows = { rows: Record<string, unknown>[] };

/**
 * Publisher's own catalog read over `connection`, admitted past a locked
 * DuckDB instance's gate (duckdb_lockdown.ts), asking for `options.rowLimit`
 * rows.
 */
async function catalogRead(
   connection: Connection,
   sql: string,
   options: { rowLimit: number },
): Promise<Rows & { totalRows?: unknown }> {
   return (await runAsInternalStatement(sql, () =>
      connection.runSQL(sql, options),
   )) as unknown as Rows & { totalRows?: unknown };
}

/** A {@link CatalogIO} whose statements share one database session. */
export interface HeldCatalogIO extends CatalogIO {
   /** Give the session back, and refuse every later statement. */
   release(): void;
}

/** A read sent after its {@link HeldCatalogIO} was released. */
export class CatalogReadReleasedError extends Error {
   constructor() {
      super("the catalog reads were stopped");
      this.name = "CatalogReadReleasedError";
   }
}

/** A `pg` client, as the held session uses it. */
interface PgClient {
   query(sql: string): Promise<PgResult | PgResult[]>;
   release(destroy?: boolean): void;
   on(event: "error", listener: (err: Error) => void): void;
}
type PgResult = { rows: Record<string, unknown>[] };

/**
 * A connection that lends one session of its pool to be held across several
 * statements: Publisher's `EnvironmentPooledPostgresConnection.heldSession`
 * (`service/connection.ts`), which a spec checks satisfies this.
 */
export interface HeldSessionSource {
   heldSession(): Promise<{
      client: PgClient;
      waiting: () => number;
      heldMs: () => number;
   }>;
}

/** One Postgres session, opened on the first statement. */
interface PostgresSession {
   rows(sql: string): Promise<Record<string, unknown>[]>;
   release(): void;
}

/**
 * How long a held session may sit idle before it is given back, and opened
 * again on the next statement: models compile between their statements, and
 * an idle session still takes one of the pool's few slots from user queries.
 */
const SESSION_IDLE_MS = 1_000;

/**
 * How long a held session is kept, once opened, before it is handed to a
 * query waiting for a session of the pool. Handing it over after every
 * statement made two rounds on a full pool each other's waiter, so each
 * reopened a session for every statement. With a slice, a waiter waits at
 * most this plus one statement, and a round opens at most one session per
 * slice. A collation statement takes milliseconds, so a quarter second keeps
 * a round on one session through dozens of them, and is short beside the
 * pool's 30 s wait for a session.
 */
const SESSION_SLICE_MS = 250;

/**
 * One session of a connection's pool ({@link HeldSessionSource}), or
 * undefined for a connection that lends none: each statement then runs
 * through `runSQL`.
 *
 * Each statement runs alone in a read-only transaction that is rolled
 * back, so no statement changes the session another one runs in: every
 * statement reads what it would read on a session of its own.
 *
 * Given back, and opened again on the next statement, after
 * {@link SESSION_IDLE_MS} idle, and while queries wait for a session of the
 * pool, once it has been held for {@link SESSION_SLICE_MS}: at the first
 * statement boundary after that, or when the slice ends if it is idle. So a
 * query already waiting when a statement ends waits at most a slice and one
 * statement. One that arrives while the session sits idle, with nobody
 * waiting at the last boundary, waits for the idle hand-back; one queued
 * behind other rounds' sessions waits a slice for each of them. A session that fails to open, that the
 * database ends (a terminated backend, a failover), or that cannot roll back
 * is given back at once and fails every later statement: nothing reconnects
 * to a database that is failing.
 */
function postgresSession(connection: Connection): PostgresSession | undefined {
   const source = connection as unknown as Partial<HeldSessionSource>;
   if (typeof source.heldSession !== "function") return undefined;
   const lend = source.heldSession.bind(connection);
   /** Why every later statement fails, once the session failed. */
   let failed: unknown;
   /** How many queries wait for a session of the pool, once one was lent. */
   let waiting = () => 0;
   /** How long the session now held has been lent. */
   let heldMs = () => 0;
   /** Whether the session was last given back to queries waiting for it. */
   let yielded = false;
   const open = async (): Promise<{ client: PgClient; close(): void }> => {
      // Handed to waiting queries: let them have it first. Asked for at
      // once, this read's own request could take the slot just freed ahead
      // of them. Waits while they wait, up to about a second.
      if (yielded) {
         yielded = false;
         for (let i = 0; i < 50 && waiting() > 0; i++) {
            await new Promise((resolve) => setTimeout(resolve, 20));
         }
      }
      const lent = await lend();
      const client = lent.client;
      waiting = lent.waiting;
      // pg-pool drops its own listener while a client is checked out, and a
      // session the database ends while idle emits `error` with no query to
      // fail: unheard, that is an uncaught exception, which ends the process.
      client.on("error", (err) => {
         failed ??= err;
      });
      // Destroyed, not returned: the pool keeps no session of ours.
      heldMs = lent.heldMs;
      return { client, close: () => client.release(true) };
   };
   let session: ReturnType<typeof open> | undefined;
   /** The session once open, so giving it back is not a tick late. */
   let opened: Awaited<ReturnType<typeof open>> | undefined;
   let idle: ReturnType<typeof setTimeout> | undefined;
   const giveBack = () => {
      if (idle) clearTimeout(idle);
      idle = undefined;
      if (opened) {
         // At once: a pool ended in the same tick would otherwise wait on a
         // client it can no longer end (pg 8.7.3's end() can hang).
         opened.close();
      } else {
         session?.then(
            (s) => s.close(),
            () => undefined,
         );
      }
      session = undefined;
      opened = undefined;
   };
   return {
      async rows(sql) {
         if (idle) clearTimeout(idle);
         idle = undefined;
         if (failed !== undefined) {
            // Ended while idle: its slot goes back to the pool now.
            giveBack();
            throw failed;
         }
         const current = (session ??= open().then((s) => {
            if (session === current) opened = s;
            return s;
         }));
         try {
            let client: PgClient;
            try {
               client = (await current).client;
            } catch (err) {
               failed ??= err;
               throw err;
            }
            // Each statement in a read-only transaction rolled back after it:
            // a source's SQL is the author's, and a `set_config(...,
            // false)` in it would otherwise change the session (its
            // `search_path`, say) for every later statement, which would then
            // read a different table's collation.
            await client.query("BEGIN READ ONLY");
            let answered: PgResult | PgResult[];
            try {
               answered = await client.query(sql);
            } finally {
               await client.query("ROLLBACK").catch((err: unknown) => {
                  // A session that cannot roll back is in a state unknown.
                  failed ??= err;
               });
            }
            const result = Array.isArray(answered) ? answered.at(-1) : answered;
            // As Malloy's `runSQL` reads it: each row's one `row` column.
            return (result?.rows ?? []).map(
               (r) => r.row as Record<string, unknown>,
            );
         } finally {
            // A statement's own error (bad SQL, a type with no collation)
            // leaves the session usable; one that ended it, or kept it from
            // opening or rolling back, fails the rest.
            if (session === current) {
               const sliceLeft = SESSION_SLICE_MS - heldMs();
               if (failed !== undefined) {
                  giveBack();
               } else if (waiting() > 0 && sliceLeft <= 0) {
                  yielded = true;
                  giveBack();
               } else {
                  // A waiter takes it when the slice ends, if no statement
                  // comes first and it is still waiting then (another slot
                  // may have answered it); else the idle hand-back stands.
                  // The next statement's end decides again.
                  const armIdle = () => {
                     idle = setTimeout(giveBack, SESSION_IDLE_MS);
                     (idle as { unref?: () => void }).unref?.();
                  };
                  if (waiting() > 0) {
                     idle = setTimeout(() => {
                        if (waiting() === 0) return armIdle();
                        yielded = true;
                        giveBack();
                     }, sliceLeft);
                     (idle as { unref?: () => void }).unref?.();
                  } else {
                     armIdle();
                  }
               }
            }
         }
      },
      release: giveBack,
   };
}

/**
 * The I/O of {@link catalogIO}, with every `rows` statement sent one at a
 * time, and, with `holdSession` (a Postgres connection), over one held
 * session ({@link HeldSessionSource}; Publisher's pool otherwise opens a
 * session per statement). A
 * statement sent again answers from its first send, failure included, so the
 * same read asked by many models reaches the database once. `completeRows`
 * and `datasetLocations` (BigQuery's reads) pass straight through. Release it
 * when its reads are done.
 */
export function heldCatalogIO(
   connection: Connection,
   holdSession: boolean,
): HeldCatalogIO {
   const base = catalogIO(connection);
   const session = holdSession ? postgresSession(connection) : undefined;
   const answers = new Map<string, Promise<Record<string, unknown>[]>>();
   let released = false;
   let queue: Promise<unknown> = Promise.resolve();
   const send = (sql: string) => {
      const sent = queue.then(() => {
         if (released) throw new CatalogReadReleasedError();
         return session ? session.rows(sql) : base.rows(sql);
      });
      queue = sent.catch(() => undefined);
      return sent;
   };
   return {
      ...base,
      rows(sql) {
         let answer = answers.get(sql);
         if (!answer) {
            answer = send(sql);
            answers.set(sql, answer);
         }
         return answer;
      },
      release() {
         released = true;
         session?.release();
      },
   };
}

/**
 * The I/O the collation reads go through over `connection`: its catalog
 * reads, each admitted past a locked DuckDB instance's gate
 * (duckdb_lockdown.ts), and, for BigQuery, what its driver holds (the
 * client's `datasets.list`, its projects and location), read duck-typed
 * here and nowhere else.
 */
export function catalogIO(connection: Connection): CatalogIO {
   return {
      dialectName: connection.dialectName,
      async rows(sql) {
         return (await runInternalSQL(connection, sql)).rows ?? [];
      },
      async completeRows(sql) {
         const result = await catalogRead(connection, sql, {
            rowLimit: CATALOG_ROW_LIMIT,
         });
         const found = result.rows ?? [];
         if (
            found.length >= CATALOG_ROW_LIMIT ||
            result.totalRows === undefined ||
            result.totalRows === null ||
            Number(result.totalRows) !== found.length
         ) {
            throw new Error("a catalog read that may be incomplete");
         }
         return found;
      },
      async datasetLocations(project) {
         const client = (
            connection as unknown as {
               bigQuery?: {
                  getDatasets(options: {
                     projectId: string;
                     autoPaginate: boolean;
                  }): Promise<[{ metadata?: { location?: unknown } }[]]>;
               };
            }
         ).bigQuery;
         if (!client || typeof client.getDatasets !== "function") {
            throw new Error("no BigQuery client");
         }
         const [datasets] = await client.getDatasets({
            projectId: project,
            autoPaginate: true,
         });
         const locations = new Set<string>();
         for (const d of datasets) {
            const l = d.metadata?.location;
            if (typeof l !== "string" || l === "")
               throw new Error("no location");
            locations.add(l.toLowerCase());
         }
         return [...locations];
      },
      tableGet: (parts) => bigqueryTableGet(connection, parts),
      async dryRun(sql) {
         const c = connection as unknown as {
            dryRunSQLQuery?: (sql: string) => Promise<{ metadata?: unknown }>;
         };
         if (typeof c.dryRunSQLQuery !== "function") {
            throw new Error("no dry run");
         }
         const job = await c.dryRunSQLQuery.call(connection, sql);
         const query = (
            job?.metadata as {
               statistics?: {
                  query?: {
                     statementType?: unknown;
                     referencedTables?: unknown;
                     referencedRoutines?: unknown;
                     schema?: unknown;
                  } | null;
               } | null;
            } | null
         )?.statistics?.query;
         if (query === null || typeof query !== "object") return undefined;
         const tables = query.referencedTables;
         return {
            statementType: query.statementType,
            ...(Array.isArray(tables)
               ? {
                    referencedTables: tables.map(
                       (
                          t: {
                             projectId?: unknown;
                             datasetId?: unknown;
                             tableId?: unknown;
                          } | null,
                       ) => ({
                          project: t?.projectId,
                          dataset: t?.datasetId,
                          table: t?.tableId,
                       }),
                    ),
                 }
               : {}),
            referencedRoutines: query.referencedRoutines,
            schema: query.schema,
         };
      },
      hasSetupSQL() {
         const setup = (connection as unknown as { setupSQL?: unknown })
            .setupSQL;
         return typeof setup === "string" && setup.trim() !== "";
      },
      jobContext() {
         const c = connection as unknown as {
            projectId?: unknown;
            billingProjectId?: unknown;
            location?: unknown;
         };
         // The client's `{{projectId}}` placeholder stands for a project not
         // resolved yet: no project to read.
         const projects = [c.projectId, c.billingProjectId].filter(
            (p): p is string =>
               typeof p === "string" && p !== "" && !p.includes("{{"),
         );
         return {
            projects: [...new Set(projects)],
            location:
               typeof c.location === "string" && c.location !== ""
                  ? c.location.toLowerCase()
                  : undefined,
         };
      },
   };
}
