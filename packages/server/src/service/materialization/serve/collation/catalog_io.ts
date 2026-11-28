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
import { runAsInternalStatement } from "../../../duckdb_lockdown";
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
    * instance's gate (which refuses settings reads to caller and author SQL).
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
 * DuckDB instance's gate (duckdb_lockdown.ts), at the connection's default
 * page unless `options` asks for more rows.
 */
async function catalogRead(
   connection: Connection,
   sql: string,
   options?: { rowLimit: number },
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
   release?(destroy?: boolean): void;
   end(): Promise<void>;
   connect(): Promise<void>;
}
type PgResult = { rows: Record<string, unknown>[] };

/** One Postgres session, opened on the first statement. */
interface PostgresSession {
   rows(sql: string): Promise<Record<string, unknown>[]>;
   release(): void;
}

/**
 * One session of a Malloy Postgres connection, read duck-typed here and
 * nowhere else: a pooled connection's `getPool().connect()`, whose
 * checkout runs the connection's setup and counts against its pool limit;
 * else a plain connection's `getClient()` and `connectionSetup()`.
 * Undefined when the connection offers neither: each statement then runs
 * through `runSQL`. A session that fails to open fails every statement:
 * nothing reconnects.
 */
function postgresSession(connection: Connection): PostgresSession | undefined {
   const c = connection as unknown as {
      getPool?: () => Promise<{ connect(): Promise<PgClient> }>;
      getClient?: () => Promise<PgClient>;
      connectionSetup?: (client: PgClient) => Promise<void>;
      withTlsHint?: <T>(op: () => Promise<T>) => Promise<T>;
   };
   const pooled = typeof c.getPool === "function";
   const plain =
      typeof c.getClient === "function" &&
      typeof c.connectionSetup === "function";
   if (!pooled && !plain) return undefined;
   const withHint = <T>(op: () => Promise<T>): Promise<T> =>
      typeof c.withTlsHint === "function"
         ? (c.withTlsHint.call(connection, op) as Promise<T>)
         : op();
   const open = async (): Promise<{ client: PgClient; close(): void }> => {
      if (pooled) {
         const pool = await c.getPool!.call(connection);
         const client = await withHint(() => pool.connect());
         // Destroyed, not returned: the pool keeps no session of ours.
         return { client, close: () => client.release?.(true) };
      }
      const client = await c.getClient!.call(connection);
      // Never awaited: pg's end() can hang on a socket already closed.
      const close = () => void client.end().catch(() => undefined);
      try {
         await withHint(() => client.connect());
         await c.connectionSetup!.call(connection, client);
      } catch (err) {
         close();
         throw err;
      }
      return { client, close };
   };
   let session: ReturnType<typeof open> | undefined;
   return {
      async rows(sql) {
         session ??= open();
         const { client } = await session;
         const answered = await client.query(sql);
         const result = Array.isArray(answered) ? answered.at(-1) : answered;
         // As Malloy's `runSQL` reads it: each row's one `row` column.
         return (result?.rows ?? []).map(
            (r) => r.row as Record<string, unknown>,
         );
      },
      release() {
         session?.then(
            (s) => s.close(),
            () => undefined,
         );
      },
   };
}

/**
 * The I/O of {@link catalogIO}, with every statement sent one at a time,
 * and, with `holdSession` (a Postgres connection), over one session held
 * until {@link HeldCatalogIO.release} (Publisher's pool otherwise opens a
 * session per statement). A statement
 * sent again answers from its first send, failure included, so the same
 * read asked by many models reaches the database once. Release it when its
 * reads are done.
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
         return (await catalogRead(connection, sql)).rows ?? [];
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
