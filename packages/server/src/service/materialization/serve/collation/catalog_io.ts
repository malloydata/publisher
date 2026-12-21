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
} from "../../../duckdb/duckdb_lockdown";
import {
   bigqueryTableGet,
   type BigQueryTableResource,
} from "../../../connections/bigquery_table_get";
import type { Collation } from "../../domain/collation";
import { withSessionLane } from "../../../sessions/scope";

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
    * the connection holds (`service/connections/bigquery_table_get.ts`), which needs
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

/** A {@link CatalogIO} shared by one round's reads, until it is released. */
export interface SharedCatalogIO extends CatalogIO {
   /** Refuse every later statement. */
   release(): void;
}

/** A read sent after its {@link SharedCatalogIO} was released. */
export class CatalogReadReleasedError extends Error {
   constructor() {
      super("the catalog reads were stopped");
      this.name = "CatalogReadReleasedError";
   }
}

/**
 * The I/O of {@link catalogIO}, with every `rows` statement sent one at a
 * time. A statement sent again answers from its first send, failure
 * included, so the same read asked by many models reaches the database once.
 * `completeRows` and `datasetLocations` (BigQuery's reads) pass straight
 * through. Release it when its reads are done.
 *
 * On a brokered connection (Postgres) each statement takes its own session
 * from the database's `metadata` lane (`service/sessions/broker.ts`), which
 * the broker reuses between statements: no session is held across a round,
 * so no round waits on another's, and a statement's session is read-only
 * and reset before the next caller gets it, so a `set_config` in an
 * author's SQL never reaches the next statement.
 */
export function sharedCatalogIO(connection: Connection): SharedCatalogIO {
   const base = catalogIO(connection);
   const answers = new Map<string, Promise<Record<string, unknown>[]>>();
   let released = false;
   let queue: Promise<unknown> = Promise.resolve();
   const send = (sql: string) => {
      const sent = queue.then(() => {
         if (released) throw new CatalogReadReleasedError();
         return withSessionLane("metadata", "collation", () => base.rows(sql));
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
