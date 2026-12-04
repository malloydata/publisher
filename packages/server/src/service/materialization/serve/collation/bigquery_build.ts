// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The build side of BigQuery collation: whether a `storage=` build's
 * warehouse SQL reads only strings compared byte-exact, from the catalog
 * reads of the tables it reads, or, for author SQL, column by column from a
 * dry run of the build's SQL. Read once per build, never on a query's path.
 */

import type { Connection, PersistSource } from "@malloydata/malloy";
import {
   BINARY_COLLATION,
   type BigQueryBuildUnread,
   stringsUnknownReason,
} from "../../domain/collation";
import { sourceReads } from "../../../governance/ir/source_reads";
import { type CatalogIO, catalogIO } from "./catalog_io";
import {
   BigQueryCatalog,
   columnKey,
   hostCollated,
   type HostTableCollations,
   hostUnreadReason,
   MAX_DATASET_READS,
   type PlacedTable,
   placeTable,
   type ResultCollations,
   TABLE_TYPES,
   withJobContext,
} from "./bigquery";

/**
 * Whether a `storage=` build's warehouse SQL on BigQuery reads only strings
 * compared byte-exact: `sql`, the build of `source`. A source whose tables
 * are known up front is judged from the catalog of the tables its
 * definition reads ({@link bigqueryCollatedPaths}), complete or not at all,
 * as one answer for every column. The project-wide region views are read
 * first (which needs the project's `bigquery.tables.list`); when they are
 * refused the caller (a dataset-scoped account), or read whole but prove
 * nothing of the tables (more collated datasets than one read proves, or a
 * table the project-wide read does not list), each dataset those tables are
 * in is read in its own `INFORMATION_SCHEMA` instead, which a dataset's
 * READER may read, up to {@link MAX_DATASET_READS} of them.
 *
 * Author SQL, which may read any table, is judged column by column
 * ({@link bigqueryBuildColumns}): the map answers, for each of `columns`
 * (`sql`'s output columns), true when it compares byte-exact, false when a
 * read settled that it does not, and leaves out a column it could not judge.
 *
 * On a `publisher` proxy (`host`), the tables are judged instead from what
 * the host the proxy forwards to reports of each ({@link hostCompareBinary}),
 * since the catalog reads would run through the proxy.
 *
 * Each false, and each column left out, tells `onUnread` why and where
 * ({@link BigQueryBuildUnread}): the build's column contract then records
 * the strings compared `none`, which fails closed and refuses every
 * `storage=` table built over it that compares them.
 */
export async function bigqueryBuildCompareBinary(args: {
   connection: Connection;
   source: PersistSource;
   sql: string;
   /** `sql`'s string output columns, which author SQL is judged by. */
   columns?: readonly string[];
   /** Told why, when a read failed or saw too little (the caller logs it). */
   onUnread?: (unread: BigQueryBuildUnread) => void;
   /** {@link MAX_DATASET_READS}, which a spec lowers. */
   datasetReadLimit?: number;
   /** A proxy's host's answer for a table it reads, by path. */
   host?: (tablePath: string) => Promise<HostTableCollations>;
   /**
    * The catalog reads, and a proxy's host answers, to share with the
    * caller's other reads; a build's own by default. A simulation shares
    * one across its tables, so a dataset or a host table it reads for
    * several is read once.
    */
   reads?: Map<string, Promise<unknown>>;
}): Promise<boolean | ReadonlyMap<string, boolean>> {
   const io = catalogIO(args.connection);
   const tables = sourceReads(args.source);
   if (tables !== undefined && args.host) {
      return hostCompareBinary(args, tables, args.host);
   }
   if (tables === undefined) {
      return bigqueryBuildColumns({
         io,
         connectionName: args.source.connectionName,
         sql: args.sql,
         columns: args.columns ?? [],
         onUnread: args.onUnread,
      });
   }
   let read: Awaited<ReturnType<typeof bigqueryCollatedPaths>>;
   try {
      read = await bigqueryCollatedPaths({
         reads: args.reads ?? new Map(),
         io,
         connectionName: args.source.connectionName,
         sql: args.sql,
         tables,
         datasetReadLimit: args.datasetReadLimit ?? MAX_DATASET_READS,
      });
   } catch {
      read = { known: false, unread: { reason: "read_failed" } };
   }
   if (!read.known) {
      args.onUnread?.(withJobContext(read.unread, io));
      return false;
   }
   return read.collated.size === 0;
}

/**
 * {@link bigqueryBuildCompareBinary} for known tables on a `publisher` proxy:
 * true when the host reports every one holding no collated column; false,
 * settled, when one holds one; false, told why, when the SQL names a
 * `COLLATE`, a table is on another connection or names no one table, or the
 * host did not answer for one in a way that proves it ({@link hostCollated}).
 */
async function hostCompareBinary(
   args: Parameters<typeof bigqueryBuildCompareBinary>[0],
   tables: NonNullable<ReturnType<typeof sourceReads>>,
   host: (tablePath: string) => Promise<HostTableCollations>,
): Promise<boolean> {
   const { connectionName } = args.source;
   if (/\bcollate\b/i.test(args.sql)) {
      args.onUnread?.({ reason: "collate_in_sql" });
      return false;
   }
   const placed: { path: string; table: PlacedTable }[] = [];
   for (const t of tables) {
      if (connectionName !== undefined && t.connectionName !== connectionName) {
         args.onUnread?.({ reason: "table_on_other_connection" });
         return false;
      }
      // A wildcard, or a path of one segment or more than three, names no
      // one table the host could answer for; settled, as a direct read is.
      const table = placeTable(t.table, []);
      if (table === undefined) {
         args.onUnread?.({ reason: "table_unplaceable" });
         return false;
      }
      placed.push({ path: t.table, table });
   }
   // The host is asked for each table once per simulation (`reads`),
   // however many planned tables read it, and for at most
   // HOST_READ_CONCURRENCY tables at once, as the bind asks it.
   const reads = args.reads ?? new Map<string, Promise<unknown>>();
   // By position, so the first unread told is the source's first table
   // unread, whichever answer comes back first.
   const answers: HostAnswer[] = [];
   await eachLimited(
      placed.map((p, i) => ({ ...p, i })),
      HOST_READ_CONCURRENCY,
      async ({ path, table, i }) => {
         answers[i] = await hostAnswerOnce(reads, connectionName, table, () =>
            host(path),
         );
      },
   );
   let binary = true;
   for (const [i, { table }] of placed.entries()) {
      const answered = answers[i];
      if (answered?.collated === undefined) {
         args.onUnread?.({
            reason: answered
               ? hostUnreadReason(answered.answer)
               : "host_unreachable",
            dataset: table.datasetName,
            table: table.name,
         });
         return false;
      }
      if (answered.collated.size > 0) binary = false;
   }
   return binary;
}

/** A host's answer for one table, judged; undefined when it did not answer. */
type HostAnswer =
   | {
        answer: HostTableCollations;
        collated: ReadonlyMap<string, string> | undefined;
     }
   | undefined;

/**
 * Most host reads in flight at once, per build judgement and per bind
 * (source_capability.ts, recordHostBigQuery).
 */
export const HOST_READ_CONCURRENCY = 8;

/** `fn` over `items`, at most `limit` at a time. */
export async function eachLimited<T>(
   items: readonly T[],
   limit: number,
   fn: (item: T) => Promise<void>,
): Promise<void> {
   let next = 0;
   const worker = async () => {
      while (next < items.length) await fn(items[next++]);
   };
   await Promise.all(
      Array.from({ length: Math.min(limit, items.length) }, worker),
   );
}

/**
 * `table`'s answer from the host, asked once per `reads` (a simulation's,
 * shared by its tables) and kept whether or not the host answered, as a
 * catalog read is. A read that fails or is aborted (the first asker's
 * budget ran out) answers undefined for every table that reads it, until
 * the next simulation.
 */
function hostAnswerOnce(
   reads: Map<string, Promise<unknown>>,
   connectionName: string | undefined,
   table: PlacedTable,
   ask: () => Promise<HostTableCollations>,
): Promise<HostAnswer> {
   const key = JSON.stringify([
      connectionName,
      "host_collations",
      table.dataset,
      table.name,
   ]);
   let p = reads.get(key) as Promise<HostAnswer> | undefined;
   if (!p) {
      p = ask().then(
         (answer) => ({ answer, collated: hostCollated(answer) }),
         () => undefined,
      );
      reads.set(key, p);
   }
   return p;
}

/**
 * How each of `columns`, output columns of author SQL `sql`, compares, from
 * one dry run of `sql` (`BigQueryCatalog.resultCollations`): true when the
 * connection's canary passed, the result schema names no collation for it,
 * and every table the dry run references holds no collated column; false
 * when the schema names a collation for it, or a referenced table holds a
 * collated column (settled: a rebuild reads the same); left out when the
 * dry run could not say (it failed, a script, setup SQL, too many tables, a
 * routine, a column not in the schema, a referenced table's catalog unread).
 * A `COLLATE` in `sql` needs no blanket refusal here: the dry run resolves
 * it into the result schema.
 */
async function bigqueryBuildColumns(args: {
   io: CatalogIO;
   connectionName: string | undefined;
   sql: string;
   columns: readonly string[];
   onUnread?: (unread: BigQueryBuildUnread) => void;
}): Promise<ReadonlyMap<string, boolean>> {
   const { io, columns } = args;
   let read: ResultCollations;
   try {
      read = await new BigQueryCatalog(
         new Map(),
         io,
         args.connectionName,
      ).resultCollations(
         args.sql,
         columns.map((c) => [c]),
      );
   } catch {
      args.onUnread?.(withJobContext({ reason: "read_failed" }, io));
      return new Map();
   }
   const out = new Map<string, boolean>();
   const settled = read.gap === "referenced_table_collated";
   for (const c of columns) {
      const identity = read.identities.get(columnKey([c]));
      if (identity !== undefined) out.set(c, identity === BINARY_COLLATION);
      else if (settled) out.set(c, false);
   }
   if (read.gap !== undefined) {
      args.onUnread?.(
         withJobContext({ reason: stringsUnknownReason(read.gap) }, io),
      );
   } else if ([...out.values()].some((binary) => !binary)) {
      args.onUnread?.(withJobContext({ reason: "collate_in_sql" }, io));
   }
   return out;
}

/** The collated column paths read, or unknown with what did not read. */
type CollatedPaths =
   | { known: false; unread: BigQueryBuildUnread }
   | {
        known: true;
        collated: ReadonlyMap<string, ReadonlySet<string>>;
        catalog: BigQueryCatalog;
     };

/**
 * The collated column paths of the tables BigQuery `sql` reads, from the
 * catalog through `io`, or unknown, with what did not read, when they
 * cannot be read whole.
 */
async function bigqueryCollatedPaths(args: {
   reads: Map<string, Promise<unknown>>;
   io: CatalogIO;
   connectionName: string | undefined;
   sql: string;
   tables: NonNullable<ReturnType<typeof sourceReads>>;
   datasetReadLimit: number;
}): Promise<CollatedPaths> {
   // The catalog, once made: an unread whose project's project-wide read
   // was refused the caller for want of a permission says so
   // (`projectReadDenied`), which a rebuild does not change. A bare 403, or
   // a refusal of another project, does not.
   let catalog: BigQueryCatalog | undefined;
   const unknown = (unread: BigQueryBuildUnread) =>
      ({
         known: false,
         unread: catalog?.projectReadRefused(unread.project)
            ? { ...unread, projectReadDenied: true as const }
            : unread,
      }) as const;
   const { sql, tables, connectionName } = args;
   // The table being read, for a read that throws.
   let at: Omit<BigQueryBuildUnread, "reason"> = {};
   try {
      if (/\bcollate\b/i.test(sql))
         return unknown({ reason: "collate_in_sql" });
      catalog = new BigQueryCatalog(args.reads, args.io, connectionName);
      const cat = catalog;
      const { job } = cat;
      if (job.projects.length === 0) {
         return unknown({ reason: "no_job_project" });
      }
      const placed: PlacedTable[] = [];
      for (const t of tables) {
         // A table on another connection is not this query's to place.
         if (
            connectionName !== undefined &&
            t.connectionName !== connectionName
         ) {
            return unknown({ reason: "table_on_other_connection" });
         }
         const p = placeTable(t.table, job.projects);
         if (p === undefined) return unknown({ reason: "table_unplaceable" });
         placed.push(p);
      }
      // Why not every project in `projects` is read and free of collated
      // columns, or undefined when every one is: what author SQL and a view
      // are served under.
      const unclean = async (
         projects: Iterable<string>,
         where: Omit<BigQueryBuildUnread, "reason" | "project"> = {},
      ): Promise<BigQueryBuildUnread | undefined> => {
         for (const project of projects) {
            const d = await cat.collatedDatasets(project);
            if (d === undefined) {
               return { reason: "project_unread", project, ...where };
            }
            if (d.size > 0) {
               return { reason: "project_collated", project, ...where };
            }
         }
         return undefined;
      };
      // Every table known and the project-wide region views refused the
      // caller (a dataset-scoped account): each dataset's own catalog,
      // which a dataset's READER may read.
      const perDataset = async (): Promise<CollatedPaths> => {
         const collated = new Map<string, Set<string>>();
         for (const t of placed) {
            const where = { dataset: t.datasetName, table: t.name };
            at = { project: t.projects[0], ...where };
            let listed: Awaited<ReturnType<BigQueryCatalog["datasetTables"]>>;
            try {
               listed = await cat.datasetTables(t.dataset);
            } catch {
               return unknown({ reason: "dataset_unread", ...at });
            }
            const datasetTable = listed.get(t.name);
            if (datasetTable === undefined) {
               return unknown({ reason: "dataset_table_not_listed", ...at });
            }
            // A view's columns carry no collation of what it reads: proved
            // only by its whole project holding no collated column.
            if (!TABLE_TYPES.has(datasetTable.type)) {
               const why = await unclean(t.projects, {
                  ...where,
                  tableType: datasetTable.type,
               });
               if (why) return unknown(why);
               continue;
            }
            addCollated(collated, datasetTable.collated);
         }
         return { known: true, collated, catalog: cat };
      };
      const regionWide = async (): Promise<CollatedPaths> => {
         const types = await cat.tableTypes(placed);
         // A failed read answers live (a refused one is read per dataset
         // instead, below); only a project with no region to read is read
         // dataset by dataset here.
         if (types === undefined) {
            return unknown({
               reason: "table_types_unread",
               project: cat.tableTypesFailedOn ?? placed[0]?.projects[0],
            });
         }
         const collated = new Map<string, Set<string>>();
         for (const t of placed) {
            const where = { dataset: t.datasetName, table: t.name };
            at = { project: t.projects[0], ...where };
            if (types !== "no_region") {
               // Coverage, by table: the project-wide read must see it.
               const type = t.projects
                  .map((p) => types.get(`${p}.${t.datasetName}.${t.name}`))
                  .find((x) => x !== undefined);
               if (type === undefined) {
                  return unknown({ reason: "table_not_listed", ...at });
               }
               if (!TABLE_TYPES.has(type)) {
                  const why = await unclean(t.projects, {
                     ...where,
                     tableType: type,
                  });
                  if (why) return unknown(why);
                  continue;
               }
               let inCollated = false;
               for (const p of t.projects) {
                  const d = await cat.collatedDatasets(p);
                  if (d === undefined) {
                     return unknown({
                        reason: "project_unread",
                        ...at,
                        project: p,
                     });
                  }
                  if (d.has(t.datasetName)) inCollated = true;
               }
               if (!inCollated) continue;
            }
            const datasetTable = (await cat.datasetTables(t.dataset)).get(
               t.name,
            );
            // Coverage, by table: the dataset's read must see it, as a table.
            if (
               datasetTable === undefined ||
               !TABLE_TYPES.has(datasetTable.type)
            ) {
               return unknown({
                  reason: "dataset_table_not_listed",
                  ...at,
                  ...(datasetTable ? { tableType: datasetTable.type } : {}),
               });
            }
            addCollated(collated, datasetTable.collated);
         }
         return { known: true, collated, catalog: cat };
      };
      const wide = await regionWide();
      // The project-wide read refused the caller, or read whole but could
      // prove nothing of these tables (too many collated datasets, or a
      // table it does not list): each dataset's own read proves them on its
      // own. A failed or transient read is not retried this way.
      const structural =
         !wide.known &&
         (wide.unread.reason === "table_not_listed" ||
            (wide.unread.reason === "project_unread" &&
               cat.projectReadOverflowed(wide.unread.project)));
      if (
         !wide.known &&
         (cat.projectReadDenied || structural) &&
         new Set(placed.map((t) => t.dataset)).size <= args.datasetReadLimit
      ) {
         at = {};
         return await perDataset();
      }
      return wide;
   } catch {
      return unknown({ reason: "read_failed", ...at });
   }
}

/** `table`'s collated paths added to `collated`, by path. */
function addCollated(
   collated: Map<string, Set<string>>,
   table: ReadonlyMap<string, string>,
): void {
   for (const [path, c] of table) {
      let set = collated.get(path);
      if (!set) {
         set = new Set();
         collated.set(path, set);
      }
      set.add(c);
   }
}
