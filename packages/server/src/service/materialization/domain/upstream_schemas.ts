// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The warehouse column types of the tables a persist source's build reads,
 * as one package load read them from each warehouse's catalog. A source's
 * text address folds in the columns it reads (service/address/
 * stored_address.ts, `upstreamFold`), so a table retyped upstream moves the
 * address of every source that reads it and its table is rebuilt.
 *
 * A reading is per table, keyed by connection and the table path as the
 * model writes it ({@link upstreamTableKey}): its columns with their native
 * types (`NUMERIC(12,4)`, `FLOAT64`, `DOUBLE`), or why it holds none
 * ({@link UnreadReason}): what the catalog holds (`not_found`, `ambiguous`,
 * `unparseable`), or a failed read with no earlier reading of the table
 * known. A failed read gives the sources that read the table no address
 * until a read succeeds.
 *
 * Pure, and plain data, so it crosses the package-load worker.
 */

import type { Connection } from "@malloydata/malloy";
import type { components } from "../../../api";
import { isFailedRead, type UnreadReason } from "./types";

/** One table's columns as its warehouse's catalog names their types. */
export type UpstreamTableSchema = components["schemas"]["UpstreamTableSchema"];

/** One table's reading: its columns, or why there are none. */
export type UpstreamSchemaReading =
   | {
        columns: { name: string; nativeType: string }[];
        /**
         * The dialect the types are named in (Snowflake's `FLOAT` is a
         * double, DuckDB's a float4). Not folded into the address: the
         * connection's digest already is.
         */
        dialect?: string;
        /**
         * An earlier reading that answers in place of a newer one, which
         * failed or differs, so no address moves: not what the table holds
         * now, so never kept in a version's contract. Never folded into an
         * address.
         */
        standIn?: true;
     }
   | {
        /**
         * Why there are no columns. The catalog's own answer: `unparseable`
         * (the dialect gives the table no catalog to read), `not_found` (the
         * catalog holds no such table: one not created yet, or one behind a
         * proxy that lists it nowhere), `ambiguous` (an unqualified name the
         * catalog holds in more than one schema). No change of a column's type
         * would show, so a source that reads one has no address. A failed read
         * ({@link isFailedRead}: the connection, the catalog query or its
         * time bound failed, or the table was not read) is transient, so the
         * plan refuses each source that reads it until a read succeeds.
         */
        unread: UnreadReason;
        /**
         * With a failed read: the catalog read's error, its credentials and
         * storage URLs redacted, for the plan's refusal to name. Never folded
         * into an address.
         */
        detail?: string;
        /**
         * With a failed read: this server's session broker turned it away
         * (`sessionBrokerRefusal`), so it says nothing of the table, and the
         * sources that read it are left out of the plan as
         * `upstream_check_incomplete` rather than refused. Never folded into
         * an address.
         */
        brokerRefused?: true;
        /**
         * With a failed read made for a version's inputs: reading again
         * would be refused again, by Publisher, or by the database for want
         * of a right to its catalog. Never folded into an address.
         */
        refused?: true;
     };

/** Every table a plan's sources read, by {@link upstreamTableKey}. */
export type UpstreamSchemaReadings = Readonly<
   Record<string, UpstreamSchemaReading>
>;

/** One table a build reads, as the plan's `reads` names it. */
export interface UpstreamTable {
   connectionName: string;
   table: string;
}

/**
 * A column of a table a build reads: what a stored column is a plain copy
 * of, when it is one (`TablePlan.columnOrigins`).
 */
export interface UpstreamColumn extends UpstreamTable {
   /** The column's name in that table. */
   column: string;
}

/**
 * The warehouse column each stored column of a source is a plain copy of,
 * from its compiled `SourceDef` (`def`), by the name its build SQL emits the
 * column under (the field's `name`, which a rename keeps beside its `as`):
 * every column of a `.table()` source's own relation, and every column a
 * query-shaped source selects unchanged, in one `select:` stage, from such
 * a column of the source it runs on (`src -> { select: a, b }`, the shape
 * of a `#(materialize)` build source). A field with an expression or a
 * join, a grouping or aggregating stage, a `.sql()` source and a source
 * named by reference rather than inlined have none.
 */
export function columnOriginsOf(
   def: unknown,
): ReadonlyMap<string, UpstreamColumn> {
   return new Map(plainColumns(def, 0).map((c) => [c.name, c.origin]));
}

/** One stored column that copies a warehouse column, and the name the source reads it by. */
interface PlainColumn {
   name: string;
   active: string;
   origin: UpstreamColumn;
}

/** A field definition, as {@link plainColumns} reads it. */
interface FieldDefLike {
   name?: unknown;
   as?: unknown;
   e?: unknown;
   join?: unknown;
}

/** {@link columnOriginsOf}'s walk, with the name each column is read by. */
function plainColumns(def: unknown, depth: number): PlainColumn[] {
   const d = def as {
      type?: unknown;
      tablePath?: unknown;
      connection?: unknown;
      fields?: unknown;
      query?: { structRef?: unknown; pipeline?: unknown };
   } | null;
   if (depth > 16 || !d || !Array.isArray(d.fields)) return [];
   const plain = (d.fields as FieldDefLike[]).filter(
      (f): f is FieldDefLike & { name: string } =>
         typeof f.name === "string" &&
         f.e === undefined &&
         f.join === undefined,
   );
   const named = (
      f: { name: string; as?: unknown },
      origin: UpstreamColumn,
   ) => ({
      name: f.name,
      active: typeof f.as === "string" ? f.as : f.name,
      origin,
   });
   if (d.type === "table") {
      const { tablePath, connection } = d;
      if (typeof tablePath !== "string" || typeof connection !== "string") {
         return [];
      }
      return plain.map((f) =>
         named(f, {
            connectionName: connection,
            table: tablePath,
            column: f.name,
         }),
      );
   }
   const stages = d.query?.pipeline;
   const stage =
      Array.isArray(stages) && stages.length === 1 ? stages[0] : undefined;
   const ref = d.query?.structRef;
   // A `select:` stage copies each field it names; a `group_by:` stage (a
   // rollup's) copies each value it groups by, once per group.
   const stageType = (stage as { type?: unknown } | undefined)?.type;
   if (
      d.type !== "query_source" ||
      (stageType !== "project" && stageType !== "reduce") ||
      !ref ||
      typeof ref !== "object"
   ) {
      return [];
   }
   const base = new Map(
      plainColumns(ref, depth + 1).map((c) => [c.active, c.origin]),
   );
   const selected = new Map<string, UpstreamColumn>();
   for (const qf of ((stage as { queryFields?: unknown }).queryFields ??
      []) as {
      type?: unknown;
      path?: unknown;
   }[]) {
      const path = qf.path;
      if (qf.type !== "fieldref" || !Array.isArray(path) || path.length !== 1) {
         continue;
      }
      const origin = base.get(path[0] as string);
      if (origin) selected.set(path[0] as string, origin);
   }
   return plain.flatMap((f) => {
      const origin = selected.get(f.name);
      return origin ? [named(f, origin)] : [];
   });
}

/**
 * The warehouse type of each stored column in `origins`, by its stored
 * name, from `readings` ({@link upstreamColumnType}); undefined when none is
 * known. What a `storage=` build judges each column's `gateExact` by.
 */
export function upstreamTypesOf(
   origins: ReadonlyMap<string, UpstreamColumn> | undefined,
   readings: UpstreamSchemaReadings | undefined,
): ReadonlyMap<string, { dialect: string; nativeType: string }> | undefined {
   if (!origins || !readings) return undefined;
   const types = new Map<string, { dialect: string; nativeType: string }>();
   for (const [name, origin] of origins) {
      const type = upstreamColumnType(origin, readings);
      if (type) types.set(name, type);
   }
   return types.size > 0 ? types : undefined;
}

/**
 * The type `column` has in its table's reading, with the dialect the type is
 * named in, or undefined: the table holds no reading, an unread one or one
 * with no dialect, or not exactly one column of that name (matched exactly,
 * else case-blind).
 */
function upstreamColumnType(
   column: UpstreamColumn,
   readings: UpstreamSchemaReadings | undefined,
): { dialect: string; nativeType: string } | undefined {
   const reading = readings?.[upstreamTableKey(column)];
   if (!reading || "unread" in reading || !reading.dialect) return undefined;
   const exact = reading.columns.filter((c) => c.name === column.column);
   const folded = reading.columns.filter(
      (c) => c.name.toLowerCase() === column.column.toLowerCase(),
   );
   const found =
      exact.length === 1
         ? exact[0]
         : folded.length === 1
           ? folded[0]
           : undefined;
   return found
      ? { dialect: reading.dialect, nativeType: found.nativeType }
      : undefined;
}

/** The key of one table's reading: its connection and its path. */
export function upstreamTableKey(table: UpstreamTable): string {
   return JSON.stringify([table.connectionName, table.table]);
}

/**
 * Whether the plan does not know the columns of `table`: its read failed, or
 * `readings` hold nothing of it, since a load takes what the version's contract
 * holds and reads no database for the rest. A file of the package needs no
 * reading, as an address holds the file.
 */
export function isUnreadTable(
   table: UpstreamTable,
   readings: UpstreamSchemaReadings,
   packageFiles?: ReadonlyMap<string, readonly unknown[]>,
): boolean {
   const key = upstreamTableKey(table);
   const reading = readings[key];
   if (!reading) return !packageFiles?.get(key)?.length;
   return "unread" in reading && isFailedRead(reading.unread);
}

/**
 * The tables a build of a source reading `reads` read, with their readings,
 * as a manifest entry records them (`ManifestEntry.upstreamSchemas`).
 * Undefined when none of them has a reading.
 */
export function upstreamSchemasOf(
   reads: readonly UpstreamTable[] | undefined,
   readings: UpstreamSchemaReadings | undefined,
): UpstreamTableSchema[] | undefined {
   if (!reads || !readings) return undefined;
   const out: UpstreamTableSchema[] = [];
   for (const table of reads) {
      const reading = readings[upstreamTableKey(table)];
      if (!reading) continue;
      out.push({
         connectionName: table.connectionName,
         table: table.table,
         ...("unread" in reading
            ? { unread: reading.unread }
            : {
                 columns: reading.columns.map((c) => ({ ...c })),
                 ...(reading.dialect ? { dialect: reading.dialect } : {}),
              }),
      });
   }
   return out.length === 0 ? undefined : out;
}

/**
 * The output columns of a `.sql()` source's schema, as a compile or a live
 * describe answers it: `rawType` where Malloy kept the warehouse's own type,
 * else Malloy's.
 */
export function sqlOutputColumns(struct: unknown): {
   columns: { name: string; nativeType: string }[];
   dialect?: string;
} {
   const { fields, dialect } = struct as Record<string, unknown>;
   const columns = (Array.isArray(fields) ? fields : []).flatMap((f) => {
      const field = f as Record<string, unknown>;
      const column = field.as ?? field.name;
      if (typeof column !== "string" || field.e !== undefined) return [];
      const nativeType =
         typeof field.rawType === "string"
            ? field.rawType
            : [field.type, field.numberType].filter(Boolean).join(":");
      return [{ name: column, nativeType: String(nativeType) }];
   });
   return typeof dialect === "string" ? { columns, dialect } : { columns };
}

/**
 * The live or recorded types of the upstream columns one table's build reads,
 * in its text address's own fold: what its ledger entry keeps
 * (`LedgerEntry.upstreamTypes`) and an incremental refresh compares.
 */
export type UpstreamTypes = readonly unknown[];

/** What a reading needs of a connection. */
export type UpstreamReadConnection = Pick<
   Connection,
   "runSQL" | "dialectName"
> & {
   getDigest?(): string | Promise<string>;
};

/** A package's extract-bound view of a managed connection. */
export interface ExtractBoundView {
   /** The storage destination's name for the catalog, which the view's table paths carry; absent with no destination. */
   catalog?: string;
}

/** The view that connection `connectionName` is; undefined when it is none. */
export type ExtractBoundLookup = (
   connectionName: string,
) => Promise<ExtractBoundView | undefined>;

/**
 * Reads upstream tables' catalog types on the main thread
 * (run/upstream_schema_read.ts). The package-load pool answers a worker's
 * request with the one its job was handed, so it imports no run/ code.
 */
export type UpstreamSchemaReader = (args: {
   tables: readonly UpstreamTable[];
   connection: (connectionName: string) => Promise<UpstreamReadConnection>;
   refresh: boolean;
   /** False: a read that fails reads as failed, never as the last reading. */
   keepLastOnFailure?: boolean;
   /** False: read without recording (`readUpstreamSchemas`). */
   recordReading?: boolean;
   /** Readings to keep as the tables' last ones, read for nothing (`readUpstreamSchemas`). */
   remember?: Readonly<Record<string, UpstreamSchemaReading>>;
   /** The connection digest each `remember` reading was read on (`readUpstreamSchemas`). */
   rememberDigests?: Readonly<Record<string, string>>;
   /** Filled with each connection's digest, by name (`readUpstreamSchemas`). */
   digestsRead?: Map<string, string>;
   /** Filled with each table whose read failed, by `upstreamTableKey`. */
   failures?: Map<string, { transient: boolean; detail?: string }>;
   /**
    * When the load the read serves must end (epoch ms), for a caller outside
    * that load's async context (the package-load pool answering its worker):
    * a read the session broker turns away is retried until then, less one
    * read's bound (`readUpstreamSchemas`).
    */
   deadline?: number;
   /** A connection that is a package's extract-bound view (`readUpstreamSchemas`). */
   extractBound?: ExtractBoundLookup;
}) => Promise<Record<string, UpstreamSchemaReading>>;
