// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The Postgres dialect's collation reader. A Postgres column carries its own
 * collation, read with `pg_collation_for` from the source's SQL or from a
 * table's catalog row, and judged by provider and locale (never by name);
 * the database's default collation is read for what a literal or a given
 * compares under. Each collation can also be read as its resolved identity,
 * for a database table judged against its source.
 */

import {
   type Collation,
   PG_COLLATION_COLUMNS,
   PG_COLLATION_IDENTITY,
   PG_DEFAULT_COLLATION_FROM,
   postgresJudged,
} from "../../domain/collation";
import { causeChain } from "../../../../driver_errors";
import type { CollationReader, CatalogIO } from "./catalog_io";
import { sqlString } from "../../../quoting";

/** Postgres rows, which Malloy's Postgres connection reads from a `row` column. */
function pgRows(
   io: CatalogIO,
   sql: string,
): Promise<Record<string, unknown>[]> {
   return io.rows(`SELECT row_to_json(t) AS row FROM (${sql}) t`);
}

/**
 * Whether `err` is Postgres refusing `pg_collation_for` of a type that takes
 * no collation (a `bytea`, an `interval`): SQLSTATE 42804, "collations are
 * not supported by type ...". The one failure that is about a column, not
 * the database, so the only one worth reading again column by column.
 */
export function isUncollatableType(err: unknown): boolean {
   return (err as { code?: unknown } | undefined)?.code === "42804";
}

/**
 * Whether `err` (or an error it wraps, by `cause`) is one only a column can
 * cause, which the same columns read one at a time confine to that column:
 * a type that takes no collation (42804, a `bytea` or an `interval` Malloy
 * reads as a string) or a value the column cannot read (class 22, data
 * exception, such as 22012 or 22P02). Every other failure is the source's or
 * the database's (a read-only transaction refusing a write, 25006; a lock
 * timeout, 55P03; a missing table, 42P01; a refused or lost connection), and
 * would fail every column the same way.
 */
export function isColumnError(err: unknown): boolean {
   for (const e of causeChain(err)) {
      const code = (e as { code?: unknown }).code;
      if (code === "42804") return true;
      if (typeof code === "string" && /^22[0-9A-Z]{3}$/.test(code)) {
         return true;
      }
   }
   return false;
}

/** The Postgres database's default collation, as {@link postgresJudged} reads it. */
async function postgresDefaultCollation(io: CatalogIO): Promise<Collation> {
   const [row] = await pgRows(
      io,
      `SELECT ${PG_COLLATION_COLUMNS} FROM pg_collation c, pg_database d WHERE c.collname = 'default' AND d.datname = current_database()`,
   );
   return postgresJudged(row);
}

/**
 * Malloy's Postgres query SQL with its final stage taken off: a compiled
 * query ends `SELECT row_to_json(finalStage) as row FROM <stage> AS
 * finalStage`, one JSON column with no collation, so the probe reads the
 * stage it wraps instead, whose `probe_value` keeps its column's collation.
 * SQL with no such stage is returned as it is.
 */
export function unfinalizedPostgresSQL(sql: string): string {
   return sql.replace(
      /\bSELECT row_to_json\(finalStage\) as row FROM (__stage\d+) AS finalStage\s*$/,
      "SELECT * FROM $1",
   );
}

/**
 * A Postgres column's collation, read from the source's own SQL
 * (`pg_collation_for`, looked up by its OID): binary under a libc `C` or
 * `POSIX`, deterministic under any other deterministic collation, the
 * database default included.
 */
async function postgresCollation(
   io: CatalogIO,
   sql: string,
): Promise<Collation> {
   const [row] = await pgRows(
      io,
      `SELECT ${PG_COLLATION_COLUMNS} FROM pg_collation c, pg_database d WHERE c.oid = (pg_collation_for((SELECT q.probe_value FROM (${sql}) q LIMIT 1)))::regcollation AND d.datname = current_database()`,
   );
   return postgresJudged(row);
}

/** The identity of the collation `sql`'s `probe_value` compares under. */
async function postgresCollationIdentity(
   io: CatalogIO,
   sql: string,
): Promise<string | undefined> {
   const [row] = await pgRows(
      io,
      `SELECT ${PG_COLLATION_IDENTITY} AS id FROM pg_collation c, pg_database d WHERE c.oid = (pg_collation_for((SELECT q.probe_value FROM (${sql}) q LIMIT 1)))::regcollation AND d.datname = current_database()`,
   );
   return typeof row?.id === "string" ? row.id : undefined;
}

/** The identity of the database's default collation. */
async function postgresDefaultIdentity(
   io: CatalogIO,
): Promise<string | undefined> {
   const [row] = await pgRows(
      io,
      `SELECT ${PG_COLLATION_IDENTITY} AS id ${PG_DEFAULT_COLLATION_FROM}`,
   );
   return typeof row?.id === "string" ? row.id : undefined;
}

/**
 * Every column of a Postgres table, by name: its collation's identity, or
 * null for a column that has none (not a string).
 */
async function postgresColumnIdentities(
   io: CatalogIO,
   tablePath: string,
): Promise<Map<string, string | null>> {
   const path = sqlString(tablePath, "postgres");
   const columns = await pgRows(
      io,
      `SELECT a.attname AS col, CASE WHEN a.attcollation = 0 THEN NULL ELSE (SELECT ${PG_COLLATION_IDENTITY} FROM pg_collation c, pg_database d WHERE c.oid = a.attcollation AND d.datname = current_database()) END AS id FROM pg_attribute a WHERE a.attrelid = ${path}::regclass AND a.attnum > 0 AND NOT a.attisdropped`,
   );
   return new Map(
      columns.map((c) => [
         String(c.col),
         typeof c.id === "string" ? c.id : null,
      ]),
   );
}

/**
 * A Postgres table's collatable columns, together: binary when every one is
 * `C`/`POSIX`, deterministic when every one is deterministic, else unknown.
 */
async function postgresTableCollation(
   io: CatalogIO,
   tablePath: string,
): Promise<Collation> {
   const path = sqlString(tablePath, "postgres");
   const columns = await pgRows(
      io,
      `SELECT ${PG_COLLATION_COLUMNS} FROM pg_attribute a JOIN pg_collation c ON c.oid = a.attcollation, pg_database d WHERE a.attrelid = ${path}::regclass AND a.attnum > 0 AND NOT a.attisdropped AND d.datname = current_database()`,
   );
   const judged = columns.map(postgresJudged);
   if (judged.includes("unknown")) return "unknown";
   return judged.includes("deterministic") ? "deterministic" : "binary";
}

/** Whether the catalog lists the table at `tablePath` (`to_regclass`). */
async function postgresTableListed(
   io: CatalogIO,
   tablePath: string,
): Promise<boolean> {
   const [row] = await pgRows(
      io,
      `SELECT to_regclass(${sqlString(tablePath, "postgres")}) IS NULL AS missing`,
   );
   return row?.missing !== true;
}

/** The Postgres dialect's reads: a column's collation, and its identity. */
interface PostgresCollationReader extends CollationReader {
   readonly scope: "column";
   /** The database's default collation, judged. */
   defaultCollation(io: CatalogIO): Promise<Collation>;
   /**
    * The identity of the collation the `probe_value` of `sql` (a compiled
    * query, its final stage taken off here) compares under.
    */
   collationIdentity(io: CatalogIO, sql: string): Promise<string | undefined>;
   /** The identity of the database's default collation. */
   defaultIdentity(io: CatalogIO): Promise<string | undefined>;
   /** Every column of a table, by name: its collation's identity, or null. */
   columnIdentities(
      io: CatalogIO,
      tablePath: string,
   ): Promise<Map<string, string | null>>;
}

/** The Postgres dialect's reader. */
export const POSTGRES_COLLATION: PostgresCollationReader = Object.freeze({
   scope: "column" as const,
   sourceColumns: (io: CatalogIO, sql: string) =>
      postgresCollation(io, unfinalizedPostgresSQL(sql)),
   storedTable: postgresTableCollation,
   tableListed: postgresTableListed,
   defaultCollation: postgresDefaultCollation,
   collationIdentity: (io: CatalogIO, sql: string) =>
      postgresCollationIdentity(io, unfinalizedPostgresSQL(sql)),
   defaultIdentity: postgresDefaultIdentity,
   columnIdentities: postgresColumnIdentities,
});
