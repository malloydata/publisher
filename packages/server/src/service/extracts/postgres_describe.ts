// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * An extract query's result columns as Postgres types them, read at load
 * with no row read and no object created, so it works for a role without
 * `TEMP` and on a hot standby:
 *
 *  - types: a named prepared statement over `SELECT * FROM (<sql>) LIMIT 0`,
 *    whose row description carries each column's type and typmod (Malloy's
 *    own types drop the typmod) and, for a plain projection of a table
 *    column, that column's table and number;
 *  - a plain projection is then read from the table's catalog row: its
 *    declared type (a domain, which the wire reports as its base type) and
 *    its collation;
 *  - any other text column's collation is `pg_collation_for` of a scalar
 *    subquery over the column, which has a collation with no row;
 *  - each type is resolved through domains (`typbasetype`, recursively),
 *    arrays (`typelem`) and composite types (`typrelid`) to its base types.
 *
 * `sum`, `min` and `max` over a `numeric(p,s)` (or integer) column keep its
 * scale: Postgres types the result a bare `numeric`, so the column the
 * aggregate reads, which the query's IR names, is described as well.
 */

import {
   PG_COLLATION_COLUMNS,
   postgresJudged,
} from "../materialization/domain/collation";
import { unfinalizedPostgresSQL } from "../materialization";
import type {
   ExtractColumnOrigin,
   ExtractColumnShape,
} from "../governance/ir/extract_columns";
import type {
   DescribedColumn,
   OriginType,
   TextComparison,
} from "./extract_types";

/** The part of a `pg` client the describe uses. */
export interface PgDescribeSession {
   query(
      config: string | { name?: string; text: string; values?: unknown[] },
      values?: unknown[],
   ): Promise<{
      rows: Record<string, unknown>[];
      fields: {
         name: string;
         tableID: number;
         columnID: number;
         dataTypeID: number;
         dataTypeModifier: number;
      }[];
   }>;
}

/** A Postgres double-quoted identifier. */
function pgIdent(name: string): string {
   return `"${name.replace(/"/g, '""')}"`;
}

/** `numeric`'s precision and scale from its typmod, as Postgres 15+ packs a negative scale. */
export function numericTypmod(
   typmod: number,
): { precision: number; scale: number } | undefined {
   if (typmod < 4) return undefined;
   const packed = typmod - 4;
   return {
      precision: (packed >> 16) & 0xffff,
      scale: ((packed & 0x7ff) ^ 1024) - 1024,
   };
}

/** Widest DECIMAL DuckDB holds. */
const DUCKDB_MAX_PRECISION = 38;

/** A `numeric(p,s)` as DuckDB holds it, or why it does not. */
function numericType(origin: string, typmod: number, bare: string): OriginType {
   const n = numericTypmod(typmod);
   if (n === undefined) return { kind: "unconstrained", origin, reason: bare };
   if (
      n.precision > DUCKDB_MAX_PRECISION ||
      n.scale < 0 ||
      n.scale > n.precision
   ) {
      return {
         kind: "unconstrained",
         origin,
         reason: `${origin}, past what DuckDB's DECIMAL(38) holds`,
      };
   }
   return {
      kind: "scalar",
      origin,
      duckdb: `DECIMAL(${n.precision},${n.scale})`,
   };
}

/** The `pg_catalog` base types an extract holds exactly, as DuckDB types them. */
const PG_EXACT: Readonly<Record<string, string>> = {
   int2: "BIGINT",
   int4: "BIGINT",
   int8: "BIGINT",
   float4: "DOUBLE",
   float8: "DOUBLE",
   bool: "BOOLEAN",
   date: "DATE",
   timestamp: "TIMESTAMP",
   timestamptz: "TIMESTAMP WITH TIME ZONE",
   text: "VARCHAR",
   varchar: "VARCHAR",
   bpchar: "VARCHAR",
   name: "VARCHAR",
};

/** The integer types, whose aggregates have scale 0. */
const PG_INTEGERS = new Set(["int2", "int4", "int8"]);

/** The cast each unmapped `pg_catalog` type takes, when one other than text fits. */
const PG_CASTS: Readonly<Record<string, string>> = {
   money: '::"numeric(38,2)"',
};

interface TypeRow {
   typname: string;
   nspname: string;
   typtype: string;
   typbasetype: number;
   typtypmod: number;
   typelem: number;
   typcategory: string;
   typrelid: number;
   typlen: number;
   formatted: string;
}

/** A column of a composite type, or of a table. */
interface AttributeRow {
   attname: string;
   atttypid: number;
   atttypmod: number;
   attcollation: number;
}

/** A type as the describe resolves it, before text comparison is read. */
interface Resolved {
   type: OriginType;
   /** The type's name when it is a base type of `pg_catalog` (or `citext`). */
   base?: string;
}

/** The catalog reads of one describe, each type read once. */
class PgCatalog {
   private readonly types = new Map<string, Promise<TypeRow | undefined>>();

   constructor(private readonly session: PgDescribeSession) {}

   typeRow(oid: number, typmod: number): Promise<TypeRow | undefined> {
      const key = `${oid}:${typmod}`;
      let row = this.types.get(key);
      if (!row) {
         row = this.session
            .query(
               "SELECT t.typname, n.nspname, t.typtype, t.typbasetype::int AS typbasetype, t.typtypmod, t.typelem::int AS typelem, t.typcategory, t.typrelid::int AS typrelid, t.typlen, format_type(t.oid, $2::int) AS formatted FROM pg_type t JOIN pg_namespace n ON n.oid = t.typnamespace WHERE t.oid = $1::oid",
               [oid, typmod],
            )
            .then((r) => r.rows[0] as unknown as TypeRow | undefined);
         this.types.set(key, row);
      }
      return row;
   }

   async attributes(relid: number): Promise<AttributeRow[]> {
      const r = await this.session.query(
         "SELECT attname, atttypid::int AS atttypid, atttypmod, attcollation::int AS attcollation FROM pg_attribute WHERE attrelid = $1::oid AND attnum > 0 AND NOT attisdropped ORDER BY attnum",
         [relid],
      );
      return r.rows as unknown as AttributeRow[];
   }

   async attribute(
      relid: number,
      attnum: number,
   ): Promise<AttributeRow | undefined> {
      const r = await this.session.query(
         "SELECT attname, atttypid::int AS atttypid, atttypmod, attcollation::int AS attcollation FROM pg_attribute WHERE attrelid = $1::oid AND attnum = $2::int2",
         [relid, attnum],
      );
      return r.rows[0] as unknown as AttributeRow | undefined;
   }

   /** How collation `oid` compares, from its catalog row. */
   async collation(oid: number): Promise<TextComparison> {
      const r = await this.session.query(
         `SELECT ${PG_COLLATION_COLUMNS} FROM pg_collation c, pg_database d WHERE c.oid = $1::oid AND d.datname = current_database()`,
         [oid],
      );
      return judgedCollation(r.rows[0]);
   }

   /**
    * How output `column` of `body` compares (`pg_collation_for` of a scalar
    * subquery, which reads no row), or unknown when the read fails; under a
    * savepoint, so a failure leaves the describe's transaction usable.
    */
   async resultCollation(
      body: string,
      column: string,
   ): Promise<TextComparison> {
      await this.session.query("SAVEPOINT extract_collation");
      let r: Awaited<ReturnType<PgDescribeSession["query"]>>;
      try {
         r = await this.session.query(
            `SELECT ${PG_COLLATION_COLUMNS} FROM pg_collation c, pg_database d WHERE c.oid = (pg_collation_for((SELECT q.${pgIdent(column)} FROM (${body}) q LIMIT 0)))::regcollation AND d.datname = current_database()`,
         );
         await this.session.query("RELEASE SAVEPOINT extract_collation");
      } catch (err) {
         await this.session.query("ROLLBACK TO SAVEPOINT extract_collation");
         return {
            kind: "unknown",
            reason: `the collation read failed: ${err instanceof Error ? err.message : String(err)}`,
         };
      }
      if (r.rows.length === 0) {
         return {
            kind: "unknown",
            reason: "the column's collation is indeterminate",
         };
      }
      return judgedCollation(r.rows[0]);
   }

   /**
    * `t` resolved: a domain to its base (keeping the domain's name, and
    * its typmod when the column has none), an array to its element, a
    * composite to its attributes, a base type by name.
    */
   async resolve(oid: number, typmod: number, depth = 0): Promise<Resolved> {
      const row = depth > 32 ? undefined : await this.typeRow(oid, typmod);
      if (!row) {
         return { type: { kind: "unmapped", origin: `type ${oid}` } };
      }
      const origin = row.formatted;
      if (row.typtype === "d") {
         const inner = await this.resolve(
            row.typbasetype,
            typmod !== -1 ? typmod : row.typtypmod,
            depth + 1,
         );
         return {
            ...inner,
            type: { ...inner.type, origin } as OriginType,
         };
      }
      if (row.typcategory === "A" && row.typelem !== 0 && row.typlen === -1) {
         const element = await this.resolve(row.typelem, typmod, depth + 1);
         return { type: { kind: "list", origin, element: element.type } };
      }
      if (row.typtype === "c" && row.typrelid !== 0) {
         const fields = [];
         for (const a of await this.attributes(row.typrelid)) {
            const member = await this.resolve(
               a.atttypid,
               a.atttypmod,
               depth + 1,
            );
            fields.push({ name: a.attname, type: member.type });
         }
         return { type: { kind: "struct", origin, fields } };
      }
      if (row.typtype === "b" && row.typname === "citext") {
         return {
            type: { kind: "scalar", origin, duckdb: "VARCHAR" },
            base: "citext",
         };
      }
      if (row.typtype === "b" && row.nspname === "pg_catalog") {
         if (row.typname === "numeric") {
            return {
               type: numericType(origin, typmod, "a bare numeric column"),
               base: "numeric",
            };
         }
         const exact = PG_EXACT[row.typname];
         if (exact !== undefined) {
            return {
               type: { kind: "scalar", origin, duckdb: exact },
               base: row.typname,
            };
         }
         return {
            type: {
               kind: "unmapped",
               origin,
               fix: {
                  cast: PG_CASTS[row.typname] ?? '::"text"',
                  changesValues: true,
                  note: "the extract holds the cast's values, not the original type",
               },
            },
         };
      }
      return {
         type: {
            kind: "unmapped",
            origin,
            fix: {
               cast: '::"text"',
               changesValues: true,
               note: "the extract holds the cast's values, not the original type",
            },
         },
      };
   }
}

/** A collation catalog row, judged for a byte-wise copy. */
function judgedCollation(
   row: Record<string, unknown> | undefined,
): TextComparison {
   if (!row) {
      return {
         kind: "unknown",
         reason: "the collation's catalog row could not be read",
      };
   }
   const name = String(row.name);
   if (row.det === false) {
      return {
         kind: "equality",
         reason: `compares under ${name}, a nondeterministic collation`,
      };
   }
   const judged = postgresJudged(row);
   if (judged === "binary") return { kind: "bytewise" };
   if (judged === "deterministic") {
      return {
         kind: "order",
         collation:
            name === "default"
               ? `the database default (${String(row.dbc)})`
               : name,
      };
   }
   return { kind: "unknown", reason: `collation ${name} could not be judged` };
}

/** Whether a resolved type's leaves include text. */
function hasText(t: OriginType): boolean {
   if (t.kind === "list") return hasText(t.element);
   if (t.kind === "struct") return t.fields.some((f) => hasText(f.type));
   return t.kind === "scalar" && t.duckdb === "VARCHAR";
}

/**
 * `t` with each text leaf's comparison: a `citext` leaf (through any domain)
 * and a `character(n)` leaf compare differently for equality whatever their
 * collation; any other text leaf compares as `collation` says, or, for a
 * composite's member, as its own attribute's collation says.
 */
async function withText(
   catalog: PgCatalog,
   t: OriginType,
   collation: () => Promise<TextComparison>,
   oid: number,
   typmod: number,
   depth = 0,
): Promise<OriginType> {
   if (depth > 32) return t;
   const row = await catalog.typeRow(oid, typmod);
   if (!row) return t;
   if (row.typtype === "d") {
      return withText(
         catalog,
         t,
         collation,
         row.typbasetype,
         typmod !== -1 ? typmod : row.typtypmod,
         depth + 1,
      );
   }
   if (t.kind === "list") {
      const element = await withText(
         catalog,
         t.element,
         collation,
         row.typelem,
         typmod,
         depth + 1,
      );
      return { ...t, element };
   }
   if (t.kind === "struct") {
      const attrs = await catalog.attributes(row.typrelid);
      const fields = [];
      for (const f of t.fields) {
         const a = attrs.find((x) => x.attname === f.name);
         fields.push(
            a && hasText(f.type)
               ? {
                    name: f.name,
                    type: await withText(
                       catalog,
                       f.type,
                       () =>
                          a.attcollation !== 0
                             ? catalog.collation(a.attcollation)
                             : collation(),
                       a.atttypid,
                       a.atttypmod,
                       depth + 1,
                    ),
                 }
               : f,
         );
      }
      return { ...t, fields };
   }
   if (t.kind !== "scalar" || t.duckdb !== "VARCHAR") return t;
   if (row.typname === "citext") {
      return {
         ...t,
         text: {
            kind: "equality",
            reason: `is ${t.origin === "citext" ? "citext" : `${t.origin}, over citext`}, which compares case-insensitively`,
         },
      };
   }
   if (row.typname === "bpchar" && row.nspname === "pg_catalog") {
      return {
         ...t,
         text: {
            kind: "equality",
            reason: `is ${t.origin}, which ignores trailing spaces when it compares`,
         },
      };
   }
   return { ...t, text: await collation() };
}

/**
 * The column `origin` names, resolved; undefined when it cannot be read
 * (under a savepoint, so the describe's transaction stays usable).
 */
async function describeOperand(
   session: PgDescribeSession,
   catalog: PgCatalog,
   origin: ExtractColumnOrigin,
): Promise<Resolved | undefined> {
   const from =
      origin.kind === "table"
         ? origin.tablePath
         : `(${origin.sql}) AS extract_operand`;
   await session.query("SAVEPOINT extract_operand");
   try {
      const described = await session.query(
         `SELECT ${pgIdent(origin.column)} FROM ${from} LIMIT 0`,
      );
      await session.query("RELEASE SAVEPOINT extract_operand");
      const f = described.fields[0];
      if (!f) return undefined;
      const declared =
         f.tableID !== 0
            ? await catalog.attribute(f.tableID, f.columnID)
            : undefined;
      return catalog.resolve(
         declared?.atttypid ?? f.dataTypeID,
         declared?.atttypmod ?? f.dataTypeModifier,
      );
   } catch {
      await session.query("ROLLBACK TO SAVEPOINT extract_operand");
      return undefined;
   }
}

/** Aggregates that keep the scale of the column they read. */
const SCALE_KEEPING = new Set(["sum", "min", "max"]);

/**
 * A bare `numeric` output column read through what computes it: `sum`,
 * `min` or `max` of a `numeric(p,s)` column is `DECIMAL(38,s)`, of an
 * integer column `DECIMAL(38,0)`; anything else stays unconstrained, saying
 * what it is.
 */
async function aggregateNumeric(
   session: PgDescribeSession,
   catalog: PgCatalog,
   type: OriginType,
   shape: ExtractColumnShape | undefined,
   projected: boolean,
): Promise<OriginType> {
   if (type.kind !== "unconstrained") return type;
   const agg = shape?.aggregate;
   if (!agg) {
      return projected
         ? type
         : { ...type, reason: "a numeric computed by an expression" };
   }
   const name = `${agg.fn}()`;
   if (!SCALE_KEEPING.has(agg.fn) || !agg.operand) {
      return {
         ...type,
         reason: agg.operand
            ? `${name} of a numeric`
            : `${name} of an expression`,
      };
   }
   const operand = await describeOperand(session, catalog, agg.operand);
   if (operand?.base && PG_INTEGERS.has(operand.base)) {
      return { kind: "scalar", origin: type.origin, duckdb: "DECIMAL(38,0)" };
   }
   if (operand?.type.kind === "scalar" && operand.base === "numeric") {
      const scale = /^DECIMAL\(\d+,(\d+)\)$/.exec(operand.type.duckdb)?.[1];
      if (scale !== undefined) {
         return {
            kind: "scalar",
            origin: type.origin,
            duckdb: `DECIMAL(${DUCKDB_MAX_PRECISION},${scale})`,
         };
      }
   }
   return { ...type, reason: `${name} of a bare numeric column` };
}

/**
 * Each output column of `sql` (Malloy's compiled SQL for a Postgres origin)
 * as Postgres types it, through `session`, in a read-only transaction the
 * describe rolls back. `shapes` are the query's IR, by output name.
 */
export async function describePostgresColumns(
   session: PgDescribeSession,
   sql: string,
   shapes: ReadonlyMap<string, ExtractColumnShape>,
   statement: string,
): Promise<DescribedColumn[]> {
   const body = unfinalizedPostgresSQL(sql);
   await session.query("BEGIN READ ONLY");
   try {
      const catalog = new PgCatalog(session);
      const described = await session.query({
         name: statement,
         text: `SELECT * FROM (${body}) AS extract_describe LIMIT 0`,
      });
      const out: DescribedColumn[] = [];
      for (const f of described.fields) {
         const shape = shapes.get(f.name);
         const declared =
            f.tableID !== 0
               ? await catalog.attribute(f.tableID, f.columnID)
               : undefined;
         const oid = declared?.atttypid ?? f.dataTypeID;
         const typmod = declared?.atttypmod ?? f.dataTypeModifier;
         const resolved = await catalog.resolve(oid, typmod);
         let type = await aggregateNumeric(
            session,
            catalog,
            resolved.type,
            shape,
            declared !== undefined || shape?.projection !== undefined,
         );
         if (hasText(type)) {
            const collation = (): Promise<TextComparison> =>
               declared && declared.attcollation !== 0
                  ? catalog.collation(declared.attcollation)
                  : catalog.resultCollation(body, f.name);
            type = await withText(catalog, type, collation, oid, typmod);
         }
         out.push({
            name: f.name,
            type,
            ...(shape?.code !== undefined ? { code: shape.code } : {}),
         });
      }
      return out;
   } finally {
      await session.query("ROLLBACK").catch(() => undefined);
   }
}
