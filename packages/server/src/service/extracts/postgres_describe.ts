// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * An extract query's result columns as Postgres types them, read at load
 * with the query never executed, no row read and no object created, so it
 * works for a role without `TEMP` and on a hot standby. The caller's SQL is
 * first checked as one SELECT that only reads ({@link assertOneSelect}),
 * and is only ever sent as one extended-protocol statement inside a
 * `READ ONLY` transaction that is rolled back, so no text in it can add a
 * statement or end the transaction:
 *
 *  - types: the extended protocol's Parse and Describe of
 *    `SELECT * FROM (<sql>)`, never Bind or Execute ({@link parseDescribe}):
 *    the row description carries each column's type and typmod (Malloy's
 *    own types drop the typmod) and, for a plain projection of a table
 *    column, that column's table and number;
 *  - a plain projection is then read from the table's catalog row: its
 *    declared type (a domain, which the wire reports as its base type) and
 *    its collation;
 *  - any other text column's collation is unknown: reading it would mean
 *    running the query, so the author declares `#(column) compare="exact"`
 *    on it;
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
   ExtractColumnRef,
   ExtractDescribeColumn,
} from "../governance/ir/extract_query_shape";
import type { OriginColumn, OriginType, TextComparison } from "./extract_types";

/** The part of a `pg` client the describe uses. */
export interface PgDescribeSession {
   query(
      config:
         | string
         | {
              name?: string;
              text: string;
              values?: unknown[];
              /** `extended`: parse, bind and execute, which runs one statement only. */
              queryMode?: "extended";
           },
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

/** A column a row description describes. */
type DescribedField = Awaited<
   ReturnType<PgDescribeSession["query"]>
>["fields"][number];

/**
 * The extended protocol's Parse and Describe of `text`, then Sync: the row
 * description of the statement, which is never bound or executed. Sent as a
 * custom query (as `pg-cursor` is), so the client routes the backend's
 * answers to it. Parse refuses text that holds more than one statement.
 */
class ParseDescribe {
   private fields: DescribedField[] = [];
   private error: unknown;
   readonly done: Promise<DescribedField[]>;
   private settle!: (fields: DescribedField[]) => void;
   private fail!: (err: unknown) => void;

   constructor(readonly text: string) {
      this.done = new Promise((resolve, reject) => {
         this.settle = resolve;
         this.fail = reject;
      });
   }

   submit(connection: {
      parse(m: { text: string; name: string; types: unknown[] }): void;
      describe(m: { type: "S"; name: string }): void;
      sync(): void;
   }): void {
      connection.parse({ text: this.text, name: "", types: [] });
      connection.describe({ type: "S", name: "" });
      connection.sync();
   }

   handleRowDescription(msg: { fields: DescribedField[] }): void {
      this.fields = msg.fields;
   }

   handleError(err: unknown): void {
      this.error = err;
   }

   handleReadyForQuery(): void {
      if (this.error !== undefined) this.fail(this.error);
      else this.settle(this.fields);
   }

   // Nothing else arrives for a Parse and Describe; these are the client's
   // contract with a custom query.
   handleDataRow(): void {}
   handleCommandComplete(): void {}
   handleEmptyQuery(): void {}
   handlePortalSuspended(): void {}
   handleCopyInResponse(): void {}
   handleCopyData(): void {}
}

/** The columns `text` would return, described and never executed. */
export async function parseDescribe(
   session: PgDescribeSession,
   text: string,
): Promise<DescribedField[]> {
   const q = new ParseDescribe(text);
   (session as unknown as { query(q: ParseDescribe): unknown }).query(q);
   return q.done;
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
const PG_CASTS: Readonly<Record<string, { cast: string; note: string }>> = {
   money: {
      cast: '::"numeric(38,2)"',
      note: "the extract holds the amount as a numeric, without its currency format",
   },
   float4: {
      cast: '::"float8"',
      note: "widens to float8: the extract holds the double nearest each value, so 0.1 reads 0.10000000149011612",
   },
};

/**
 * Most digits a `numeric(p,s)` column may have for its `sum` to keep scale
 * `s` as `DECIMAL(38,s)`: ten integer digits of headroom, so the sum of up
 * to 10^10 values each at the column's maximum still fits. A wider column's
 * sum could overflow DuckDB's 38 digits and fail the build, so it is refused
 * with a cast instead.
 */
const SUM_MAX_PRECISION = 28;

/** The fix that casts a value to text. */
const TEXT_CAST = {
   cast: '::"text"',
   changesValues: true,
   note: "the extract holds the cast's values, not the original type",
} as const;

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
         // Not mapped: a composite's members are not addressable in Malloy,
         // and its text form is what a cast keeps.
         const members = (await this.attributes(row.typrelid)).map(
            (a) => a.attname,
         );
         return {
            type: {
               kind: "unmapped",
               origin,
               fix: {
                  ...TEXT_CAST,
                  note: `casts the record to its text form, where a member's citext or nondeterministic collation no longer applies: the text compares byte for byte; or select each member (${members.join(", ")}) as its own column in the origin's SQL`,
               },
            },
         };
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
         const cast = PG_CASTS[row.typname];
         return {
            type: {
               kind: "unmapped",
               origin,
               fix: cast ? { ...cast, changesValues: true } : TEXT_CAST,
            },
            base: row.typname,
         };
      }
      return { type: { kind: "unmapped", origin, fix: TEXT_CAST } };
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
      // As text the padding is gone, so values compare as Postgres
      // compared them: the preferred fix.
      return {
         ...t,
         text: {
            kind: "equality",
            reason: `is ${t.origin}, which ignores trailing spaces when it compares`,
         },
         textCast: {
            cast: '::"text"',
            changesValues: true,
            note: "drops the trailing spaces, so the extract compares the values as Postgres compares them",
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
   origin: ExtractColumnRef,
): Promise<Resolved | undefined> {
   const from =
      origin.kind === "table"
         ? origin.tablePath
         : `(${origin.sql}) AS extract_operand`;
   await session.query("SAVEPOINT extract_operand");
   try {
      // The extended protocol runs one statement, whatever `from` holds.
      const [f] = await parseDescribe(
         session,
         `SELECT ${pgIdent(origin.column)} FROM ${from}`,
      );
      await session.query("RELEASE SAVEPOINT extract_operand");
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
 * A bare `numeric` output column read through what computes it: `min` or
 * `max` of a `numeric(p,s)` column is that column's `DECIMAL(p,s)`; `sum`
 * of one is `DECIMAL(38,s)` when p leaves headroom
 * ({@link SUM_MAX_PRECISION}), and `sum` of an integer column
 * `DECIMAL(38,0)`; anything else stays unconstrained, saying what it is.
 */
async function aggregateNumeric(
   session: PgDescribeSession,
   catalog: PgCatalog,
   type: OriginType,
   shape: ExtractDescribeColumn | undefined,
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
   if (!operand) {
      return {
         ...type,
         reason: `${name} of a column whose type could not be read`,
      };
   }
   const o = operand.type;
   if (operand.base && PG_INTEGERS.has(operand.base)) {
      return { kind: "scalar", origin: type.origin, duckdb: "DECIMAL(38,0)" };
   }
   if (operand.base !== "numeric") {
      return { ...type, reason: `${name} of a ${o.origin} column` };
   }
   if (o.kind === "unconstrained") {
      // `a bare numeric column`, or `numeric(50,2), past what … holds`.
      return { ...type, reason: `${name} of ${o.reason}` };
   }
   const m =
      o.kind === "scalar" ? /^DECIMAL\((\d+),(\d+)\)$/.exec(o.duckdb) : null;
   if (!m || o.kind !== "scalar") {
      return { ...type, reason: `${name} of a ${o.origin} column` };
   }
   if (agg.fn !== "sum") {
      return { kind: "scalar", origin: type.origin, duckdb: o.duckdb };
   }
   if (Number(m[1]) > SUM_MAX_PRECISION) {
      return {
         ...type,
         reason: `${name} of ${o.origin}, which may overflow DECIMAL(${DUCKDB_MAX_PRECISION},${m[2]})`,
         fix: {
            cast: `::"numeric(${DUCKDB_MAX_PRECISION},${m[2]})"`,
            changesValues: true,
            note: "keeps the column's scale; a sum past 38 digits cannot be held",
         },
      };
   }
   return {
      kind: "scalar",
      origin: type.origin,
      duckdb: `DECIMAL(${DUCKDB_MAX_PRECISION},${m[2]})`,
   };
}

/** Plan nodes a SELECT that only reads never has. */
const WRITING_NODES = new Set(["ModifyTable", "LockRows"]);

/** Whether a JSON plan holds any of {@link WRITING_NODES}. */
function planWrites(node: unknown, depth = 0): boolean {
   if (depth > 1000 || node === null || typeof node !== "object") return false;
   if (Array.isArray(node)) return node.some((n) => planWrites(n, depth + 1));
   const n = node as Record<string, unknown>;
   if (
      typeof n["Node Type"] === "string" &&
      WRITING_NODES.has(n["Node Type"])
   ) {
      return true;
   }
   return Object.values(n).some((v) => planWrites(v, depth + 1));
}

/**
 * Throws unless `body` is one SELECT that only reads, checked by Postgres's
 * own parser and planner before anything runs it: `EXPLAIN` (which plans
 * and never executes) of the describe's own wrapping, sent over the extended
 * protocol, which refuses more than one statement whatever the text's
 * parentheses, comments, dollar quotes or `E''` strings try. A subquery
 * cannot hold a data-modifying `WITH`, and the plan must hold no write or
 * row lock. Every later statement on the SQL is one extended-protocol
 * statement too, in a `READ ONLY` transaction that is rolled back.
 */
async function assertOneSelect(
   session: PgDescribeSession,
   body: string,
): Promise<void> {
   let plan: Awaited<ReturnType<PgDescribeSession["query"]>>;
   try {
      plan = await session.query({
         text: `EXPLAIN (FORMAT JSON) SELECT * FROM (${body}) AS extract_check LIMIT 0`,
         queryMode: "extended",
      });
   } catch (err) {
      const code = (err as { code?: unknown }).code;
      // A syntax error (42601: more than one statement among them) or a
      // statement a subquery cannot hold (0A000): not one SELECT.
      if (code === "42601" || code === "0A000") {
         throw new Error(
            `the extract query is not one SELECT: ${err instanceof Error ? err.message : String(err)}`,
         );
      }
      throw err;
   }
   if (planWrites(plan.rows)) {
      throw new Error(
         "the extract query is not one SELECT: it writes or locks rows",
      );
   }
}

/**
 * Each output column of `sql` (Malloy's compiled SQL for a Postgres origin)
 * as Postgres types it, through `session`, in a read-only transaction the
 * describe rolls back. `shapes` are the query's IR, by output name.
 */
export async function describePostgresColumns(
   session: PgDescribeSession,
   sql: string,
   shapes: ReadonlyMap<string, ExtractDescribeColumn>,
   timeoutMs: number,
): Promise<OriginColumn[]> {
   const body = unfinalizedPostgresSQL(sql);
   await session.query("BEGIN READ ONLY");
   try {
      // A lock the describe waits on (an ACCESS EXCLUSIVE `ALTER`, say), or
      // a statement that runs long, ends within the describe's own budget.
      const ms = Math.max(1, Math.floor(timeoutMs));
      await session.query(`SET LOCAL statement_timeout = ${ms}`);
      await session.query(`SET LOCAL lock_timeout = ${ms}`);
      await assertOneSelect(session, body);
      const catalog = new PgCatalog(session);
      const fields = await parseDescribe(
         session,
         `SELECT * FROM (${body}) AS extract_describe`,
      );
      const out: OriginColumn[] = [];
      for (const f of fields) {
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
                  : Promise.resolve<TextComparison>({
                       kind: "unknown",
                       reason:
                          "it is computed, not a plain projection of a table column, and its collation cannot be read without running the query",
                    });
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
