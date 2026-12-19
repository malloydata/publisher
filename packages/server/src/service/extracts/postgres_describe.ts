// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * An extract query's result columns as Postgres types them, read at load
 * with the query never executed, no row read and no object created, so it
 * works for a role without `TEMP` and on a hot standby. The caller's SQL is
 * only ever sent inside one extended-protocol Parse ({@link
 * describeOneSelect}), in a `READ ONLY` transaction that is rolled back, so
 * no text in it can add a statement, end the transaction, or run:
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

import type { Connection } from "@malloydata/malloy";
import {
   PG_COLLATION_COLUMNS,
   postgresJudged,
} from "../materialization/domain/collation";
import { unfinalizedPostgresSQL } from "../materialization";
import { duckdbDecimal } from "../materialization/domain/native_type";
import { quoteIdentifier, TablePath } from "../quoting";
import type {
   ExtractColumnRef,
   ExtractDescribeColumn,
} from "../governance/ir/extract_query_shape";
import type { DescribeDeadline } from "./describe_timeout";
import {
   type CastFamily,
   decimalType,
   DUCKDB_MAX_PRECISION,
   notOneSelect,
   type OriginCast,
   type OriginColumn,
   originColumn,
   type OriginType,
   type TextComparison,
   textCastFix,
} from "./extract_types";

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

   // The client drops this query when an error arrives, so the Sync's
   // ReadyForQuery never reaches it: the error settles it.
   handleError(err: unknown): void {
      this.fail(err);
   }

   handleReadyForQuery(): void {
      this.settle(this.fields);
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
async function parseDescribe(
   session: PgDescribeSession,
   text: string,
): Promise<DescribedField[]> {
   const q = new ParseDescribe(text);
   (session as unknown as { query(q: ParseDescribe): unknown }).query(q);
   return q.done;
}

/** `numeric`'s precision and scale from its typmod, as Postgres 15+ packs a negative scale. */
function numericTypmod(
   typmod: number,
): { precision: number; scale: number } | undefined {
   if (typmod < 4) return undefined;
   const packed = typmod - 4;
   return {
      precision: (packed >> 16) & 0xffff,
      scale: ((packed & 0x7ff) ^ 1024) - 1024,
   };
}

/** A `numeric(p,s)` as DuckDB holds it, or why it does not. */
function numericType(origin: string, typmod: number, bare: string): OriginType {
   const n = numericTypmod(typmod);
   if (n === undefined) return { kind: "unconstrained", origin, reason: bare };
   const duckdb = decimalType(n.precision, n.scale);
   return duckdb === undefined
      ? {
           kind: "unconstrained",
           origin,
           reason: `${origin}, past what DuckDB's DECIMAL(38) holds`,
        }
      : { kind: "scalar", origin, duckdb };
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
const TEXT_CAST = textCastFix("text");

/**
 * The type of every cast this describe writes in a fix (`::"<type>"`), by
 * what it does to the value; `p` and `s` stand for a precision and scale.
 */
export const POSTGRES_CAST_TYPES: Readonly<Record<string, CastFamily>> = {
   text: "text",
   float8: "float",
   "numeric(p,s)": "numeric",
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
      const under = await collation();
      if (under.kind === "equality" || under.kind === "unknown") {
         // Padding aside, the collation changes equality too (or cannot be
         // read): no cast makes the copy compare as the origin does, so the
         // one fix is to acknowledge it, saying what is lost.
         return {
            ...t,
            text: {
               kind: "equality",
               reason:
                  under.kind === "equality"
                     ? `is ${t.origin}, which ignores trailing spaces, and ${under.reason}`
                     : `is ${t.origin}, which ignores trailing spaces, and its collation could not be read (${under.reason})`,
            },
            exactNote:
               "the stored copy compares the column exactly: the matches the origin made by ignoring trailing spaces, case or accents are lost, so a filter, a grouping, a join or an access gate over it answers differently, and a deny-list gate fails open",
         };
      }
      // As text the padding is gone, so two stored values compare as
      // Postgres compared them: the one fix, with compare="exact".
      const orderedBy =
         under.kind === "order" ? under.collation : "bytes, as the copy does";
      return {
         ...t,
         text: {
            kind: "equality",
            reason: `is ${t.origin}, which ignores trailing spaces when it compares`,
         },
         textCast: {
            cast: '::"text"',
            changesValues: true,
            note: `casts to text, which drops the trailing spaces, and declares the column compare="exact": equality between stored values then matches the origin's, but a literal with trailing spaces (= 'AB  ') that matched at the origin no longer matches in the copy; the copy orders by bytes where the origin orders by ${orderedBy} (Malloy cannot write a COLLATE in the cast)`,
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
   // A table by its parts as Postgres folds them, each quoted: never the
   // path's own text, and never a path that is not SQL names.
   let from: string;
   if (origin.kind === "table") {
      const parts = TablePath.foldedParts(origin.tablePath, "postgres", {
         strict: true,
      });
      if (parts === undefined) return undefined;
      from = TablePath.render(parts, "postgres");
   } else {
      from = `(${origin.sql}) AS extract_operand`;
   }
   await session.query("SAVEPOINT extract_operand");
   try {
      // The extended protocol runs one statement, whatever `from` holds.
      const [f] = await parseDescribe(
         session,
         `SELECT ${quoteIdentifier(origin.column, "postgres")} FROM ${from}`,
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

/**
 * The cast a window calculation's numeric takes: of its result, the whole
 * calculation, since Postgres drops a numeric's precision and scale through
 * any window function (`lead` of a `numeric(20,6)` is a bare `numeric`).
 */
const WINDOW_RESULT_FIX: OriginCast = {
   cast: '::"numeric(38,9)"',
   changesValues: true,
   note: "casts the calculation's result, the whole window expression, rounding to 9 decimal places at the origin; pick the scale the values need (a lead, lag, first_value or last_value of a numeric(p,s) takes its scale)",
};

/** What a window calculation is, as a finding names it. */
function windowWhat(
   calculation: NonNullable<ExtractDescribeColumn["calculation"]>,
): string {
   const calls = calculation.functions.map((f) => `${f}()`);
   if (calls.length === 0) return "a window calculation's result";
   if (!calculation.wrapped) return `the window function ${calls[0]}'s result`;
   const named =
      calls.length === 1
         ? `the window function ${calls[0]}`
         : `the window functions ${calls.slice(0, -1).join(", ")} and ${calls[calls.length - 1]}`;
   return `a calculation containing ${named}`;
}

/** Aggregates that keep the scale of the column they read. */
const SCALE_KEEPING = new Set(["sum", "min", "max"]);

/**
 * A bare `numeric` output column read through what computes it: `min` or
 * `max` of a `numeric(p,s)` column is that column's `DECIMAL(p,s)`; `sum`
 * of one is `DECIMAL(38,s)` when p leaves headroom
 * ({@link SUM_MAX_PRECISION}), and `sum` of an integer column
 * `DECIMAL(38,0)`; a window calculation's result stays unconstrained, with
 * a cast of the calculation ({@link WINDOW_RESULT_FIX}); anything else stays
 * unconstrained, saying what it is.
 */
async function aggregateNumeric(
   session: PgDescribeSession,
   catalog: PgCatalog,
   type: OriginType,
   shape: ExtractDescribeColumn | undefined,
   projected: boolean,
): Promise<OriginType> {
   if (type.kind !== "unconstrained") return type;
   const calculation = shape?.calculation;
   if (calculation) {
      return {
         ...type,
         reason: `${windowWhat(calculation)}, which is a bare numeric whatever it reads,`,
         fix: WINDOW_RESULT_FIX,
      };
   }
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
      return {
         kind: "scalar",
         origin: type.origin,
         duckdb: `DECIMAL(${DUCKDB_MAX_PRECISION},0)`,
      };
   }
   if (operand.base !== "numeric") {
      return { ...type, reason: `${name} of a ${o.origin} column` };
   }
   if (o.kind === "unconstrained") {
      // `a bare numeric column`, or `numeric(50,2), past what … holds`.
      return { ...type, reason: `${name} of ${o.reason}` };
   }
   const decimal = o.kind === "scalar" ? duckdbDecimal(o.duckdb) : undefined;
   if (!decimal || o.kind !== "scalar") {
      return { ...type, reason: `${name} of a ${o.origin} column` };
   }
   if (agg.fn !== "sum") {
      return { kind: "scalar", origin: type.origin, duckdb: o.duckdb };
   }
   if (decimal.precision > SUM_MAX_PRECISION) {
      return {
         ...type,
         reason: `${name} of ${o.origin}, which may overflow DECIMAL(${DUCKDB_MAX_PRECISION},${decimal.scale})`,
         fix: {
            cast: `::"numeric(${DUCKDB_MAX_PRECISION},${decimal.scale})"`,
            changesValues: true,
            note: "keeps the column's scale; a sum past 38 digits cannot be held",
         },
      };
   }
   return {
      kind: "scalar",
      origin: type.origin,
      duckdb: `DECIMAL(${DUCKDB_MAX_PRECISION},${decimal.scale})`,
   };
}

/**
 * The columns `body` returns, from the extended protocol's Parse and
 * Describe of `SELECT * FROM (<body>)`: the only statement that carries the
 * caller's text. Parse refuses more than one statement, whatever the text's
 * parentheses, comments, dollar quotes or `E''` strings try, and a subquery
 * cannot hold a data-modifying `WITH`. Nothing is planned or executed, so
 * no function in the text runs, not even an `IMMUTABLE` one a planner would
 * fold. A syntax error, or a statement a subquery cannot hold, is reported
 * as not one SELECT.
 */
async function describeOneSelect(
   session: PgDescribeSession,
   body: string,
): Promise<Awaited<ReturnType<typeof parseDescribe>>> {
   try {
      return await parseDescribe(
         session,
         `SELECT * FROM (${body}) AS extract_describe`,
      );
   } catch (err) {
      const code = (err as { code?: unknown }).code;
      if (code === "42601" || code === "0A000") {
         throw notOneSelect(err instanceof Error ? err.message : String(err));
      }
      throw err;
   }
}

/**
 * A Postgres session of `connection`'s own, from its pool where it has one,
 * every step within `deadline`. A session whose connect outlasts it is
 * ended once the connect settles; one whose describe does is ended at once,
 * which ends what it was running.
 */
async function withPostgresSession<T>(
   connection: Connection,
   deadline: DescribeDeadline,
   run: (session: PgDescribeSession) => Promise<T>,
): Promise<T> {
   const c = connection as unknown as {
      getClient?: () => Promise<
         PgDescribeSession & { connect(): Promise<void>; end(): Promise<void> }
      >;
      connectionSetup?: (client: unknown) => Promise<void>;
   };
   if (typeof c.getClient !== "function") {
      throw new Error("the connection holds no Postgres client");
   }
   const getClient = c.getClient.bind(connection);
   const client = await deadline.bound("the connection", getClient());
   const connecting = client.connect();
   try {
      await deadline.bound("the connection", connecting);
   } catch (err) {
      connecting.then(
         () => client.end().catch(() => undefined),
         () => undefined,
      );
      throw err;
   }
   try {
      if (typeof c.connectionSetup === "function") {
         await deadline.bound(
            "the connection's setup",
            c.connectionSetup.call(connection, client),
         );
      }
      return await deadline.bound("the describe", run(client));
   } finally {
      await client.end().catch(() => undefined);
   }
}

/**
 * Each output column of `sql` (Malloy's compiled SQL for a Postgres origin)
 * as Postgres types it, on a session of `connection`'s own, in a read-only
 * transaction the describe rolls back. `shapes` are the query's IR, by
 * output name.
 */
export function describePostgresColumns(
   connection: Connection,
   sql: string,
   shapes: ReadonlyMap<string, ExtractDescribeColumn>,
   deadline: DescribeDeadline,
): Promise<OriginColumn[]> {
   return withPostgresSession(connection, deadline, (session) =>
      describeOnSession(session, sql, shapes, deadline),
   );
}

async function describeOnSession(
   session: PgDescribeSession,
   sql: string,
   shapes: ReadonlyMap<string, ExtractDescribeColumn>,
   deadline: DescribeDeadline,
): Promise<OriginColumn[]> {
   const body = unfinalizedPostgresSQL(sql);
   await session.query("BEGIN READ ONLY");
   try {
      // A lock the describe waits on (an ACCESS EXCLUSIVE `ALTER`, say), or
      // a statement that runs long, ends within what is left of the budget.
      const ms = Math.ceil(deadline.left("the describe"));
      await session.query(`SET LOCAL statement_timeout = ${ms}`);
      await session.query(`SET LOCAL lock_timeout = ${ms}`);
      const catalog = new PgCatalog(session);
      const fields = await describeOneSelect(session, body);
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
         out.push(originColumn(f.name, type, shape));
      }
      return out;
   } finally {
      await session.query("ROLLBACK").catch(() => undefined);
   }
}
