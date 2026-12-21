// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import {
   DatabricksDialect,
   decodeDottedTablePath,
   DuckDBDialect,
   getDialect,
   MySQLDialect,
   PostgresDialect,
   SnowflakeDialect,
   StandardSQLDialect,
   TrinoDialect,
} from "@malloydata/malloy";
import { registeredDialect } from "../materialization/domain/dialect";
import {
   BACKSLASH_LINE_BREAKS,
   QUOTE_DOUBLED,
   QUOTE_DOUBLED_BACKSLASH,
   type StringLiteralRule,
   stringLiteral,
} from "../materialization/domain/sql_literal";

/**
 * The segment after the last dot of a table path (`s.t` -> `t`). Not a rename
 * target on its own: whether a bare target stays in its container is
 * dialect-specific, which {@link quoteRenameTarget} decides.
 */
function bareTableName(tableName: string): string {
   const lastDot = tableName.lastIndexOf(".");
   return lastDot >= 0 ? tableName.substring(lastDot + 1) : tableName;
}

// Whether `dialect` quotes an identifier with a backtick: Malloy's
// `identifierQuoteChar` (BigQuery, MySQL and Databricks); a dialect Publisher
// does not register uses double quotes. The quote character agrees with the
// control plane's `PhysicalTableName.BACKTICK_TYPES` (keyed by connection
// type). The BigQuery escape does not: the control plane still doubles a
// backtick there. It never writes one, since it admits only `[A-Za-z0-9_-]`
// names, so the two agree on every name it sends. The conformance table in
// quoting.spec.ts pins the quote character and the escapes.
function quotesWithBacktick(dialect: string): boolean {
   const known = registeredDialect(dialect);
   return known !== undefined && getDialect(known).identifierQuoteChar === "`";
}

/** Thrown for a name part a dialect's quoted identifier cannot hold. */
export class UnquotableIdentifierError extends Error {
   constructor(identifier: string, dialect: string, reason: string) {
      super(
         `${dialect} cannot quote the identifier ${JSON.stringify(identifier)}: ${reason}`,
      );
      this.name = "UnquotableIdentifierError";
   }
}

// C0 controls and DEL. BigQuery's quoted identifier, like its quoted string,
// cannot hold a raw newline, and no BigQuery name holds a control character,
// so one is refused rather than encoded.
// eslint-disable-next-line no-control-regex
const CONTROL_CHARACTER = /[\u0000-\u001f\u007f]/;

/**
 * Quote a single SQL identifier for {@code dialect}, so it reads back as
 * exactly `identifier` and ends at its closing quote.
 *
 * - BigQuery (`standardsql`): backticks, with `\` as the escape character, as
 *   BigQuery's lexer reads a quoted identifier (the escape sequences of a
 *   string literal): `\` becomes `\\` and a backtick `` \` ``. An empty
 *   name, one holding a control character (a newline among them), and one
 *   holding a `.` are refused with {@link UnquotableIdentifierError}: BigQuery
 *   reads a dot inside backticks as a path separator (`` `a.b` `` is the path
 *   `a`.`b`), so a dotted name part would name another table. Elsewhere a
 *   quoted part may hold a dot (`"my.schema"."t"` on Postgres).
 * - Every other registered dialect: Malloy's own
 *   (`Dialect.sqlQuoteIdentifier`): MySQL and Databricks backticks, an
 *   embedded backtick doubled (a backslash is an ordinary character in their
 *   quoted identifiers); the rest double quotes, an embedded double quote
 *   doubled.
 * - A dialect Publisher does not register: double quotes, as above.
 *
 * NUL is refused in every dialect: MySQL and Postgres do not allow it in an
 * identifier.
 */
export function quoteIdentifier(identifier: string, dialect: string): string {
   if (identifier.includes("\0")) {
      throw new UnquotableIdentifierError(
         identifier,
         dialect,
         "an identifier cannot contain NUL",
      );
   }
   if (rulesOf(dialect).backslashQuoting) {
      // MALLOY-GAP(unfiled): Dialect.sqlQuoteIdentifier refusing . and control characters for StandardSQL
      if (identifier === "") {
         throw new UnquotableIdentifierError(
            identifier,
            dialect,
            "a quoted identifier cannot be empty",
         );
      }
      if (CONTROL_CHARACTER.test(identifier)) {
         throw new UnquotableIdentifierError(
            identifier,
            dialect,
            "a quoted identifier cannot contain a newline or other control character",
         );
      }
      if (identifier.includes(".")) {
         throw new UnquotableIdentifierError(
            identifier,
            dialect,
            "a quoted identifier cannot contain a dot, which BigQuery reads as a path separator",
         );
      }
      return "`" + identifier.replace(/[\\`]/g, (c) => "\\" + c) + "`";
   }
   const known = registeredDialect(dialect);
   if (known !== undefined)
      return getDialect(known).sqlQuoteIdentifier(identifier);
   return '"' + identifier.replace(/"/g, '""') + '"';
}

/**
 * The statement separator `@malloydata/db-duckdb` splits raw SQL on before it
 * runs any of it (its DuckDB dialect's `hackSplitComment`). The connector
 * splits with `String.prototype.split` on this exact, case-sensitive text,
 * wherever it appears: inside a comment or a string literal too. So DuckDB's
 * parser reads the text after it as part of a comment, while the connector
 * runs it as a statement of its own.
 */
export const DUCKDB_STATEMENT_SEPARATOR = "-- hack: split on this";

/**
 * A SQL string for `dialect`, the one owner of SQL string literals.
 *
 * Trino, Presto and SQL Server take Malloy's own literal for the dialect
 * (`Dialect.sqlLiteralString`), which also writes a control character
 * escaped (Trino `U&'a\000Ab'`, SQL Server `(N'a' + CHAR(10) + N'b')`).
 * Every other dialect keeps main's literal form, so Publisher's bounded
 * statement reader reads it as before: BigQuery a backslash-escaped string
 * with its line breaks escaped, Snowflake and Databricks a quote-doubled
 * string with its backslashes doubled, and Postgres, DuckDB and a dialect
 * Publisher does not register a quote-doubled string. MySQL takes
 * {@link mysqlString}, which reads the same whatever the session's sql_mode.
 *
 * On SQL Server a value holding a line break is an expression, not a
 * literal; where the SQL takes a constant only (an `EXEC` argument), use
 * {@link sqlStringConstant}.
 */
export function sqlString(value: string, dialect: string): string {
   const known = registeredDialect(dialect);
   // MALLOY-GAP(unfiled): Dialect.sqlLiteralString for every registered dialect, in a form Publisher's bounded statement reader reads the same way
   // An expression, not a literal rule: see mysqlString.
   if (known === MYSQL_SQL) return mysqlString(value);
   const rule = (known && SQL_STRING_RULES[known]) ?? QUOTE_DOUBLED;
   return rule === "malloy"
      ? getDialect(dialect).sqlLiteralString(value)
      : stringLiteral(value, rule);
}

/**
 * A MySQL string that reads the same whatever the session's sql_mode. MySQL
 * reads `\` as an escape unless NO_BACKSLASH_ESCAPES is set, so no one
 * spelling of a backslash in a literal is right in both modes: `'a\\b'` is
 * `a\b` in one and `a\\b` in the other, and a probe written that way misses
 * the table it is looking for. A value holding one is therefore written as
 * `CONCAT('a', CHAR(92 USING utf8mb4), 'b')`, an expression, whose pieces hold
 * no backslash; any other value is a plain literal with its quotes doubled,
 * which both modes read alike. Where the SQL takes a literal only (a table
 * comment), refuse a value holding a backslash.
 */
function mysqlString(value: string): string {
   if (!value.includes("\\")) return doubledQuoteString(value);
   const pieces = value.split("\\").map(doubledQuoteString);
   return `CONCAT(${pieces.join(", CHAR(92 USING utf8mb4), ")})`;
}

/** Malloy's own dialects, for SQL that only ever runs on one of them. */
const DUCKDB_SQL = new DuckDBDialect().name;
const POSTGRES_SQL = new PostgresDialect().name;
const SNOWFLAKE_SQL = new SnowflakeDialect().name;
const BIGQUERY_SQL = new StandardSQLDialect().name;
const DATABRICKS_SQL = new DatabricksDialect().name;
const MYSQL_SQL = new MySQLDialect().name;
const TRINO_SQL = new TrinoDialect().name;
const PRESTO_SQL = getDialect("presto").name;
const SQLSERVER_SQL = getDialect("sqlserver").name;

/**
 * {@link sqlString}'s rule for each registered dialect that does not take
 * the quote-doubled default: "malloy" for Malloy's own literal.
 */
const SQL_STRING_RULES: Readonly<
   Partial<Record<string, StringLiteralRule | "malloy">>
> = {
   [TRINO_SQL]: "malloy",
   [PRESTO_SQL]: "malloy",
   [SQLSERVER_SQL]: "malloy",
   [BIGQUERY_SQL]: BACKSLASH_LINE_BREAKS,
   [SNOWFLAKE_SQL]: QUOTE_DOUBLED_BACKSLASH,
   [DATABRICKS_SQL]: QUOTE_DOUBLED_BACKSLASH,
};

/**
 * {@link sqlString} and {@link quoteIdentifier} for SQL that only ever runs on
 * one dialect, so its callers name no dialect of their own.
 */
export const duckdbLiteral = (value: string): string =>
   sqlString(value, DUCKDB_SQL);
export const postgresLiteral = (value: string): string =>
   sqlString(value, POSTGRES_SQL);
export const duckdbIdentifier = (identifier: string): string =>
   quoteIdentifier(identifier, DUCKDB_SQL);
export const snowflakeIdentifier = (identifier: string): string =>
   quoteIdentifier(identifier, SNOWFLAKE_SQL);

/**
 * {@link sqlString} where the SQL takes a constant, not an expression: on SQL
 * Server `N'…'` with its quotes doubled and any control character kept as
 * written, which T-SQL reads as is; every other dialect's {@link sqlString}
 * is already a constant.
 */
export function sqlStringConstant(value: string, dialect: string): string {
   // MALLOY-GAP(unfiled): Dialect.sqlLiteralString with a constant-only form (SQL Server, for an EXEC argument)
   return registeredDialect(dialect) === SQLSERVER_SQL
      ? `N${doubledQuoteString(value)}`
      : sqlString(value, dialect);
}

/**
 * A SQL string literal with its single quotes doubled, whatever the
 * dialect: main's form where a statement wrote that for every dialect.
 */
export function doubledQuoteString(value: string): string {
   return stringLiteral(value, QUOTE_DOUBLED);
}

/**
 * A DuckDB file path as the single-quoted literal Malloy's DuckDB table-path
 * check reads in `.table('…')` (`'data/my file.csv'`), its quotes doubled.
 * Not {@link sqlString}: the check takes no escaped (`E'…'`) form.
 */
export function duckdbTablePathLiteral(path: string): string {
   // MALLOY-GAP(unfiled): Dialect.renderTablePath for a DuckDB file path
   return doubledQuoteString(path);
}

/**
 * `value` as a DuckDB string expression that survives the connector's split
 * on {@link DUCKDB_STATEMENT_SEPARATOR}: a quote-doubled literal, or, when
 * the text holds the separator, two literals joined with `||` and
 * parenthesized, which read back the same. NUL is dropped: a DuckDB VARCHAR
 * cannot hold it. Only where DuckDB takes an expression, so not as a struct
 * key or a constant argument; there, refuse text holding the separator.
 *
 * Not {@link sqlString}: the cut below must land inside one plain literal,
 * and DuckDB's escaped form (`E'…'`) would read the second piece's escapes
 * as written.
 */
export function duckdbStringExpression(value: string): string {
   const literal = doubledQuoteString(value.replaceAll("\u0000", ""));
   if (!literal.includes(DUCKDB_STATEMENT_SEPARATOR)) return literal;
   // Each separator is cut after its first character. Matches do not
   // overlap and the separator cannot overlap itself, so no separator is
   // left, however many dashes precede one.
   const cut = `${DUCKDB_STATEMENT_SEPARATOR[0]}' || '${DUCKDB_STATEMENT_SEPARATOR.slice(1)}`;
   return `(${literal.replaceAll(DUCKDB_STATEMENT_SEPARATOR, cut)})`;
}

/** Dialect-quote each part of a table path and join them. */
// MALLOY-GAP(unfiled): Dialect.renderTablePath
function quotePathParts(parts: readonly string[], dialect: string): string {
   return parts.map((part) => quoteIdentifier(part, dialect)).join(".");
}

/**
 * Each dialect's table-path rules, as data: what {@link TablePath} reads,
 * folds and renders by. A dialect with no row takes none of them.
 */
interface TablePathRules {
   /**
    * How the engine folds an unquoted identifier, ASCII letters only: Postgres
    * `A`-`Z` to lower case (its `downcase_identifier` leaves a multibyte
    * character alone), Snowflake `a`-`z` to UPPER.
    */
   readonly foldUnquoted?: "lower" | "upper";
   /** The catalog lower-cases every part ({@link catalogTablePath}). */
   readonly catalogLowerCase?: boolean;
   /**
    * BigQuery's quoted identifier: in a backtick part `\` escapes the next
    * character, one backtick pair may hold the whole dotted path, and a quoted
    * part cannot hold a dot, a control character or nothing at all.
    */
   readonly backslashQuoting?: boolean;
   /** A domain-scoped project ID is one segment ({@link lenientSegments}). */
   readonly domainScopedProject?: boolean;
   /** The target of a rename is qualified ({@link QUALIFIED_RENAME_TARGET}). */
   readonly qualifiedRenameTarget?: boolean;
   /** A strict reading is Malloy's own ({@link malloyTablePath}). */
   readonly malloyStrictReading?: boolean;
}

/**
 * Dialects whose `ALTER TABLE ... RENAME TO` target must be QUALIFIED, because a
 * bare one resolves (on some or all backends) against the session's container,
 * moving the table. Safe to widen, costly to leave narrow: the failure it
 * prevents is a silent write to the wrong container.
 *
 * Measured, one table per dialect, by renaming `s1.t_staging` to a bare `t` with
 * the session pointed at `s2`:
 *
 * | dialect   | bare target        | qualified target      |
 * | --------- | ------------------ | --------------------- |
 * | snowflake | moves to s2        | accepted, correct     |
 * | mysql     | moves to s2        | accepted, correct     |
 * | postgres  | stays in s1        | syntax error          |
 * | duckdb    | stays in s1        | parser error          |
 * | bigquery  | stays in s1        | "cannot contain dot"  |
 * | trino     | stays in s1 (*)    | accepted, correct     |
 *
 * (*) Trino was measured against the `memory` connector, which ignores the
 * target's container. That does not generalize: the engine's `RenameTableTask`
 * fills a missing schema from the session, and connectors differ on whether they
 * permit a cross-schema rename at all. Since Trino accepts a qualified target and
 * a real deployment never runs on `memory`, it is qualified here rather than
 * relying on one connector's behaviour.
 *
 * The three that reject a qualified target are why this cannot be unconditional.
 * Databricks is not covered by the sweep and stays out, keeping its current
 * behaviour; add it once measured.
 */
const QUALIFIED_RENAME_TARGET = { qualifiedRenameTarget: true } as const;

const TABLE_PATH_RULES: Readonly<Record<string, TablePathRules>> = {
   [POSTGRES_SQL]: { foldUnquoted: "lower" },
   [SNOWFLAKE_SQL]: { foldUnquoted: "upper", ...QUALIFIED_RENAME_TARGET },
   [BIGQUERY_SQL]: { backslashQuoting: true, domainScopedProject: true },
   [MYSQL_SQL]: QUALIFIED_RENAME_TARGET,
   [TRINO_SQL]: QUALIFIED_RENAME_TARGET,
   [DATABRICKS_SQL]: { catalogLowerCase: true },
   [SQLSERVER_SQL]: { malloyStrictReading: true },
};

/** `dialect`'s {@link TablePathRules}; none for a dialect with no row. */
function rulesOf(dialect: string): TablePathRules {
   return Object.hasOwn(TABLE_PATH_RULES, dialect)
      ? TABLE_PATH_RULES[dialect]
      : {};
}

/**
 * Dialect-quote the TARGET of an `ALTER TABLE ... RENAME TO`: the full path on
 * dialects that resolve a bare target against the session, the bare name
 * (within the existing container) on those that require it.
 */
function quoteRenameTarget(tableName: string, dialect: string): string {
   const parts = manifestTableParts(tableName, dialect);
   return rulesOf(dialect).qualifiedRenameTarget
      ? quotePathParts(parts, dialect)
      : quoteIdentifier(parts[parts.length - 1], dialect);
}

/**
 * Whether a table path carries a quote character, i.e. was written as SQL
 * (a legacy manifest's entry, or an author's own `manifestLocation`
 * manifest) and must be parsed, not split, before it is quoted.
 */
export function isQuotedIdentifierPath(tableName: string): boolean {
   return tableName.includes('"') || tableName.includes("`");
}

/** One identifier of a table path written as SQL, as the dialect reads it. */
export interface TablePathPart {
   /** The identifier, its quotes and escapes removed; unquoted, not folded. */
   readonly value: string;
   /** Whether it was quoted, so its case is kept as written. */
   readonly quoted: boolean;
}

/**
 * How a table path is read. `strict` reads it as SQL names it, for a path
 * an author wrote (`.table('...')`): each unquoted part a bare identifier
 * (`[A-Za-z_][A-Za-z0-9_$]*`, so `my-db` and `1t` are refused, and so is a
 * dashed BigQuery project id unless it is backticked), whitespace (anything
 * JavaScript's `\s` matches) allowed around parts and dots, and only the
 * dialect's own quote character (a backtick on BigQuery, MySQL and
 * Databricks, a double quote elsewhere).
 */
export interface TablePathReading {
   readonly strict?: boolean;
}

/** A bare SQL identifier, as {@link TablePathReading} `strict` reads one. */
const BARE_IDENTIFIER = /[A-Za-z_][A-Za-z0-9_$]*/y;

/** The index of the first character at or after `i` that is not whitespace. */
function pastSpace(path: string, i: number): number {
   while (i < path.length && /\s/.test(path[i])) i++;
   return i;
}

/**
 * The identifier parts of a table path, quoted or not: the inverse of
 * {@link quoteManifestTablePath}, and the one parser of a bound table name.
 * Undefined when the path does not parse, or holds a part
 * {@link quoteIdentifier} would refuse in `dialect`, so a path that cannot be
 * read and one that cannot be re-quoted are one refusal.
 *
 * - An unquoted part runs to the next dot and holds no quote character.
 * - A part in double quotes or backticks runs to its closing quote, and a dot
 *   inside it is part of the name (`"my.schema"."t"` is two parts; BigQuery
 *   cannot quote such a part, so on BigQuery the path is refused). Inside
 *   it, a doubled quote is one quote character, except in a BigQuery
 *   (`standardsql`) backtick part, where `\` escapes the next character, as
 *   BigQuery reads one (`` \` ``, `\\`; `\n`, `\r` and `\t` read as those
 *   controls, which BigQuery then refuses).
 * - On BigQuery one backtick pair around a dotted path (`` `proj.ds.t` ``) is
 *   the whole path, as BigQuery reads it, so its dots still separate parts.
 *
 * `dialect` "" reads with no dialect's rules but these: a display, or a
 * check every dialect must pass ({@link isUsableTableName}'s).
 */
function tablePathParts(
   path: string,
   dialect: string,
   reading: TablePathReading = {},
): string[] | undefined {
   return parseTablePath(path, dialect, reading)?.map((p) => p.value);
}

/** {@link tablePathParts}, with whether each part was quoted. */
function readTablePath(
   path: string,
   dialect: string,
   reading: TablePathReading = {},
): TablePathPart[] | undefined {
   return parseTablePath(path, dialect, reading);
}

/**
 * {@link tablePathParts}, each unquoted part folded as `dialect` folds it
 * ({@link foldUnquoted}): the identifiers as the warehouse's catalog stores
 * them.
 */
function foldedTablePathParts(
   path: string,
   dialect: string,
   reading: TablePathReading = {},
): string[] | undefined {
   return parseTablePath(path, dialect, reading)?.map((p) =>
      p.quoted ? p.value : foldUnquoted(p.value, dialect),
   );
}

/** {@link readTablePath}; `dottedParts` is {@link isUsableTableName}'s every-dialect check. */
// MALLOY-GAP(unfiled): Dialect.parseTablePath (the dialect's own table-path grammar, quoted parts marked)
function parseTablePath(
   path: string,
   dialect: string,
   {
      strict = false,
      dottedParts = false,
   }: TablePathReading & { dottedParts?: boolean } = {},
): TablePathPart[] | undefined {
   const bigQuery = rulesOf(dialect).backslashQuoting === true;
   const parts: TablePathPart[] = [];
   let i = 0;
   for (;;) {
      if (strict) i = pastSpace(path, i);
      const q = path[i];
      if (q === '"' || q === "`") {
         if (strict && (q === "`") !== quotesWithBacktick(dialect)) {
            return undefined;
         }
         const backslashes = bigQuery && q === "`";
         let value = "";
         let j = i + 1;
         for (;;) {
            if (j >= path.length) return undefined;
            const c = path[j];
            if (backslashes && c === "\\") {
               if (j + 1 >= path.length) return undefined;
               const e = path[j + 1];
               value +=
                  e === "n" ? "\n" : e === "r" ? "\r" : e === "t" ? "\t" : e;
               j += 2;
               continue;
            }
            if (c === q) {
               if (!backslashes && path[j + 1] === q) {
                  value += q;
                  j += 2;
                  continue;
               }
               break;
            }
            value += c;
            j++;
         }
         if (backslashes && value.includes(".")) {
            for (const v of value.split(".")) {
               parts.push({ value: v, quoted: true });
            }
         } else {
            parts.push({ value, quoted: true });
         }
         i = j + 1;
      } else if (strict) {
         BARE_IDENTIFIER.lastIndex = i;
         const bare = BARE_IDENTIFIER.exec(path);
         if (!bare) return undefined;
         parts.push({ value: bare[0], quoted: false });
         i = BARE_IDENTIFIER.lastIndex;
      } else {
         const end = path.indexOf(".", i);
         const value = end < 0 ? path.slice(i) : path.slice(i, end);
         if (value.includes('"') || value.includes("`")) return undefined;
         parts.push({ value, quoted: false });
         i = end < 0 ? path.length : end;
      }
      if (strict) i = pastSpace(path, i);
      if (i >= path.length) break;
      if (path[i] !== ".") return undefined;
      i++;
      if (i >= path.length) return undefined;
   }
   return parts.every((p) => quotable(p.value, dialect, dottedParts))
      ? parts
      : undefined;
}

/**
 * Whether a table name from outside this server (a host, a manifest) parses
 * the same in every dialect, so the controller, the manifest loader, the
 * build and the bind accept or refuse it alike: no backslash and no control
 * character anywhere, and a path {@link tablePathParts} reads both with no
 * dialect and as BigQuery (the one dialect whose reading differs: its
 * backslash escapes and its whole-path backticks).
 *
 * One exception, by design: a quoted part holding a dot (`"my.schema"."t"`)
 * is usable, since it names one table on Postgres and the rest, but BigQuery
 * cannot quote it, so a BigQuery build or bind refuses that name alone.
 */
function isUsableTableName(name: string): boolean {
   if (name.includes("\\") || CONTROL_CHARACTER.test(name)) return false;
   return (
      parseTablePath(name, "") !== undefined &&
      parseTablePath(name, "standardsql", { dottedParts: true }) !== undefined
   );
}

/**
 * Whether {@link quoteIdentifier} quotes `identifier` rather than refusing it;
 * with `dottedParts`, a dot is let through on BigQuery too
 * ({@link isUsableTableName}'s every-dialect check).
 */
function quotable(
   identifier: string,
   dialect: string,
   dottedParts = false,
): boolean {
   if (identifier === "" || identifier.includes("\0")) return false;
   if (!rulesOf(dialect).backslashQuoting) return true;
   if (CONTROL_CHARACTER.test(identifier)) return false;
   return dottedParts || !identifier.includes(".");
}

/**
 * How `dialect` folds an unquoted identifier, as the engine does
 * ({@link TablePathRules.foldUnquoted}).
 */
function foldUnquoted(identifier: string, dialect: string): string {
   // MALLOY-GAP(unfiled): Dialect.foldUnquotedIdentifier
   switch (rulesOf(dialect).foldUnquoted) {
      case "lower":
         return identifier.replace(/[A-Z]/g, (c) => c.toLowerCase());
      case "upper":
         return identifier.replace(/[a-z]/g, (c) => c.toUpperCase());
      default:
         return identifier;
   }
}

/**
 * Quote a physical table path for a manifest entry: {@link
 * manifestTableParts}, each part quoted. The single quoting authority for
 * both `FROM` bind sites (serve-side {@link Package.quoteBoundTableNames} and
 * the build-side chained-persist manifest), and the DDL that writes and drops
 * the table.
 *
 * Throws {@link UnquotableIdentifierError} for a path that does not parse or
 * holds a part the dialect cannot quote.
 */
function quoteManifestTablePath(tableName: string, dialect: string): string {
   return quotePathParts(manifestTableParts(tableName, dialect), dialect);
}

/**
 * The parts of a table name this server or its host WROTE (a build target, a
 * manifest entry), as the warehouse's catalog stores them: the one rule for
 * both the statements that write such a table and the reads that look for it.
 *
 * - A plain dotted name (every name Publisher and the control plane write) is
 *   case-exact: split on its dots, each part kept as written, since the build
 *   creates it quoted. So `analytics.orders` on Snowflake names `analytics`
 *   and `orders`, never `ANALYTICS` and `ORDERS`.
 * - A name written as SQL (it holds a quote character: a legacy manifest's
 *   entry, or an author's own `manifestLocation` manifest) is read as SQL, an
 *   unquoted part folded as the dialect folds it, so it names the same table
 *   it named as written. It is never inlined as given.
 *
 * Author and caller text that names a table (`.table('...')`, the table
 * route) is read by {@link TablePath.foldedParts} instead. Throws {@link
 * UnquotableIdentifierError} for a name that does not parse or holds a part
 * the dialect cannot quote.
 */
function manifestTableParts(tableName: string, dialect: string): string[] {
   const asSql = isQuotedIdentifierPath(tableName);
   const parts = parseTablePath(tableName, dialect);
   if (parts === undefined) {
      throw new UnquotableIdentifierError(
         tableName,
         dialect,
         "it is not a table path the dialect can read and quote",
      );
   }
   return parts.map((p) =>
      p.quoted || !asSql ? p.value : foldUnquoted(p.value, dialect),
   );
}

/**
 * A path an author wrote, read strictly as `dialect` reads it, each part as
 * the catalog stores it: an unquoted part folded ({@link foldUnquoted}),
 * every part lower-cased where the catalog compares without case
 * ({@link TablePathRules.catalogLowerCase}). Undefined when it is not a
 * well-formed dotted name.
 */
function catalogTablePath(
   path: string,
   dialect: string,
): TablePathPart[] | undefined {
   const rules = rulesOf(dialect);
   if (rules.malloyStrictReading) return malloyTablePath(path, dialect);
   return parseTablePath(path, dialect, { strict: true })?.map((p) => ({
      value: rules.catalogLowerCase
         ? p.value.toLowerCase()
         : p.quoted
           ? p.value
           : foldUnquoted(p.value, dialect),
      quoted: p.quoted,
   }));
}

/**
 * A path as Malloy's own dialect reads a `.table()` path
 * (`sqlValidateTableName`, then `decodeDottedTablePath`): SQL Server's
 * bracketed parts (`[my.db]`, `]]` inside one a `]`).
 */
function malloyTablePath(
   path: string,
   dialect: string,
): TablePathPart[] | undefined {
   const malloy = getDialect(dialect);
   const escapeStyle = malloy.identifierEscapeStyle;
   const validated = malloy.sqlValidateTableName(path);
   if (!validated.ok || escapeStyle === "unset") return undefined;
   const decoded = decodeDottedTablePath(validated.canonical, {
      quoteChar: malloy.identifierQuoteChar,
      escapeStyle,
      bareIdentRegex: malloy.tablePathBareIdentRegex,
      dialectName: malloy.name,
   });
   return decoded.ok ? decoded.segments : undefined;
}

/** A table path's parts named, as the catalog stores them. */
interface NamedTablePath {
   readonly database?: TablePathPart;
   readonly schema?: TablePathPart;
   readonly table: TablePathPart;
}

/** {@link catalogTablePath}'s parts named; undefined when it is not one to three parts. */
function namedTablePath(
   path: string,
   dialect: string,
): NamedTablePath | undefined {
   const parts = catalogTablePath(path, dialect);
   if (!parts || parts.length > 3) return undefined;
   const [table, schema, database] = [...parts].reverse();
   return {
      ...(database ? { database } : {}),
      ...(schema ? { schema } : {}),
      table,
   };
}

/**
 * A connection's database, catalog or schema setting as the catalog stores
 * the name: one identifier ({@link catalogTablePath}), a string. A value that
 * is not one identifier is kept as written, as `{ raw: value }`: an object,
 * so no identifier's name, a quoted one included (`"raw:my-db"`), can equal
 * it. Undefined for an unset or blank setting.
 */
function settingName(
   value: string | null | undefined,
   dialect: string,
): string | { readonly raw: string } | undefined {
   if (value === undefined || value === null || value.trim() === "") {
      return undefined;
   }
   const parts = catalogTablePath(value, dialect);
   return parts && parts.length === 1 ? parts[0].value : { raw: value.trim() };
}

/**
 * The dotted segments of a path Malloy or this server already wrote, split
 * leniently and never refused: on its dots, and under
 * {@link TablePathRules.domainScopedProject} its backticks dropped first, a
 * segment holding a colon running to the first dot after it
 * (`` `example.com:proj`.ds.t `` is three segments).
 */
function lenientSegments(path: string, dialect: string): string[] {
   if (!rulesOf(dialect).domainScopedProject) return path.split(".");
   const text = path.split("`").join("");
   const colon = text.indexOf(":");
   if (colon < 0) return text.split(".");
   const dot = text.indexOf(".", colon);
   if (dot < 0) return [text];
   return [text.slice(0, dot), ...text.slice(dot + 1).split(".")];
}

/**
 * Table paths, the one owner of reading, folding and rendering one, shaped
 * like the table-path API a Malloy `Dialect` should own (`parseTablePath`,
 * `foldUnquotedIdentifier`, `renderTablePath`), over Publisher's own reading
 * until it does:
 *
 * - `parse`: a path's parts with whether each was quoted, or undefined
 *   ({@link readTablePath}); `parts` the parts alone ({@link tablePathParts});
 *   `foldedParts` each unquoted part folded ({@link foldedTablePathParts}).
 * - `catalogParse`: a path an author wrote, each part as the catalog stores
 *   it ({@link catalogTablePath}); `named` its parts as database, schema and
 *   table; `settingName` a connection's one-name setting.
 * - `segments`: a written path split leniently ({@link lenientSegments}).
 * - `foldUnquoted`: an unquoted identifier as the dialect folds it.
 * - `render`: parts dialect-quoted and joined ({@link quotePathParts});
 *   `renderManifest` and `manifestParts` a bound table name
 *   ({@link quoteManifestTablePath}); `renderRenameTarget` the target of a
 *   rename ({@link quoteRenameTarget}).
 * - `leaf`: the segment after the last dot ({@link bareTableName}).
 * - `isUsable`: whether a name from outside reads alike in every dialect
 *   ({@link isUsableTableName}).
 */
export const TablePath = Object.freeze({
   parse: readTablePath,
   parts: tablePathParts,
   foldedParts: foldedTablePathParts,
   catalogParse: catalogTablePath,
   named: namedTablePath,
   settingName,
   segments: lenientSegments,
   foldUnquoted,
   render: quotePathParts,
   renderManifest: quoteManifestTablePath,
   manifestParts: manifestTableParts,
   renderRenameTarget: quoteRenameTarget,
   leaf: bareTableName,
   isUsable: isUsableTableName,
});
