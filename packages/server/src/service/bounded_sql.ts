// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Reads Publisher runs for itself (catalog metadata, settings, a probe's
 * rows), taken whole or refused.
 *
 * A Malloy connection's `runSQL` with no `rowLimit` returns at most the
 * driver's default: 10 rows on DuckDB (so DuckLake and MotherDuck) and
 * BigQuery. A read past that came back cut short, without error, and a
 * decision made on it saw only its first rows. Every such read passes a
 * limit, and the ESLint rule in packages/server/eslint.config.mjs refuses a
 * `runSQL` whose rows are used without one.
 */

/** The most rows an internal read takes unless its caller names another. */
export const INTERNAL_READ_ROW_LIMIT = 100_000;

/** An internal read that returned more rows than its limit: never read in part. */
export class InternalReadTooLargeError extends Error {
   constructor(maxRows: number) {
      super(
         `An internal read returned more than ${maxRows} rows, more than Publisher reads at once; it was refused rather than read in part`,
      );
      this.name = "InternalReadTooLargeError";
   }
}

/** A driver's `runSQL` options, its `rowLimit` set. */
type RunOptions = { rowLimit: number } & Record<string, unknown>;

/** The most rows to take, and any other driver option (`abortSignal`, `queryMetadata`). */
type BoundedOptions = { maxRows?: number } & Record<string, unknown>;

/** The rows of a `runSQL` result: drivers return `{rows}` or a bare array. */
export function rowsOf(result: unknown): Record<string, unknown>[] {
   if (Array.isArray(result)) return result as Record<string, unknown>[];
   const rows = (result as { rows?: unknown } | null | undefined)?.rows;
   return Array.isArray(rows) ? (rows as Record<string, unknown>[]) : [];
}

/** A read `runSQLBounded` runs: anything else is refused, never limited. */
export class NotABoundedReadError extends Error {
   constructor(why: string) {
      super(`runSQLBounded reads rows, and ${why}; run a statement unbounded`);
      this.name = "NotABoundedReadError";
   }
}

/** Statements that only read, by their first word. */
const READS = /^(SELECT|WITH|VALUES|FROM|TABLE|DESCRIBE|SHOW|SUMMARIZE)\b/i;
/** What Trino's and Presto's drivers can wrap in `SELECT * FROM (…) LIMIT n`. */
const WRAPPABLE = /^(SELECT|WITH|VALUES|TABLE)\b/i;

/**
 * Words that write, wherever they stand outside a quoted string, a quoted
 * identifier or a comment: a data-modifying CTE
 * (`WITH x AS (DELETE … RETURNING …) SELECT …`) and `SELECT … INTO` open
 * like a read. Matched as whole statement keywords: not inside a name
 * (`ducklake_delete_file`), and not as a function call (MySQL's
 * `INSERT(s, 1, 2, 'x')`, Snowflake's `TRUNCATE(n, 2)`), which a `(`
 * after the word marks.
 */
const WRITES =
   /\b(INSERT|UPDATE|DELETE|MERGE|INTO|TRUNCATE|DROP|CREATE|ALTER)\b(?!\s*\()/i;

/**
 * How a dialect reads what is not a word: whether a backslash escapes the
 * character after it inside a literal (MySQL, BigQuery, Snowflake), whether
 * `#` starts a comment (MySQL), and whether `$$ … $$` or `$tag$ … $tag$`
 * quotes a string (Postgres, Snowflake). The dialect and its settings decide,
 * so a statement is read every way its text allows ({@link readings}).
 */
interface Lexing {
   escapes: boolean;
   hashComments: boolean;
   dollarQuotes: boolean;
}

/** A dollar quote's opening tag: `$$` or `$name$`. */
const DOLLAR_TAG = /\$(?:[A-Za-z_][A-Za-z0-9_]*)?\$/y;

/**
 * `sql` with its leading space, comments and open parentheses off; its
 * words outside a quoted string, a quoted identifier or a comment; and
 * whether it holds a `;` outside them with more after it: a second
 * statement. Read as `lexing` says.
 */
function statementHead(
   sql: string,
   lexing: Lexing,
): {
   head: string;
   bare: string;
   many: boolean;
} {
   let i = 0;
   for (;;) {
      while (i < sql.length && /[\s(]/.test(sql[i])) i++;
      if (sql.startsWith("--", i)) {
         const end = sql.indexOf("\n", i);
         i = end < 0 ? sql.length : end + 1;
      } else if (sql.startsWith("/*", i)) {
         const end = sql.indexOf("*/", i + 2);
         i = end < 0 ? sql.length : end + 2;
      } else break;
   }
   let many = false;
   let bare = "";
   const toLineEnd = (j: number) => {
      const end = sql.indexOf("\n", j);
      return end < 0 ? sql.length : end;
   };
   for (let j = i, quote = ""; j < sql.length && !many; j++) {
      const c = sql[j];
      if (quote.length > 1) {
         // Inside a dollar quote, which only its own tag closes.
         if (sql.startsWith(quote, j)) {
            j += quote.length - 1;
            quote = "";
         }
      } else if (quote) {
         if (lexing.escapes && c === "\\") j++;
         else if (c === quote) quote = "";
      } else if (c === "'" || c === '"' || c === "`") {
         quote = c;
         bare += " ";
      } else if (
         lexing.dollarQuotes &&
         c === "$" &&
         ((DOLLAR_TAG.lastIndex = j), DOLLAR_TAG.test(sql))
      ) {
         quote = sql.slice(j, DOLLAR_TAG.lastIndex);
         j = DOLLAR_TAG.lastIndex - 1;
         bare += " ";
      } else if (
         sql.startsWith("--", j) ||
         (lexing.hashComments && c === "#")
      ) {
         j = toLineEnd(j);
         bare += " ";
      } else if (sql.startsWith("/*", j)) {
         const end = sql.indexOf("*/", j + 2);
         j = end < 0 ? sql.length : end + 1;
         bare += " ";
      } else if (c === ";") {
         many = /\S/.test(
            sql.slice(j + 1).replace(/--[^\n]*|\/\*[\s\S]*?\*\//g, ""),
         );
      } else {
         bare += c;
      }
   }
   return { head: sql.slice(i), bare, many };
}

/**
 * `sql` read every way its text allows: each of {@link Lexing}'s choices
 * that a character in it could turn (a backslash, a `#`, a `$`), so a
 * statement one dialect reads as a write is never read as a read here.
 */
function readings(sql: string): ReturnType<typeof statementHead>[] {
   const choices = (present: boolean) => (present ? [false, true] : [false]);
   const out: ReturnType<typeof statementHead>[] = [];
   for (const escapes of choices(sql.includes("\\"))) {
      for (const hashComments of choices(sql.includes("#"))) {
         for (const dollarQuotes of choices(sql.includes("$"))) {
            out.push(
               statementHead(sql, { escapes, hashComments, dollarQuotes }),
            );
         }
      }
   }
   return out;
}

/**
 * Run `sql` on `connection` and return its whole result, or throw
 * {@link InternalReadTooLargeError} when it has more than `maxRows` rows.
 * Asks the driver for one row past the limit, so a result that fills it
 * is told from one that overflows it.
 *
 * Only one statement that reads: a limit is a driver option, and Trino's
 * and Presto's drivers apply it by wrapping the statement in
 * `SELECT * FROM (…) LIMIT n`, which breaks a `COMMENT`, a `CREATE` or any
 * other statement. So anything but a read, or more than one statement, is
 * refused ({@link NotABoundedReadError}), as is a read that holds a word that
 * writes ({@link WRITES}), and on Trino and Presto so is a `DESCRIBE` or a
 * `SHOW`.
 */
export async function runSQLBounded<R>(
   connection: {
      runSQL(sql: string, options: RunOptions): Promise<R>;
   },
   sql: string,
   { maxRows = INTERNAL_READ_ROW_LIMIT, ...options }: BoundedOptions = {},
): Promise<R> {
   // How a backslash, a `#` or a `$` reads depends on the dialect and its
   // settings, so the statement is refused if any reading writes.
   const read = readings(sql);
   const { head } = read[0];
   if (read.some((r) => r.many)) {
      throw new NotABoundedReadError("this is more than one statement");
   }
   const verb = head.match(/^\S*/)![0].toUpperCase();
   if (!READS.test(head)) {
      throw new NotABoundedReadError(`a ${verb} statement is not a read`);
   }
   const writes = read
      .map((r) => r.bare.match(WRITES)?.[1].toUpperCase())
      .find((w) => w !== undefined);
   if (writes !== undefined) {
      throw new NotABoundedReadError(
         `a ${verb} statement that holds ${writes} may write`,
      );
   }
   const dialect = (connection as { dialectName?: unknown }).dialectName;
   if ((dialect === "trino" || dialect === "presto") && !WRAPPABLE.test(head)) {
      throw new NotABoundedReadError(
         `${dialect} wraps a limited statement in a SELECT, which a ${verb} cannot be`,
      );
   }
   const result = await connection.runSQL(sql, {
      ...options,
      rowLimit: maxRows + 1,
   });
   if (rowsOf(result).length > maxRows) {
      throw new InternalReadTooLargeError(maxRows);
   }
   return result;
}

/** {@link runSQLBounded}'s rows. */
export async function boundedRows(
   connection: {
      runSQL(sql: string, options: RunOptions): Promise<unknown>;
   },
   sql: string,
   options?: BoundedOptions,
): Promise<Record<string, unknown>[]> {
   return rowsOf(await runSQLBounded(connection, sql, options));
}
