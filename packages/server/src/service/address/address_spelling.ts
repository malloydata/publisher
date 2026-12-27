// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * `addressSpelling/1`: how a stored table's address spells an upstream
 * column's native type (docs/addressing-design.md §1.2), so a release that
 * only respells a type (`TIMESTAMPTZ` against `TIMESTAMP WITH TIME ZONE`)
 * moves no address, and a retyped column still does.
 *
 * A frozen, self-contained copy of the input contract's spelling as of this
 * version: `spelledType` (case and spacing, and the CRS DuckDB drops from a
 * stored `GEOMETRY`), then `releaseSpelling`'s per-dialect synonyms
 * (materialization/domain/native_synonyms.ts). Contracts keep extending
 * theirs freely; this copy changes only by a deliberate bump to a new
 * version, an epoch bump that rebuilds what it moves (§2). It imports
 * nothing, so no edit elsewhere can change it.
 *
 * `address_spelling.spec.ts` pins its output over the release-skew fixtures
 * and fails when the contract's spelling comes to disagree with it on one of
 * them, so whoever changes the contract's spelling decides whether addresses
 * follow.
 *
 * No I/O.
 */

export const ADDRESS_SPELLING_VERSION = "addressSpelling/1";

/** The dialect a stored copy is kept in, whose `GEOMETRY` drops its CRS. */
const STORAGE_DIALECT = "duckdb";

/** A DuckDB `GEOMETRY('<crs>')`, which a stored table keeps as `GEOMETRY`. */
const DUCKDB_GEOMETRY_CRS = /\bGEOMETRY\s*\(\s*'(?:[^']|'')*'\s*\)/gi;

/**
 * `nativeType` spelled one way whatever its case and spacing, as the engine
 * holding it keeps it once its table is committed. A single-quoted span (an
 * enum label) is a value, kept as written.
 */
function spelledType(nativeType: string, dialect: string | undefined): string {
   const committed =
      dialect === STORAGE_DIALECT
         ? nativeType.replace(DUCKDB_GEOMETRY_CRS, "GEOMETRY")
         : nativeType;
   return outsideQuotes(committed, (part) =>
      part
         .replace(/\s+/g, " ")
         .replace(/\s*([(),])\s*/g, "$1")
         .toUpperCase(),
   ).trim();
}

/**
 * `nativeType` on `dialect`, spelled as a stored table's address hashes it
 * (`addressSpelling/1`): two spellings of one type fold alike, and two types
 * that hold different values never do.
 */
export function addressSpelling(
   nativeType: string,
   dialect: string | undefined,
): string {
   return releaseSpelling(spelledType(nativeType, dialect), dialect);
}

/** One dialect's synonyms: the canonical spelling of each alias. */
interface DialectSynonyms {
   /**
    * Multi-word spellings, matched whole before anything else; `$1` keeps a
    * parameter list written between their words (`TIMESTAMP(3) WITH TIME ZONE`).
    */
   phrases?: readonly (readonly [RegExp, string])[];
   /** One-word aliases, by their canonical word. */
   words?: Readonly<Record<string, string>>;
   /** A parameter list the canonical word defaults to, dropped when written. */
   defaults?: Readonly<Record<string, string>>;
   /** Words whose parameter list never changes the type (a display width). */
   ignoredParameters?: ReadonlySet<string>;
}

/** `TIMESTAMP[(p)] WITH TIME ZONE` and the like, by the word they fold to. */
function zonePhrases(
   withZone: string,
   withoutZone: string,
): (readonly [RegExp, string])[] {
   return [
      [/\bTIMESTAMP(\(\d+\))? ?WITH TIME ZONE\b/g, `${withZone}$1`],
      [/\bTIMESTAMP(\(\d+\))? ?WITHOUT TIME ZONE\b/g, `${withoutZone}$1`],
   ];
}

const POSTGRES: DialectSynonyms = {
   phrases: [
      ...zonePhrases("TIMESTAMPTZ", "TIMESTAMP"),
      [/\bTIME(\(\d+\))? ?WITH TIME ZONE\b/g, "TIMETZ$1"],
      [/\bTIME(\(\d+\))? ?WITHOUT TIME ZONE\b/g, "TIME$1"],
      [/\bDOUBLE PRECISION\b/g, "FLOAT8"],
      [/\bCHARACTER VARYING\b/g, "VARCHAR"],
      [/\bBIT VARYING\b/g, "VARBIT"],
   ],
   words: {
      INT: "INTEGER",
      INT4: "INTEGER",
      INT8: "BIGINT",
      INT2: "SMALLINT",
      REAL: "FLOAT4",
      BOOL: "BOOLEAN",
      DECIMAL: "NUMERIC",
      CHARACTER: "BPCHAR",
      CHAR: "BPCHAR",
   },
   defaults: {
      TIMESTAMP: "(6)",
      TIMESTAMPTZ: "(6)",
      TIME: "(6)",
      TIMETZ: "(6)",
   },
};

const DUCKDB: DialectSynonyms = {
   phrases: [
      ...zonePhrases("TIMESTAMPTZ", "TIMESTAMP"),
      [/\bTIME(\(\d+\))? ?WITH TIME ZONE\b/g, "TIMETZ$1"],
      [/\bDOUBLE PRECISION\b/g, "DOUBLE"],
      [/\bCHARACTER VARYING\b/g, "VARCHAR"],
   ],
   words: {
      INT: "INTEGER",
      INT4: "INTEGER",
      SIGNED: "INTEGER",
      INT8: "BIGINT",
      LONG: "BIGINT",
      INT2: "SMALLINT",
      SHORT: "SMALLINT",
      INT1: "TINYINT",
      INT128: "HUGEINT",
      FLOAT4: "FLOAT",
      REAL: "FLOAT",
      FLOAT8: "DOUBLE",
      BOOL: "BOOLEAN",
      LOGICAL: "BOOLEAN",
      TEXT: "VARCHAR",
      STRING: "VARCHAR",
      CHAR: "VARCHAR",
      BPCHAR: "VARCHAR",
      NVARCHAR: "VARCHAR",
      DATETIME: "TIMESTAMP",
      TIMESTAMP_US: "TIMESTAMP",
      BYTEA: "BLOB",
      BINARY: "BLOB",
      VARBINARY: "BLOB",
      NUMERIC: "DECIMAL",
   },
   defaults: { DECIMAL: "(18,3)" },
   // DuckDB keeps no length on its text types.
   ignoredParameters: new Set(["VARCHAR"]),
};

const STANDARDSQL: DialectSynonyms = {
   words: {
      INTEGER: "INT64",
      INT: "INT64",
      SMALLINT: "INT64",
      BIGINT: "INT64",
      TINYINT: "INT64",
      BYTEINT: "INT64",
      FLOAT: "FLOAT64",
      BOOLEAN: "BOOL",
      DECIMAL: "NUMERIC",
      BIGDECIMAL: "BIGNUMERIC",
      RECORD: "STRUCT",
   },
   // BigQuery's bare NUMERIC is exactly NUMERIC(38,9). A bare BIGNUMERIC is
   // not BIGNUMERIC(76,38): it holds about 5.79e38, the parameterized one
   // about 1e38, so it has no default here.
   defaults: { NUMERIC: "(38,9)" },
};

const SNOWFLAKE: DialectSynonyms = {
   phrases: [
      [/\bTIMESTAMP(\(\d+\))? ?WITH LOCAL TIME ZONE\b/g, "TIMESTAMP_LTZ$1"],
      ...zonePhrases("TIMESTAMP_TZ", "TIMESTAMP_NTZ"),
      [/\bDOUBLE PRECISION\b/g, "FLOAT"],
      [/\bN?CHAR(?:ACTER)? VARYING\b/g, "VARCHAR"],
   ],
   words: {
      DECIMAL: "NUMBER",
      NUMERIC: "NUMBER",
      INT: "NUMBER",
      INTEGER: "NUMBER",
      BIGINT: "NUMBER",
      SMALLINT: "NUMBER",
      TINYINT: "NUMBER",
      BYTEINT: "NUMBER",
      FLOAT4: "FLOAT",
      FLOAT8: "FLOAT",
      DOUBLE: "FLOAT",
      REAL: "FLOAT",
      TEXT: "VARCHAR",
      STRING: "VARCHAR",
      NVARCHAR: "VARCHAR",
      NVARCHAR2: "VARCHAR",
      // A bare TIMESTAMP is whatever the account's TIMESTAMP_TYPE_MAPPING
      // says, TIMESTAMP_NTZ by default; the catalog reports the mapped type,
      // so a bare spelling is read as the default.
      TIMESTAMP: "TIMESTAMP_NTZ",
      TIMESTAMPNTZ: "TIMESTAMP_NTZ",
      DATETIME: "TIMESTAMP_NTZ",
      TIMESTAMPLTZ: "TIMESTAMP_LTZ",
      TIMESTAMPTZ: "TIMESTAMP_TZ",
      VARBINARY: "BINARY",
   },
   defaults: {
      NUMBER: "(38,0)",
      VARCHAR: "(16777216)",
      BINARY: "(8388608)",
      TIMESTAMP_NTZ: "(9)",
      TIMESTAMP_LTZ: "(9)",
      TIMESTAMP_TZ: "(9)",
      TIME: "(9)",
   },
};

const TRINO: DialectSynonyms = {
   phrases: [
      [
         /\bTIMESTAMP(\(\d+\))? ?WITH TIME ZONE\b/g,
         "TIMESTAMP_WITH_TIME_ZONE$1",
      ],
      [/\bTIME(\(\d+\))? ?WITH TIME ZONE\b/g, "TIME_WITH_TIME_ZONE$1"],
      [/\bDOUBLE PRECISION\b/g, "DOUBLE"],
   ],
   words: { INT: "INTEGER" },
   defaults: {
      TIMESTAMP: "(3)",
      TIMESTAMP_WITH_TIME_ZONE: "(3)",
      TIME: "(3)",
      TIME_WITH_TIME_ZONE: "(3)",
      DECIMAL: "(38,0)",
   },
};

const MYSQL: DialectSynonyms = {
   phrases: [
      // `INT(11) UNSIGNED`: the display width is no part of the type.
      [
         /\b(TINYINT|SMALLINT|MEDIUMINT|INT|INTEGER|BIGINT)(?:\(\d+\))? ?(UNSIGNED|ZEROFILL)(?: ZEROFILL)?\b/g,
         "$1_$2",
      ],
      [/\bDOUBLE PRECISION\b/g, "DOUBLE"],
      [/\bTINYINT\(1\)/g, "BOOLEAN"],
   ],
   words: {
      INTEGER: "INT",
      INTEGER_UNSIGNED: "INT_UNSIGNED",
      INTEGER_ZEROFILL: "INT_ZEROFILL",
      BOOL: "BOOLEAN",
      DEC: "DECIMAL",
      NUMERIC: "DECIMAL",
      FIXED: "DECIMAL",
      // REAL is DOUBLE unless the server's sql_mode has REAL_AS_FLOAT.
      REAL: "DOUBLE",
   },
   defaults: { DECIMAL: "(10,0)" },
   ignoredParameters: new Set([
      "TINYINT",
      "SMALLINT",
      "MEDIUMINT",
      "INT",
      "BIGINT",
   ]),
};

const DATABRICKS: DialectSynonyms = {
   words: {
      INTEGER: "INT",
      LONG: "BIGINT",
      SHORT: "SMALLINT",
      BYTE: "TINYINT",
      REAL: "FLOAT",
      DEC: "DECIMAL",
      NUMERIC: "DECIMAL",
      TIMESTAMP_LTZ: "TIMESTAMP",
   },
   defaults: { DECIMAL: "(10,0)" },
};

const SQLSERVER: DialectSynonyms = {
   phrases: [
      [/\bNATIONAL CHAR(?:ACTER)? VARYING\b/g, "NVARCHAR"],
      [/\bCHAR(?:ACTER)? VARYING\b/g, "VARCHAR"],
      [/\bDOUBLE PRECISION\b/g, "FLOAT"],
      [/\bFLOAT\(53\)/g, "FLOAT"],
      [/\bFLOAT\(24\)/g, "REAL"],
   ],
   words: { INTEGER: "INT", DEC: "DECIMAL", NUMERIC: "DECIMAL" },
   defaults: { DECIMAL: "(18,0)" },
};

/** Each dialect's synonyms, by Malloy's dialect name. */
const SYNONYMS: Readonly<Record<string, DialectSynonyms>> = {
   postgres: POSTGRES,
   duckdb: DUCKDB,
   standardsql: STANDARDSQL,
   snowflake: SNOWFLAKE,
   trino: TRINO,
   // Presto shares Trino's table; its defaults are Trino's, not verified
   // against Presto itself.
   presto: TRINO,
   mysql: MYSQL,
   databricks: DATABRICKS,
   sqlserver: SQLSERVER,
};

/**
 * A word, with the parameter list written after it, or a quoted span; a word
 * in a quoted span (an enum label, a quoted member name) is never folded.
 */
const TOKEN = /'(?:[^']|'')*'|"(?:[^"]|"")*"|[A-Z_][A-Z0-9_]*(\([0-9,]*\))?/g;

/** A double-quoted name that is one plain word, whose quotes fold away. */
const PLAIN_QUOTED = /^"[A-Z_][A-Z0-9_]*"$/;

/** `text` with `change` applied to each part outside a single-quoted span. */
function outsideQuotes(text: string, change: (part: string) => string): string {
   return text
      .split(/('(?:[^']|'')*')/g)
      .map((part, i) => (i % 2 === 1 ? part : change(part)))
      .join("");
}

/**
 * `text` with `change` applied to each part outside a single- or
 * double-quoted span.
 */
function outsideAnyQuotes(
   text: string,
   change: (part: string) => string,
): string {
   return text
      .split(/('(?:[^']|'')*'|"(?:[^"]|"")*")/g)
      .map((part, i) => (i % 2 === 1 ? part : change(part)))
      .join("");
}

/**
 * `nativeType` spelled one way per type on `dialect`: its case and spacing, a simple struct member's quotes, each synonym (in a
 * type's position, never a member's name), and a parameter list the dialect
 * defaults to. Two spellings of one type on `dialect` fold alike; a fold
 * never makes two types alike that hold different values.
 */
function releaseSpelling(
   nativeType: string,
   dialect: string | undefined,
): string {
   // Case and spacing, as written: never a stored table's committed form
   // (which drops a DuckDB GEOMETRY's CRS), and never inside a quoted span,
   // whose text is a value (an enum label) and not the type's spelling.
   let text = outsideQuotes(nativeType, (part) =>
      part
         .replace(/\s+/g, " ")
         .replace(/\s*([(),])\s*/g, "$1")
         // One spelling of a nested type's punctuation.
         .replace(/\s*([<>:[\]])\s*/g, "$1")
         .toUpperCase(),
   ).trim();
   const synonyms = dialect !== undefined ? SYNONYMS[dialect] : undefined;
   if (!synonyms) return text.replace(/"([A-Z_][A-Z0-9_]*)"/g, "$1");
   // Never inside a double-quoted span either: a quoted member's name
   // (`STRUCT("DOUBLE PRECISION" INTEGER)`) is a name, not a type.
   for (const [phrase, word] of synonyms.phrases ?? []) {
      text = outsideAnyQuotes(text, (part) => part.replace(phrase, word));
   }
   return text.replace(TOKEN, (token, params: string | undefined, at) => {
      if (token.startsWith("'")) return token;
      // A quoted plain word folds with the unquoted one; any other quoted
      // span (`"a INT"`) is a name, kept whole and never folded.
      if (token.startsWith('"')) {
         return PLAIN_QUOTED.test(token) ? token.slice(1, -1) : token;
      }
      // A member's name is followed by its type (`STRUCT(id INT)`) or a
      // colon (`struct<id:int>`); a type, by punctuation or the end.
      const next = text.slice(at + token.length);
      if (/^(?: [A-Z_"]|:)/.test(next)) return token;
      const bare =
         params === undefined ? token : token.slice(0, -params.length);
      const word = synonyms.words?.[bare] ?? bare;
      if (params === undefined) return word;
      if (synonyms.ignoredParameters?.has(word)) return word;
      return synonyms.defaults?.[word] === params ? word : word + params;
   });
}
