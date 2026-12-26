// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The inputs DuckDB 2.0 may read as another type than the DuckDB 1.x a
 * contract was captured on (docs/inputs.md, §4, "After each load"): held until
 * a check has read them, and never built from while that check refuses them.
 *
 * DuckDB guesses a CSV's and a JSON file's types from its values, and the
 * contract holds no value, so what may change is said by the kind of file and
 * the recorded type. Compared on 1.5.5 and 2.0.1:
 * - JSON: a `TIMESTAMP` or text may be a time with a zone.
 * - CSV: text may be a time with a zone and no seconds; a `DOUBLE` may be an
 *   integer past `BIGINT`.
 * - Parquet: the file names its types; only a `UNION`'s record differs.
 * - Excel: nothing differs.
 * - SQL literals: `x'00'`, `row(1, 2)` and integers of 39 digits or more.
 * - SQL calls: `avg()` of a date, `date_part()` of a part not written out,
 *   and what 1.x read as a record with no names (`(1, 2)`, `list_zip()`).
 * - A name: a table, or a view or table that `setupSQL` or an attached
 *   database makes of a file of any kind. The contract does not say which.
 * Any other file was not compared, so each of its columns may change.
 */

import { namesFile } from "../duckdb/duckdb_file_names";
import { columnNamed } from "../materialization/domain/column_diff";
import { inputKey } from "../model/ir/column_reads";
import {
   checkIncomplete,
   finishFinding,
   type CheckRead,
} from "./binding_check";
import {
   nativeTypeOf,
   type ContractRelease,
   type InputContract,
   type VersionContract,
} from "./contract";
import {
   alignDuckdbTypes,
   contractField,
   ranDuckdb1,
   type Field,
} from "./duckdb_contract_types";
import {
   awaitsCheck,
   coverVerdict,
   ownRefusalOf,
   type InputVerdict,
} from "./verdict";

type FileKind =
   | "json"
   | "csv"
   | "parquet"
   | "excel"
   | "literal"
   | "average"
   | "part"
   | "unnamed"
   | "named"
   | "other";

/** A nested type Malloy keeps as text, not as a record. */
const NESTED_TEXT = /STRUCT|MAP|UNION/i;

/** Whether a scalar `field` recorded from a file of each kind may be another type now. */
const MAY_CHANGE: Record<FileKind, (field: Field) => boolean> = {
   json: (f) => isText(f) || f.type === "timestamp" || isNestedText(f),
   csv: (f) => isText(f) || isFloat(f),
   parquet: isNestedText,
   excel: () => false,
   literal: (f) => isText(f) || isFloat(f) || isNestedText(f),
   average: (f) => f.type === "timestamp",
   part: (f) => f.type === "number" && !isFloat(f),
   unnamed: (f) => f.type === "sql native" && /STRUCT/i.test(String(f.rawType)),
   named: () => true,
   other: () => true,
};

function isText(field: Field): boolean {
   return field.type === "string";
}

function isFloat(field: Field): boolean {
   return field.type === "number" && field.numberType === "float";
}

function isNestedText(field: Field): boolean {
   return (
      field.type === "sql native" && NESTED_TEXT.test(String(field.rawType))
   );
}

const EXTENSIONS: readonly [RegExp, FileKind][] = [
   [/\.(?:json|jsonl|ndjson)$/i, "json"],
   [/\.(?:csv|tsv|txt)$/i, "csv"],
   [/\.parquet$/i, "parquet"],
   [/\.xlsx$/i, "excel"],
];

/** The kind of the file `name` names, by its extension. */
function kindOfName(name: string): FileKind {
   const plain = name.replace(/[?#].*$/, "").replace(/\.(?:gz|zst)$/i, "");
   return EXTENSIONS.find(([ext]) => ext.test(plain))?.[1] ?? "other";
}

const FUNCTIONS: readonly [RegExp, FileKind][] = [
   [/^read_(?:json|ndjson)/i, "json"],
   [/^read_csv/i, "csv"],
   [/^(?:read_parquet|parquet_scan)$/i, "parquet"],
   [/^read_xlsx$/i, "excel"],
];

/** Words that may name a relation. */
const RELATION_WORD =
   /\b(?:from|join|table|pivot|unpivot|summarize|describe)\b/i;

/** A `FROM` or a `JOIN` of a subquery, `VALUES`, a file (its quotes emptied) or a function that reads no table. */
const NAMES_NO_TABLE =
   /\b(?:from|join)\s*(?:\(\s*(?:values|select|with|from)\b|''|(?:read_\w+|(?:parquet|iceberg|delta)_scan|st_read\w*|unnest|range|generate_series)\s*\()/gi;

/** A comma after a relation, and then a name: `FROM (VALUES (1)) AS t(a), v`. */
const LISTS_A_NAME =
   /(?:\)|'')\s*(?:(?:as\s+)?(?:"(?:[^"]|"")*"|\w+)\s*(?:\([^()]*\)\s*)?)?,\s*["a-z_]/i;

/** Whether DuckDB `sql` may read a table or a view by name; true where that cannot be told. */
function mayReadAName(sql: string): boolean {
   // Quoting the pass below does not read.
   if (/\\'|\$\w*\$/.test(sql)) return true;
   const bare = sql.replace(
      /'(?:[^']|'')*'|"(?:[^"]|"")*"|--[^\n]*|\/\*[\s\S]*?\*\//g,
      (part) => {
         if (part.startsWith("'")) return "''";
         if (!part.startsWith('"')) return " ";
         return namesFile(part.slice(1, -1)) ? "''" : part;
      },
   );
   return (
      RELATION_WORD.test(
         bare.replace(NAMES_NO_TABLE, (from) =>
            // A subquery's own `FROM` is looked at too.
            /from$/i.test(from) ? "from " : " ",
         ),
      ) ||
      // Before the first `FROM` a comma parts columns.
      LISTS_A_NAME.test(bare.slice(bare.search(RELATION_WORD)))
   );
}

/** The kinds of file DuckDB `sql` reads; and the literals and calls in it that changed. */
function kindsInSql(sql: string): Set<FileKind> {
   const kinds = new Set<FileKind>(["unnamed"]);
   for (const [, name] of sql.matchAll(
      /\b(read_\w+|(?:parquet|iceberg|delta)_scan|st_read\w*)\b["\s]*\(/gi,
   )) {
      kinds.add(FUNCTIONS.find(([f]) => f.test(name))?.[1] ?? "other");
   }
   for (const [, name] of sql.matchAll(
      /(\.(?:parquet|csv|tsv|json|jsonl|ndjson|xlsx|txt|arrow|avro)(?:\.(?:gz|zst))?)['"?]/gi,
   )) {
      kinds.add(kindOfName(name));
   }
   if (kinds.size === 1 && /:\/\/|\.(?:gz|zst)['"]/i.test(sql)) {
      kinds.add("other");
   }
   if (mayReadAName(sql)) kinds.add("named");
   if (/\bx'[0-9a-f]*'|\brow\s*\(|\d{39}/i.test(sql)) kinds.add("literal");
   if (/\b(?:avg|mean)\s*\(/i.test(sql)) kinds.add("average");
   if (/\bdate_?part\s*\(\s*[^'\s]/i.test(sql)) kinds.add("part");
   return kinds;
}

/** Whether `field`, or anything in it, may be another type now. */
function mayChange(field: Field, kinds: ReadonlySet<FileKind>): boolean {
   const members = [
      ...(Array.isArray(field.fields) ? (field.fields as Field[]) : []),
      ...(field.elementTypeDef ? [field.elementTypeDef as Field] : []),
   ];
   return (
      [...kinds].some((kind) => MAY_CHANGE[kind](field)) ||
      members.some((member) => mayChange(member, kinds))
   );
}

/** An input and its read. */
interface ReleaseRead {
   input: InputContract;
   read: CheckRead;
}

/** Each input of `contract` with a column this server's DuckDB may type otherwise. */
function releaseReads(
   contract: VersionContract,
   reads: readonly CheckRead[],
): ReleaseRead[] {
   if (!ranDuckdb1(contract.capturedBy)) return [];
   const dialectOf = (input: InputContract) =>
      (input.schema as { dialect?: unknown } | undefined)?.dialect;
   // A declared input's schema names no dialect, so its connection says.
   const dialects = new Map(
      contract.inputs.flatMap((i) => {
         const dialect = dialectOf(i);
         return dialect === undefined ? [] : [[i.connectionName, dialect]];
      }),
   );
   return contract.inputs.flatMap((input) => {
      const { connectionName, handle, kind } = input;
      const read = reads.find(
         (r) =>
            r.connectionName === connectionName &&
            r.kind === kind &&
            r.handle === handle,
      );
      // Only what a compiled model reads is checked. An extract's target is a table.
      if (!read || read.extractTarget) return [];
      const dialect =
         dialectOf(input) ?? read.dialect ?? dialects.get(connectionName);
      const path = (read.path ?? handle).replace(/^'(.*)'$/, "$1");
      const isFile = kind !== "sql" && namesFile(path);
      // With no dialect known, only a file's name says it is DuckDB's.
      if (dialect === undefined ? !isFile : dialect !== "duckdb") return [];
      const kinds =
         kind === "sql"
            ? kindsInSql(read.selectStr ?? "")
            : new Set([isFile ? kindOfName(path) : "named"] as const);
      const captured = (input.schema as { fields?: unknown } | undefined)
         ?.fields;
      return input.columns.some((column) =>
         mayChange(contractField(captured, column), kinds),
      )
         ? [{ input, read }]
         : [];
   });
}

/**
 * The verdicts a load of `contract` starts from for the inputs no check has
 * read since this server's DuckDB changed: each is refused with
 * `load-check-incomplete` until a check reads it. Empty for a contract
 * captured on this DuckDB.
 */
export function heldForFirstCheck(
   contract: VersionContract,
   reads: readonly CheckRead[],
   where: { environment: string; package: string; versionId?: string },
   at: Date,
): Map<string, InputVerdict> {
   return new Map(
      releaseReads(contract, reads).map(({ input, read }) => [
         inputKey(input.connectionName, input.handle),
         {
            connectionName: input.connectionName,
            handle: input.handle,
            verdict: "refused",
            reason: "refused",
            findings: checkIncomplete(input, ["structure"], read.sources).map(
               (draft) => finishFinding(draft, where, at),
            ),
            at: at.toISOString(),
         },
      ]),
   );
}

/**
 * `verdicts`, with each input in `held` they do not refuse held. A refusal
 * this server's own check reached stands; a host's covers the hold, which
 * stays beneath it.
 */
export function withHeld(
   verdicts: ReadonlyMap<string, InputVerdict> | undefined,
   held: ReadonlyMap<string, InputVerdict>,
): ReadonlyMap<string, InputVerdict> | undefined {
   if (held.size === 0) return verdicts;
   const all = new Map([...(verdicts ?? []), ...held]);
   for (const [key, verdict] of verdicts ?? []) {
      if (verdict.verdict !== "refused" || awaitsCheck(verdict)) continue;
      const own = ownRefusalOf(verdict);
      all.set(
         key,
         own && !awaitsCheck(own)
            ? verdict
            : coverVerdict(verdict, held.get(key)),
      );
   }
   return all;
}

/**
 * The types DuckDB 2.0 makes of each 1.x type, as {@link spelled} writes
 * them: in a file (`VARCHAR`, `DOUBLE`, `TIMESTAMP`, `TIME`), of `x'00'` and of
 * `avg()` of a date. Malloy reads `TIME` as text. A `BIGINT` is a `DOUBLE`
 * only as `date_part()` answers it, so only of SQL.
 */
const MADE_BY_RELEASE: Readonly<Record<string, readonly string[]>> = {
   string: ["timestamptz", "bigint", "BIGNUM", "TIME_NS", "BLOB"],
   float: ["bigint", "BIGNUM"],
   timestamp: ["timestamptz", "TIMESTAMP_NS"],
};

/** A scalar field's type: a number's kind, a native type's name, else Malloy's type. */
function spelled(field: Field): string {
   if (field.type === "number") return String(field.numberType);
   return String(field.type === "sql native" ? field.rawType : field.type);
}

/** Whether DuckDB 2.0 itself makes `now` of what 1.x read as `was`, or of a member of it. */
function madeByRelease(was: Field, now: Field | undefined): boolean {
   if (!now) return false;
   // Malloy names a nested type's kind, not its members'.
   if (isNestedText(was)) return true;
   if (was.elementTypeDef) {
      return madeByRelease(
         was.elementTypeDef as Field,
         now.elementTypeDef as Field | undefined,
      );
   }
   if (Array.isArray(was.fields)) {
      const members = Array.isArray(now.fields) ? (now.fields as Field[]) : [];
      return (was.fields as Field[]).some((f) =>
         madeByRelease(
            f,
            members.find((m) => m.name === f.name),
         ),
      );
   }
   return MADE_BY_RELEASE[spelled(was)]?.includes(spelled(now)) ?? false;
}

/**
 * Of the columns of `input` a check found retyped (`changed`, or any when it
 * could not say which), those `live`, what it read, holds as a type DuckDB
 * 2.0 makes of the recorded one. Any other new type is drift.
 */
export function columnsRetypedByRelease(
   input: InputContract,
   live: { schema?: unknown; nativeTypes?: ReadonlyMap<string, string> },
   capturedBy: ContractRelease | undefined,
   changed?: readonly unknown[],
): string[] {
   const aligned = alignDuckdbTypes(input, live, capturedBy);
   const schema = aligned.live.schema as
      | { dialect?: unknown; fields?: unknown }
      | undefined;
   if (!ranDuckdb1(capturedBy) || schema?.dialect !== "duckdb") return [];
   const fields = Array.isArray(schema.fields)
      ? (schema.fields as (Field & { name: string })[])
      : [];
   const captured = (aligned.input.schema as { fields?: unknown } | undefined)
      ?.fields;
   return aligned.input.columns
      .filter((c) => {
         if (changed && !changed.includes(c.name)) return false;
         const was = contractField(captured, c);
         const now = columnNamed(fields, c.name);
         // Malloy reads a `HUGEINT`, which 2.0 makes, and a `BIGINT` as one type.
         const native = nativeTypeOf(live.nativeTypes, c.name);
         if (now && spelled(now) === "bigint" && native === "BIGINT") {
            return false;
         }
         return (
            madeByRelease(was, now) ||
            (input.kind === "sql" &&
               spelled(was) === "bigint" &&
               now !== undefined &&
               spelled(now) === "float")
         );
      })
      .map((c) => c.name);
}

/**
 * The refusals in `verdicts` no build may read past: every one this server's
 * own check reached, whatever a host's record says over it (docs/inputs.md,
 * §5). Not an extract's target (`extractTargets`, by {@link inputKey}) that
 * only drifted, since the same run may be about to build it again: one
 * still held, or with a column as a type DuckDB 2.0 itself makes of the
 * recorded one, stops a build there too.
 */
export function refusedToBuilds(
   verdicts: ReadonlyMap<string, InputVerdict>,
   extractTargets: ReadonlySet<string> = new Set(),
): Map<string, InputVerdict> {
   const refused = new Map<string, InputVerdict>();
   for (const [key, verdict] of verdicts) {
      const own = ownRefusalOf(verdict);
      if (
         own &&
         (!extractTargets.has(key) ||
            awaitsCheck(own) ||
            own.findings.some((f) => f.detail?.retypedByRelease !== undefined))
      ) {
         refused.set(key, own);
      }
   }
   return refused;
}
