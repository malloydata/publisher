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
 * - A name: a table, or a view or table that `setupSQL` or an attached
 *   database makes of a file. The contract does not say which, so what may
 *   change in a JSON or a CSV file may change here.
 * Any other file was not compared, so each of its columns may change.
 */

import { namesFile } from "../duckdb/duckdb_file_names";
import { inputKey } from "../model/ir/column_reads";
import {
   checkIncomplete,
   finishFinding,
   type CheckRead,
   type LoadFinding,
} from "./binding_check";
import type {
   ContractColumn,
   InputContract,
   VersionContract,
} from "./contract";
import { contractField, ranDuckdb1, type Field } from "./duckdb_contract_types";
import { awaitsCheck, type InputVerdict } from "./verdict";

type FileKind =
   | "json"
   | "csv"
   | "parquet"
   | "excel"
   | "literal"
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
   named: (f) => MAY_CHANGE.json(f) || MAY_CHANGE.csv(f),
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
   /(?:\)|'')\s*(?:(?:as\s+)?["\w]+\s*(?:\([^()]*\)\s*)?)?,\s*["a-z_]/i;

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
      (RELATION_WORD.test(bare) && LISTS_A_NAME.test(bare))
   );
}

/** The kinds of file DuckDB `sql` reads; empty when it reads none and holds no literal that changed. */
function kindsInSql(sql: string): Set<FileKind> {
   const kinds = new Set<FileKind>();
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
   if (kinds.size === 0 && /:\/\/|\.(?:gz|zst)['"]/i.test(sql)) {
      kinds.add("other");
   }
   if (mayReadAName(sql)) kinds.add("named");
   if (/\bx'[0-9a-f]*'|\brow\s*\(|\d{39}/i.test(sql)) kinds.add("literal");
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

/** An input, its read, and its columns DuckDB 2.0 may read as another type. */
interface ReleaseRead {
   input: InputContract;
   read: CheckRead;
   columns: ContractColumn[];
}

/** Each input of `contract` with a column this server's DuckDB may type otherwise. */
function releaseReads(
   contract: VersionContract,
   reads: readonly CheckRead[],
): ReleaseRead[] {
   if (!ranDuckdb1(contract.capturedBy)) return [];
   const dialectOf = (input: InputContract) =>
      (input.schema as { dialect?: unknown } | undefined)?.dialect;
   // A declared input's schema names no dialect, so its connection's others say.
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
      if ((dialects.get(connectionName) ?? "duckdb") !== "duckdb") return [];
      const path = (read.path ?? handle).replace(/^'(.*)'$/, "$1");
      const kinds =
         kind === "sql"
            ? kindsInSql(read.selectStr ?? "")
            : new Set([namesFile(path) ? kindOfName(path) : "named"] as const);
      const captured = (input.schema as { fields?: unknown } | undefined)
         ?.fields;
      const columns = input.columns.filter((column) =>
         mayChange(contractField(captured, column), kinds),
      );
      return columns.length > 0 ? [{ input, read, columns }] : [];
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

/** `verdicts`, with each input in `held` they do not refuse held. */
export function withHeld(
   verdicts: ReadonlyMap<string, InputVerdict> | undefined,
   held: ReadonlyMap<string, InputVerdict>,
): ReadonlyMap<string, InputVerdict> | undefined {
   if (held.size === 0) return verdicts;
   const all = new Map([...(verdicts ?? []), ...held]);
   for (const [key, verdict] of verdicts ?? []) {
      if (verdict.verdict === "refused" && !awaitsCheck(verdict)) {
         all.set(key, verdict);
      }
   }
   return all;
}

/** The columns `finding` names. */
function tableColumnsOf(finding: LoadFinding): readonly unknown[] {
   const columns = (finding.detail as { tableColumns?: unknown } | undefined)
      ?.tableColumns;
   return Array.isArray(columns) ? columns : [];
}

/**
 * The refusals of `verdicts` no build may read past: an input still held, and
 * one whose check found another type in a column this server's DuckDB may type
 * otherwise. Any other refusal is drift, which a build still reads
 * (docs/inputs.md, §5).
 */
export function refusedToBuilds(
   contract: VersionContract,
   reads: readonly CheckRead[],
   verdicts: ReadonlyMap<string, InputVerdict>,
): Map<string, InputVerdict> {
   const refused = new Map<string, InputVerdict>();
   for (const { input, columns } of releaseReads(contract, reads)) {
      const key = inputKey(input.connectionName, input.handle);
      const verdict = verdicts.get(key);
      if (verdict?.verdict !== "refused") continue;
      const retyped = verdict.findings.some(
         (f) =>
            f.code === "load-type-field-mismatch" &&
            columns.some((c) => tableColumnsOf(f).includes(c.name)),
      );
      if (retyped || awaitsCheck(verdict)) refused.set(key, verdict);
   }
   return refused;
}
