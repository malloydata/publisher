// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The binding check (docs/inputs.md, §4): each input a version reads, held
 * to its contract. `package/load/run_binding_check.ts` reads and runs it, in
 * the background after a version loads.
 *
 * - An **inferred** contract is compared with the bound table's live schema
 *   column by column: Malloy type, number kind and native type, so
 *   `DECIMAL(18,2)` becoming `DOUBLE` is seen though both are `number`.
 * - A **declared** contract (`virtual('h')::T`) is checked by compiling one
 *   check file, `source: chk_<n> is <conn>.table('<bound path>')::<T_n>`,
 *   against the live schemas; each `T_n` is written by the served copy's type
 *   generator (`typeDeclaration`).
 *
 * Only contract columns are compared; the check reads the catalog, not the
 * data. An inferred contract's table or query that gained a column since capture is
 * reported too, as `info`: the version keeps the columns it was published
 * with. Each finding (Appendix A) names the source that reads the input.
 *
 * **Enforce and observe.** Under `enforce` (the `refuseOnDrift` setting,
 * on by default), an error finding binds its input to the refusal provider
 * (refusal.ts). Under `observe` findings are only reported. A version
 * compiles from its contract under either.
 */

import { settings } from "../../settings";
import type { components } from "../../api";
import type {
   ContractColumn,
   ContractRelease,
   InputContract,
   VersionContract,
} from "./contract";
import type { InputKind } from "../model/ir/column_reads";
// The leaf modules, not the barrel: the barrel imports this module's callers.
import type { UnplannedReason } from "../materialization/domain/binding";
import { capabilitiesOf } from "../materialization/domain/dialect";
import { releaseSpelling } from "../materialization/domain/native_synonyms";
import { nativeRelation } from "./native_relation";
import { currentRelease, releaseText } from "./release";
import { redactSecrets } from "../../redaction";
import { findingWording } from "../../finding_wording";
import {
   columnNamed,
   diffColumns,
   namesOf,
} from "../materialization/domain/column_diff";
import { contractColumnOf, nativeTypeOf } from "./contract";
import { alignDuckdbTypes, ranDuckdb1 } from "./duckdb_contract_types";
import {
   fewerColumnsNote,
   unnamedColumnNote,
} from "../duckdb/duckdb_star_pattern";
import {
   isDuckDBSqlRefused,
   isPostgresSchemaUnread,
   isTableAbsent,
} from "../../relation_errors";
import { assertTestSeam } from "../../test_seam";
import { canonicalJson, sha256Hex, short } from "../address/digest";

/**
 * Whether a failed binding check refuses what it breaks (`enforce`) or is
 * only reported (`observe`, report only): the `refuseOnDrift` setting,
 * on by default (docs/inputs.md, §8).
 */
export function inputCheckModeSetting(): "observe" | "enforce" {
   return settings.get("refuseOnDrift") ? "enforce" : "observe";
}

/**
 * Whether a publish loads strictly, refusing on an error finding (the
 * `strictPublish` setting, on by default); a request's `strict` overrides it.
 */
export function strictPublishDefault(): boolean {
   return settings.get("strictPublish");
}

let modeForTests: "observe" | "enforce" | undefined;

/** The mode a load runs the check in: `refuseOnDrift`'s, unless a spec set another. */
export function inputCheckMode(): "observe" | "enforce" {
   return modeForTests ?? inputCheckModeSetting();
}

/** For specs: run loads under `mode` (undefined restores the setting's). */
export function setInputCheckModeForTests(
   mode: "observe" | "enforce" | undefined,
): void {
   assertTestSeam("setInputCheckModeForTests");
   modeForTests = mode;
}

export type LoadFinding = components["schemas"]["LoadFinding"];

/** A finding as the worker drafts it; the main thread gives it its `id` and time. */
export type FindingDraft = Omit<LoadFinding, "id" | "detectedAt" | "phase">;

/**
 * One input a version reads, as its compile bound it: what the binding check
 * needs of the models, so it compiles none of them. Plain data, from the load
 * worker.
 */
export interface CheckRead {
   connectionName: string;
   handle: string;
   kind: InputKind;
   /** An `.sql()` source's SELECT, as compiled. */
   selectStr?: string;
   /** The table path the handle is bound to; absent when it is not one. */
   path?: string;
   /** The path the compile asked for, when `path` answered it (a DuckLake table under its catalog). */
   asked?: string;
   /** A `virtual()` handle's connection's dialect, when it could be opened: its declared schema names none. */
   dialect?: string;
   /** The table is an extract's target: its binder answers for it. */
   extractTarget?: true;
   /** The sources that read it, sorted. */
   sources: string[];
   /** For a table, the sources with a plain read of it (see `InputRead.plainSources`). */
   plainSources?: string[];
   /** See `InputRead.typeConflicts`. */
   typeConflicts?: string[];
}

/** What the check read of one input's bound relation. */
export interface LiveRelation {
   /** The live schema; absent when it could not be read. */
   schema?: unknown;
   /** Why it could not be read. */
   error?: string;
   /** A column's native type, by lower-cased name, when the catalog was read. */
   nativeTypes?: ReadonlyMap<string, string>;
   /**
    * What the check could not read by the load's deadline: the relation's
    * structure, or its columns' native types. What was not read is unknown,
    * never taken as unchanged ({@link checkIncomplete}).
    */
   incomplete?: ("structure" | "native")[];
}

function normalizeNative(t: string): string {
   return t.replace(/\s+/g, "").toUpperCase();
}

/**
 * A decimal's precision and scale, for the declared-number precision check;
 * Snowflake spells its decimals `NUMBER(p,s)`. BigQuery's bare `NUMERIC`
 * (38 digits) and `BIGNUMERIC` (76), and `BIGNUMERIC(p,s)`, are read too; a
 * bare `DECIMAL` or `NUMERIC` elsewhere (Postgres's, unconstrained) reads as
 * wide as well.
 */
function decimalOf(t: string): { p: number; s: number } | undefined {
   if (t === "BIGNUMERIC" || t === "BIGDECIMAL") return { p: 76, s: 38 };
   if (t === "NUMERIC" || t === "DECIMAL") return { p: 38, s: 9 };
   const m =
      /^(?:DECIMAL|NUMERIC|NUMBER|BIGNUMERIC|BIGDECIMAL)\((\d+)(?:,(\d+))?\)$/.exec(
         t,
      );
   return m ? { p: Number(m[1]), s: Number(m[2] ?? 0) } : undefined;
}

function fieldsOf(schema: unknown): { name?: unknown }[] {
   const fields = (schema as { fields?: unknown } | undefined)?.fields;
   return Array.isArray(fields) ? (fields as { name?: unknown }[]) : [];
}

/** The captured schema field named `name` of `input`. */
function capturedField(input: InputContract, name: string): unknown {
   return columnNamed(fieldsOf(input.schema), name, (f) =>
      typeof f.name === "string" ? f.name : undefined,
   );
}

/**
 * What an extract's target holds, `schema`, read as `input` predicted it.
 * A contract captured before the first build holds columns predicted from the
 * extract query's Malloy types, which say neither a number's kind nor whether
 * a timestamp keeps its zone as the copy stores it (a Trino `integer` is
 * predicted `BIGINT` and copied as `INTEGER`): those differences are the
 * prediction's, at any depth, never the target's change.
 */
export function targetAsPredicted(
   input: InputContract,
   schema: unknown,
): unknown {
   type Field = {
      name?: unknown;
      type?: unknown;
      numberType?: unknown;
      fields?: unknown;
      elementTypeDef?: unknown;
   };
   const align = (want: Field | undefined, got: Field): Field => {
      if (!want || typeFamily(want.type) !== typeFamily(got.type)) return got;
      const aligned: Field = { ...got, type: want.type };
      if (got.type === "number") aligned.numberType = want.numberType;
      if (Array.isArray(got.fields)) {
         const members = fieldsOf(want) as Field[];
         aligned.fields = (got.fields as Field[]).map((m) =>
            align(
               members.find((w) => w.name === m.name),
               m,
            ),
         );
      }
      if (got.elementTypeDef !== undefined) {
         aligned.elementTypeDef = align(
            want.elementTypeDef as Field | undefined,
            got.elementTypeDef as Field,
         );
      }
      return aligned;
   };
   return {
      ...(schema as object),
      fields: (fieldsOf(schema) as Field[]).map((f) => {
         const column = columnNamed(
            input.columns,
            String(f.name),
            (c) => c.name,
         );
         return align(
            column && {
               ...(capturedField(input, column.name) as Field | undefined),
               type: column.type,
               numberType: column.numberKind,
            },
            f,
         );
      }),
   };
}

/** The live schema field named `name`. */
function liveField(live: LiveRelation, name: string): unknown {
   return columnNamed(fieldsOf(live.schema), name, (f) =>
      typeof f.name === "string" ? f.name : undefined,
   );
}

/**
 * A Malloy type's family: the types a release may read one native type as.
 * `timestamp` and `timestamptz` are one family (a release may read a zoned
 * timestamp as either); every other type is its own.
 */
function typeFamily(type: unknown): unknown {
   return type === "timestamptz" ? "timestamp" : type;
}

/** The dialect a serialized schema was read on, when it says. */
function dialectOf(schema: unknown): string | undefined {
   const d = (schema as { dialect?: unknown } | undefined)?.dialect;
   return typeof d === "string" ? d : undefined;
}

/**
 * The dialects whose catalog read gives a column's whole native type, its
 * parameters and a nested type's members included: there one native type on
 * both sides shows the table did not change, so another number kind, or
 * `sql native` on one side and a type of its own on the other, is the
 * release's. Snowflake's and Databricks's `information_schema` give a
 * nested column only `OBJECT`, `ARRAY`, `VARIANT` or `STRUCT` (Snowflake's
 * members are sampled), MySQL's `data_type` drops `unsigned`, lengths, enum
 * values and precision, and SQL Server's read is not verified, so there any
 * such difference is a change.
 */
const EXACT_NATIVE_DIALECTS: ReadonlySet<string> = new Set([
   "duckdb",
   "postgres",
   "standardsql",
   "trino",
   "presto",
]);

/**
 * The dialect both schemas were read on, when they name the same one:
 * synonyms are folded only within a dialect, so across a change of
 * dialect only case and spacing are.
 */
function sharedDialect(a: unknown, b: unknown): string | undefined {
   const x = dialectOf(a);
   return x !== undefined && x === dialectOf(b) ? x : undefined;
}

/** A scalar type's name, as an array's element: it has no members to spell. */
const SCALAR_ELEMENT =
   /^(?:TINYINT|SMALLINT|MEDIUMINT|INTEGER|INT\d*|BIGINT|HUGEINT|UTINYINT|USMALLINT|UINTEGER|UBIGINT|UHUGEINT|FLOAT\d*|DOUBLE|REAL|DECIMAL|NUMERIC|NUMBER|BIGNUMERIC|VARCHAR|CHARACTER|CHAR|BPCHAR|TEXT|STRING|BOOLEAN|BOOL|DATE|DATETIME|TIME|TIMETZ|TIMESTAMP|TIMESTAMPTZ|TIMESTAMP_[A-Z]+|UUID|BLOB|BYTEA|BYTES|JSON|JSONB|INTERVAL|INET|CIDR|BIT|VARBIT)\b/i;

/**
 * Whether a native type spells its members (`STRUCT(a INT)`,
 * `STRUCT<a INT64>`, `ROW(a integer)`, `OBJECT(a NUMBER)`, `ARRAY<INT64>`,
 * `MAP(VARCHAR, INTEGER)`), so one such type on both sides holds its
 * members' native types. A bare `OBJECT`, `ARRAY`, `VARIANT` or `STRUCT`, or
 * an empty `STRUCT()`, says nothing of them. A `…[]` list spells its element
 * when the element is a scalar type or itself spells its members: Postgres's
 * `address[]`, of a composite type, does not.
 */
export function spellsMembers(nativeType: string): boolean {
   const t = nativeType.trim();
   const list = /^(.*?)(?:\s*\[\d*\])+$/s.exec(t);
   if (list) {
      const element = list[1].trim();
      return SCALAR_ELEMENT.test(element) || spellsMembers(element);
   }
   return /^(?:STRUCT|ROW|OBJECT|MAP|LIST|ARRAY|UNION)\s*[(<]\s*[^)>\s]/i.test(
      t,
   );
}

/**
 * A record's or an array's members by name and nesting alone, in order,
 * with no type: two readings of the same members spell it alike.
 */
function memberNames(field: unknown): string {
   const names = (f: unknown): unknown => {
      const x = f as {
         name?: unknown;
         fields?: unknown;
         elementTypeDef?: unknown;
         type?: unknown;
      };
      return {
         ...(x?.type === "array" ? { element: names(x.elementTypeDef) } : {}),
         ...(Array.isArray(x?.fields)
            ? {
                 fields: (x.fields as unknown[]).map((m) => ({
                    name: (m as { name?: unknown })?.name,
                    ...(names(m) as object),
                 })),
              }
            : {}),
      };
   };
   return JSON.stringify(names(field));
}

/**
 * A record's or array's nested fields, by name, type and kind, as text. The
 * field's own name is left out: the column was matched by name already (a
 * case-only rename matches), and only its members' names are its shape.
 */
function nestedShape(
   field: unknown,
   asRead?: { dialect?: string; exact: boolean },
): string {
   const shape = (f: unknown, top = false): unknown => {
      const x = f as {
         name?: unknown;
         type?: unknown;
         numberType?: unknown;
         rawType?: unknown;
         fields?: unknown;
         elementTypeDef?: unknown;
      };
      // As this release reads it: a member's raw type spelled one way on
      // its dialect, and, where a raw type says what the member is, Malloy's
      // reading of it (its type, `sql native` or one of its own, and its
      // number kind) left to that raw type. A member with a raw type on one
      // side only has no native type to compare, so it still differs.
      const raw = typeof x?.rawType === "string" ? x.rawType : undefined;
      if (asRead && raw !== undefined) {
         return {
            ...(top ? {} : { name: x?.name }),
            // Malloy's reading is left to the raw type only where the
            // dialect's native read is exact; elsewhere only its spelling.
            ...(asRead.exact
               ? {}
               : { type: typeFamily(x?.type), numberType: x?.numberType }),
            rawType: releaseSpelling(raw, asRead.dialect),
            ...(x?.type === "array"
               ? { element: shape(x.elementTypeDef) }
               : {}),
            ...(Array.isArray(x?.fields)
               ? { fields: (x.fields as unknown[]).map((m) => shape(m)) }
               : {}),
         };
      }
      return {
         ...(top ? {} : { name: x?.name }),
         type: x?.type,
         numberType: x?.numberType,
         rawType: x?.rawType,
         ...(x?.type === "array" ? { element: shape(x.elementTypeDef) } : {}),
         // An array of records keeps its members on its own `fields`.
         ...(Array.isArray(x?.fields)
            ? { fields: (x.fields as unknown[]).map((m) => shape(m)) }
            : {}),
      };
   };
   return JSON.stringify(shape(field, true));
}

/**
 * What a `load-table-missing` from db-postgres's empty schema read adds to
 * its `why`: Postgres answers a missing table and a missing grant alike.
 */
function postgresUnreadNote(error: string | undefined): string {
   return error !== undefined && isPostgresSchemaUnread(error)
      ? " Postgres reports a table that does not exist and one the connection may not read the same way, so either may be the cause."
      : "";
}

/** A `.sql()` input's read, and whether its SQL is known to have run on DuckDB 1.x alone. */
export interface SqlRead {
   ranDuckdb1: boolean;
}

/**
 * The code of a failed read of a bound relation that says something of the
 * relation itself: `load-table-missing` when the database says that one
 * table is not there ({@link isTableAbsent}), and `load-sql-refused` when
 * DuckDB says the SQL of a `.sql()` input is itself wrong
 * ({@link isDuckDBSqlRefused}). Undefined for any other failure: unreachable, timed out, rate-limited, resuming, a permission
 * denied or "not authorized" at any level, a schema, dataset, database or
 * catalog missing, a credential, extension or download failure, or a
 * message this does not know. Such a read says nothing of the table, so it
 * is incomplete and refuses nothing.
 */
export function affirmativeUnreadCode(
   error: string | undefined,
   sql?: SqlRead,
): "load-table-missing" | "load-sql-refused" | undefined {
   if (!error) return undefined;
   if (sql && isDuckDBSqlRefused(error, sql.ranDuckdb1)) {
      return "load-sql-refused";
   }
   return isTableAbsent(error) ? "load-table-missing" : undefined;
}

/** What `load-type-field-missing` adds for DuckDB SQL that may itself have dropped `missing`. */
function missingWhy(
   input: InputContract,
   missing: readonly string[],
   capturedBy: ContractRelease | undefined,
): string | undefined {
   const notes = missingNotes(input, missing, capturedBy);
   return notes.length
      ? [findingWording("load-type-field-missing", "").why, ...notes].join(" ")
      : undefined;
}

/** How the author of DuckDB SQL that lost the columns `missing` may cure it. */
export function missingNotes(
   { schema, selectStr }: InputContract,
   missing: readonly string[],
   capturedBy: ContractRelease | undefined,
): string[] {
   const { dialect } = (schema ?? {}) as { dialect?: unknown };
   if (dialect !== "duckdb" || selectStr === undefined) return [];
   const unnamed = ranDuckdb1(capturedBy)
      ? missing.map(unnamedColumnNote).find(Boolean)
      : undefined;
   return [fewerColumnsNote(selectStr), unnamed].flatMap((note) => note ?? []);
}

/** Why a column reads as another spelling of its type, with the release on either side. */
export const remappedWhy = (capturedBy: ContractRelease | undefined): string =>
   `${findingWording("load-type-field-remapped", "").why} Captured by ${releaseText(capturedBy)}; read by ${releaseText(currentRelease())}.`;

/** A draft per `sources` reading the input, one per code. */
function drafts(
   input: InputContract,
   sources: readonly string[],
   code: string,
   severity: LoadFinding["severity"],
   extra: {
      columns?: string[];
      columnsAdded?: string[];
      why?: string;
      compilerCode?: string;
      capturedBy?: ContractRelease;
   },
): FindingDraft[] {
   return sources.map((source) => {
      const words = findingWording(code, source);
      return {
         scope: "source",
         cause:
            code === "load-type-field-remapped"
               ? "contract"
               : code === "load-sql-refused"
                 ? "model_text"
                 : code.startsWith("load-type") ||
                     code === "load-table-missing" ||
                     code === "load-input-columns-added"
                   ? "origin"
                   : "connection",
         code,
         severity,
         message: words.message,
         why: extra.why ?? words.why,
         location: { sourceName: source },
         detail: {
            provider: "runtime-default",
            virtualName: input.handle,
            contractOrigin: input.origin,
            connection: input.connectionName,
            ...(input.kind === "sql" ? {} : { table: input.handle }),
            ...(extra.columns ? { tableColumns: extra.columns } : {}),
            ...(extra.columnsAdded ? { columnsAdded: extra.columnsAdded } : {}),
            ...(extra.compilerCode ? { compilerCode: extra.compilerCode } : {}),
            ...(extra.capturedBy ? { capturedBy: extra.capturedBy } : {}),
         },
      } as FindingDraft;
   });
}

/**
 * Whether Malloy has the members of a column of native type `nativeType` from
 * sampled rows, so that another sample gives others, or none: Snowflake does
 * not say what these hold.
 */
export const isSampledType = (
   nativeType: string,
   dialect: string | undefined,
): boolean =>
   dialect === "snowflake" && /^(variant|object|array)\b/i.test(nativeType);

/** What to do about a column that {@link fewerOfOneName} names. */
export const ONE_NAME_WHY =
   "Its SQL text gave several columns this name, and gives fewer now, so the name may read another column than the version was published on. Give each such column a name of its own with `AS <name>` in the SQL text, and publish again; or put back what was dropped.";

/**
 * `input` without the columns that share their name with another. While all of
 * them are there no query can read one, so their types say nothing, and
 * {@link fewerOfOneName} tells when one is gone.
 */
export function withoutSharedNames(input: InputContract): InputContract {
   const seen = new Set<string>();
   const shared = new Set<string>();
   for (const { name } of input.columns) {
      if (seen.has(name)) shared.add(name);
      seen.add(name);
   }
   return shared.size === 0
      ? input
      : {
           ...input,
           columns: input.columns.filter((c) => !shared.has(c.name)),
        };
}

/**
 * The names that more columns of `input` have than of `found`, each once. A
 * column of the contract is gone then, and one that is left has its name: the
 * contract has the first one's native type for all of them, and the compiled
 * model the last one's, so their types do not tell. Names that differ by case
 * alone are one name where the database takes them for one.
 */
export function fewerOfOneName(
   input: InputContract,
   found: readonly { name?: unknown }[],
): string[] {
   const dialect = dialectOf(input.schema) ?? "";
   const isCaseBlind = capabilitiesOf(dialect).caseBlindColumnNames;
   const counted = (columns: readonly { name?: unknown }[]) => {
      const counts = new Map<string, number>();
      for (const { name } of columns) {
         if (typeof name !== "string") continue;
         const key = isCaseBlind ? name.toLowerCase() : name;
         counts.set(key, (counts.get(key) ?? 0) + 1);
      }
      return counts;
   };
   const now = counted(found);
   const fewer = new Set(
      [...counted(input.columns)]
         .filter(([key, n]) => n > 1 && (now.get(key) ?? 0) < n)
         .map(([key]) => key),
   );
   const names = input.columns.map((c) => c.name);
   return [...new Set(names)].filter((name) =>
      fewer.has(isCaseBlind ? name.toLowerCase() : name),
   );
}

/** Why a stored copy is not read, and what helps. */
const COPY_DIFFERS =
   "The columns of its stored copy differ from the contract of this version. Build it again: its readers answer once a build has passed.";

/**
 * What is found of an extract's copy with the columns of `schema`, when it does
 * not hold those that its readers were compiled over. The columns are named to
 * the operator alone.
 */
export function copyRefusal(
   declared: string,
   compiled: object,
   schema: unknown,
) {
   const expected: InputContract = {
      connectionName: declared.split(".")[0],
      handle: declared,
      kind: "table",
      origin: "inferred",
      columns: columnsOfSchema(compiled),
      schema: compiled as InputContract["schema"],
   };
   const found = checkInferred(
      expected,
      { schema: targetAsPredicted(expected, schema) },
      [declared],
      [],
   ).find(({ severity }) => severity === "error");
   return (
      found && {
         code: found.code,
         message: COPY_DIFFERS,
         detail: `${found.message} ${found.why}`,
      }
   );
}

/** The columns of a compiled relation, as a contract holds them. */
const columnsOfSchema = (schema: unknown): ContractColumn[] =>
   fieldsOf(schema).flatMap(
      (field) =>
         contractColumnOf(
            field as Parameters<typeof contractColumnOf>[0],
            undefined,
         ) ?? [],
   );

/**
 * The findings of an inferred contract's input against what the check read
 * of its bound relation, one per source that reads it and code. A column the
 * relation gained is reported to `addedSources` only (by default every
 * source): a source that reads a table through a declared type,
 * `conn.table('t')::T`, names its columns on purpose and is never told.
 */
export function checkInferred(
   input: InputContract,
   live: LiveRelation,
   sources: readonly string[],
   addedSources: readonly string[] = sources,
   /** The release that captured the contract, when it recorded one. */
   capturedBy?: ContractRelease,
): FindingDraft[] {
   if (live.schema === undefined) {
      const code = affirmativeUnreadCode(
         live.error,
         // `unreadForNow` left only what it knows to be lasting.
         input.kind === "sql" ? { ranDuckdb1: true } : undefined,
      );
      // A failure that says nothing of the table is unknown, never a refusal.
      if (!code) {
         return checkIncomplete(input, ["structure"], sources, live.error);
      }
      return drafts(input, sources, code, "error", {
         // The driver's text, with any credential or storage URL in it redacted.
         why: `${findingWording(code, sources[0] ?? "").why}${postgresUnreadNote(live.error)} The read failed: ${redactSecrets(live.error ?? "no schema")}`,
      });
   }
   // DuckDB 2.0 names some types otherwise than 1.x did.
   ({ input, live } = alignDuckdbTypes(input, live, capturedBy));
   const liveColumns: ContractColumn[] = [];
   // Each live column's native type as read, compared as text only: one a
   // contract could not hold (not a type name, or too long) is dropped from
   // the column, never from the comparison, so it never reads as unchanged.
   const liveNative = new Map<string, string>();
   for (const f of fieldsOf(live.schema)) {
      const said =
         typeof f.name === "string"
            ? nativeTypeOf(live.nativeTypes, f.name)
            : undefined;
      const column = contractColumnOf(
         f as Parameters<typeof contractColumnOf>[0],
         said,
      );
      if (!column) continue;
      liveColumns.push(column);
      const field = f as { type?: unknown; rawType?: unknown };
      const raw =
         said ??
         (field.type === "sql native" && typeof field.rawType === "string"
            ? field.rawType
            : undefined);
      if (raw !== undefined) liveNative.set(column.name, raw);
   }
   const dialect = sharedDialect(input.schema, live.schema);
   const exact = dialect !== undefined && EXACT_NATIVE_DIALECTS.has(dialect);
   // A live column another contract column names exactly is that column's,
   // never a case-folded stand-in for this one ("unmatched").
   const diff = diffColumns(
      withoutSharedNames(input).columns,
      liveColumns,
      (
         want,
         got,
      ): "changed" | "widened" | "narrowed" | "remapped" | undefined => {
         const gotNative = liveNative.get(got.name) ?? got.nativeType;
         // The native type on both sides, and how they relate: the evidence
         // that a difference in Malloy's reading is the release's, not the
         // table's.
         const native =
            want.nativeType && gotNative
               ? nativeRelation(want.nativeType, gotNative, dialect)
               : undefined;
         const oneNativeType = native === "same" || native === "remapped";
         if (oneNativeType && isSampledType(want.nativeType!, dialect)) {
            return undefined;
         }
         // One native type on both sides that shows everything Malloy reads
         // of it: on a dialect whose read is exact, and, for a nested type,
         // one that spells its members.
         const nested = (t: string) => t === "record" || t === "array";
         const wholeNative =
            oneNativeType &&
            exact &&
            (!(nested(want.type) || nested(got.type)) ||
               (spellsMembers(want.nativeType!) && spellsMembers(gotNative!)));
         // Columns that differ only as a release reads them: checked as this
         // release reads both sides, and reported, never refused.
         let release = native === "remapped";
         if (got.type !== want.type) {
            // Another Malloy type over one native type: within its family, or
            // `sql native` on one side and a type of its own on the other (a
            // Malloy release that came to understand the native type, or a
            // rollback across one), where the native type shows it all.
            const sqlNative =
               want.type === "sql native" || got.type === "sql native";
            return oneNativeType &&
               (sqlNative
                  ? wholeNative
                  : typeFamily(got.type) === typeFamily(want.type))
               ? "remapped"
               : "changed";
         }
         // A record's or an array's own fields, compared by name and type.
         if (want.type === "record" || want.type === "array") {
            const before = capturedField(input, want.name);
            const now = liveField(live, want.name);
            if (nestedShape(before) !== nestedShape(now)) {
               // The column's own native type, one type on both sides that
               // spells its members, holds their native types: any other
               // reading of them is the release's. Without it, each member's
               // raw type must show it.
               // Only a reading of the same members: one gone, added or
               // renamed is the table's change, whatever the native type says.
               if (
                  memberNames(before) !== memberNames(now) ||
                  (!wholeNative &&
                     nestedShape(before, { dialect, exact }) !==
                        nestedShape(now, { dialect, exact }))
               ) {
                  return "changed";
               }
               release = true;
            }
         }
         let change: "same" | "widened" | "narrowed" | "changed" = "same";
         if (want.numberKind !== got.numberKind) {
            if (wholeNative) {
               // One native type read as another number kind: the release's.
               release = true;
            } else {
               change =
                  want.numberKind === "integer" && got.numberKind === "bigint"
                     ? "widened"
                     : "changed";
            }
         }
         if (change !== "changed" && native !== undefined) {
            if (native !== "same" && native !== "remapped") change = native;
         }
         if (change !== "same") return change;
         return release ? "remapped" : undefined;
      },
      "unmatched",
   );
   const fewer = fewerOfOneName(input, liveColumns);
   const missing = [...new Set([...namesOf(diff, "gone"), ...fewer])];
   const mismatched = namesOf(diff, "changed");
   const widened = namesOf(diff, "widened");
   const narrowed = namesOf(diff, "narrowed");
   const remapped = namesOf(diff, "remapped");
   const added = columnsAdded(input, liveColumns);
   return [
      ...(missing.length
         ? drafts(input, sources, "load-type-field-missing", "error", {
              columns: missing,
              why:
                 fewer.length > 0
                    ? `${findingWording("load-type-field-missing", "").why} ${ONE_NAME_WHY}`
                    : missingWhy(input, missing, capturedBy),
           })
         : []),
      ...(mismatched.length
         ? drafts(input, sources, "load-type-field-mismatch", "error", {
              columns: mismatched,
           })
         : []),
      ...(widened.length
         ? drafts(input, sources, "load-type-field-widened", "warn", {
              columns: widened,
           })
         : []),
      ...(narrowed.length
         ? drafts(input, sources, "load-type-field-narrowed", "warn", {
              columns: narrowed,
           })
         : []),
      ...(remapped.length
         ? drafts(input, sources, "load-type-field-remapped", "warn", {
              columns: remapped,
              why: remappedWhy(capturedBy),
              capturedBy,
           })
         : []),
      ...(added.length && addedSources.length
         ? drafts(input, addedSources, "load-input-columns-added", "info", {
              columnsAdded: added,
              why: `${findingWording("load-input-columns-added", "").why} Added: ${added.join(", ")}.`,
           })
         : []),
   ];
}

/**
 * `load-virtual-type-conflict` (name pending): sources that declare a
 * `virtual()` handle's column with another type than the first declaration.
 * Only the first type is in the contract, so the others are not checked. A
 * warning: it refuses nothing.
 */
export function virtualTypeConflict(read: {
   connectionName: string;
   handle: string;
   sources: Iterable<string>;
   typeConflicts?: readonly string[];
}): FindingDraft[] {
   if (!read.typeConflicts?.length) return [];
   return [...read.sources].sort().map((source) => {
      const words = findingWording("load-virtual-type-conflict", source);
      return {
         scope: "source",
         cause: "model_text",
         code: "load-virtual-type-conflict",
         severity: "warn",
         message: words.message,
         why: `${words.why} Columns: ${read.typeConflicts!.join(", ")}.`,
         location: { sourceName: source },
         detail: {
            provider: "runtime-default",
            virtualName: read.handle,
            connection: read.connectionName,
            tableColumns: [...read.typeConflicts!],
         },
      } as FindingDraft;
   });
}

/**
 * `load-contract-unreadable` (docs/inputs.md, decided 2026-12-12): the
 * version's contract could not be read, so it is held to what its tables hold
 * at the load. A warning: it refuses nothing.
 */
export function contractUnreadable(
   why: string,
   /**
    * How many of its inputs could not be read, when the rest of the
    * contract was: those are held to what their tables hold now.
    */
   skippedInputs?: number,
): FindingDraft {
   const words = findingWording("load-contract-unreadable", "");
   return {
      scope: "package",
      cause: "contract",
      code: "load-contract-unreadable",
      severity: "warn",
      ...(skippedInputs === undefined
         ? { message: words.message, why: words.why }
         : {
              message: `${skippedInputs === 1 ? "One input" : `${skippedInputs} inputs`} of the version's input contract could not be read.`,
              why: "This release could not read part of the contract stored for the version, or kept by its host. No model that answers reads those inputs, and every other input is checked as usual. Name a contract this release reads, or serve the version on the release that wrote it.",
           }),
      detail: { reason: why },
   } as FindingDraft;
}

/**
 * `load-contract-absent` (docs/inputs.md, §2): the version has no whole
 * contract yet. A warning, until a later try has read what it lacks.
 */
export function contractAbsent(reason: "no_location"): FindingDraft {
   const words = findingWording("load-contract-absent", "");
   return {
      scope: "package",
      cause: "contract",
      code: "load-contract-absent",
      severity: "warn",
      message: words.message,
      why: words.why,
      detail: { reason },
   } as FindingDraft;
}

/**
 * `load-binding-record-passed-over` (docs/inputs.md, §3): a placement's or
 * bind's binding record was not applied, because the version has no input
 * contract. A warning: it refuses nothing.
 */
export function bindingRecordPassedOver(generation: number): FindingDraft {
   const words = findingWording("load-binding-record-passed-over", "");
   return {
      scope: "package",
      cause: "contract",
      code: "load-binding-record-passed-over",
      severity: "warn",
      message: words.message,
      why: words.why,
      detail: { generation },
   } as FindingDraft;
}

/**
 * `load-type-field-widened` for a stored table whose columns read now as a
 * lossless widening of the types its build recorded: it holds every value
 * it was built with, so it serves as built. A warning, as for an input;
 * `load-type-field-narrowed` where the type holds less now.
 */
export function storedTableWidened({
   tableName,
   columns,
   sourceName,
   narrowed,
}: {
   tableName: string;
   columns: readonly string[];
   /** The source the table serves: the finding's subject, so each table's id is its own. */
   sourceName?: string;
   narrowed?: true;
}): FindingDraft {
   return {
      scope: sourceName ? "source" : "package",
      ...(sourceName ? { location: { sourceName } } : {}),
      cause: "origin",
      severity: "warn",
      ...(narrowed
         ? {
              code: "load-type-field-narrowed",
              message:
                 "A stored table of the version reads a column as a narrower type than its build recorded.",
              why: "A column of a stored table reads now as a type that holds less than the one its build recorded, and that Malloy reads as the same kind of number, so the table serves as built. Nothing is refused; the next build records the narrower type.",
           }
         : {
              code: "load-type-field-widened",
              message:
                 "A stored table of the version reads a column its build widened.",
              why: "A column of a stored table reads now as a wider type than its build recorded; every value it held is still one it holds, so the table serves as built. Nothing is refused; the next build records the wider type.",
           }),
      detail: { tableName, tableColumns: [...columns] },
   } as FindingDraft;
}

/**
 * `load-table-entry-missing` for a stored table the version's build plan
 * holds and the host's bound manifest has no entry for, or
 * `load-table-entry-declined` when it has one the bind declined: a warning,
 * since the source answers by its `freshness.fallback`. The source and its
 * address are in the host-only `manifestEntry`, which `/status` keeps.
 */
export function tableEntryMissing(entry: {
   sourceName: string;
   sourceEntityId: string;
   connectionName?: string;
   tableName?: string;
   /** Set when the manifest holds an entry the bind declined: `load-table-entry-declined`. */
   declineReason?: string;
}): FindingDraft {
   const code =
      entry.declineReason === undefined
         ? "load-table-entry-missing"
         : "load-table-entry-declined";
   const words = findingWording(code, entry.sourceName);
   return {
      scope: "source",
      location: { sourceName: entry.sourceName },
      cause: "origin",
      code,
      severity: "warn",
      message: words.message,
      why: words.why,
      manifestEntry: { ...entry },
   } as FindingDraft;
}

/**
 * `load-input-type-unchecked` for a declared input whose type holds columns
 * the check cannot declare (docs/inputs.md, decided 2026-12-12): its contract
 * is refused, so the version runs unchecked. A warning, naming the input and
 * the columns in the operator's detail.
 */
export function inputTypeUnchecked(unchecked: {
   connectionName: string;
   handle: string;
   fields: readonly string[];
}): FindingDraft {
   const words = findingWording("load-input-type-unchecked", "");
   return {
      scope: "package",
      cause: "contract",
      code: "load-input-type-unchecked",
      severity: "warn",
      message: `${words.message} Input ${unchecked.handle}: ${unchecked.fields.join(", ")}.`,
      why: words.why,
      detail: {
         virtualName: unchecked.handle,
         connection: unchecked.connectionName,
         contractOrigin: "declared",
         tableColumns: [...unchecked.fields],
      },
   } as FindingDraft;
}

/**
 * `load-nothing-servable` (Appendix A): every source of the version is
 * refused. The version stays loaded, serving nothing, and serves again as
 * its inputs heal.
 */
export function nothingServable(): FindingDraft {
   return {
      scope: "package",
      cause: "origin",
      code: "load-nothing-servable",
      severity: "error",
      ...findingWording("load-nothing-servable", ""),
   } as FindingDraft;
}

/**
 * The finding that refuses one model file of a published version whose load
 * had no previous model to keep serving (docs/inputs.md, §5):
 * `load-model-refused` when the file itself did not compile,
 * `load-import-refused` when what failed is a file it imports (`imported`,
 * package-relative), and `load-curation-refused` when the file is the
 * version's curation file, which refuses the whole version. Malloy's message
 * goes in `why` as written.
 */
export function modelRefused(
   modelPath: string,
   compileMessage: string,
   kind:
      | { code: "load-model-refused" | "load-curation-refused" }
      | { code: "load-import-refused"; imported: string },
): FindingDraft {
   const message =
      kind.code === "load-import-refused"
         ? `Model file ${modelPath} imports ${kind.imported}, which did not compile, so ${modelPath} is refused.`
         : kind.code === "load-curation-refused"
           ? `The version's curation file ${modelPath} did not compile, so the version is refused.`
           : `Model file ${modelPath} did not compile, so it is refused.`;
   return {
      scope: "model",
      cause: "model_text",
      code: kind.code,
      severity: "error",
      message,
      why: compileMessage,
      location: { sourceName: modelPath },
   } as FindingDraft;
}

/**
 * `load-check-incomplete` for an input the check could not fully read by the
 * load's deadline (inputs.md, decided 2026-12-12): a warning naming what was
 * not read. It refuses nothing and heals nothing: the handle keeps the
 * verdict it had.
 */
export function checkIncomplete(
   input: InputContract,
   unread: readonly ("structure" | "native")[],
   sources: readonly string[],
   /** The read's own failure, when one said why: redacted into `why`. */
   error?: string,
): FindingDraft[] {
   return drafts(input, sources, "load-check-incomplete", "warn", {
      why: `${findingWording("load-check-incomplete", sources[0] ?? "").why} Not read: ${unread
         .map((u) => (u === "structure" ? "its columns" : "its native types"))
         .join(
            " and ",
         )}.${error ? ` The read failed: ${redactSecrets(error)}` : ""}`,
   }).map((d) => ({ ...d, cause: "origin" }));
}

/**
 * How many inputs `findings` report incomplete: each input once, however
 * many of its sources a `load-check-incomplete` names. A `table('t')` and a
 * `virtual('t')::T` of one handle are two inputs.
 */
export function incompleteInputCount(findings: readonly LoadFinding[]): number {
   return new Set(
      findings
         .filter((f) => f.code === "load-check-incomplete")
         .map((f) =>
            JSON.stringify([
               f.detail?.connection,
               f.detail?.virtualName,
               f.detail?.contractOrigin,
            ]),
         ),
   ).size;
}

/**
 * One input held to what the check read of its bound relation. What the
 * check could not read is not compared: an input whose
 * columns were not read reports only `load-check-incomplete`, and so does an
 * inferred one whose native types were not read, since its comparison reads
 * them, so either keeps the verdict it had. A declared input is checked by
 * its check file, which reads the table itself: `declared` is true when that
 * check runs next.
 */
export function checkReadInput(
   input: InputContract,
   relation: LiveRelation,
   sources: readonly string[],
   untypedSources: readonly string[],
   /** The release that captured the contract, when it recorded one. */
   capturedBy?: ContractRelease,
): { findings: FindingDraft[]; declared: boolean } {
   const incomplete = relation.incomplete?.length
      ? checkIncomplete(input, relation.incomplete, sources, relation.error)
      : [];
   if (relation.incomplete?.includes("structure")) {
      return { findings: incomplete, declared: false };
   }
   if (input.origin === "declared") {
      return {
         findings: [
            ...incomplete,
            ...checkDeclaredPrecision(input, relation, sources),
         ],
         declared: true,
      };
   }
   if (incomplete.length) return { findings: incomplete, declared: false };
   return {
      findings: checkInferred(
         input,
         relation,
         sources,
         untypedSources,
         capturedBy,
      ),
      declared: false,
   };
}

/**
 * The live columns the table had no column for when the contract was
 * captured: compared with the whole captured schema, not the contract's
 * columns, which hold only what the version depends on, so a column the
 * table always had and the version never read is not one. Matched as the
 * per-column check matches: a live column whose exact name was captured is
 * that column; otherwise it is a captured column only when that column has
 * no exact live match and its name, case aside, is the only one of its
 * kind among them (a case-only rename). So beside a captured `id`, a live
 * `Id` is added.
 */
export function columnsAdded(
   input: InputContract,
   liveColumns: readonly { name: string }[],
): string[] {
   const { fields } = (input.schema ?? {}) as { fields?: unknown };
   if (!Array.isArray(fields)) return [];
   const captured = fieldsOf(input.schema)
      .map((f) => f.name)
      .filter((n): n is string => typeof n === "string");
   const liveNames = new Set(liveColumns.map((c) => c.name));
   const capturedNames = new Set(captured);
   const fold = (names: Iterable<string>): Map<string, number> => {
      const counts = new Map<string, number>();
      for (const n of names) {
         const k = n.toLowerCase();
         counts.set(k, (counts.get(k) ?? 0) + 1);
      }
      return counts;
   };
   // Captured columns with no exact live match, and live columns with no
   // exact captured match, by folded name: a pair is a rename only when
   // each side has exactly one.
   const unmatchedCaptured = fold(captured.filter((n) => !liveNames.has(n)));
   const unmatchedLive = fold(
      liveColumns.map((c) => c.name).filter((n) => !capturedNames.has(n)),
   );
   return liveColumns
      .map((c) => c.name)
      .filter((n) => {
         if (capturedNames.has(n)) return false;
         const k = n.toLowerCase();
         return !(unmatchedCaptured.get(k) === 1 && unmatchedLive.get(k) === 1);
      });
}

/**
 * The precision warning for a declared contract's `number` columns over a
 * live bigint, or a decimal beyond 2^53 (more than 15 significant digits).
 */
export function checkDeclaredPrecision(
   input: InputContract,
   live: LiveRelation,
   sources: readonly string[],
): FindingDraft[] {
   if (live.schema === undefined) return [];
   const wide: string[] = [];
   const declared = new Set(
      input.columns
         .filter((c) => c.type === "number")
         .map((c) => c.name.toLowerCase()),
   );
   for (const f of fieldsOf(live.schema) as {
      name?: unknown;
      numberType?: unknown;
   }[]) {
      if (typeof f.name !== "string" || !declared.has(f.name.toLowerCase()))
         continue;
      const native = nativeTypeOf(live.nativeTypes, f.name);
      const decimal = native ? decimalOf(normalizeNative(native)) : undefined;
      if (f.numberType === "bigint" || (decimal && decimal.p > 15))
         wide.push(f.name);
   }
   return wide.length
      ? drafts(input, sources, "load-type-field-precision", "warn", {
           columns: wide,
        })
      : [];
}

/** Malloy's codes for a table that does not fit a declared type. */
export const USER_TYPE_CODES = [
   "user-type-field-missing",
   "user-type-type-mismatch",
] as const;

/** What a declared contract's check-file problem is, as a finding code. */
export function declaredProblemCode(malloyCode: string | undefined): string {
   switch (malloyCode) {
      case "user-type-field-missing":
         return "load-type-field-missing";
      case "user-type-type-mismatch":
         return "load-type-field-mismatch";
      default:
         return "load-table-unreadable";
   }
}

/** Drafts for a declared contract's check-file problems. */
export function declaredDrafts(
   input: InputContract,
   problems: readonly { code?: string; message: string }[],
   sources: readonly string[],
): FindingDraft[] {
   return problems.flatMap((p) => {
      const code = p.code?.startsWith("user-type-")
         ? declaredProblemCode(p.code)
         : (affirmativeUnreadCode(p.message) ?? declaredProblemCode(p.code));
      // Malloy's message, redacted (it may quote a driver's text); never
      // parsed for a field name.
      return drafts(input, sources, code, "error", {
         why: redactSecrets(p.message),
         ...(p.code ? { compilerCode: p.code } : {}),
      });
   });
}

/**
 * `load-contract-large` for a contract above `threshold` columns (the
 * `contractLargeColumns` setting).
 */
export function contractLarge(
   contract: VersionContract,
   threshold: number,
): FindingDraft | undefined {
   // Inferred contracts only: a declared one is the author's own size.
   const inferred = contract.inputs.filter((i) => i.origin === "inferred");
   const columns = inferred.reduce((n, i) => n + i.columns.length, 0);
   if (columns <= threshold) return undefined;
   return {
      scope: "package",
      cause: "model_text",
      code: "load-contract-large",
      severity: "warn",
      message: `The version's inferred contract holds ${columns} columns of ${inferred.length} tables.`,
      why: `Every column of an exported source is in the contract. Narrow what the package exports with accept: and except: to make it smaller. The warning fires above ${threshold} columns.`,
      detail: { columns, tables: inferred.length },
   } as FindingDraft;
}

/**
 * A finding's `id` (inputs.md, §4): the first 16 hex characters of the
 * SHA-256 of the eleven-element JSON array `[environment, package,
 * versionId, scope, code, subject, location.file, location.line,
 * location.character, location.column, connection]`, absent values `null`.
 * For a contract finding the subject is the source, and the handle is not
 * in it, so a rebind to another broken table keeps the same `id`.
 */
export function loadFindingId(identity: {
   environment: string;
   package: string;
   versionId: string | undefined;
   scope: string;
   code: string;
   subject: string;
   location?: {
      file?: string;
      line?: number;
      character?: number;
      column?: string;
   };
   connection?: string;
}): string {
   const l = identity.location;
   const array = [
      identity.environment,
      identity.package,
      identity.versionId ?? null,
      identity.scope,
      identity.code,
      identity.subject,
      l?.file ?? null,
      l?.line ?? null,
      l?.character ?? null,
      l?.column ?? null,
      identity.connection ?? null,
   ];
   // A documented preimage (docs/inputs.md), kept.
   return short(sha256Hex(canonicalJson(array)), 16);
}

/**
 * `draft` as the finding a load reports, for one version of one package.
 * `phase` is `query` for a re-check a query's warehouse rejection started
 * (docs/inputs.md, §4, "At query time").
 */
export function finishFinding(
   draft: FindingDraft,
   where: { environment: string; package: string; versionId?: string },
   detectedAt: Date,
   phase: "load" | "query" = "load",
): LoadFinding {
   const subject = draft.location?.sourceName ?? where.package;
   return {
      id: loadFindingId({
         ...where,
         versionId: where.versionId,
         scope: draft.scope,
         code: draft.code,
         subject,
         ...(draft.cause === "connection" &&
         typeof draft.detail?.connection === "string"
            ? { connection: draft.detail.connection }
            : {}),
      }),
      ...draft,
      phase,
      detectedAt: detectedAt.toISOString(),
   };
}

/** The finding code of a `refuse` table no stored table serves. */
export type UnservedTableCode =
   | "load-table-expired"
   | "load-table-unbuilt"
   | "load-table-withdrawn";

/**
 * The `load-table-expired` finding for `sourceName`, whose stored table (or
 * extract generation) is past its freshness bound and has no live answer
 * (docs/inputs.md, §5, Appendix A), in the caller's form.
 */
export function tableExpiredFinding(
   sourceName: string,
   where: { environment: string; package: string; versionId?: string },
   at: Date,
   detail?: LoadFinding["detail"],
   /**
    * `load-table-unbuilt` for a `refuse` table before its first build,
    * `load-table-withdrawn` for one taken out for drift or an
    * incompatibility.
    */
   code: UnservedTableCode = "load-table-expired",
): LoadFinding {
   const words = findingWording(code, sourceName);
   return statusFinding(
      finishFinding(
         {
            scope: "source",
            cause: "origin",
            code,
            severity: "error",
            message: words.message,
            why: words.why,
            location: { sourceName },
            ...(detail ? { detail } : {}),
         },
         where,
         at,
      ),
   );
}

/**
 * Why a table that must not be answered live has none, where the build plan holds
 * no table for it: waiting repairs neither, so it says what does.
 */
export function unplannedTableWhy(reason: UnplannedReason): string {
   const never =
      "It never answers live (its freshness.fallback is refuse), and no build is planned for it: ";
   return reason === "upstream_unread"
      ? `${never}the columns of a table it reads could not be read from the database's catalog. This does not clear by itself. Once the database answers, reload the package, which reads them again, and then build it.`
      : `${never}its table has no address. This does not clear by itself. The package's not-built warning says what to change.`;
}

/**
 * `finding` as `/status` reports it: no operator `detail` and no model
 * names (a source a curated package hides included), as MCP `get_status`
 * reports a package; the operator's detail stays in the logs. The one
 * exception is the host-only `manifestEntry`, which names what a host's
 * manifest left out and which a gateway strips.
 */
export function statusFinding(finding: LoadFinding): LoadFinding {
   const words = findingWording(finding.code);
   return {
      id: finding.id,
      scope: finding.scope,
      cause: finding.cause,
      code: finding.code,
      severity: finding.severity,
      message:
         finding.code === "load-contract-large"
            ? finding.message
            : words.message,
      why: finding.code === "load-contract-large" ? finding.why : words.why,
      phase: finding.phase,
      detectedAt: finding.detectedAt,
      // Host-only (x-audience: host): a gateway strips it from its callers.
      ...(finding.manifestEntry
         ? { manifestEntry: finding.manifestEntry }
         : {}),
   };
}

/**
 * The `SOURCE_REFUSED` finding of an extract's reader the extract cannot
 * answer (docs/extracts.md): an extract refused when the package loaded
 * carries its refusal's own `extract-*` code, and one with no generation
 * bound here, `load-table-unbuilt`. `fixedBy` is who can repair it, where the
 * refusal says so.
 */
export function extractUnavailableFinding(
   reason: "EXTRACT_REFUSED" | "EXTRACT_AWAITING_BUILD",
   target: string,
   findingCode: string | undefined,
   where: { environment: string; package: string; versionId?: string },
   at: Date,
   fixedBy?: LoadFinding["fixedBy"],
): LoadFinding {
   const code =
      reason === "EXTRACT_AWAITING_BUILD"
         ? "load-table-unbuilt"
         : (findingCode ?? "load-table-unreadable");
   const words = findingWording(code, target);
   const finding = statusFinding(
      finishFinding(
         {
            scope: "source",
            cause: "origin",
            code,
            severity: "error",
            message: words.message,
            why: words.why,
            location: { sourceName: target },
         },
         where,
         at,
      ),
   );
   return { ...finding, ...(fixedBy ? { fixedBy } : {}) };
}
