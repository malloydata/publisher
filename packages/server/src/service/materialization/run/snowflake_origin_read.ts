// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Snowflake's exact read of an extract (docs/extracts.md, "Origins"), run
 * through DuckDB's `snowflake` passthrough (passthrough/snowflake.ts, on a
 * session pinned to UTC), from the query's columns as Snowflake describes
 * them at build:
 *
 *  - **Every column is stored as its described type.** The DuckDB SELECT
 *    over what the passthrough delivered casts each column to the type the
 *    describe chose, and fails the build, not retryable, on a value the cast
 *    would change, or an exact type that arrived as a float.
 *  - **Timestamps travel as integers.** Each `TIMESTAMP_NTZ`, `_LTZ` and
 *    `_TZ` column leaves Snowflake as its microseconds since the epoch,
 *    counted with `DATEDIFF(MICROSECOND, …)` from the epoch to its UTC wall
 *    clock (a TZ's offset subtracted), so no rounding direction of a
 *    fractional second before 1970 can move it. It is rebuilt in DuckDB
 *    (`make_timestamp`, and `timezone('UTC', …)` for a
 *    `TIMESTAMP WITH TIME ZONE`), which holds years 1 to 9999 where the
 *    passthrough's nanosecond timestamps hold 1677 to 2262. An LTZ is stored
 *    as its UTC wall clock; a TZ keeps the instant, not its offset. A rebuilt
 *    column that arrives as anything but an integer of at least 18 digits
 *    fails the build, not retryable.
 *  - **Checks.** Integer checks, computed in Snowflake, each with a witness
 *    (the value's type and text on a flagged row): one per timestamp for a
 *    digit past the microsecond, and one per TZ for an instant outside years
 *    1 to 9999 (9999-12-31 at a negative offset is UTC year 10000), which the
 *    copy and its watermark cannot hold; and one per integer of more than
 *    18 digits (described as BIGINT, as Malloy reads it) for a value outside
 *    the signed 64-bit range, stored as NULL until the check refuses it. A
 *    flagged row fails the build with `extract-precision-lost`, before it
 *    commits, so a copy never holds a rounded or truncated value.
 */

import type { components } from "../../../api";
import type { ExtractDescribedColumn } from "../../extracts/extract_types";
import { identifier } from "../../malloy_text";
import {
   extractTargetFormOf,
   type PlannedExtract,
} from "../domain/extract_generation";
import { fromSubselect, subselectFor } from "../subselect";
import { ExtractBuildRefusedError } from "./extract_build_errors";
import { quoteIdentifier, sqlString } from "../../quoting";

type ExtractFinding = components["schemas"]["ExtractFinding"];

/** The read, as extract_origin_read.ts's `ExtractOriginRead` takes it. */
interface SnowflakeRead {
   wrap(sql: string): string;
   checks: string[];
   witnesses?: Record<string, string>;
   findings(row: Record<string, unknown>): ExtractFinding[];
   select?(relation: string): string;
}

/** A double-quoted identifier, as Snowflake and DuckDB both write one. */
function quoted(name: string): string {
   return quoteIdentifier(name, "snowflake");
}

/** A DuckDB string literal. */
function literal(text: string): string {
   return sqlString(text, "duckdb");
}

type TimestampKind = "TIMESTAMP_NTZ" | "TIMESTAMP_LTZ" | "TIMESTAMP_TZ";

/** A Snowflake type's timestamp kind (`DATETIME` is an NTZ), or undefined. */
function timestampKind(originType: string): TimestampKind | undefined {
   const base = originType.replace(/\(.*$/s, "").trim().toUpperCase();
   if (base === "DATETIME" || base === "TIMESTAMP_NTZ") return "TIMESTAMP_NTZ";
   return base === "TIMESTAMP_LTZ" || base === "TIMESTAMP_TZ"
      ? base
      : undefined;
}

/** The epoch microseconds of the first and last instants the copy holds. */
const FIRST_US = "-62135596800000000";
const LAST_US = "253402300799999999";

/** The signed 64-bit range a BIGINT holds. */
const BIGINT_MIN = "-9223372036854775808";
const BIGINT_MAX = "9223372036854775807";

/** A check over one column, and what its flag means. */
type Check = {
   readonly check: string;
   readonly witness: string;
   readonly column: string;
} & (
   | {
        readonly kind: TimestampKind;
        readonly flags: "sub_microsecond" | "out_of_range";
     }
   | { readonly kind: "NUMBER"; readonly flags: "bigint_range" }
);

/**
 * Whether a Snowflake integer type (`NUMBER(p,0)`) may hold a value past
 * BIGINT's range: one of more than 18 digits.
 */
function widerThanBigint(originType: string): boolean {
   const m = /^\s*(NUMBER|DECIMAL|NUMERIC)\s*\(\s*(\d+)\s*,\s*0\s*\)\s*$/i.exec(
      originType,
   );
   return m !== null && Number(m[2]) > 18;
}

/** The DuckDB types that hold numbers exactly, which a float never fills. */
const EXACT_NUMBERS: ReadonlySet<string> = new Set([
   "TINYINT",
   "SMALLINT",
   "INTEGER",
   "BIGINT",
   "HUGEINT",
   "UTINYINT",
   "USMALLINT",
   "UINTEGER",
   "UBIGINT",
   "DECIMAL",
]);

/** The types a column may arrive as, by the base of the type it is stored as. */
const ARRIVALS: Readonly<Record<string, readonly string[]>> = {
   DOUBLE: ["DOUBLE", "FLOAT"],
   VARCHAR: ["VARCHAR"],
   BOOLEAN: ["BOOLEAN"],
   DATE: ["DATE"],
};

/**
 * The DuckDB predicate that `column` (quoted) arrived as a type its stored
 * type `type` takes exactly: an exact number for an exact number (never a
 * float, nor text a cast would round), text for text (never a BLOB a cast
 * would escape), and otherwise the same type.
 */
function arrivedAs(column: string, type: string): string {
   const base = baseOf(type);
   const arrived = `regexp_replace(typeof(${column}), '\\(.*$', '')`;
   const allowed = EXACT_NUMBERS.has(base)
      ? [...EXACT_NUMBERS]
      : (ARRIVALS[base] ?? [base]);
   return `${arrived} IN (${allowed.map((t) => `'${t}'`).join(", ")})`;
}

/** A DuckDB type's name before its arguments, upper case. */
const baseOf = (type: string) =>
   type.replace(/\(.*$/s, "").trim().toUpperCase();

/**
 * `planned`'s read from a Snowflake origin, from its columns as Snowflake
 * describes them now (`described`, each with its `duckdbType`).
 */
export function snowflakeOriginRead(
   planned: PlannedExtract,
   described?: readonly ExtractDescribedColumn[],
): SnowflakeRead {
   if (described === undefined) {
      throw new ExtractBuildRefusedError(
         `its origin ${planned.originConnection} is described at build, which this run cannot`,
      );
   }
   const label = planned.label ?? planned.queryName;
   const q = (name: string) => `q.${quoted(name)}`;
   // The microseconds from the epoch to a timestamp's UTC wall clock: its
   // own wall clock, less a TZ's offset, read signed from its `TZH:TZM` text
   // (`±HH:MM`, the sign on the whole offset, so -00:30 is negative too).
   // Never `TZM` alone, which Snowflake does not read as a format element.
   const epoch = (name: string, kind: TimestampKind) => {
      const wall = `DATEDIFF(MICROSECOND, TO_TIMESTAMP_NTZ(0), ${q(name)}::TIMESTAMP_NTZ)`;
      if (kind !== "TIMESTAMP_TZ") return wall;
      const offset = `TO_VARCHAR(${q(name)}, 'TZH:TZM')`;
      const minutes = `IFF(LEFT(${offset}, 1) = '-', -1, 1) * (TO_NUMBER(SUBSTR(${offset}, 2, 2)) * 60 + TO_NUMBER(SUBSTR(${offset}, 5, 2)))`;
      return `(${wall} - ${minutes} * 60000000)`;
   };
   const checks: Check[] = [];
   const columns = described.map((c) => {
      const kind = timestampKind(c.originType);
      if (kind === undefined) {
         if (c.duckdbType === "BIGINT" && widerThanBigint(c.originType)) {
            const i = checks.length;
            checks.push({
               check: `__publisher_bigint_${i}`,
               witness: `__publisher_bigint_value_${i}`,
               column: c.name,
               kind: "NUMBER",
               flags: "bigint_range",
            });
         }
         return q(c.name);
      }
      const i = checks.length;
      checks.push({
         check: `__publisher_sub_us_${i}`,
         witness: `__publisher_sub_us_value_${i}`,
         column: c.name,
         kind,
         flags: "sub_microsecond",
      });
      if (kind === "TIMESTAMP_TZ") {
         checks.push({
            check: `__publisher_range_${i}`,
            witness: `__publisher_range_value_${i}`,
            column: c.name,
            kind,
            flags: "out_of_range",
         });
      }
      return `${epoch(c.name, kind)}::NUMBER(18,0) AS ${quoted(c.name)}`;
   });
   const flagged = (k: Check) => {
      if (k.kind === "NUMBER") {
         return `(${q(k.column)} < ${BIGINT_MIN} OR ${q(k.column)} > ${BIGINT_MAX})`;
      }
      return k.flags === "sub_microsecond"
         ? `MOD(DATE_PART(NANOSECOND, ${q(k.column)}), 1000) <> 0`
         : `(${epoch(k.column, k.kind)} < ${FIRST_US} OR ${epoch(k.column, k.kind)} > ${LAST_US})`;
   };
   // The value as text: a number as it is; a timestamp to the nanosecond,
   // with its offset for an LTZ (UTC, as the session is pinned) and a TZ.
   const text = (k: Check) =>
      k.kind === "NUMBER"
         ? `TO_VARCHAR(${q(k.column)})`
         : `TO_VARCHAR(${q(k.column)}, '${
              k.kind === "TIMESTAMP_NTZ"
                 ? "YYYY-MM-DD HH24:MI:SS.FF9"
                 : "YYYY-MM-DD HH24:MI:SS.FF9 TZH:TZM"
           }')`;
   const added = checks.flatMap((k) => [
      `IFF(${flagged(k)}, 0, 1) AS ${quoted(k.check)}`,
      `IFF(${flagged(k)}, SYSTEM$TYPEOF(${q(k.column)}) || ' ' || ${text(k)}, NULL) AS ${quoted(k.witness)}`,
   ]);
   const ranged = new Set(
      checks.filter((k) => k.kind === "NUMBER").map((k) => k.column),
   );
   const projection = [...columns, ...added].join(", ");
   return {
      wrap: (sql) => {
         const nested = subselectFor(planned.originDialect)(sql, "q");
         return `${nested.with}SELECT ${projection} ${nested.from}`;
      },
      checks: checks.map((k) => k.check),
      witnesses: Object.fromEntries(checks.map((k) => [k.check, k.witness])),
      // Every column is cast to its described type; the checks, the
      // witnesses and any column a build adds around the read pass through.
      select: (relation) =>
         `SELECT * REPLACE (${described
            .map(
               (c) =>
                  `${stored(c, timestampKind(c.originType), label, ranged.has(c.name))} AS ${quoted(c.name)}`,
            )
            .join(", ")}) ${fromSubselect(relation, "__snowflake")}`,
      findings: (row) =>
         checks.flatMap((k) => {
            const v = row[k.check];
            if (v === null || v === undefined || Number(v) !== 0) return [];
            return [finding(planned, label, k, String(row[k.witness] ?? ""))];
         }),
   };
}

/**
 * The DuckDB expression that stores `column` as its described type from
 * what the passthrough delivered, or fails the build when that would change
 * a value.
 */
function stored(
   column: ExtractDescribedColumn,
   kind: TimestampKind | undefined,
   label: string,
   /** Whether a check refuses a value past BIGINT's range, which is stored as NULL until it does. */
   ranged: boolean,
): string {
   const c = quoted(column.name);
   const type = column.duckdbType!;
   const refused = (holds: string) =>
      `error(${literal(`${label}.${column.name} arrived through the Snowflake passthrough as `)} || typeof(${c}) || ${literal(`, which does not match the schema of its read: ${holds}`)})`;
   if (kind !== undefined) {
      const exact =
         `typeof(${c}) IN ('BIGINT', 'HUGEINT') OR ` +
         `regexp_full_match(typeof(${c}), 'DECIMAL\\((1[89]|[23][0-9]),0\\)')`;
      const ts = `make_timestamp(CAST(${c} AS BIGINT))`;
      const zoned = baseOf(type);
      const value =
         zoned === "TIMESTAMP WITH TIME ZONE" || zoned === "TIMESTAMPTZ"
            ? `timezone('UTC', ${ts})`
            : ts;
      return `CASE WHEN ${exact} THEN ${value} ELSE ${refused("its microseconds since the epoch, in an integer of 18 digits")} END`;
   }
   const arrived = `${arrivedAs(c, type)} AND `;
   const outOfRange = ranged
      ? ` WHEN ${c} < ${BIGINT_MIN} OR ${c} > ${BIGINT_MAX} THEN NULL`
      : "";
   return `CASE WHEN ${c} IS NULL THEN NULL${outOfRange} WHEN ${arrived}TRY_CAST(${c} AS ${type}) = ${c} THEN CAST(${c} AS ${type}) ELSE ${refused(`${type} does not hold its value`)} END`;
}

/**
 * The `extract-precision-lost` finding for `check`'s column, from its
 * witness's text: `SYSTEM$TYPEOF`'s type (`TIMESTAMP_NTZ(9)[SB16]`), a
 * space, the value.
 */
function finding(
   planned: PlannedExtract,
   label: string,
   check: Check,
   witness: string,
): ExtractFinding {
   const m = /^(\S+) (.*)$/s.exec(witness);
   const originType = m ? m[1].replace(/\[[^\]]*\]$/, "") : check.kind;
   const value = m ? m[2] : witness;
   const target = extractTargetFormOf(planned);
   const location = {
      file: planned.modelPath,
      line: planned.line,
      ...target,
      column: check.column,
   };
   if (check.flags === "bigint_range") {
      return {
         code: "extract-precision-lost",
         severity: "error",
         location,
         message: `${label}.${check.column} holds ${value} on ${planned.originConnection}, a ${originType} past the signed 64-bit range; the extract stores it as a BIGINT`,
         why: "an extract must hold every value exactly, and a BIGINT holds the signed 64-bit range",
         fix: [],
      };
   }
   if (check.flags === "out_of_range") {
      return {
         code: "extract-precision-lost",
         severity: "error",
         location,
         message: `${label}.${check.column} holds ${value} on ${planned.originConnection}, a ${originType} whose instant falls outside years 1 to 9999; the extract stores timestamps in years 1 to 9999`,
         why: "an extract must hold every value exactly, and its timestamps hold years 1 to 9999",
         fix: [],
      };
   }
   const kind = timestampKind(originType) ?? check.kind;
   return {
      code: "extract-precision-lost",
      severity: "error",
      location,
      message: `${label}.${check.column} holds ${value} on ${planned.originConnection}, a ${originType} with a digit past the microsecond; the extract stores timestamps to the microsecond`,
      why: "an extract must hold every value exactly, and its timestamps hold microseconds",
      fix: [
         {
            requiresConfirmation: true,
            note: "truncates to the microsecond at the origin",
            edits: [
               {
                  kind: "set_query_column",
                  ...target,
                  column: check.column,
                  expression: `${identifier(check.column)}::"${kind}(6)"`,
               },
            ],
         },
      ],
   };
}
