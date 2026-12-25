// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The judge: whether an input still is what its version's contract says.
 *
 * The contract, the last observation and the connection's settings of the
 * moment go in; bound, waiting or broken comes out. It reads nothing, compiles
 * nothing and keeps nothing: a state is worked out each time and never stored,
 * so an edit of a connection, or a new reader, needs no event to be seen.
 *
 * Only the contract's columns are compared. A column added, or a change to
 * one the contract does not hold, breaks nothing.
 */

import { getDialect } from "@malloydata/malloy";
import { diffColumns, namesOf } from "../materialization/domain/column_diff";
import {
   asDuckdb1Named,
   type ContractColumn,
   type InputContract,
   type NumberKind,
   isPseudoColumn,
} from "./contract";
import { nativeRelation } from "./native_relation";

/**
 * One column, with its type as the database writes it, as Malloy reads it, or
 * both: where the database stopped saying, its last word and Malloy's now.
 */
export type ObservedColumn =
   | ({ name: string; nativeType: string } & Partial<MalloyType>)
   | ({ name: string; nativeType?: undefined } & MalloyType);

interface MalloyType {
   type: string;
   numberKind?: NumberKind;
}

/** What checks have found of one input, under one connection identity and one reader. */
export interface Observation {
   connectionIdentity: string;
   readerVersion: number;
   /** When the last check that finished began; absent while none has. */
   checkedAt?: Date;
   /** What that check read; absent when the table was gone or closed to the login. */
   columns?: readonly ObservedColumn[];
}

/** What the settings say of an input's connection now. */
export type ConnectionNow =
   | { removed: true }
   | {
        /** The `value` of its `connectionIdentity`. */
        identity: string;
        dialect: string;
        readerVersion: number;
     };

/** A contract column that no longer holds; `found` is absent when it is gone. */
interface BrokenColumn {
   name: string;
   expected: string;
   found?: string;
}

/** Why an input is broken. */
type Finding =
   | { kind: "connection_removed" }
   | { kind: "dialect_changed"; expected: string; found: string }
   /** The table is gone, or this login may no longer read it. */
   | { kind: "gone" }
   | { kind: "columns"; columns: BrokenColumn[] };

type Verdict =
   /** `widened`: columns whose type now holds more, and every value it held. */
   | { state: "bound"; widened: string[] }
   /**
    * `notLookedFor`: the last check did finish, for another version, which does
    * not read a column that the catalog hides, so nothing is known of it.
    */
   | { state: "waiting"; notLookedFor?: true }
   | { state: "broken"; finding: Finding };

export function judge(
   input: InputContract,
   seen: Observation | undefined,
   now: ConnectionNow,
): Verdict {
   if ("removed" in now) return broken({ kind: "connection_removed" });
   const { dialect } = (input.schema ?? {}) as { dialect?: string };
   if (dialect !== undefined && dialect !== now.dialect) {
      return broken({
         kind: "dialect_changed",
         expected: dialect,
         found: now.dialect,
      });
   }
   if (
      seen?.checkedAt === undefined ||
      seen.connectionIdentity !== now.identity ||
      seen.readerVersion !== now.readerVersion
   ) {
      return { state: "waiting" };
   }
   if (seen.columns === undefined) return broken({ kind: "gone" });
   const diff = diffColumns(
      input.columns,
      seen.columns,
      (want, got) => changeOf(input, want, got, now.dialect),
      "unmatched",
   );
   // A catalog that hid a column at the publish does not say that it is gone.
   // Only Malloy's read does, which gives its type to each column. Where some
   // have native types alone, one with Malloy's alone is from an earlier check.
   const native = seen.columns.filter((c) => c.nativeType !== undefined);
   const malloyRead = (native.length > 0 ? native : seen.columns).some(
      (c) => c.type !== undefined,
   );
   const isHidden = ({ kind, captured }: (typeof diff)[number]): boolean =>
      kind === "gone" &&
      input.kind === "table" &&
      !malloyRead &&
      captured.nativeType === undefined &&
      captured.nativeText === undefined &&
      !isPseudoColumn(now.dialect, captured.name);
   const columns = diff.flatMap((d): BrokenColumn[] => {
      if (d.kind === "widened" || isHidden(d)) return [];
      const { name } = d.captured;
      // The table is there, and its own list of columns may lack these.
      if (d.kind === "gone" && isPseudoColumn(now.dialect, name)) return [];
      if (d.kind === "gone") return [{ name, expected: typeText(d.captured) }];
      // Both in the words of what was compared.
      const text = d.kind === "changed" ? typeText : malloyText;
      return [{ name, expected: text(d.captured), found: text(d.observed) }];
   });
   if (columns.length > 0) return broken({ kind: "columns", columns });
   return diff.some(isHidden)
      ? { state: "waiting", notLookedFor: true }
      : { state: "bound", widened: namesOf(diff, "widened") };
}

const broken = (finding: Finding): Verdict => ({ state: "broken", finding });

function typeText(column: ContractColumn | ObservedColumn): string {
   if (column.nativeType !== undefined) return column.nativeType;
   return ("nativeText" in column && column.nativeText) || malloyText(column);
}

const malloyText = ({
   numberKind,
   type,
}: ContractColumn | ObservedColumn): string => numberKind ?? type ?? "";

/**
 * How `found` differs from `want`, a column of `input`, by any of the types it
 * has; undefined when it does not. By Malloy's types alone, a change inside a
 * list or a record, or of a decimal's precision, is not seen.
 */
function changeOf(
   input: InputContract,
   want: ContractColumn,
   found: ObservedColumn,
   dialect: string,
): "changed" | "malloyChanged" | "widened" | undefined {
   const { nativeType, type, numberKind } = found;
   const native =
      nativeType === undefined
         ? undefined
         : nativeChange(input, want, nativeType, dialect);
   if (native === "changed" || type === undefined) return native;
   if (dialect === "snowflake" && isSampled(want, type)) return native;
   const malloy = malloyChange(want, { type, numberKind });
   return malloy === "changed" ? "malloyChanged" : (native ?? malloy);
}

/**
 * Whether Malloy may have `want`'s type, or `found`, from sampled rows, so that
 * another sample gives another: Snowflake does not say what a VARIANT holds.
 * One of single values, in a contract with no native type, looks like any
 * other column, and is not told.
 */
const isSampled = (want: ContractColumn, found: string): boolean =>
   want.nativeType !== undefined
      ? /^(variant|object|array)\b/i.test(want.nativeType)
      : !PLAIN.has(want.type) || !PLAIN.has(found);

function nativeChange(
   input: InputContract,
   want: ContractColumn,
   text: string,
   dialect: string,
): "changed" | "widened" | undefined {
   if (want.nativeText !== undefined) {
      // It is no type name, so nothing says that two texts mean one type. The
      // capture renamed it so.
      return asDuckdb1Named(text, input.handle) === want.nativeText
         ? undefined
         : "changed";
   }
   if (want.nativeType !== undefined && !isMalloysText(input, want)) {
      const relation = nativeRelation(want.nativeType, text, dialect);
      return relation === "changed" || relation === "widened"
         ? relation
         : undefined;
   }
   // A contract with no native type has only Malloy's reading of it, so what
   // is found is read the same way.
   const got = getDialect(dialect).sqlTypeToMalloyType(text);
   // A contract that says too little refuses nothing. Malloy may read a list
   // as its element, so a nested type is told by its text.
   const nested = /[[<(]/.test(text.replace(/\([\d, ]*\)/g, ""));
   if (nested || !PLAIN.has(got.type)) return undefined;
   return malloyChange(want, {
      type: got.type,
      ...(got.type === "number" && got.numberType
         ? { numberKind: got.numberType }
         : {}),
   });
}

/**
 * Whether `want` of a `.sql()` text has as its native type only the text that
 * Malloy keeps for a type it cannot name, as 0.30.x captured it. A describe
 * may have other words for the same type, so a change from one type that Malloy
 * cannot name to another is not seen there.
 */
const isMalloysText = (
   { kind, schema }: InputContract,
   want: ContractColumn,
): boolean =>
   kind === "sql" &&
   (
      (schema ?? {}) as { fields?: { name?: string; rawType?: string }[] }
   ).fields?.find(({ name }) => name === want.name)?.rawType ===
      want.nativeType;

function malloyChange(
   want: ContractColumn,
   { type, numberKind: kind }: MalloyType,
): "changed" | "widened" | undefined {
   if (family(type) !== family(want.type)) return "changed";
   if (
      want.numberKind === undefined ||
      kind === undefined ||
      kind === want.numberKind
   ) {
      return undefined;
   }
   return want.numberKind === "integer" && kind === "bigint"
      ? "widened"
      : "changed";
}

/** The types Malloy names from a native type's text alone. */
const PLAIN: ReadonlySet<string> = new Set([
   "string",
   "number",
   "boolean",
   "date",
   "timestamp",
   "timestamptz",
]);

/** A release may read a zoned timestamp as either of the two. */
const family = (type: string): string =>
   type === "timestamptz" ? "timestamp" : type;
