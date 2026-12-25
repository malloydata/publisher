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

/** One column, with its type as the database writes it, or Malloy's where it does not say. */
export type ObservedColumn =
   | { name: string; nativeType: string }
   | MalloyColumn;

/** One column, with only the type that Malloy reads it as. */
interface MalloyColumn {
   name: string;
   type: string;
   numberKind?: NumberKind;
   nativeType?: undefined;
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
   | { state: "waiting" }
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
      (want, got) => changeOf(want, got, now.dialect, input.handle),
      "unmatched",
   );
   const columns = diff.flatMap((d): BrokenColumn[] => {
      if (d.kind === "widened" || d.kind === "unknown") return [];
      const { name } = d.captured;
      // The table is there, and its own list of columns never has these.
      if (d.kind === "gone" && isPseudoColumn(now.dialect, name)) return [];
      const expected = typeText(d.captured);
      return d.kind === "gone"
         ? [{ name, expected }]
         : [{ name, expected, found: typeText(d.observed) }];
   });
   if (columns.length > 0) return broken({ kind: "columns", columns });
   return namesOf(diff, "unknown").length > 0
      ? { state: "waiting" }
      : { state: "bound", widened: namesOf(diff, "widened") };
}

const broken = (finding: Finding): Verdict => ({ state: "broken", finding });

function typeText(column: ContractColumn | ObservedColumn): string {
   if (column.nativeType !== undefined) return column.nativeType;
   const { nativeText, numberKind, type } = column as ContractColumn;
   return nativeText ?? numberKind ?? type;
}

/**
 * How `found` differs from `want`; undefined when it does not, and
 * `unknown` where the contract has a native type and the observation none.
 */
function changeOf(
   want: ContractColumn,
   found: ObservedColumn,
   dialect: string,
   handle: string,
): "changed" | "widened" | "unknown" | undefined {
   if (found.nativeType === undefined) {
      return want.nativeType !== undefined || want.nativeText !== undefined
         ? "unknown"
         : malloyChange(want, found);
   }
   const text = found.nativeType;
   if (want.nativeText !== undefined) {
      // It is no type name, so nothing says that two texts mean one type. The
      // capture renamed it so.
      return asDuckdb1Named(text, handle) === want.nativeText
         ? undefined
         : "changed";
   }
   if (want.nativeType !== undefined) {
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

function malloyChange(
   want: ContractColumn,
   { type, numberKind: kind }: Pick<MalloyColumn, "type" | "numberKind">,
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
