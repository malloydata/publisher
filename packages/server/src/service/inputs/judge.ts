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
   isPseudoColumn,
} from "./contract";
import { nativeRelation } from "./native_relation";

/** One column, with its type as the database writes it. */
export interface ObservedColumn {
   name: string;
   nativeType: string;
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
      (want, got) => changeOf(want, got.nativeType, now.dialect, input.handle),
      "unmatched",
   );
   const columns = diff.flatMap((d): BrokenColumn[] => {
      if (d.kind === "widened") return [];
      const { name } = d.captured;
      // The table is there, and its own list of columns never has these.
      if (d.kind === "gone" && isPseudoColumn(now.dialect, name)) return [];
      const expected = expectedType(d.captured);
      return d.kind === "gone"
         ? [{ name, expected }]
         : [{ name, expected, found: d.observed.nativeType }];
   });
   return columns.length > 0
      ? broken({ kind: "columns", columns })
      : { state: "bound", widened: namesOf(diff, "widened") };
}

const broken = (finding: Finding): Verdict => ({ state: "broken", finding });

const expectedType = (column: ContractColumn): string =>
   column.nativeType ?? column.nativeText ?? column.numberKind ?? column.type;

/** How a column of native type `found` differs from `want`; undefined when it does not. */
function changeOf(
   want: ContractColumn,
   found: string,
   dialect: string,
   handle: string,
): "changed" | "widened" | undefined {
   if (want.nativeText !== undefined) {
      // It is no type name, so nothing says that two texts mean one type. The
      // capture renamed it so.
      return asDuckdb1Named(found, handle) === want.nativeText
         ? undefined
         : "changed";
   }
   if (want.nativeType !== undefined) {
      const relation = nativeRelation(want.nativeType, found, dialect);
      return relation === "changed" || relation === "widened"
         ? relation
         : undefined;
   }
   // A contract with no native type (an older release's `.sql()` output) has
   // only Malloy's reading of it, so what is found is read the same way.
   const got = getDialect(dialect).sqlTypeToMalloyType(found);
   // A contract that says too little refuses nothing. Malloy may read a list
   // as its element, so a nested type is told by its text.
   const nested = /[[<(]/.test(found.replace(/\([\d, ]*\)/g, ""));
   if (nested || !PLAIN.has(got.type)) return undefined;
   if (family(got.type) !== family(want.type)) return "changed";
   const kind = got.type === "number" ? got.numberType : undefined;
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
