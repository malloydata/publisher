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
 *
 * Where both sides have the database's own type, that type decides. A contract
 * that has one is refused once the catalog no longer lists its column, though
 * Malloy may still read it: Malloy's types do not show every change. A right
 * given back, or a new publish, cures that. A contract with none was captured
 * while the catalog hid the column, and goes by what Malloy reads.
 *
 * So what a capture read has to be recorded as a check: a contract newer than
 * the last one would be refused for a column added since.
 */

import { getDialect } from "@malloydata/malloy";
import { diffColumns } from "../materialization/domain/column_diff";
import {
   asDuckdb1Named,
   type ContractColumn,
   type InputContract,
   type NumberKind,
   type ContractRelease,
   isPseudoColumn,
} from "./contract";
import { nativeRelation } from "./native_relation";

/** One column of a reading, with its type as the database writes it, as Malloy reads it, or both. */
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
   /**
    * What the database last said of its columns: null where it has no such
    * table, absent where it never said.
    */
   catalog?: readonly { name: string; nativeType: string }[] | null;
   /** What Malloy last read, where it was needed: null where it found no table. */
   malloy?: readonly ({ name: string } & MalloyType)[] | null;
   /**
    * Which of the two is from an earlier check, since the last one asked and
    * got no answer. Malloy's is then what is left of it: the columns that the
    * catalog does not list now.
    */
   old?: "catalog" | "malloy";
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

/** Whether the last finished check found no table to read. */
export const isGone = ({
   catalog,
   malloy,
}: Pick<Observation, "catalog" | "malloy">): boolean =>
   malloy === null && !catalog;

/** A contract column that no longer holds; `found` is absent when it is gone. */
export interface BrokenColumn {
   name: string;
   expected: string;
   found?: string;
   /**
    * The database's catalog no longer lists it: it was dropped, or the login
    * may no longer see it there. Giving the right back, or publishing again,
    * cures the second.
    */
   unlisted?: true;
}

/** Why an input is broken. */
export type Finding =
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
   /** The release that captured the contract; undefined, one before 0.26.0. */
   capturedBy: ContractRelease | undefined,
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
   if (isGone(seen)) return broken({ kind: "gone" });
   const listed = found(input, seen.catalog);
   const read = found(input, seen.malloy);
   const columns: BrokenColumn[] = [];
   const widened: string[] = [];
   let unknown = !seen.catalog && !seen.malloy;
   for (const want of input.columns) {
      const stand = standOf(
         { input, want, capturedBy },
         { seen, listed: listed.get(want), read: read.get(want) },
         now.dialect,
      );
      if (stand === "unknown") unknown = true;
      else if (stand === "widened") widened.push(want.name);
      else if (stand) columns.push({ name: want.name, ...stand });
   }
   if (columns.length > 0) return broken({ kind: "columns", columns });
   return unknown
      ? { state: "waiting", notLookedFor: true }
      : { state: "bound", widened };
}

/** The column of `list` that each column of `input` is. */
const found = <O extends { name: string }>(
   { columns }: InputContract,
   list: readonly O[] | null | undefined,
): Map<ContractColumn, O> =>
   new Map(
      diffColumns(
         columns,
         list ?? [],
         () => "found" as const,
         "unmatched",
      ).flatMap((d) =>
         d.kind === "found" ? [[d.captured, d.observed] as const] : [],
      ),
   );

/** How `want` stands; undefined when it is as the contract has it. */
function standOf(
   {
      input,
      want,
      capturedBy,
   }: {
      input: InputContract;
      want: ContractColumn;
      capturedBy: ContractRelease | undefined;
   },
   {
      seen: { catalog, malloy, old },
      listed,
      read,
   }: {
      seen: Observation;
      listed: { nativeType: string } | undefined;
      read: MalloyType | undefined;
   },
   dialect: string,
): "widened" | "unknown" | Omit<BrokenColumn, "name"> | undefined {
   const isTable = input.kind === "table";
   const malloyLooked = malloy !== undefined && old !== "malloy";
   // The table is there, and its own list of columns may lack these.
   if (!listed && !read && isPseudoColumn(dialect, want.name)) return undefined;
   const ofDatabase =
      (want.nativeType ?? want.nativeText) !== undefined &&
      (isTable || !isMalloysText(input, want));
   // A describe hides no column, as a catalog may.
   if (catalog !== undefined && !listed && (ofDatabase || !isTable)) {
      const isMalloys =
         isTable && isBefore031(capturedBy) && isMalloysText(input, want);
      if (!isMalloys) {
         const isDropped = !isTable || (malloyLooked && !read);
         return {
            expected: typeText(want),
            ...(isDropped ? {} : { unlisted: true as const }),
         };
      }
   }
   const isListedNow = listed !== undefined && old !== "catalog";
   const native =
      listed && (isListedNow || ofDatabase)
         ? nativeChange(input, want, listed.nativeType, dialect)
         : undefined;
   if (native === "changed") {
      return { expected: typeText(want), found: listed!.nativeType };
   }
   if (isListedNow && (ofDatabase || !read)) return native;
   if (!read) {
      return malloyLooked ? { expected: typeText(want) } : "unknown";
   }
   if (dialect === "snowflake" && isSampled(want, read.type)) return native;
   const byMalloy = readChange(want, read, dialect);
   return byMalloy === "changed"
      ? { expected: malloyText(want), found: malloyText(read) }
      : (native ?? byMalloy);
}

const broken = (finding: Finding): Verdict => ({ state: "broken", finding });

const typeText = (want: ContractColumn): string =>
   want.nativeType ?? want.nativeText ?? malloyText(want);

const malloyText = ({ numberKind, type }: MalloyType): string =>
   numberKind ?? type;

/**
 * How what Malloy reads now differs from `want`, where the database does not
 * say. A change inside a list or a record, or of a decimal's precision, is not
 * seen. Another release may have read the contract's native type otherwise than
 * this one does, which is no change; but a decimal's kind is the contract's own,
 * since a driver may read its scale where the text alone says less.
 */
function readChange(
   want: ContractColumn,
   read: MalloyType,
   dialect: string,
): "changed" | "widened" | undefined {
   const change = malloyChange(want, read);
   const asReadNow =
      want.nativeType === undefined || DECIMAL.test(want.nativeType)
         ? undefined
         : plainType(want.nativeType, dialect);
   if (!change || !asReadNow) return change;
   const changeNow = malloyChange(asReadNow, read);
   return change === "changed" || !changeNow ? changeNow : change;
}

const DECIMAL = /^(decimal|numeric|number|bignumeric|dec)\b/i;
const WHOLE_DECIMAL = /^(decimal|numeric|number|dec)\(\d+(, *0)?\)$/i;

/**
 * What Malloy makes of a native type's text, where that says all: it may read
 * a list as its element, so a nested type is told by its text. A decimal of no
 * scale has no kind where the text alone says float: a driver may read the
 * scale, and say integer.
 */
function plainType(text: string, dialect: string): MalloyType | undefined {
   const got = getDialect(dialect).sqlTypeToMalloyType(text);
   const nested = /[[<(]/.test(text.replace(/\([\d, ]*\)/g, ""));
   if (nested || !PLAIN.has(got.type)) return undefined;
   return {
      type: got.type,
      ...(got.type === "number" &&
      got.numberType &&
      !(got.numberType === "float" && WHOLE_DECIMAL.test(text))
         ? { numberKind: got.numberType }
         : {}),
   };
}

/**
 * Whether a contract is from a release that took Malloy's own word for a
 * table's native type. A development build (`0.0.0-dev`) is this release.
 */
function isBefore031(by: ContractRelease | undefined): boolean {
   if (!by) return true;
   const [major, minor] = by.publisher.split(".").map(Number);
   return major === 0 && minor > 0 && minor < 31;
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
   if (
      want.nativeType !== undefined &&
      (input.kind === "table" || !isMalloysText(input, want))
   ) {
      const relation = nativeRelation(want.nativeType, text, dialect);
      return relation === "changed" || relation === "widened"
         ? relation
         : undefined;
   }
   // A contract with no native type has only Malloy's reading of it, so what
   // is found is read the same way. One that says too little refuses nothing.
   const got = plainType(text, dialect);
   return got && malloyChange(want, got);
}

/**
 * Whether `want` has as its native type only the text that Malloy keeps for a
 * type it cannot name, as 0.30.x captured it. A describe of a `.sql()` text
 * may have other words for the same type, so a change from one type that Malloy
 * cannot name to another is not seen there, nor in a table column that no
 * catalog lists.
 */
const isMalloysText = (
   { schema }: InputContract,
   want: ContractColumn,
): boolean =>
   want.nativeType !== undefined &&
   (
      (schema ?? {}) as { fields?: { name?: string; rawType?: string }[] }
   ).fields?.find(({ name }) => name === want.name)?.rawType ===
      want.nativeType;

function malloyChange(
   want: MalloyType,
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
