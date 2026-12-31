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
 * Only the contract's columns are compared, by the rule that a load's check
 * has (checkInferred), over the schema as Malloy reads it and the database's
 * own types. No other rule of types is here but the one for a declared type,
 * which is Malloy's.
 *
 * A contract that has the database's own type of a table's column is refused
 * once the catalog answers and no longer lists that column, though Malloy may
 * still read it: Malloy's types do not show every change. A right given back,
 * or a new publish, cures that. A contract with none was captured while the
 * catalog hid the column, and goes by what Malloy reads. A catalog that does
 * not answer says nothing, so the input stands as it did.
 *
 * What was found refused stays so until a check has read the input again, also
 * over an edit of its connection.
 *
 * What a capture read has to be recorded as a check: a contract newer than the
 * last one would be refused for a column added since.
 */

import { columnNamed } from "../materialization/domain/column_diff";
import {
   checkDeclaredPrecision,
   checkInferred,
   columnsAdded,
   fewerOfOneName,
   type FindingDraft,
   isSampledType,
   spellsMembers,
   withoutSharedNames,
} from "./binding_check";
import {
   type ContractColumn,
   contractColumnOf,
   type ContractRelease,
   type InputContract,
   isPseudoColumn,
   type NumberKind,
} from "./contract";
import {
   alignDuckdbTypes,
   contractField,
   duckdbFields,
   type Field,
} from "./duckdb_contract_types";
import type { LedElsewhere } from "./asked_names";
import { nativeRelation } from "./native_relation";
import {
   describedStand,
   isKindAlone,
   mayReadTextSchema,
} from "./text_schema_reads";

/** One column of a reading, with its type as the database writes it, as Malloy reads it, or both. */
export type ObservedColumn =
   | ({ name: string; nativeType: string } & Partial<MalloyType>)
   | ({ name: string; nativeType?: undefined } & MalloyType);

/** A list, a record or a type that Malloy cannot name has the rest of its field too. */
interface MalloyType
   extends Pick<Field, "rawType" | "fields" | "elementTypeDef"> {
   type: string;
   numberKind?: NumberKind;
}

/** What the database lists: null where it has no such table. */
type Catalog = readonly { name: string; nativeType: string }[] | null;

/** What the database and Malloy each say of an input's columns. */
export interface Columns {
   /** What the database says; absent where it does not say. */
   catalog?: Catalog;
   /** What Malloy reads, where it was needed: null where it found no table. */
   malloy?: readonly ({ name: string } & MalloyType)[] | null;
   /**
    * What the database has said since, where Malloy's read, which was needed as
    * well, was not made. It can refuse the input, and lifts no refusal.
    */
   later?: Catalog;
   /**
    * What was found before, where the last check could not learn all: while the
    * login may not read the catalog, all that was found when it last could, by
    * which an inferred contract of a table is judged until it can again; of a
    * text that only a describe tells of, each column's last type that told.
    */
   before?: Columns;
}

/** What checks have found of one input, under one connection identity and one reader. */
export interface Observation extends Columns {
   connectionIdentity: string;
   readerVersion: number;
   /** When the last check that finished began; absent while none has. */
   checkedAt?: Date;
   /**
    * While no check has finished: what the last one found at another place, by
    * another login or by another reader.
    */
   elsewhere?: Columns;
}

/** What the settings say of an input's connection now. */
export type ConnectionNow =
   | { removed: true }
   | {
        /** The `value` of its `connectionIdentity`. */
        identity: string;
        /** Undefined for a proxy that was not opened yet: its remote decides. */
        dialect: string | undefined;
        readerVersion: number;
     };

/** Whether the last finished check found no table to read. */
export const isGone = ({ malloy }: Columns): boolean => malloy === null;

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
   /** The input had several columns of its name, and has fewer now. */
   shared?: true;
}

/** Why an input is broken. */
export type Finding =
   | { kind: "connection_removed" }
   | { kind: "dialect_changed"; expected: string; found: string }
   /** The settings send a name of the table elsewhere (`asked_names.ts`). */
   | LedElsewhere
   /** The table is gone, or this login may no longer read it. */
   | { kind: "gone" }
   | { kind: "columns"; columns: BrokenColumn[] }
   /** DuckDB takes the SQL text no longer that DuckDB 1.x described. */
   | { kind: "sql_refused" }
   /** An earlier release refused it, and no check has read it since. */
   | ({ kind: "refused_before" } & RefusedBefore);

/** Why an earlier release refused an input, as its finding says. */
export type RefusedBefore = Required<Pick<FindingDraft, "code" | "cause">>;

/** What changed of an input and refuses nothing; a part is absent for none. */
export interface Tolerated {
   /** Columns whose type now holds more, and every value it held. */
   widened?: string[];
   /** Columns whose type now holds less. */
   narrowed?: string[];
   /** Columns of an inferred contract with the type that they had, spelled or read otherwise. */
   remapped?: string[];
   /** Numbers of a declared contract, over a type that a number reads less exactly. */
   imprecise?: string[];
   /** Columns that the input did not have when an inferred contract was captured. */
   added?: string[];
}

type Verdict =
   /** `unread`: a check of now finished, and the login may read nothing of it. */
   | ({ state: "bound"; widened: string[]; unread?: true } & Tolerated)
   /**
    * `notLookedFor`: the last check did finish, for another version, and did
    * not read all that this contract is compared with. `readBefore`: a check
    * did find it bound at another place, by another login or another reader.
    */
   | { state: "waiting"; notLookedFor?: true; readBefore?: true }
   /**
    * `unread`: it was found so at another place, by another login or by another
    * reader, and no check of now has finished.
    */
   | { state: "broken"; finding: Finding; beside?: Tolerated; unread?: true };

/** The contract's columns that no longer hold, or hold less of what is there. */
interface Differences extends Omit<Tolerated, "added"> {
   gone: string[];
   changed: string[];
   widened: string[];
}

const NONE: Differences = { gone: [], changed: [], widened: [] };

export function judge(
   input: InputContract,
   seen: Observation | undefined,
   now: ConnectionNow,
   /** The release that captured the contract; undefined, one before 0.26.0. */
   capturedBy: ContractRelease | undefined,
): Verdict {
   if ("removed" in now) return broken({ kind: "connection_removed" });
   const captured = (input.schema ?? {}) as { dialect?: string };
   const dialect = now.dialect ?? captured.dialect;
   // Neither side names one, so no type can be read.
   if (dialect === undefined) return { state: "waiting" };
   if (captured.dialect !== undefined && captured.dialect !== dialect) {
      return broken({
         kind: "dialect_changed",
         expected: captured.dialect,
         found: dialect,
      });
   }
   const isRead =
      seen?.checkedAt !== undefined &&
      seen.connectionIdentity === now.identity &&
      seen.readerVersion === now.readerVersion;
   const last = seen && lastFound(seen);
   const verdict: Verdict = last
      ? standing(input, last, dialect, capturedBy)
      : { state: "waiting" };
   if (isRead) return verdict;
   if (verdict.state === "broken") return { ...verdict, unread: true };
   return verdict.state === "bound" && !verdict.unread
      ? { state: "waiting", readBefore: true }
      : { state: "waiting" };
}

/** What checks last found of an input, wherever that was; undefined for none. */
export function lastFound(seen: Observation): Columns | undefined {
   const { checkedAt, elsewhere, later } = seen;
   if (checkedAt === undefined) {
      return later === undefined ? elsewhere : { ...elsewhere, later };
   }
   const { catalog, malloy, before } = seen;
   return {
      ...(catalog !== undefined ? { catalog } : {}),
      ...(malloy !== undefined ? { malloy } : {}),
      ...(later !== undefined ? { later } : {}),
      ...(before ? { before } : {}),
   };
}

/** What the database said last. */
export const newestCatalog = ({ catalog, later }: Columns) =>
   later === undefined ? catalog : later;

/** How `input` stands by what was found. */
function standing(
   whole: InputContract,
   seen: Columns,
   dialect: string,
   capturedBy: ContractRelease | undefined,
): Verdict {
   if (isGone(seen)) return broken({ kind: "gone" });
   const input = withoutSharedNames(whole);
   const { before } = seen;
   const isKept =
      before !== undefined &&
      input.kind === "table" &&
      input.origin === "inferred";
   // What the catalog lists since, while Malloy's read was not made, holds too.
   const columns = !isKept
      ? seen
      : seen.later === undefined
        ? before
        : { ...before, later: seen.later };
   const found = isKept
      ? (differences(asTyped(input), before, dialect, capturedBy) ?? NONE)
      : input.kind === "sql" && isDescribedOnly(seen, dialect)
        ? describedDifferences(input, seen, dialect, capturedBy)
        : differences(input, seen, dialect, capturedBy);
   const { gone, changed, widened, ...others } = found ?? NONE;
   const { later } = columns;
   const unlisted = unlistedColumns(input, columns, dialect, capturedBy);
   const changedSince = surelyChanged(
      neededColumns(input, capturedBy),
      later,
      dialect,
   );
   const fewer = [columns.malloy ?? columns.catalog, later].flatMap((list) =>
      list ? fewerOfOneName(whole, list) : [],
   );
   const shared = [...new Set(fewer)].map((name): BrokenColumn => {
      const one = whole.columns.find((c) => c.name === name)!;
      return { name, expected: typeText(one), shared: true };
   });
   const single = input.columns.flatMap((want): BrokenColumn[] => {
      const { name } = want;
      if (fewer.includes(name)) return [];
      const expected = typeText(want);
      if (gone.includes(name)) return [{ name, expected }];
      if (unlisted.includes(name)) return [{ name, expected, unlisted: true }];
      if (changedSince.includes(name)) {
         return [
            { name, expected, found: foundText(want, { catalog: later }) },
         ];
      }
      return changed.includes(name)
         ? [{ name, expected, found: foundText(want, columns) }]
         : [];
   });
   const refused = [...shared, ...single];
   const added = addedColumns(whole, seen, dialect);
   if (refused.length > 0) {
      const isRefused = (name: string) => refused.some((c) => c.name === name);
      const beside = tolerated({
         ...Object.fromEntries(
            Object.entries({ widened, ...others }).map(([kind, names]) => [
               kind,
               names.filter((name) => !isRefused(name)),
            ]),
         ),
         added,
      });
      return {
         ...broken({ kind: "columns", columns: refused }),
         ...(Object.keys(beside).length > 0 ? { beside } : {}),
      };
   }
   const isUnread = isKept && Object.keys(before).length === 0;
   return found
      ? {
           state: "bound",
           widened,
           ...tolerated({ ...others, added }),
           ...(isUnread ? { unread: true } : {}),
        }
      : { state: "waiting", notLookedFor: true };
}

/** `changes` without its empty parts. */
const tolerated = (changes: Tolerated): Tolerated =>
   Object.fromEntries(
      Object.entries(changes).filter(([, names]) => names.length > 0),
   );

/** The columns that the last check saw, and that an inferred contract's capture did not. */
function addedColumns(
   input: InputContract,
   seen: Columns,
   dialect: string,
): string[] {
   if (input.origin !== "inferred") return [];
   const listed = newestCatalog(seen) ?? [];
   // Malloy may spell a listed name in another case.
   const others = (seen.malloy ?? []).filter(
      ({ name }) => !columnNamed(listed, name),
   );
   return columnsAdded(input, [...listed, ...others]).filter(
      (name) => !isPseudoColumn(dialect, name),
   );
}

/** The columns of a table that the contract has the database's type of, and that its catalog, which answered, does not list. */
function unlistedColumns(
   input: InputContract,
   columns: Columns,
   dialect: string,
   capturedBy: ContractRelease | undefined,
): string[] {
   const listed = newestCatalog(columns);
   if (listed === undefined || input.kind !== "table") return [];
   return input.columns.flatMap((want) => {
      const wasListed =
         (want.nativeType ?? want.nativeText) !== undefined &&
         !(isBefore031(capturedBy) && isMalloysText(input, want));
      return wasListed &&
         !columnNamed(listed ?? [], want.name) &&
         !isPseudoColumn(dialect, want.name)
         ? [want.name]
         : [];
   });
}

/** Whether `want` has as its native type only the text that Malloy keeps for a type it cannot name, as 0.30.x captured it. */
const isMalloysText = (input: InputContract, want: ContractColumn): boolean =>
   want.nativeType !== undefined &&
   malloysText(input, want) === want.nativeType;

/** The text that Malloy keeps for `want`'s type, where it cannot name that. */
function malloysText(
   { schema }: InputContract,
   { name }: ContractColumn,
): string | undefined {
   const { fields = [] } = (schema ?? {}) as { fields?: Field[] };
   return fields.find((f) => f.name === name)?.rawType as string | undefined;
}

/** Those of `needed` that `catalog` gives a type that needs no word of Malloy's to be another. */
const surelyChanged = (
   needed: readonly NeededColumn[],
   catalog: Catalog | undefined,
   dialect: string,
): string[] =>
   needed.flatMap((c) =>
      relationNow(c, catalog, dialect) === "changed" ? [c.name] : [],
   );

/** Whether only a describe told of a text. Behind a proxy Malloy's read alone does. */
const isDescribedOnly = (
   { catalog, before }: Columns,
   dialect: string,
): boolean =>
   !mayReadTextSchema(dialect, false) &&
   (catalog !== undefined || before !== undefined);

/**
 * The differences of a text that only a describe tells of. A column that it
 * does not tell stands as it did.
 */
function describedDifferences(
   input: InputContract,
   { catalog, malloy, before }: Columns,
   dialect: string,
   capturedBy: ContractRelease | undefined,
): Differences {
   const only = (columns: ContractColumn[]) => ({ ...input, columns });
   const isTyped = hasDatabaseTypes(input, capturedBy);
   const gone: string[] = [];
   const changed: string[] = [];
   const remapped: string[] = [];
   const told: ContractColumn[] = [];
   const untold: ContractColumn[] = [];
   for (const want of input.columns) {
      const relation = isTyped
         ? relationNow(want, catalog, dialect)
         : undefined;
      const listed = columnNamed(catalog ?? [], want.name);
      const read = columnNamed(malloy ?? [], want.name);
      if (relation === "same") continue;
      if (relation === "remapped") remapped.push(want.name);
      else if (relation === "changed") changed.push(want.name);
      else if (catalog && !listed) {
         gone.push(want.name);
      } else if (read && relation !== undefined && !isKindAlone(read)) {
         told.push(want);
      } else {
         const stand = describedStand(
            { ...want, nativeType: malloysText(input, want) },
            listed?.nativeType,
            read,
         );
         if (stand === "changed") changed.push(want.name);
         else if (stand === "compare") told.push(want);
         else if (stand === "untold") untold.push(want);
      }
   }
   const all: Differences[] = [{ ...NONE, gone, changed, remapped }];
   if (told.length > 0) {
      const now = { catalog, malloy };
      all.push(differences(only(told), now, dialect, capturedBy) ?? NONE);
   }
   const known = untold.filter((c) =>
      columnNamed(before?.malloy ?? [], c.name),
   );
   if (before && known.length > 0) {
      const then = { catalog: before.catalog, malloy: before.malloy };
      all.push(describedDifferences(only(known), then, dialect, capturedBy));
   }
   return {
      gone: all.flatMap((d) => d.gone),
      changed: all.flatMap((d) => d.changed),
      widened: all.flatMap((d) => d.widened),
      narrowed: all.flatMap((d) => d.narrowed ?? []),
      remapped: all.flatMap((d) => d.remapped ?? []),
   };
}

/** `input` without the columns that it has no type of the database's for: what was found before may be older than they are. */
const asTyped = (input: InputContract): InputContract => ({
   ...input,
   columns: input.columns.filter((c) => c.nativeType !== undefined),
});

/** Undefined where what is compared was not read. */
function differences(
   input: InputContract,
   seen: Columns,
   dialect: string,
   capturedBy: ContractRelease | undefined,
): Differences | undefined {
   const { catalog } = seen;
   const needed = neededColumns(input, capturedBy);
   const isTold = needed.every((c) => isToldByCatalog(c, catalog, dialect));
   const fields = fieldsNow(seen, dialect);
   if (!fields || (!seen.malloy && !isTold)) {
      // A type that is surely another needs no word of Malloy's.
      const changed = surelyChanged(needed, catalog, dialect);
      if (!isTold && changed.length === 0) return undefined;
      const remapped = needed
         .filter((c) => relationNow(c, catalog, dialect) === "remapped")
         .map(({ name }) => name);
      return { ...NONE, changed, remapped };
   }
   if (input.origin === "declared") {
      const { live } = alignDuckdbTypes(
         input,
         { schema: { dialect, fields } },
         capturedBy,
      );
      const imprecise = checkDeclaredPrecision(
         input,
         {
            schema: live.schema,
            nativeTypes: new Map(
               (catalog ?? []).map((c) => [c.name, c.nativeType]),
            ),
         },
         [""],
      ).flatMap((f) => (f.detail?.tableColumns ?? []) as string[]);
      return {
         ...declaredDifferences(input, live.schema.fields),
         imprecise,
      };
   }
   const byDatabase =
      hasDatabaseTypes(input, capturedBy) &&
      // A login that may not have a text described still has Malloy's words.
      (input.kind === "table" || !!catalog);
   const isOld = isBefore031(capturedBy);
   const columns = isOld
      ? input.columns
      : input.columns.map((want) =>
           byDatabase && want.nativeType !== undefined
              ? want
              : inMalloysWords(input, want),
        );
   // A column with only Malloy's word is compared with Malloy's word.
   const native = (catalog ?? []).filter(
      ({ name }) =>
         byDatabase &&
         (isOld || columnNamed(input.columns, name)?.nativeType !== undefined),
   );
   const found = checkInferred(
      { ...input, columns },
      {
         schema: { dialect, fields },
         nativeTypes: new Map(native.map((c) => [c.name, c.nativeType])),
      },
      [""],
      [],
      capturedBy,
   );
   const named = (code: string) =>
      found
         .filter((f) => f.code === code)
         .flatMap((f) => f.detail?.tableColumns ?? []) as string[];
   return {
      gone: named("load-type-field-missing"),
      changed: named("load-type-field-mismatch"),
      widened: named("load-type-field-widened"),
      narrowed: named("load-type-field-narrowed"),
      remapped: named("load-type-field-remapped"),
   };
}

/** Whether a `.sql()` text's columns are compared by the database's own types, as a table's are. */
const SQL_BY_DATABASE_TYPES: boolean = true;

/** A contract from before 0.31.0 has only Malloy's words of a `.sql()` text. */
const hasDatabaseTypes = (
   { kind }: InputContract,
   capturedBy: ContractRelease | undefined,
): boolean =>
   kind === "table" || (SQL_BY_DATABASE_TYPES && !isBefore031(capturedBy));

/** `want` with no type but Malloy's, and Malloy's word for one that it cannot name. */
function inMalloysWords(
   { schema }: InputContract,
   want: ContractColumn,
): ContractColumn {
   const { fields } = (schema ?? {}) as { fields?: unknown };
   const { nativeType: _, ...bare } = want;
   const field = contractField(fields, bare) as Parameters<
      typeof contractColumnOf
   >[0];
   return { ...bare, ...contractColumnOf(field), name: want.name };
}

/** Each column as Malloy reads it now, as far as that was read. */
function fieldsNow(
   { catalog, malloy }: Columns,
   dialect: string,
): Field[] | undefined {
   const read = malloy?.map(
      ({ numberKind, ...field }): Field => ({
         ...field,
         ...(numberKind ? { numberType: numberKind } : {}),
      }),
   );
   if (dialect !== "duckdb" || !catalog) return read;
   // A describe there says all that Malloy reads.
   return [
      ...duckdbFields(catalog),
      ...(read ?? []).filter((f) => !columnNamed(catalog, String(f.name))),
   ];
}

/** A contract's column as a check looks for it. */
export interface NeededColumn {
   name: string;
   /**
    * Its type in the contract, where the type in the catalog may tell how it
    * stands. Without one, Malloy's read is made too.
    */
   nativeType?: string;
}

export const neededColumns = (
   input: InputContract,
   capturedBy: ContractRelease | undefined,
): NeededColumn[] => {
   const { dialect } = (input.schema ?? {}) as { dialect?: string };
   const isTyped =
      input.origin === "inferred" &&
      !isBefore031(capturedBy) &&
      hasDatabaseTypes(input, capturedBy);
   return input.columns.map((want) =>
      isTyped && saysAll(want, dialect)
         ? { name: want.name, nativeType: want.nativeType }
         : { name: want.name },
   );
};

/**
 * The dialects whose catalog gives a type with all its parameters, and a
 * list's or a record's members with it; but on Snowflake, where the type alone
 * counts ({@link isSampledType}).
 */
const WHOLE_TYPES: ReadonlySet<string> = new Set([
   "duckdb",
   "postgres",
   "snowflake",
   "standardsql",
   "trino",
   "presto",
]);

const saysAll = (
   { type, nativeType }: ContractColumn,
   dialect: string | undefined,
): boolean =>
   nativeType !== undefined &&
   dialect !== undefined &&
   WHOLE_TYPES.has(dialect) &&
   ((type !== "record" && type !== "array") ||
      isSampledType(nativeType, dialect) ||
      spellsMembers(nativeType));

type Listed =
   | readonly { name: string; nativeType?: string }[]
   | null
   | undefined;

/** Whether what the catalog lists tells how `want` stands, with no read by Malloy. */
export function isToldByCatalog(
   want: NeededColumn,
   catalog: Listed,
   dialect: string,
): boolean {
   if (dialect === "duckdb") return !!columnNamed(catalog ?? [], want.name);
   const relation = relationNow(want, catalog, dialect);
   // A wider or narrower type may be of another kind, which Malloy's read tells.
   return (
      relation === "same" || relation === "remapped" || relation === "changed"
   );
}

/** How `want`'s type relates to the listed one; undefined where one of them is not known. */
function relationNow(
   { name, nativeType }: NeededColumn,
   catalog: Listed,
   dialect: string,
): ReturnType<typeof nativeRelation> | undefined {
   const listed = columnNamed(catalog ?? [], name)?.nativeType;
   return nativeType === undefined || listed === undefined
      ? undefined
      : nativeRelation(nativeType, listed, dialect);
}

/** What a compile says of a declared type, by the names as they are. */
function declaredDifferences(
   { columns, schema }: InputContract,
   fields: readonly Field[],
): Differences {
   const declared = ((schema ?? {}) as { fields?: Field[] }).fields;
   const gone: string[] = [];
   const changed: string[] = [];
   for (const { name, type } of columns) {
      const now = fields.find((f) => f.name === name);
      const want = declared?.find((f) => f.name === name) ?? { type };
      if (!now) gone.push(name);
      else if (!isAsDeclared(want, now)) changed.push(name);
   }
   return { gone, changed, widened: [] };
}

/** Whether a compile takes a column `now` for the declared `want`: Malloy's `TD.eq`, which it does not export. */
function isAsDeclared(want: Field, now: Field): boolean {
   if (want.type !== now.type) return false;
   if (want.type === "sql native") {
      return want.rawType === undefined || want.rawType === now.rawType;
   }
   if (want.type === "array" && want.elementTypeDef) {
      const element = want.elementTypeDef as Field;
      const elementNow = (now.elementTypeDef ?? {}) as Field;
      if (element.type !== "record_element") {
         return isAsDeclared(element, elementNow);
      }
      if (elementNow.type !== "record_element") return false;
   }
   const members = (want.fields ?? []) as Field[];
   const membersNow = (now.fields ?? []) as Field[];
   return (
      members.length === 0 ||
      (members.length === membersNow.length &&
         members.every((m) => {
            const same = membersNow.find((n) => n.name === m.name);
            return same !== undefined && isAsDeclared(m, same);
         }))
   );
}

const broken = (finding: Finding): Verdict => ({ state: "broken", finding });

const typeText = (want: ContractColumn): string =>
   want.nativeType ?? want.nativeText ?? malloyText(want);

const malloyText = ({ numberKind, type }: MalloyType): string =>
   numberKind ?? type;

/** The type of `want`'s column now, for people. */
function foundText(want: ContractColumn, { catalog, malloy }: Columns): string {
   const listed = columnNamed(catalog ?? [], want.name)?.nativeType;
   if (listed !== undefined && listed !== want.nativeType) return listed;
   const read = columnNamed(malloy ?? [], want.name);
   const text = read ? malloyText(read) : typeText(want);
   return text === typeText(want) || text === malloyText(want)
      ? `another ${text}`
      : text;
}

/** A development build (`0.0.0-dev`) is this release. */
function isBefore031(by: ContractRelease | undefined): boolean {
   if (!by) return true;
   const [major, minor] = by.publisher.split(".").map(Number);
   return major === 0 && minor > 0 && minor < 31;
}
