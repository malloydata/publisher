// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A materialized table's column contract (`ManifestEntry.contract`): what
 * its build recorded about each column, read back at bind and by every
 * downstream build instead of being probed again.
 *
 * The rules a reader follows, the same on every replica and every release:
 *
 * - An entry with no contract, an empty one, or one with no `v` HAS NO
 *   contract ({@link parseContract} answers undefined): its table is never
 *   served from, and the next build rebuilds it in full
 *   (`contract_missing`). Nor is one that lists no column (its capture
 *   read nothing): {@link servableContract}.
 * - A column the contract does not list is unknown: compared `none`, its
 *   gate not exact.
 * - Keys a reader does not know are ignored at every level; an unknown
 *   `compare` reads as `none`.
 * - A string column's `compareFrom` says how its `compare` was obtained
 *   ({@link CompareFrom}).
 *
 * The contract is stored by a host as text and echoed back unparsed, so it
 * is read here from `unknown`, never trusted to be well-formed.
 *
 * Pure.
 */

import {
   BINARY_COLLATION,
   canonicalCollation,
   collationOf,
   type TableCollations,
} from "./collation";
import { columnNamed, diffColumns, namesOf } from "./column_diff";
import {
   capabilitiesOf,
   readsCollationsPerDataset,
   STORAGE_DIALECT,
} from "./dialect";
import { integerReadAsFloat, losslessWidening } from "./lossless_widening";
import { releaseSpelling, withLimits } from "./native_synonyms";
import { spelledNative } from "./native_type";
import {
   parseRealColumns,
   type RealColumns,
   TEXT_IS_PROVED,
   isTextUnproved,
} from "./real_tables";

/** The contract shape this release writes and reads. */
const CONTRACT_VERSION = 1;

/**
 * How a stored read of a column may stand in for live: `exact` (equality,
 * grouping, filters and ordering match), `equality` (equality, grouping,
 * equality filters and joins match; ordering and ranges may not), `none`.
 */
type ContractCompare = "exact" | "equality" | "none";

/**
 * How a string column's `compare` was obtained: `read`, the verdict a
 * rebuild records again unchanged (the catalog answered, or nothing a read
 * returns can change it: a `COLLATE` in the build's SQL, a dialect whose
 * collations are not read, a stored collation that is not binary); or
 * `unread`, the fail-closed `none` recorded because a catalog read failed,
 * was refused or saw too little, which a rebuild may read.
 */
type CompareFrom = "read" | "unread";

/** A Postgres identity whose `collisdeterministic` is false (`PG_COLLATION_IDENTITY`). */
const NONDETERMINISTIC_IDENTITY = /^\w+:coll\|[^|]*\|false\|/;

/** Postgres's `citext`, wherever it is installed, and its unpadded `bpchar`. */
const MERGING_POSTGRES_TYPE = /^((.*\.)?citext|bpchar)$/i;

/** Postgres types Malloy reads as strings that have no collation and one spelling per value. */
const EXACT_POSTGRES_TYPE = /^(bytea|inet|oid|xid|regtype|"char")$/i;

/**
 * Whether a Postgres or BigQuery table holds a string column that reads
 * different spellings as equal, so that a `GROUP BY` keeps one of them: a
 * Postgres collation that is not deterministic, any BigQuery collation, a
 * Postgres type that does so itself, or a string its build recorded no
 * collation for (a column of a Postgres domain over text).
 */
export function mergesSpellings({ dialect, columns }: ColumnContract): boolean {
   const scope = capabilitiesOf(dialect).stringCollation;
   const postgres = scope === "column";
   if (!postgres && scope !== "dataset") return false;
   return columns.some(({ nativeType, collation, compare, declaredType }) => {
      if (collation !== null) {
         return postgres
            ? NONDETERMINISTIC_IDENTITY.test(collation)
            : collation !== BINARY_COLLATION;
      }
      if (!postgres) return compare === "none";
      if (MERGING_POSTGRES_TYPE.test(nativeType)) return true;
      const string = compare === "none" || declaredType === "string";
      return string && !EXACT_POSTGRES_TYPE.test(nativeType);
   });
}

/**
 * What the builds of `contracts` recorded of real columns, for `areReal`. A build of a
 * release before this record recorded nothing: then the database's word of today stands,
 * unless the table's text may compare in another way than what it was built from.
 */
export function recordedRealColumns(
   contracts: Iterable<ColumnContract>,
): (Record<string, RealColumns> | "unknown")[] {
   return [...contracts].flatMap<Record<string, RealColumns> | "unknown">(
      (contract) => {
         if (contract.realColumns) return [contract.realColumns];
         const { dialect } = contract;
         const isUnknown = isTextUnproved(dialect)
            ? TEXT_IS_PROVED
            : readsCollationsPerDataset(dialect) && mergesSpellings(contract);
         return isUnknown ? ["unknown"] : [];
      },
   );
}

/** One column a build recorded. */
type ContractColumn = {
   name: string;
   /** Its type as the holding engine's catalog names it. */
   nativeType: string;
   /** The stored column's normalised collation identity; null: not a string. */
   collation: string | null;
   compare: ContractCompare;
   /** A string column: how `compare` was obtained. Absent before it was recorded. */
   compareFrom?: CompareFrom;
   /**
    * With `compareFrom: unread` on a table stacked on stored tables: the
    * upstreams (`sourceEntityId`) whose unread verdicts it inherited, and
    * theirs, which must be rebuilt before it reads otherwise.
    */
   unreadUpstreams?: string[];
   /** Whether a row-level gate over it reads the same rows as live (R-10). */
   gateExact: boolean;
   /**
    * The Malloy type the build source declared for it when it was built: a
    * later bind whose source declares another type finds the table's values
    * read as a type they no longer are (`declared_moved`).
    */
   declaredType?: string;
};

/**
 * One key check a build ran over its table (`ColumnContract.keys`), or one
 * it was asked for and could not run (`unverified`, with `unique: false`):
 * recorded so a later run knows the key was the one the table was built
 * under, and still never read as passed. `rebuiltToVerify` marks an
 * `unverified` check of a table that was itself rebuilt to run it (the
 * table before it recorded the check `unverified` too): a standalone run
 * rebuilds a pair table once for a leaf check that could not run, and not
 * again for this table.
 */
export type ContractKeyCheck = {
   unique: boolean;
   level?: string;
   unverified?: true;
   rebuiltToVerify?: true;
};

/**
 * What a key check in `ColumnContract.keys` checked: a pair table's leaf
 * key (`leaf`), a rollup's own key, its one grain dimension (`rollup`), the
 * primary key of a query source that reads a rollup through a join_many on
 * it (`parent`), the key of a join_one a rollup's grain reads, over the
 * joined source (`grain_join`).
 */
type ContractKeyLevel = "leaf" | "rollup" | "parent" | "grain_join";

/**
 * The name a key check is recorded under in `ColumnContract.keys`:
 * `<level>:<subject>.<keyColumn>`, or `<level>:<keyColumn>` with no subject.
 * The subject is the join path to a pair leaf (`leaf:items.options.option_id`)
 * the package-relative sourceID of a checked source
 * (`parent:orders@models/orders.malloy.id`), and the join's name on a
 * rollup's base for a grain join (`grain_join:account.account_id`); a
 * rollup's own key has none
 * (`rollup:category`). A reader builds the name it needs and looks it up,
 * never parsing one, so a subject may hold dots.
 */
export function contractKeyName(
   level: ContractKeyLevel,
   subject: string,
   keyColumn: string,
): string {
   return `${level}:${subject ? `${subject}.` : ""}${keyColumn}`;
}

/**
 * A key check's name without its level, when it is recorded at `level`
 * (`leaf:items.item_id` → `items.item_id`), else undefined: how a reader
 * shows a check as the model names it, or reads a rollup's own key column.
 */
function contractKeyWithoutLevel(
   name: string,
   level: ContractKeyLevel,
): string | undefined {
   const prefix = `${level}:`;
   return name.startsWith(prefix) ? name.slice(prefix.length) : undefined;
}

/** A source a bind may find a key check recorded for, as the current model declares it. */
export interface KeyedSource {
   sourceID: string;
   /** Its sourceID with its file made relative to the package. */
   relativeID: string;
   primaryKey: string;
}

/**
 * The key checks `contract` records, in the shape a bind gives a table
 * (`KeyUniqueness`): its own key check (`rollup:`), the checks of `sources`
 * it holds under their current primary key (`parent:`, by sourceID), and the check of each pair leaf `leaves` names (`leaf:` under
 * its join path, by the leaf's sourceID), also under the leaf's current
 * primary key, and each grain join check (`grain_join:`, by its name less the
 * level, `account.account_id`). A check of another key, or of a source the
 * model no longer declares, is not one; one that could not run
 * (`unverified`) reads as not passed. Undefined when it records none.
 */
export function keyUniquenessOfContract(
   contract: unknown,
   sources: readonly KeyedSource[],
   leaves: readonly { joinPath: string; sourceID: string }[] = [],
):
   | {
        keyColumn?: string;
        unique?: boolean;
        parentKeys?: Record<string, boolean>;
        parentKeyColumns?: Record<string, string>;
        grainJoinKeys?: Record<string, boolean>;
     }
   | undefined {
   const keys = parseContract(contract)?.keys;
   if (!keys) return undefined;
   const own = Object.entries(keys).find(
      ([name, check]) =>
         check.level === "rollup" &&
         contractKeyWithoutLevel(name, "rollup") !== undefined,
   );
   const parentKeys: Record<string, boolean> = {};
   const parentKeyColumns: Record<string, string> = {};
   const read = (
      level: ContractKeyLevel,
      subject: string,
      source: KeyedSource,
   ) => {
      const check = keys[contractKeyName(level, subject, source.primaryKey)];
      if (check?.level !== level) return;
      // Every check of a source must pass: one checked twice is unique only if both say so.
      parentKeys[source.sourceID] =
         (parentKeys[source.sourceID] ?? true) && passed(check);
      parentKeyColumns[source.sourceID] = source.primaryKey;
   };
   for (const s of sources) read("parent", s.relativeID, s);
   const bySourceID = new Map(sources.map((s) => [s.sourceID, s]));
   for (const leaf of leaves) {
      const source = bySourceID.get(leaf.sourceID);
      if (source) read("leaf", leaf.joinPath, source);
   }
   const grainJoinKeys: Record<string, boolean> = {};
   for (const [name, check] of Object.entries(keys)) {
      const joinKey = contractKeyWithoutLevel(name, "grain_join");
      if (joinKey !== undefined && check.level === "grain_join") {
         grainJoinKeys[joinKey] = passed(check);
      }
   }
   const anyParent = Object.keys(parentKeys).length > 0;
   const anyGrainJoin = Object.keys(grainJoinKeys).length > 0;
   if (!own && !anyParent && !anyGrainJoin) return undefined;
   return {
      ...(anyGrainJoin ? { grainJoinKeys } : {}),
      ...(own
         ? {
              keyColumn: contractKeyWithoutLevel(own[0], "rollup")!,
              unique: passed(own[1]),
           }
         : {}),
      ...(anyParent ? { parentKeys, parentKeyColumns } : {}),
   };
}

/** Whether `check` ran and found its key unique and never NULL. */
function passed(check: ContractKeyCheck): boolean {
   return check.unique && check.unverified !== true;
}

/**
 * `raw` (a contract as a host or the store holds it) without the key checks
 * that passed, everything else as it was: so a bind finds no verdict in it
 * that would serve. A check that found its key repeated, or could not run,
 * stays, so what it declined still declines. `raw` itself when it records no
 * passed check, or is not a contract.
 */
export function contractWithoutPassedKeys(raw: unknown): unknown {
   let value = raw;
   if (typeof value === "string") {
      try {
         value = JSON.parse(value);
      } catch {
         return raw;
      }
   }
   if (!isRecord(value) || !isRecord(value.keys)) return raw;
   const all = Object.entries(value.keys);
   const kept = all.filter(
      ([, check]) =>
         !(
            isRecord(check) &&
            check.unique === true &&
            check.unverified !== true
         ),
   );
   if (kept.length === all.length) return raw;
   const { keys: _dropped, ...rest } = value;
   return kept.length > 0 ? { ...rest, keys: Object.fromEntries(kept) } : rest;
}

/** A table's contract, as {@link parseContract} reads it. */
export type ColumnContract = {
   v: number;
   producer?: string;
   dialect: string;
   defaultCollation?: string;
   columns: ContractColumn[];
   keys?: Record<string, ContractKeyCheck>;
   /**
    * By the name of each table its build read, the columns that were real both before
    * and after (`real_tables.ts`). Absent: an older build, or one that did not look.
    */
   realColumns?: Record<string, RealColumns>;
};

const COMPARES: ReadonlySet<string> = new Set(["exact", "equality", "none"]);

function isRecord(v: unknown): v is Record<string, unknown> {
   return typeof v === "object" && v !== null && !Array.isArray(v);
}

/**
 * The contract `raw` holds, or undefined when it holds none: absent, not an
 * object (a host's text that does not parse as JSON included), empty, or
 * without a numeric `v`. A column without a name or a native type is
 * dropped (it is then unknown, as an unlisted column is); an unknown
 * `compare` reads as `none`; a non-boolean `gateExact` as false.
 */
export function parseContract(raw: unknown): ColumnContract | undefined {
   let value = raw;
   if (typeof value === "string") {
      try {
         value = JSON.parse(value);
      } catch {
         return undefined;
      }
   }
   if (!isRecord(value) || typeof value.v !== "number") return undefined;
   const columns: ContractColumn[] = [];
   for (const c of Array.isArray(value.columns) ? value.columns : []) {
      if (!isRecord(c)) continue;
      if (typeof c.name !== "string" || c.name === "") continue;
      if (typeof c.nativeType !== "string" || c.nativeType === "") continue;
      columns.push({
         name: c.name,
         nativeType: c.nativeType,
         collation:
            typeof c.collation === "string"
               ? canonicalCollation(c.collation)
               : null,
         compare:
            typeof c.compare === "string" && COMPARES.has(c.compare)
               ? (c.compare as ContractCompare)
               : "none",
         gateExact: c.gateExact === true,
         ...(typeof c.declaredType === "string" && c.declaredType !== ""
            ? { declaredType: c.declaredType }
            : {}),
         ...parsedCompareFrom(c),
      });
   }
   const keys: Record<string, ContractKeyCheck> = {};
   if (isRecord(value.keys)) {
      for (const [column, check] of Object.entries(value.keys)) {
         if (!isRecord(check) || typeof check.unique !== "boolean") continue;
         keys[column] = {
            unique: check.unique,
            ...(typeof check.level === "string" ? { level: check.level } : {}),
            ...(check.unverified === true ? { unverified: true } : {}),
            ...(check.unverified === true && check.rebuiltToVerify === true
               ? { rebuiltToVerify: true }
               : {}),
         };
      }
   }
   const realColumns = parseRealColumns(value.realColumns);
   return {
      v: value.v,
      ...(typeof value.producer === "string"
         ? { producer: value.producer }
         : {}),
      dialect: typeof value.dialect === "string" ? value.dialect : "",
      ...(typeof value.defaultCollation === "string"
         ? { defaultCollation: value.defaultCollation }
         : {}),
      columns,
      ...(Object.keys(keys).length > 0 ? { keys } : {}),
      ...(realColumns ? { realColumns } : {}),
   };
}

/** A column's `compareFrom` and `unreadUpstreams`, as {@link parseContract} reads them. */
function parsedCompareFrom(
   c: Record<string, unknown>,
): Pick<ContractColumn, "compareFrom" | "unreadUpstreams"> {
   if (c.compareFrom === "read") return { compareFrom: "read" };
   if (c.compareFrom !== "unread") return {};
   const upstreams = Array.isArray(c.unreadUpstreams)
      ? c.unreadUpstreams.filter(
           (u): u is string => typeof u === "string" && u !== "",
        )
      : [];
   return {
      compareFrom: "unread",
      ...(upstreams.length > 0 ? { unreadUpstreams: upstreams } : {}),
   };
}

/**
 * Whether Publisher reads how a source on `dialect` compares its strings
 * live, so a contract's `none` for one may be a failed read's fallback;
 * undefined for a dialect it does not know.
 */
export function dialectReadsCollations(dialect: unknown): boolean | undefined {
   if (typeof dialect !== "string" || dialect === "") return undefined;
   const collation = capabilitiesOf(dialect).stringCollation;
   return (
      collation === "instance" ||
      collation === "column" ||
      collation === "dataset"
   );
}

/**
 * The contract a bound table may be served under: {@link parseContract}'s,
 * when it lists at least one column. A contract that lists none (its
 * capture read nothing) proves nothing about any column, so its table is
 * `contract_missing` as one with no contract is.
 */
export function servableContract(raw: unknown): ColumnContract | undefined {
   const contract = parseContract(raw);
   return contract && contract.columns.length > 0 ? contract : undefined;
}

/** A DuckDB GEOMETRY's CRS parameter: `GEOMETRY('OGC:CRS84')`, any case and spacing. */
const DUCKDB_GEOMETRY_CRS = /\bGEOMETRY\s*\(\s*'(?:[^']|'')*'\s*\)/gi;

/**
 * A native type as the engine holding it keeps it once its table is
 * committed. On DuckDB (every `storage=` destination), a GEOMETRY with a
 * coordinate reference system reads `GEOMETRY('OGC:CRS84')` inside the
 * transaction that wrote it (where a build's capture reads it), but
 * DuckLake's catalog stores `geometry` with no CRS, so every `DESCRIBE` after
 * the commit, a bind's included, reads `GEOMETRY`: the CRS is dropped here.
 *
 * Folding it never lets a table serve another answer: the values are the
 * same (the CRS is type metadata only, not part of the stored WKB), and no
 * stored query reads a GEOMETRY column at all, since Malloy types it as
 * `sql native`, which no stored table's declaration carries
 * (`storedMalloyType`), so a query reading one answers live. Only `ST_CRS`
 * and a cast between two CRSs would tell them apart. Any other type, and
 * every type on any other dialect, is itself.
 */
function committedNativeType(
   nativeType: string,
   dialect: string | undefined,
): string {
   return dialect === STORAGE_DIALECT
      ? nativeType.replace(DUCKDB_GEOMETRY_CRS, "GEOMETRY")
      : nativeType;
}

/**
 * A native type spelled one way whatever its case and spacing, as committed
 * on `dialect` ({@link committedNativeType}): what every comparison of a
 * recorded type with one read now compares.
 */
export function spelledType(
   nativeType: string,
   dialect: string | undefined,
): string {
   return spelledNative(committedNativeType(nativeType, dialect));
}

/** Whether the key check named `key` ({@link contractKeyName}) is recorded as passed. */
export function keyCheckPassed(
   contract: ColumnContract | undefined,
   key: string,
): boolean {
   const check = contract?.keys?.[key];
   return check !== undefined && passed(check);
}

/** Whether the key check named `key` ran and found the key repeated or NULL. */
function keyCheckFailed(
   contract: Pick<ColumnContract, "keys"> | undefined,
   key: string,
): boolean {
   const check = contract?.keys?.[key];
   return check?.unique === false && check.unverified !== true;
}

/**
 * What a pair table's contract says of the leaf key checks `leafKeys` a build
 * over the table relies on, when any did not pass: the keys found held more
 * than once or NULL, else those it records no result for (or a check that
 * could not run), named as the model
 * names the path (`items.item_id`). Undefined when every one passed.
 */
export function pairLeafCheckFailure(
   contract: ColumnContract | undefined,
   leafKeys: readonly string[],
): string | undefined {
   const failed = leafKeys.filter((k) => keyCheckFailed(contract, k));
   // Not recorded, or recorded as a check that could not run.
   const unrecorded = leafKeys.filter(
      (k) => !keyCheckPassed(contract, k) && !keyCheckFailed(contract, k),
   );
   if (failed.length === 0 && unrecorded.length === 0) return undefined;
   const named = (ks: string[]) =>
      ks.map((k) => `'${contractKeyWithoutLevel(k, "leaf") ?? k}'`).join(", ");
   return failed.length > 0
      ? `found the key ${named(failed)} held more than once or NULL`
      : `recorded no result for the key ${named(unrecorded)}`;
}

/** The stored side of a table a build just wrote, as the bind reads it. */
interface StoredTableFacts {
   /** The holding engine's dialect. */
   dialect: string;
   columns: readonly {
      name: string;
      nativeType: string;
      /** Malloy reads it as a string. */
      isString: boolean;
      /** A DuckLake 128-bit integer its Parquet files hold as a DOUBLE. */
      storedAsDouble?: boolean;
   }[];
   /** Its columns' collations; undefined when the holding engine's were not read. */
   collations?: TableCollations;
   defaultCollation?: string;
}

/**
 * The contract a build records for a database table it wrote, from the
 * table as its holding engine reads it now ({@link StoredTableFacts}, the
 * read a bind makes, so a table straight out of a build always passes its
 * own check).
 *
 * A string column's `compare` is `none` when its stored collation is unread,
 * else `exact`: live reads the same engine, and the build's `CREATE TABLE
 * AS` keeps each column's collation. `gateExact` holds for every column but
 * a DuckLake double.
 */
export function deriveContract(args: {
   stored: StoredTableFacts;
   keys?: Record<string, ContractKeyCheck>;
   producer?: string;
   /** The Malloy type the build source declares for each column, by name. */
   declared?: readonly { name: string; type: string }[];
   realColumns?: Record<string, RealColumns>;
}): ColumnContract {
   const { stored } = args;
   const columns = stored.columns.map((c): ContractColumn => {
      const declaredType = args.declared
         ? columnNamed(args.declared, c.name)?.type
         : undefined;
      const collation =
         c.isString && stored.collations
            ? collationOf(stored.collations, c.name)
            : null;
      return {
         name: c.name,
         nativeType: committedNativeType(c.nativeType, stored.dialect),
         collation,
         compare: c.isString && collation === null ? "none" : "exact",
         ...(c.isString ? { compareFrom: "read" as const } : {}),
         gateExact: c.storedAsDouble !== true,
         ...(declaredType ? { declaredType } : {}),
      };
   });
   return {
      v: CONTRACT_VERSION,
      ...(args.producer ? { producer: args.producer } : {}),
      dialect: stored.dialect,
      ...(stored.defaultCollation
         ? { defaultCollation: stored.defaultCollation }
         : {}),
      columns,
      ...(args.keys && Object.keys(args.keys).length > 0
         ? { keys: args.keys }
         : {}),
      ...(args.realColumns ? { realColumns: args.realColumns } : {}),
   };
}

/**
 * Why a stored table no longer matches its contract: `declared_moved` is a
 * `.sql()` or substituted table whose source now declares another type.
 */
export const INCOMPATIBLE_CODES = [
   "column_gone",
   "column_retyped",
   "collation_changed",
   "declared_moved",
] as const;
export type IncompatibleCode = (typeof INCOMPATIBLE_CODES)[number];

/** A table as a bind reads it now (`ObservedColumns`, with its collations). */
interface ObservedTable {
   columns: readonly { name: string; nativeType?: string; type?: string }[];
   /**
    * Its collations, and (DuckDB) the reading session's default collation;
    * undefined when its engine's are not read.
    */
   collations?: TableCollations;
}

/** What {@link compatible} found. */
type Compatibility =
   | {
        ok: true;
        /**
         * The columns read now as a lossless widening of the type recorded
         * (`load-type-field-widened`): the table holds as built.
         */
        widened?: string[];
        /**
         * Those read now as a type that holds less, which is answered as a
         * wider one is (`load-type-field-narrowed`).
         */
        narrowed?: string[];
     }
   | { ok: false; code: IncompatibleCode; columns: string[] };

/**
 * Whether a stored table, as a bind reads it now, still matches the contract
 * its build recorded: the one comparator every drift trigger asks. A column
 * the contract records that is gone, holds a native type that neither spells
 * the recorded one nor losslessly widens it ({@link holdsAsRecorded}), or,
 * on an engine whose collations are read, another collation (case aside
 * where the dialect's names ignore it), is incompatible; a column the table gained is not. So is a
 * destination whose session default collation is not the one the build
 * recorded (`defaultCollation`), which every string column declared with no
 * collation of its own compares under. The first of gone, retyped and
 * collation reports, naming every such column.
 *
 * Never asked of a table whose read failed: that table is unread, on its own
 * path, and never incompatible.
 */
export function compatible(
   contract: ColumnContract,
   observed: ObservedTable,
): Compatibility {
   const diff = diffColumns(
      contract.columns,
      observed.columns,
      (
         c,
         now,
      ):
         | "column_retyped"
         | "collation_changed"
         | "widened"
         | "narrowed"
         | undefined => {
         const type = now.nativeType ?? now.type;
         if (
            type === undefined ||
            !holdsAsRecorded(c.nativeType, type, contract.dialect)
         ) {
            return "column_retyped";
         }
         if (
            c.collation !== null &&
            observed.collations !== undefined &&
            !sameCollation(
               collationOf(observed.collations, now.name),
               c.collation,
               contract.dialect,
            )
         ) {
            return "collation_changed";
         }
         // Read only when the table is compatible, so no column judged
         // recollated is ever left out of it.
         if (!widens(c.nativeType, type, contract.dialect)) return undefined;
         const [from, to] = [c.nativeType, type].map((t) =>
            withLimits(releaseSpelling(t, contract.dialect), contract.dialect),
         );
         return losslessWidening(from, to) ? "widened" : "narrowed";
      },
   );
   for (const [kind, code] of [
      ["gone", "column_gone"],
      ["column_retyped", "column_retyped"],
      ["collation_changed", "collation_changed"],
   ] as const) {
      const columns = namesOf(diff, kind);
      if (columns.length > 0) return { ok: false, code, columns };
   }
   const defaultNow = observed.collations?.defaultCollation;
   if (
      contract.defaultCollation !== undefined &&
      defaultNow !== undefined &&
      defaultNow !== contract.defaultCollation
   ) {
      // Only a string column with no collation of its own (recorded binary)
      // compares under the default: a table with none is not changed by it.
      const underDefault = contract.columns
         .filter((c) => c.collation === BINARY_COLLATION)
         .map((c) => c.name);
      if (underDefault.length > 0) {
         return { ok: false, code: "collation_changed", columns: underDefault };
      }
   }
   const widened = namesOf(diff, "widened");
   const narrowed = namesOf(diff, "narrowed");
   return {
      ok: true,
      ...(widened.length > 0 ? { widened } : {}),
      ...(narrowed.length > 0 ? { narrowed } : {}),
   };
}

/**
 * Whether a column recorded as `recorded` and read now as `now` still holds
 * every value it was built with, by the rule an input's check uses
 * (`nativeChange`): the same type whatever its spelling (case, spacing, a
 * synonym such as `INT4` for `INTEGER`), or a lossless widening of it other
 * than an integer read as a float. A reader that spells a type another way
 * never withdraws the table.
 */
function holdsAsRecorded(
   recorded: string,
   now: string,
   dialect: string | undefined,
): boolean {
   if (sameType(recorded, now, dialect)) return true;
   const from = committedNativeType(recorded, dialect);
   const to = committedNativeType(now, dialect);
   // An integer read now as a float holds each value, but not a sum past
   // 2^53: a served aggregate could differ from live's, so it is retyped.
   return losslessWidening(from, to) && !integerReadAsFloat(from, to);
}

/**
 * Whether `recorded` and `now` are one type spelled two ways: as written
 * (case, spacing), or as another release spells it (`releaseSpelling`, the
 * synonyms an input's check folds: `TIMESTAMPTZ` and `TIMESTAMP WITH TIME
 * ZONE`, `BOOL` and `BOOLEAN`).
 */
function sameType(
   recorded: string,
   now: string,
   dialect: string | undefined,
): boolean {
   return (
      spelledType(now, dialect) === spelledType(recorded, dialect) ||
      releaseSpelling(now, dialect) === releaseSpelling(recorded, dialect)
   );
}

/**
 * Whether `now` is a wider type than `recorded`, not the same one spelled
 * another way: a lossless widening that does not widen back.
 */
function widens(
   recorded: string,
   now: string,
   dialect: string | undefined,
): boolean {
   if (sameType(recorded, now, dialect)) return false;
   const from = committedNativeType(recorded, dialect);
   const to = committedNativeType(now, dialect);
   return losslessWidening(from, to) && !losslessWidening(to, from);
}

/**
 * Two collations alike: on a dialect whose collation names are case
 * sensitive (Postgres, where `"en_US"` and `"en_us"` are two collations)
 * exactly, elsewhere but for case.
 */
function sameCollation(
   a: string | null,
   b: string | null,
   dialect: string | undefined,
): boolean {
   if (a === null || b === null) return a === b;
   return capabilitiesOf(dialect).caseSensitiveCollationNames
      ? a === b
      : a.toLowerCase() === b.toLowerCase();
}

/**
 * The columns whose build source now declares another Malloy type than the
 * one the contract recorded at build (`declaredType`): the table holds values
 * of the type it was built for, which a query would read as the type the
 * source declares now. Compares only columns the contract recorded a declared
 * type for, and that the declaration still names; a contract that recorded
 * none (an entry written by a stand-in build) is never judged here.
 */
export function declaredMoves(
   contract: ColumnContract,
   declared: readonly { name: string; type?: string }[],
): string[] {
   return contract.columns.flatMap((c) => {
      if (c.declaredType === undefined) return [];
      const now = columnNamed(declared, c.name)?.type;
      return now !== undefined && now !== "" && now !== c.declaredType
         ? [c.name]
         : [];
   });
}
