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
 *   gate not exact ({@link contractColumn}).
 * - Keys a reader does not know are ignored at every level; an unknown
 *   `compare` reads as `none`.
 * - A string column's `compareFrom` says how its `compare` was obtained
 *   ({@link CompareFrom}); a contract written before it was recorded is
 *   judged by its `producer` ({@link stringVerdictUnread}).
 *
 * The contract is stored by a host as text and echoed back unparsed, so it
 * is read here from `unknown`, never trusted to be well-formed.
 *
 * Pure.
 */

import { createHash } from "crypto";
import {
   BINARY_COLLATION,
   type Collation,
   canonicalCollation,
   collationOf,
   type TableCollations,
} from "./collation";
import { capabilitiesOf, STORAGE_DIALECT } from "./dialect";
import { gateColumnTypeExact } from "./gate_policy";
import type { Tier } from "./vocabulary";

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
 * joined source (`grain_join`), and a stored source's own primary key
 * (`stored`).
 */
type ContractKeyLevel = "leaf" | "rollup" | "parent" | "grain_join" | "stored";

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
 * it holds under their current primary key (`parent:` and `stored:`, by
 * sourceID), and the check of each pair leaf `leaves` names (`leaf:` under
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
   for (const s of sources) {
      read("parent", s.relativeID, s);
      read("stored", s.relativeID, s);
   }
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
   };
}

/**
 * Why {@link parseContract} reads no contract from `raw`, naming the check
 * it failed: absent, text that is not JSON, not an object, or without a
 * numeric `v` (naming what `v` is instead). Undefined when it reads one.
 */
export function contractDefect(raw: unknown): string | undefined {
   if (raw === undefined || raw === null) return "it is absent";
   let value = raw;
   if (typeof value === "string") {
      try {
         value = JSON.parse(value);
      } catch {
         return "it is text that does not parse as JSON";
      }
   }
   if (!isRecord(value)) {
      return `it is ${Array.isArray(value) ? "an array" : `a ${typeof value}`}, not an object`;
   }
   if (typeof value.v !== "number") {
      if (value.v === undefined) return "it has no version (`v`)";
      const what =
         value.v === null
            ? "null"
            : Array.isArray(value.v)
              ? "an array"
              : typeof value.v === "object"
                ? "an object"
                : `a ${typeof value.v}`;
      return `its version (\`v\`) is ${what}, not a number`;
   }
   return undefined;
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
 * The first release whose BigQuery catalog read served a dataset-scoped
 * account. A contract an older release recorded, before `compareFrom` was,
 * may hold a `none` that was only its failed read's fallback.
 */
const FIRST_RELEASE_READING_DATASET_CATALOGS = [0, 18, 5] as const;

/**
 * A semantic version (`1.2.3`, `v1.2.3-rc.1`, `V1.2.3+build`): its
 * `major.minor.patch` and whether it is a pre-release; undefined for
 * anything else, which no Publisher release writes.
 */
function releaseOf(
   version: string | undefined,
): { core: number[]; pre: boolean } | undefined {
   const m =
      /^[vV]?(0|[1-9]\d*)\.(0|[1-9]\d*)\.(0|[1-9]\d*)(-[0-9A-Za-z.-]+)?(\+[0-9A-Za-z.-]+)?$/.exec(
         version ?? "",
      );
   return m
      ? { core: [Number(m[1]), Number(m[2]), Number(m[3])], pre: !!m[4] }
      : undefined;
}

/**
 * Whether `producer` names a release older than
 * {@link FIRST_RELEASE_READING_DATASET_CATALOGS}, by semver precedence: a
 * pre-release of it (`0.18.5-rc.1`) is older.
 */
function producedBeforeCatalogFix(producer: string | undefined): boolean {
   const release = releaseOf(producer);
   if (!release) return false;
   for (let i = 0; i < 3; i++) {
      const fix = FIRST_RELEASE_READING_DATASET_CATALOGS[i];
      if (release.core[i] !== fix) return release.core[i] < fix;
   }
   return release.pre;
}

/**
 * Whether the string column `name`'s `none` in `contract` is only the
 * fail-closed fallback of a catalog read that did not complete, so a
 * rebuild of the table may record a real verdict: it records
 * `compareFrom: unread`; or it was recorded before `compareFrom` was, by a
 * release older than 0.18.5, on any dialect, and could only have come from
 * its source's live read: the column is stored binary under a binary
 * session default, and its source's dialect has collations Publisher reads
 * (`sourceReadsCollations`: false for one that has none, undefined when not
 * known). A `none` a stored collation decided, or that no read of its
 * source could change, is settled. A contract that records no `producer`,
 * or one that is not a version, is not taken for an old one: every
 * release that records a contract records its producer, so one without is
 * a stand-in's or a host's, judged as it reads. False for any other
 * compare, and for a column the contract does not list.
 */
export function stringVerdictUnread(
   contract: ColumnContract,
   name: string,
   sourceReadsCollations?: boolean,
): boolean {
   const column = columnNamed(contract.columns, name);
   if (!column || column.compare !== "none" || column.collation === null) {
      return false;
   }
   if (column.compareFrom !== undefined) return column.compareFrom === "unread";
   const sessionDefault = contract.defaultCollation;
   return (
      column.collation === BINARY_COLLATION &&
      (sessionDefault === undefined || sessionDefault === BINARY_COLLATION) &&
      sourceReadsCollations !== false &&
      producedBeforeCatalogFix(contract.producer)
   );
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
 * The upstreams (`sourceEntityId`) the unread verdict of column `name`
 * inherited when its table stacked on others ({@link ContractColumn.unreadUpstreams}).
 */
export function unreadUpstreamsOf(
   contract: ColumnContract,
   name: string,
): readonly string[] {
   return columnNamed(contract.columns, name)?.unreadUpstreams ?? [];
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

/**
 * The column of `contract` named `name`: exactly, else the one column that
 * matches it case-blind. An unlisted (or ambiguous) column is unknown:
 * `compare` `none`, gate not exact, no type.
 */
export function contractColumn(
   contract: ColumnContract,
   name: string,
): ContractColumn | { name: string; compare: "none"; gateExact: false } {
   const found = columnNamed(contract.columns, name);
   return found ?? { name, compare: "none", gateExact: false };
}

/** The column named `name`: exactly, else the one that matches it case-blind. */
function columnNamed<C extends { name: string }>(
   columns: readonly C[],
   name: string,
): C | undefined {
   const exact = columns.find((c) => c.name === name);
   if (exact) return exact;
   const folded = columns.filter(
      (c) => c.name.toLowerCase() === name.toLowerCase(),
   );
   return folded.length === 1 ? folded[0] : undefined;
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
   return committedNativeType(nativeType, dialect)
      .replace(/\s+/g, " ")
      .replace(/\s*([(),])\s*/g, "$1")
      .trim()
      .toUpperCase();
}

/**
 * A digest of what a reader of the table depends on: each column's name,
 * native type (spelled) and collation, in table order. Two contracts with
 * the same columns digest alike whatever else they carry, so a downstream's
 * `builtFrom[].contractDigest` moves only when its upstream's table did.
 */
export function contractDigest(contract: ColumnContract): string {
   const canonical = contract.columns.map((c) => [
      c.name,
      spelledType(c.nativeType, contract.dialect),
      c.collation,
   ]);
   return createHash("sha256")
      .update(JSON.stringify(canonical))
      .digest("hex")
      .slice(0, 32);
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

/** The order of {@link ContractCompare}, weakest first. */
const COMPARE_RANK: Record<ContractCompare, number> = {
   none: 0,
   equality: 1,
   exact: 2,
};

/** The weaker of two compares. */
function weakerCompare(
   a: ContractCompare,
   b: ContractCompare,
): ContractCompare {
   return COMPARE_RANK[a] <= COMPARE_RANK[b] ? a : b;
}

/** A warehouse column's type, with the dialect it is named in. */
type UpstreamType = { dialect: string; nativeType: string };

/** The upstream type of the stored column `name`: matched exactly, else case-blind when one matches. */
function upstreamTypeNamed(
   types: ReadonlyMap<string, UpstreamType> | undefined,
   name: string,
): UpstreamType | undefined {
   if (!types) return undefined;
   const exact = types.get(name);
   if (exact) return exact;
   const folded = [...types].filter(
      ([n]) => n.toLowerCase() === name.toLowerCase(),
   );
   return folded.length === 1 ? folded[0][1] : undefined;
}

/**
 * `types` kept only for the columns the stored tables a build read in place
 * of its source (the tables it stacked on) copied exactly: each column some
 * table's contract lists under its name, and every contract that lists it
 * records gate-exact. A table with no contract, or one that does not list a
 * column, leaves that column with no type, so its own gate reads as not
 * exact. The real build and the simulated one both apply it to a stacked
 * `storage=` table's upstream types.
 */
export function gateExactThrough(
   types: ReadonlyMap<string, UpstreamType> | undefined,
   contracts: readonly (ColumnContract | undefined)[],
): ReadonlyMap<string, UpstreamType> | undefined {
   if (!types || contracts.some((c) => c === undefined)) return undefined;
   const kept = new Map<string, UpstreamType>();
   for (const [name, type] of types) {
      const listed = contracts.flatMap((c) =>
         (c?.columns ?? []).filter(
            (col) => col.name.toLowerCase() === name.toLowerCase(),
         ),
      );
      if (listed.length > 0 && listed.every((col) => col.gateExact)) {
         kept.set(name, type);
      }
   }
   return kept.size > 0 ? kept : undefined;
}

/**
 * The contract a build records for a table it wrote, from the table as its
 * holding engine reads it now ({@link StoredTableFacts}, the read a bind
 * makes, so a table straight out of a build always passes its own check)
 * and, for a `storage=` table, how its source's strings compared live.
 *
 * A string column's `compare`:
 * - its stored collation unread: `none`;
 * - a database table: `exact`. Live reads the same engine, and the build's
 *   `CREATE TABLE AS` keeps each column's collation;
 * - a `storage=` table: `none` unless its stored collation is binary; then
 *   the weakest compare of the stored tables it read when it stacked on
 *   them (`stackedOn`), else its source's live judgement (binary: `exact`;
 *   deterministic: `equality`; anything else, or unread: `none`).
 *
 * `gateExact`: on a database table, every column but a DuckLake double; on
 * a `storage=` table, a column of a type a gate compares exactly, or a
 * destination double that copies a warehouse binary64 unchanged
 * ({@link gateColumnTypeExact}, judged by `upstreamTypes`). A column with no
 * upstream type (computed, read by author SQL, or its table unread) is not.
 */
export function deriveContract(args: {
   tier: Tier;
   stored: StoredTableFacts;
   /**
    * A `storage=` table built from its source: each string column's live
    * collation. A column it does not list was not read (`compareFrom:
    * unread`); with no map at all, nothing was asked.
    */
   live?: ReadonlyMap<string, Collation>;
   /** A `storage=` table built over stored tables: their weakest string verdict. */
   stackedOn?: StackedVerdict;
   keys?: Record<string, ContractKeyCheck>;
   producer?: string;
   /** The Malloy type the build source declares for each column, by name. */
   declared?: readonly { name: string; type: string }[];
   /**
    * A `storage=` table: the warehouse type of each column that is a plain
    * copy of one warehouse column, by its stored name.
    */
   upstreamTypes?: ReadonlyMap<string, UpstreamType>;
}): ColumnContract {
   const { tier, stored } = args;
   const columns = stored.columns.map((c): ContractColumn => {
      const declaredType = args.declared
         ? columnNamed(args.declared, c.name)?.type
         : undefined;
      const collation =
         c.isString && stored.collations
            ? collationOf(stored.collations, c.name)
            : null;
      const verdict = columnCompare(args, c.isString, collation, c.name);
      return {
         name: c.name,
         nativeType: committedNativeType(c.nativeType, stored.dialect),
         collation,
         compare: verdict.compare,
         ...(c.isString ? { compareFrom: verdict.from } : {}),
         ...(c.isString && verdict.unreadUpstreams?.length
            ? { unreadUpstreams: [...verdict.unreadUpstreams] }
            : {}),
         gateExact:
            tier === "database"
               ? c.storedAsDouble !== true
               : gateColumnTypeExact(
                    c.nativeType,
                    upstreamTypeNamed(args.upstreamTypes, c.name),
                 ),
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
   };
}

/**
 * A string compare and how it was obtained ({@link CompareFrom}), with the
 * upstreams an unread one inherited from tables it stacked on.
 */
type StackedVerdict = {
   compare: ContractCompare;
   from: CompareFrom;
   unreadUpstreams?: readonly string[];
};

/** One column's `compare`, and how it was obtained (see {@link deriveContract}). */
function columnCompare(
   args: Parameters<typeof deriveContract>[0],
   isString: boolean,
   collation: string | null,
   name: string,
): StackedVerdict {
   const read = (compare: ContractCompare): StackedVerdict => ({
      compare,
      from: "read",
   });
   if (!isString) return read("exact");
   if (collation === null) return read("none");
   if (args.tier === "database") return read("exact");
   if (collation !== BINARY_COLLATION) return read("none");
   // A column with no collation of its own compares under the destination
   // session's default, which must be binary too.
   const sessionDefault = args.stored.defaultCollation;
   if (sessionDefault !== undefined && sessionDefault !== BINARY_COLLATION) {
      return read("none");
   }
   if (args.stackedOn !== undefined) return args.stackedOn;
   const live = args.live?.get(name);
   if (args.live !== undefined && live === undefined) {
      return { compare: "none", from: "unread" };
   }
   return read(liveCompare(live));
}

/**
 * The `compare` a byte-exact `storage=` table records for a string column
 * built from its source, by how the source compares it live: binary,
 * `exact`; deterministic, `equality`; anything else, or unread, `none`.
 */
export function liveCompare(live: Collation | undefined): ContractCompare {
   return live === "binary"
      ? "exact"
      : live === "deterministic"
        ? "equality"
        : "none";
}

/**
 * The weakest `compare` over the string columns of the stored tables a
 * build read (`none` when any of them has no contract; a table with no
 * string column reads `exact`), with how it was obtained: a `none` is
 * `unread` when every `none` it takes is one a rebuild of its table may
 * read otherwise ({@link stringVerdictUnread}, or a table with no contract,
 * which its next build rebuilds), naming those tables and the ones their
 * own unread verdicts came from; any `none` a read recorded settles it.
 */
export function weakestStringVerdict(
   upstreams: readonly {
      contract: ColumnContract | undefined;
      sourceEntityId: string;
      /** {@link stringVerdictUnread}'s `sourceReadsCollations`, when known. */
      sourceReadsCollations?: boolean;
   }[],
): StackedVerdict {
   let compare: ContractCompare = "exact";
   let settled = false;
   const unread = new Set<string>();
   for (const {
      contract,
      sourceEntityId,
      sourceReadsCollations,
   } of upstreams) {
      if (!contract) {
         compare = "none";
         // A table it cannot name is one it cannot ask to have rebuilt:
         // settled, so the verdict never names only part of what to rebuild.
         if (sourceEntityId) unread.add(sourceEntityId);
         else settled = true;
         continue;
      }
      for (const c of contract.columns) {
         if (c.collation === null && c.compare === "exact") continue;
         compare = weakerCompare(compare, c.compare);
         if (c.compare !== "none") continue;
         if (
            !sourceEntityId ||
            !stringVerdictUnread(contract, c.name, sourceReadsCollations)
         ) {
            settled = true;
            continue;
         }
         unread.add(sourceEntityId);
         for (const u of c.unreadUpstreams ?? []) unread.add(u);
      }
   }
   if (compare !== "none" || settled || unread.size === 0) {
      return { compare, from: "read" };
   }
   return { compare, from: "unread", unreadUpstreams: [...unread].sort() };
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
   | { ok: true }
   | { ok: false; code: IncompatibleCode; columns: string[] };

/**
 * Whether a stored table, as a bind reads it now, still matches the contract
 * its build recorded: the one comparator every drift trigger asks. A column
 * the contract records that is gone, holds another native type (case and
 * spacing aside), or, on an engine whose collations are read, another
 * collation, is incompatible; a column the table gained is not. So is a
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
   const gone: string[] = [];
   const retyped: string[] = [];
   const recollated: string[] = [];
   for (const c of contract.columns) {
      const now = columnNamed(observed.columns, c.name);
      if (!now) {
         gone.push(c.name);
         continue;
      }
      const type = now.nativeType ?? now.type;
      if (
         type === undefined ||
         spelledType(type, contract.dialect) !==
            spelledType(c.nativeType, contract.dialect)
      ) {
         retyped.push(c.name);
         continue;
      }
      if (
         c.collation !== null &&
         observed.collations !== undefined &&
         collationOf(observed.collations, now.name) !== c.collation
      ) {
         recollated.push(c.name);
      }
   }
   if (gone.length > 0)
      return { ok: false, code: "column_gone", columns: gone };
   if (retyped.length > 0) {
      return { ok: false, code: "column_retyped", columns: retyped };
   }
   if (recollated.length > 0) {
      return { ok: false, code: "collation_changed", columns: recollated };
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
   return { ok: true };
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
