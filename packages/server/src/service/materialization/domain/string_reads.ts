// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The strings a `storage=` build over its upstreams' stored tables compares,
 * recorded at plan (a pure walk of the compiled query, independent of any
 * query or run), and the one rule that judges them against those tables'
 * column contracts. The build runs in its destination, which compares
 * strings byte-exact; each string it orders must compare there as live
 * orders it (`compare: exact`), and each it groups or compares for equality
 * as live does (`exact` or `equality`). Otherwise the stored table would
 * hold other groups or rows than live computes.
 *
 * Each column is judged on its own, against the contract of the one
 * upstream whose table holds it (recorded with the read, by sourceID), never
 * another stored table that lists a column of the same name: a value
 * combining columns that each meet the need compares as live does, since
 * `equality` is byte equality and `exact` is binary.
 *
 * Pure.
 */

import type { Collation } from "./collation";
import {
   type ColumnContract,
   contractColumn,
   liveCompare,
   stringVerdictUnread,
   unreadUpstreamsOf,
} from "./column_contract";

/** What a read of a string needs its stored column to compare as. */
type StringReadNeed = "exact" | "equality";

/**
 * One string a build compares: the stored upstream whose table holds its
 * column, by sourceID (undefined when the read reaches none, which
 * refuses), every name the value goes by on its way to the read (the last
 * names it in a refusal), and `held`, the names its upstream's table may
 * hold the column under: those it went by where the read reached that
 * table, never a name given to it downstream.
 */
export type StringRead = {
   upstream: string | undefined;
   names: readonly string[];
   /** Absent (a plan recorded before it was): every one of `names`. */
   held?: readonly string[];
   need: StringReadNeed;
};

/** The names `read`'s upstream's table may hold its column under. */
function heldNames(read: StringRead): readonly string[] {
   return read.held ?? read.names;
}

const COMPARE_STRENGTH: Record<string, number> = {
   none: 0,
   equality: 1,
   exact: 2,
};

/** The weaker of two compares. */
function weaker<T extends string>(a: T, b: T): T {
   return (COMPARE_STRENGTH[b] ?? 0) < (COMPARE_STRENGTH[a] ?? 0) ? b : a;
}

/**
 * Every string a build compares; or why it is refused, decided at plan: its
 * strings could not be read (fail closed), or a table it reads, as bound
 * when the plan was derived, records a column compared otherwise than the
 * build needs.
 */
export type StringReads =
   | { reads: readonly StringRead[] }
   /**
    * `unstored`: refused because a string it compares is read from no
    * stored upstream's table ({@link unstoredReadRefusal}), not for a
    * collation.
    */
   | { refused: string; unstored?: true };

const MEETS: Record<StringReadNeed, ReadonlySet<string>> = {
   exact: new Set(["exact"]),
   equality: new Set(["exact", "equality"]),
};

/**
 * Why a build reading `reads` cannot be built over its stored upstreams at
 * all, whatever any contract records: a string it compares is read from a
 * table no stored upstream holds (the source warehouse, through a join or
 * a source nothing stores). That is not a collation the destination lacks,
 * so callers report it as itself, never framed as a string comparison.
 * Undefined when every read reaches a stored upstream (or none is recorded).
 */
export function unstoredReadRefusal(
   reads: StringReads | undefined,
): string | undefined {
   if (reads === undefined) return undefined;
   if ("refused" in reads) return reads.unstored ? reads.refused : undefined;
   const unstored = reads.reads.find((r) => r.upstream === undefined);
   if (unstored === undefined) return undefined;
   const name = unstored.names[unstored.names.length - 1] ?? "?";
   return (
      `it reads '${name}' from a warehouse table that no upstream stored in ` +
      `its storage= destination holds (reached through a join, or through a ` +
      `source nothing stores), so no stored table can stand in for it; ` +
      WAREHOUSE_FIX
   );
}

/**
 * What an author does about a build that reads a table nothing stores in
 * its destination: store that table's source there too, or build the chain
 * in the warehouse.
 */
const WAREHOUSE_FIX =
   "materialize the source over that table in the same storage= " +
   "destination, or drop storage= here and on the upstreams it reads so the " +
   "chain builds in the warehouse";

/** Building the chain in the warehouse, which keeps each column's collation. */
const DROP_STORAGE =
   "drop storage= here and on the upstreams it reads so the chain builds in " +
   "the warehouse";

/**
 * What to do about a refusal no model change causes: a Publisher defect,
 * which the author reports, and the warehouse build that answers meanwhile.
 */
const PUBLISHER_DEFECT =
   "this is a Publisher defect, and nothing in the model causes it, so " +
   "report it; until it is fixed, dropping storage= here and on the " +
   "upstreams it reads builds the chain in the warehouse";

/**
 * Why a build over stored upstreams that reaches the warehouse is refused,
 * after its subject: the warehouse sources it reads (`leaves`, `regions`),
 * the sources nothing stores that reach them (`via`, `daily_regional`), and
 * what the author can do. A leaf that is one of `via`, or `(unnamed)`, is a
 * table a source declares inline, which has no name to materialize.
 */
export function warehouseReachRefusal(
   leaves: readonly string[],
   via: readonly string[],
): string {
   const quoted = (names: readonly string[]) =>
      names.map((n) => `'${n}'`).join(", ");
   const inline = leaves.filter((l) => l === "(unnamed)" || via.includes(l));
   const named = leaves.filter((l) => !inline.includes(l));
   if (named.length === 0) {
      return (
         `reads a warehouse table that ${quoted(via)} declares inline, which ` +
         `nothing stores in its storage= destination, so no stored table can ` +
         `stand in for it; declare that table as a named source, materialize ` +
         `it in the same storage= destination and read it from there, or ` +
         DROP_STORAGE
      );
   }
   return (
      `reads ${quoted(named)}` +
      (inline.length > 0 ? ` and a warehouse table declared inline` : "") +
      ` from the warehouse through ${quoted(via)}, which nothing stores in ` +
      `its storage= destination, so no stored table can stand in for ` +
      `${leaves.length === 1 ? "it" : "them"}; materialize ${quoted(named)}` +
      (inline.length > 0
         ? `, and the inline table declared as a named source,`
         : "") +
      ` in the same storage= destination, or ${DROP_STORAGE}`
   );
}

/**
 * The refusal of a build whose compared strings could not be read at plan
 * (`what` says which), with what the author can do about it.
 */
export function unreadableStringsRefusal(what: string): string {
   return (
      `${what}, so nothing shows its strings compare in its storage= ` +
      `destination as live does; ${DROP_STORAGE}`
   );
}

/**
 * What an author does about a string a stored upstream's table does not
 * compare as live: where the upstream's dialect reads collations (`reads`),
 * give the column a binary collation in the warehouse, so a rebuild
 * records it compared byte for byte; on any other, a collation is never
 * read, so only building the chain in the warehouse answers it.
 */
function collationFix(upstream: string, reads: boolean | undefined): string {
   if (reads !== true) return DROP_STORAGE;
   return (
      `give that column a binary collation in the warehouse (the table's ` +
      `column, or a COLLATE in '${upstream}''s SQL) and rebuild ` +
      `'${upstream}', or ${DROP_STORAGE}`
   );
}

/** What comparing a string at `need` in the destination would get wrong. */
function mismatchHarm(need: StringReadNeed): string {
   return need === "exact"
      ? "so the destination would order its rows otherwise than live does"
      : "so the destination would hold other groups or rows than live computes";
}

/** The source a sourceID (`name@model`) names. */
function sourceNameOf(sourceID: string): string {
   return sourceID.split("@")[0] || sourceID;
}

/**
 * A string a build compares whose upstream's contract records it `none`
 * only as the fallback of a catalog read that did not complete
 * ({@link stringVerdictUnread}): a rebuild of `upstream` (by sourceID), and
 * of the tables in `alsoStale` (by `sourceEntityId`) its unread verdict came
 * from, records a real one.
 */
type UnreadStringRead = {
   upstream: string;
   name: string;
   alsoStale: readonly string[];
};

/**
 * How a build reading `reads` over tables recorded by `contracts` (by the
 * sourceIDs whose tables they record) compares its strings: `refused`, why
 * one would not compare as live does whatever any rebuild records; else
 * `unread`, the strings whose only fault is an upstream verdict that was
 * never read (each upstream rebuilt then judges it); else undefined, when
 * every string compares as live does. An upstream with no contract, a read
 * that reaches no upstream or one `contracts` does not name, a column its
 * upstream's contract does not list, and reads that were never recorded
 * all refuse.
 */
export function stringReadsVerdict(
   reads: StringReads | undefined,
   contracts: ReadonlyMap<string, ColumnContract | undefined>,
   /**
    * Whether the source of the upstream (by sourceID) is on a dialect whose
    * collations are read ({@link stringVerdictUnread}); absent, not known.
    */
   sourceReadsCollations?: (sourceID: string) => boolean | undefined,
   /**
    * The same, for the words of a refusal alone: whether to offer a binary
    * collation as the fix. Defaults to `sourceReadsCollations`.
    */
   fixReadsCollations: (
      sourceID: string,
   ) => boolean | undefined = sourceReadsCollations ?? (() => undefined),
): { refused: string } | { unread: UnreadStringRead[] } | undefined {
   if (reads === undefined) {
      return {
         refused:
            "the strings it compares were not recorded when its build was " +
            "planned, so nothing shows they compare there as live does; " +
            PUBLISHER_DEFECT,
      };
   }
   if ("refused" in reads) return { refused: reads.refused };
   if (reads.reads.length === 0) return undefined;
   const unstored = unstoredReadRefusal(reads);
   if (unstored !== undefined) return { refused: unstored };
   if (contracts.size === 0 || [...contracts.values()].some((c) => !c)) {
      const missing = [...contracts]
         .filter(([, c]) => !c)
         .map(([id]) => `'${sourceNameOf(id)}'`);
      const which =
         missing.length === 0
            ? "no upstream it reads has a table with a contract"
            : `the table of ${missing.join(", ")}, an upstream it reads, has none`;
      const build =
         missing.length === 0
            ? "build the upstreams it reads (with forceRefresh where one has a table)"
            : `build ${missing.join(", ")} (with forceRefresh if it has a table)`;
      return {
         refused:
            `it is judged by the column contract each upstream's table ` +
            `records, and ${which} on record (not built yet, or built ` +
            `before contracts were recorded), so nothing shows how its ` +
            `strings compare there; ${build}, then this source`,
      };
   }
   const unread: UnreadStringRead[] = [];
   for (const read of reads.reads) {
      const name = read.names[read.names.length - 1] ?? "?";
      const contract =
         read.upstream === undefined ? undefined : contracts.get(read.upstream);
      if (read.upstream === undefined || contract === undefined) {
         return {
            refused:
               `it compares '${name}', which could not be traced to the ` +
               `stored table of any upstream this build was given, so nothing ` +
               `shows how it compares there; ${PUBLISHER_DEFECT}`,
         };
      }
      const recorded = recordedColumn(heldNames(read), contract);
      const compare = recorded?.compare ?? "none";
      if (MEETS[read.need].has(compare)) continue;
      if (
         recorded &&
         stringVerdictUnread(
            contract,
            recorded.name,
            sourceReadsCollations?.(read.upstream),
         )
      ) {
         unread.push({
            upstream: read.upstream,
            name,
            alsoStale: unreadUpstreamsOf(contract, recorded.name),
         });
         continue;
      }
      const upstream = sourceNameOf(read.upstream);
      const recordedAs =
         compare === "none"
            ? "unlike byte order (a case-insensitive or unknown collation)"
            : `by ${compare} only`;
      return {
         refused:
            `it ${read.need === "exact" ? "orders" : "groups or compares"} ` +
            `'${name}', which the table of its upstream '${upstream}' records ` +
            `as compared ${recordedAs}, ${mismatchHarm(read.need)}; ` +
            collationFix(upstream, fixReadsCollations(read.upstream)),
      };
   }
   return unread.length > 0 ? { unread } : undefined;
}

/**
 * Why a build reading `reads` over tables recorded by `contracts` would not
 * compare a string as live does, or undefined when every string it compares
 * does ({@link stringReadsVerdict}). A string whose upstream's verdict was
 * never read refuses here too, saying so: a caller that can have the
 * upstream rebuilt asks {@link stringReadsVerdict} instead.
 */
export function stringReadsRefusal(
   reads: StringReads | undefined,
   contracts: ReadonlyMap<string, ColumnContract | undefined>,
   /** Whether an upstream's dialect reads collations, for the words alone. */
   fixReadsCollations?: (sourceID: string) => boolean | undefined,
): string | undefined {
   const verdict = stringReadsVerdict(
      reads,
      contracts,
      undefined,
      fixReadsCollations,
   );
   if (verdict === undefined) return undefined;
   if ("refused" in verdict) return verdict.refused;
   return unreadRefusal(verdict.unread);
}

/** The words for strings refused only because their upstreams' verdicts were never read. */
function unreadRefusal(unread: readonly UnreadStringRead[]): string {
   const names = [...new Set(unread.map((u) => `'${u.name}'`))].join(", ");
   const upstreams = [
      ...new Set(unread.map((u) => `'${sourceNameOf(u.upstream)}'`)),
   ].join(", ");
   return (
      `it compares ${names}, which the table of ${upstreams} records as ` +
      `compared unlike live only because the catalog read of its build did ` +
      `not complete; rebuild ${upstreams} (with forceRefresh) so its ` +
      `contract records a real verdict, then build this source`
   );
}

/**
 * The stored column a read names in its upstream's contract, by the names
 * the table may hold it under ({@link heldNames}): of the columns the
 * contract lists under any of them, the one compared weakest, so two
 * columns that could be the one read and disagree are judged as the
 * weaker (fail closed). Undefined when the contract lists none (compared
 * `none`).
 */
function recordedColumn(
   names: readonly string[],
   contract: ColumnContract,
): { name: string; compare: string } | undefined {
   let weakest: { name: string; compare: string } | undefined;
   for (const name of names) {
      const column = contractColumn(contract, name);
      if (!("nativeType" in column)) continue;
      if (
         weakest === undefined ||
         weaker(weakest.compare, column.compare) !== weakest.compare
      ) {
         weakest = column;
      }
   }
   return weakest;
}

/**
 * How an upstream's source compares each of its string fields live, by
 * field name, as its model's last bind read recorded it
 * (`serve/source_capability.ts`); `unread` when none is recorded yet. A
 * field it does not list is unknown.
 */
export type UpstreamStringCapability =
   | { readonly fields: ReadonlyMap<string, Collation> }
   | "unread";

/**
 * Why a build reading `reads` is refused at plan over upstreams whose tables
 * are not bound yet (`unbound`, by sourceID: each one's name and how its
 * source compares its strings live), or undefined when each string it reads
 * from one compares there as the build needs. Judged as the table's
 * contract will record it (a byte-exact destination, each column compared
 * as its source compares it live: {@link liveCompare}), so a build planned
 * here still checks that contract once its upstream is built. A capability
 * not read yet, and a field it does not list, refuse.
 */
export function unboundStringReadsRefusal(
   reads: StringReads,
   unbound: ReadonlyMap<
      string,
      { name: string; capability: UpstreamStringCapability }
   >,
): string | undefined {
   if ("refused" in reads) return undefined;
   for (const read of reads.reads) {
      const upstream =
         read.upstream === undefined ? undefined : unbound.get(read.upstream);
      if (upstream === undefined) continue;
      const name = read.names[read.names.length - 1] ?? "?";
      const verb = read.need === "exact" ? "orders" : "groups or compares";
      const { capability } = upstream;
      if (capability === "unread") {
         return (
            `it ${verb} '${name}' from '${upstream.name}', whose table is not ` +
            `bound yet and whose source's collation for it has not been read ` +
            `yet (or its read failed), so nothing shows it compares there as ` +
            `live does; once that read lands or '${upstream.name}' is built ` +
            `and bound, the plan is derived again: build this source then`
         );
      }
      // Of the fields its source may compare it as, the weakest (fail
      // closed); none listed reads `none`.
      const compares = heldNames(read)
         .map((n) => capability.fields.get(n))
         .filter((c) => c !== undefined)
         .map(liveCompare);
      const compare =
         compares.length === 0
            ? liveCompare(undefined)
            : compares.reduce(weaker);
      if (!MEETS[read.need].has(compare)) {
         return (
            `it ${verb} '${name}' from '${upstream.name}', whose table is not ` +
            `bound yet and whose source compares it ` +
            `${compare === "none" ? "unlike byte order" : `by ${compare} only`}, ` +
            `${mismatchHarm(read.need)}; ` +
            // Judged here only on a dialect that reads collations per column.
            collationFix(upstream.name, true)
         );
      }
   }
   return undefined;
}

/**
 * A stable rendering of what a plan judged an upstream by: its capability,
 * or `bound` when its table's contract judged it instead. Two renderings
 * differ only when the plan would judge otherwise.
 */
export function capabilityFingerprint(
   judged: UpstreamStringCapability | "bound",
): string {
   if (typeof judged === "string") return judged;
   return JSON.stringify(
      [...judged.fields].sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0)),
   );
}
