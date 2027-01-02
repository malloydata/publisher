// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The extract half of the binding store (`domain/binding.ts`): what one
 * extract's readers read, decided once per query at its pin.
 *
 * An extract handle is its content address. Its {@link ExtractResolution}
 * is a generation (bound), a refusal, not built yet, or a catalog that
 * could not be read. The manifest entry the store holds for it names a
 * generation ({@link generationOf}); the destination's catalog confirms it
 * (its table, its snapshot and the snapshot's tag), and the last generation
 * that served ({@link ServedGenerations}) stands in while a newer one named
 * by the manifest is not in the destination yet.
 *
 * Pure apart from the catalog read, which the caller passes
 * ({@link resolveExtracts}): the binding connection
 * (`service/extracts/extract_binding.ts`) reads the catalog and rewrites
 * each statement, delivering what the relation map says of an extract
 * (docs/binding-unification-design.md).
 */

import { freshnessOf, freshnessWindowSeconds } from "./freshness";
import { generationTable, tableGeneration } from "./extract_generation";
import { namedGeneration } from "./generation";
import type { CommitTag } from "./extract_snapshots";

/**
 * A bound manifest entry that names an extract's generation, as the host
 * echoes it (`ManifestEntry` with `extract`, docs/extracts.md "Manifest
 * entries"): the fields a binding reads.
 */
export interface ExtractManifestEntry {
   physicalTableName?: string;
   destination?: string;
   dataAsOf?: string;
   generation?: number;
   extract?: {
      target?: string;
      address?: string;
      /** No longer read: an entry that names its generation only here is refused. */
      generation?: number;
      /** The DuckLake snapshot the generation is read at. */
      snapshot?: number;
      /** The high-water mark an incremental extract reached. */
      watermark?: string;
      /** Each upstream it read: another extract's generation, or a stored table. */
      upstreams?: {
         kind?: string;
         target?: string;
         generation?: number;
         sourceEntityId?: string;
         physicalTableName?: string;
         builtAt?: string;
      }[];
      /** For an incremental generation, the generation it extends. */
      base?: { generation?: number };
   };
}

/** The generation a statement reads in place of a target's address. */
export interface ServedGeneration {
   generation: number;
   /**
    * The table it is read from, lower case, in the destination's schema:
    * `<address>__g<generation>` for a full generation; for an incremental
    * one, the table of the full generation its chain of bases began at.
    */
   table: string;
   /** Its manifest entry's `dataAsOf`, which its age is measured from. */
   dataAsOf: string;
   /**
    * The DuckLake snapshot the generation is read at, its entry's
    * `extract.snapshot`, which the catalog must tag as this generation
    * (extract_snapshots.ts). A table holds every later incremental
    * generation's rows too, so a generation is read `AT (VERSION =>
    * <snapshot>)`.
    */
   snapshot: number;
   /** An incremental generation (its entry names a base). */
   incremental?: true;
}

/** A refusal an extract carries: its finding's code and message, and more the caller reads. */
export interface ExtractRefusalLike {
   readonly code: string;
   readonly message: string;
}

/**
 * What a statement may read of one extract handle now: a generation, or
 * why not. `problem` says why a manifest entry was not accepted, for the
 * log.
 */
export type ExtractResolution<
   R extends ExtractRefusalLike = ExtractRefusalLike,
> =
   | {
        state: "bound";
        served: ServedGeneration;
        problem?: string;
        /**
         * Past its bound at the pin's instant ({@link
         * ResolveExtractsContext.expiresAt}): its readers are refused with
         * `load-table-expired`, since an extract never answers live.
         */
        expired?: true;
     }
   | { state: "refused"; refusal: R }
   /** `elsewhere`: a build is bound, but at another place than the destination's now. */
   | { state: "awaiting_build"; problem?: string; elsewhere?: true }
   /** The destination's catalog could not be read, and nothing was bound here before. */
   | { state: "catalog_unreadable"; problem: string };

/** An ISO 8601 timestamp with a date, a time and a zone, as a build writes `dataAsOf`. */
export const ISO_TIMESTAMP =
   /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}(?::\d{2}(?:\.\d+)?)?(?:Z|[+-]\d{2}:?\d{2})$/;

/**
 * How far ahead of this server's clock an entry's `dataAsOf` may be: the
 * clock skew between the host that wrote it and this replica. Five minutes,
 * as for a signed request's timestamp; past that the entry is refused, not
 * read as young.
 */
export const DATA_AS_OF_SKEW_MS = 5 * 60 * 1000;

/** `text` as a date, or undefined. */
export function dateOf(text: string | undefined): Date | undefined {
   if (!text) return undefined;
   const at = new Date(text);
   return Number.isNaN(at.getTime()) ? undefined : at;
}

/**
 * The generation `entries` bind for `target` (address `address`, built in
 * destination `destination`), or why none is: no entry names it, or the
 * one that does is not accepted (docs/extracts.md: an address that is not
 * this version's, a name that is not `<address>__g<generation>`, a
 * destination not over the target's catalog, two entries for one target,
 * an entry with no `dataAsOf`). An entry is never read past what it says:
 * no table comment, catalog snapshot or other source stands in for a
 * missing `dataAsOf`.
 */
export function generationOf(
   entries: readonly ExtractManifestEntry[],
   target: { declared: string; address: string },
   destination: string,
   /** The instant it is judged at, which the caller reads. */
   now: number,
): ServedGeneration | { problem?: string } {
   const named = entries.filter(
      (e) =>
         typeof e.extract?.target === "string" &&
         e.extract.target.toLowerCase() === target.declared.toLowerCase(),
   );
   if (named.length === 0) return {};
   if (named.length > 1) {
      return {
         problem: `the manifest names ${named.length} entries for ${target.declared}; it names at most one generation per target`,
      };
   }
   const entry = named[0];
   const read = namedGeneration(entry);
   if ("problem" in read) return { problem: read.problem };
   const generation = read.generation;
   if (entry.extract?.address !== target.address) {
      return {
         problem: `its entry's address ${String(entry.extract?.address)} is not this version's, ${target.address}`,
      };
   }
   if (
      typeof generation !== "number" ||
      !Number.isSafeInteger(generation) ||
      generation < 1
   ) {
      return {
         problem: `its entry's generation ${String(generation)} is not an integer of 1 or more, at most ${Number.MAX_SAFE_INTEGER}`,
      };
   }
   // Every generation names the snapshot it is read at (required): a full
   // one the snapshot that created its table, an incremental one the
   // snapshot that holds its delta, beside the generation it extends.
   const snapshot = entry.extract?.snapshot;
   const base = entry.extract?.base?.generation;
   if (snapshot === undefined) {
      return { problem: "its entry has no snapshot" };
   }
   if (
      typeof snapshot !== "number" ||
      !Number.isSafeInteger(snapshot) ||
      snapshot < 0
   ) {
      return {
         problem: `its entry's snapshot ${String(snapshot)} is not a DuckLake snapshot id, an integer of 0 or more`,
      };
   }
   let table = generationTable(target.address, generation);
   if (entry.extract?.base === undefined) {
      if (entry.physicalTableName !== table) {
         return {
            problem: `its entry names the table ${String(entry.physicalTableName)}, not ${table}`,
         };
      }
   } else {
      // Its base is the generation it extends; its table is that of the
      // full generation its chain of bases began at, no later than the base.
      if (
         typeof base !== "number" ||
         !Number.isSafeInteger(base) ||
         base < 1 ||
         base >= generation
      ) {
         return {
            problem: `its entry's base generation ${String(base)} is not an earlier generation than ${generation}`,
         };
      }
      const k = tableGeneration(entry.physicalTableName, target.address);
      if (k === undefined || k > base) {
         return {
            problem: `its entry names the table ${String(entry.physicalTableName)}, not ${target.address}__g<n> for a generation no later than its base ${base}, as an incremental generation's snapshot needs`,
         };
      }
      table = entry.physicalTableName!;
   }
   // `destination` only: the retired `storageDestinationName` is not read.
   if ((entry.destination ?? "").toLowerCase() !== destination.toLowerCase()) {
      return {
         problem: `its entry's destination ${String(entry.destination)} is not ${destination}, the storage destination over the target's catalog`,
      };
   }
   if (!entry.dataAsOf) return { problem: "its entry has no dataAsOf" };
   const asOf = ISO_TIMESTAMP.test(entry.dataAsOf)
      ? dateOf(entry.dataAsOf)
      : undefined;
   if (asOf === undefined) {
      return {
         problem: `its entry's dataAsOf ${JSON.stringify(entry.dataAsOf)} is not an ISO 8601 timestamp`,
      };
   }
   // A dataAsOf ahead of now would hold freshness.max off for as long.
   if (asOf.getTime() - now > DATA_AS_OF_SKEW_MS) {
      return {
         problem: `its entry's dataAsOf ${entry.dataAsOf} is more than ${DATA_AS_OF_SKEW_MS / 1000}s ahead of this server's clock`,
      };
   }
   return {
      generation,
      table,
      dataAsOf: entry.dataAsOf,
      snapshot,
      ...(base !== undefined ? { incremental: true as const } : {}),
   };
}

/** An extract's freshness facts, as `domain/freshness.ts` reads them. */
export interface ExtractFreshnessFacts {
   dataAsOf?: string;
   freshnessWindowSeconds?: number;
   freshnessMaxSeconds?: number;
   freshnessFallback: "refuse";
}

/**
 * An extract generation's freshness facts from its declaration's window and
 * max in seconds, by the one rule every stored table follows
 * (`domain/freshness.ts`): its window, and the bound its declared max
 * gives, or twice the window when it declares none, aged from the
 * generation's `dataAsOf`. The declaration alone decides them; its
 * manifest entry gives only the `dataAsOf`.
 */
export function extractFreshnessFactsOf(
   window: number | undefined,
   max: number | undefined,
   dataAsOf: string | undefined,
): ExtractFreshnessFacts {
   return {
      ...(dataAsOf !== undefined ? { dataAsOf } : {}),
      ...(window !== undefined ? { freshnessWindowSeconds: window } : {}),
      ...(max !== undefined ? { freshnessMaxSeconds: max } : {}),
      // An extract resolves to `refuse`: an unknown age reads as expired.
      freshnessFallback: "refuse",
   };
}

/**
 * Whether `entries` bind a generation of `planned` that its readers accept
 * now ({@link generationOf}, and not past its bound by the rule its readers
 * apply: its declared max, else twice its declared window; past it they
 * answer `SOURCE_REFUSED` with
 * `load-table-expired`): what a package's materialization summary and
 * serve verdicts read as bound and serving. Read from the manifest alone;
 * the catalog's snapshot is checked only when a reader runs.
 */
export function plannedExtractGenerationBound(
   entries: readonly ExtractManifestEntry[],
   planned: {
      target: string;
      address: string;
      destination?: { name: string };
      freshnessWindow?: string;
      freshnessWindowSeconds?: number;
      freshnessMaxSeconds?: number;
   },
   /** The instant it is judged at, which the caller reads. */
   now: number,
): boolean {
   if (!planned.destination) return false;
   const found = generationOf(
      entries,
      { declared: planned.target, address: planned.address },
      planned.destination.name,
      now,
   );
   if (!("table" in found)) return false;
   const window =
      planned.freshnessWindowSeconds ??
      (planned.freshnessWindow !== undefined
         ? freshnessWindowSeconds(planned.freshnessWindow)
         : undefined);
   const facts = extractFreshnessFactsOf(
      window,
      planned.freshnessMaxSeconds,
      found.dataAsOf,
   );
   return freshnessOf(facts, new Date(now)) !== "expired";
}

/**
 * The generation each extract handle last served, by handle: a manifest
 * that names a newer one this replica has not found in its destination
 * yet keeps the last one serving. Memory the store keeps across pins; one
 * per binding connection, so a new binding starts with none.
 */
export class ServedGenerations {
   private readonly last = new Map<string, ServedGeneration>();

   get(address: string): ServedGeneration | undefined {
      return this.last.get(address);
   }

   set(address: string, served: ServedGeneration): void {
      this.last.set(address, served);
   }
}

/** Whether a generation table exists and is one base table, as the catalog says now. */
export interface ExtractTableFacts {
   exists: boolean;
   baseTable: boolean;
}

/**
 * Whether a build's table is where the reading session's destination is:
 * `here`; `elsewhere`, so it is lost until another build; or
 * `unconfirmed`, on a server whose catalog must say first that it is the
 * same build.
 */
export type BuildStanding = "here" | "elsewhere" | "unconfirmed";

/** Why a build at another place than its destination's is not read. */
const ELSEWHERE =
   "was built where the destination no longer is: its table is lost until another build";
const LOST_ELSEWHERE = {
   state: "awaiting_build",
   problem: ELSEWHERE,
   elsewhere: true,
} as const;

/** What the destination's catalog says of the generations a resolution reads. */
interface CatalogFacts {
   /** Each generation table's facts, by table. */
   facts: ReadonlyMap<string, ExtractTableFacts>;
   /** Each snapshot's tag, by snapshot. */
   tags: ReadonlyMap<number, CommitTag | undefined>;
   /** The snapshots known to have changed each table, by table. */
   changing: ReadonlyMap<string, ReadonlySet<number>>;
}

/** One extract handle as {@link resolveExtracts} reads it. */
interface ExtractHandleInput<R extends ExtractRefusalLike> {
   /** Its content address: the handle. */
   address: string;
   /** `<connection>.<name>`, as `into=` names it. */
   declared: string;
   /** Why the store refuses it for a stored upstream the build plan refused. */
   upstream?: R;
   /** Why it has no address, when it has none: refused whatever is bound. */
   unaddressable?: R;
   /** A load-time finding (an origin-state finding, or its prediction's refusal). */
   finding?: R;
   /**
    * `finding` is a describe this server's session broker turned away: it
    * refuses nothing, so the handle keeps serving what is bound or awaits
    * its build.
    */
   turnedAway?: boolean;
   /** Its query's name, for a hold's refusal. */
   queryName: string;
   /** Its declared freshness window and max, in seconds, which its expiry is judged by. */
   freshness?: { windowSeconds?: number; maxSeconds?: number };
}

/** What {@link resolveExtracts} reads besides the handles. */
interface ResolveExtractsContext<R extends ExtractRefusalLike> {
   /** The instant each entry's `dataAsOf` is judged at, which the caller reads. */
   now: number;
   /**
    * The instant a bound generation's expiry is judged at: the query's pin
    * (or the instant a status reports). Absent: {@link now}.
    */
   expiresAt?: number;
   /** The manifest entries the store binds: the pin's, or the bound ones. */
   entries: readonly ExtractManifestEntry[];
   /** The destination's name; undefined when none is configured. */
   destination: string | undefined;
   /** The generation each handle last served. */
   served: ServedGenerations;
   /**
    * Whether a load-time `finding` leaves a handle serving the generation
    * bound (an origin-state finding a bound generation outlasts).
    */
   outlasts: (finding: R, generationBound: boolean) => boolean;
   /** Read the catalog's facts of `wanted`'s generations. Throws when it cannot. */
   readCatalog: (
      wanted: readonly { named?: ServedGeneration; last?: ServedGeneration }[],
   ) => Promise<CatalogFacts>;
   /**
    * Where the build of `generation` at `address` is; `commit` is what the
    * catalog says of it, absent where the catalog could not be read.
    */
   standing: (
      address: string,
      generation: ServedGeneration,
      commit?: CommitTag,
   ) => BuildStanding;
   /** The catalog could not be read: what its problem says. */
   unreadable: (error: unknown, handles: number) => string;
   /** The catalog was read. */
   readable: () => void;
   /** Why a handle's manifest entry does not serve, for the log. */
   problem: (address: string, problem: string) => void;
   /** The load-time finding a bound generation outlasts, or none. */
   outlasted: (address: string, finding?: R) => void;
}

/**
 * What each of `handles` may be read as now: refused (for a stored
 * upstream, or at load); else the generation its manifest entry names, when
 * the destination holds it as a base table at its tagged snapshot; else
 * the one it last served here, while the destination still holds it (a
 * replica that has not yet found a newer generation keeps serving the one
 * it has); else not built. A bound generation past its bound at the pin is
 * marked expired.
 */
export async function resolveExtracts<R extends ExtractRefusalLike>(
   handles: readonly ExtractHandleInput<R>[],
   ctx: ResolveExtractsContext<R>,
): Promise<Map<string, ExtractResolution<R>>> {
   const states = new Map<string, ExtractResolution<R>>();
   const expiresAt = new Date(ctx.expiresAt ?? ctx.now);
   // Bound to `served`: expired past its bound at the pin, by the one rule
   // every stored table follows (domain/freshness.ts).
   const bound = (
      handle: ExtractHandleInput<R>,
      served: ServedGeneration,
      problem?: string,
   ): ExtractResolution<R> => {
      const facts = extractFreshnessFactsOf(
         handle.freshness?.windowSeconds,
         handle.freshness?.maxSeconds,
         served.dataAsOf,
      );
      return {
         state: "bound",
         served,
         ...(problem !== undefined ? { problem } : {}),
         ...(freshnessOf(facts, expiresAt) === "expired"
            ? { expired: true as const }
            : {}),
      };
   };
   const d = ctx.destination;
   const entries = d ? ctx.entries : [];
   const wanted: {
      handle: ExtractHandleInput<R>;
      named?: ServedGeneration;
      last?: ServedGeneration;
      /** An origin-state finding a bound generation outlasts. */
      outlasted?: R;
   }[] = [];
   for (const handle of handles) {
      if (handle.upstream) {
         states.set(handle.address, {
            state: "refused",
            refusal: handle.upstream,
         });
         continue;
      }
      const refusal = handle.unaddressable ?? handle.finding;
      // A finding from the origin's state, on an extract with a
      // generation bound, leaves it serving that generation; any other
      // refuses whatever is bound.
      const outlasted =
         refusal &&
         !handle.unaddressable &&
         ctx.outlasts(
            refusal,
            !!d && "table" in generationOf(entries, handle, d, ctx.now),
         )
            ? refusal
            : undefined;
      const turnedAway = !handle.unaddressable && handle.turnedAway === true;
      if (refusal && !outlasted && !turnedAway) {
         ctx.outlasted(handle.address, undefined);
         states.set(handle.address, { state: "refused", refusal });
         continue;
      }
      if (!d) {
         states.set(handle.address, { state: "awaiting_build" });
         continue;
      }
      const found = generationOf(entries, handle, d, ctx.now);
      if (!("table" in found)) {
         if (found.problem) ctx.problem(handle.address, found.problem);
         states.set(handle.address, {
            state: "awaiting_build",
            ...(found.problem ? { problem: found.problem } : {}),
         });
         continue;
      }
      wanted.push({
         handle,
         named: found,
         last: ctx.served.get(handle.address),
         ...(outlasted ? { outlasted } : {}),
      });
   }
   if (wanted.length === 0) return states;
   let read: CatalogFacts;
   try {
      read = await ctx.readCatalog(wanted);
   } catch (error) {
      // A catalog that cannot be read says nothing of what it holds:
      // never "not found". A generation served here before keeps
      // serving; with none, readers are told to retry.
      const problem = ctx.unreadable(error, wanted.length);
      for (const { handle, last } of wanted) {
         const standing = last && ctx.standing(handle.address, last);
         states.set(
            handle.address,
            last && standing === "here"
               ? bound(
                    handle,
                    last,
                    `${problem}; generation ${last.generation} serves until it can`,
                 )
               : standing === "elsewhere"
                 ? LOST_ELSEWHERE
                 : { state: "catalog_unreadable", problem },
         );
      }
      return states;
   }
   ctx.readable();
   const { facts, tags, changing } = read;
   // Its table is one base table, and its snapshot exists, changed that
   // table, and is tagged with its address and generation (docs/
   // extracts.md, "Binding checks the echoed snapshot"): a tag alone
   // could be another table's commit.
   const listed = (g: ServedGeneration | undefined, address: string) =>
      g !== undefined &&
      facts.get(g.table)?.baseTable === true &&
      changing.get(g.table)?.has(g.snapshot) === true &&
      tags.get(g.snapshot)?.address === address &&
      tags.get(g.snapshot)?.generation === g.generation;
   // The catalog may list a build whose files are elsewhere, or be another
   // server's, with a build of its own at the same generation.
   const holds = (g: ServedGeneration | undefined, address: string) =>
      listed(g, address) &&
      ctx.standing(address, g!, tags.get(g!.snapshot)) === "here";
   for (const { handle, named, last, outlasted } of wanted) {
      if (outlasted && !holds(named, handle.address)) {
         // Only the generation the manifest binds outlasts the finding.
         states.set(handle.address, { state: "refused", refusal: outlasted });
         continue;
      }
      ctx.outlasted(handle.address, outlasted);
      if (holds(named, handle.address)) {
         ctx.served.set(handle.address, named!);
         states.set(handle.address, bound(handle, named!));
      } else if (holds(last, handle.address)) {
         ctx.problem(
            handle.address,
            `the generation its manifest entry names, ${named!.generation}, is not in the destination yet; generation ${last!.generation} serves until it is`,
         );
         states.set(handle.address, bound(handle, last!));
      } else if (
         listed(named, handle.address) ||
         // The catalog of the place it moved to does not know the build. Asked
         // with no commit: one at this snapshot would be of another table.
         ctx.standing(handle.address, named!) !== "here"
      ) {
         ctx.problem(
            handle.address,
            `the generation its manifest entry names, ${named!.generation}, ${ELSEWHERE}`,
         );
         states.set(handle.address, LOST_ELSEWHERE);
      } else {
         ctx.problem(
            handle.address,
            `the generation its manifest entry names, ${named!.generation}, is not in the destination as a base table`,
         );
         states.set(handle.address, {
            state: "awaiting_build",
            problem: "not found",
         });
      }
   }
   return states;
}
