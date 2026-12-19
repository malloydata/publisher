// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * An incremental source's declaration as data: what its `refresh=`,
 * `watermark=` and `merge_key=` keys resolved to on the compiled source, the
 * strategy they imply, what is malformed, and, for a `#(materialize)` source,
 * its rolling windows and a pair table's delta layout.
 *
 * The planner resolves it (`plan/incremental_declaration.ts`) and judges it
 * (`plan/incremental_policy.ts`); the run reads it to seed or advance a table
 * (`run/incremental_build.ts`, `run/incremental_apply.ts`).
 *
 * Pure.
 */

import { isGeneration } from "./generation";
import type { RollingWindow } from "./read_time_terms";
import type { IncrementalStrategy, LedgerEntry } from "./types";

/** The `refresh=` values a declaration may give; unset means "full". */
export const REFRESH_MODES = ["full", "incremental"] as const;

/** What a declared name turned out to be on the compiled source. */
export type ResolvedName =
   | {
        name: string;
        kind: "dimension" | "aggregate";
        /** The column's Malloy type (`date`, `timestamp`, `number`, …). */
        malloyType: string;
     }
   | { name: string; kind: "unresolved" };

/** A key whose VALUE is unusable, as opposed to absent. */
export interface MalformedValue {
   key: "refresh" | "watermark" | "merge_key" | "lookback";
   problem:
      | "array" // tag-array form: watermark=["a","b"]
      | "empty" // empty string: watermark=""
      | "empty-entry" // an empty name in the list: merge_key=["a","","b"]
      | "duplicate"; // a repeated name: merge_key=["a","a"]
   /** The offending name, when one name of several is at fault. */
   detail?: string;
}

export interface IncrementalDeclaration {
   /** The effective `refresh=` value verbatim; undefined when unset. */
   refresh?: string;
   /** True only when `refresh=` is exactly `"incremental"`. */
   incremental: boolean;
   /** Set when `refresh=` is declared but outside {full, incremental}. */
   invalidRefresh?: string;
   /** Whether the key is present on the raw tag, whatever its value's shape. */
   declaredWatermark: boolean;
   declaredMergeKey: boolean;
   /** Whether `lookback=` is present on the raw tag; absent reads as false. */
   declaredLookback?: boolean;
   /**
    * `lookback=` as written, and in seconds when it reads as a duration
    * (domain/freshness.ts, `durationSeconds`); undefined when not declared or
    * malformed. A delta starts this far below the newest stored watermark.
    */
   lookback?: { text: string; seconds?: number };
   /** The watermark, resolved against the output schema. */
   watermark?: ResolvedName;
   /** Whether the watermark's type supports a `<` range. */
   watermarkOrderable: boolean;
   /** `merge_key=` as a list, in declared order, each resolved. */
   mergeKeys: ResolvedName[];
   /**
    * The source's own columns its stripped dynamic terms constrain. A
    * `merge_key=` is chosen against the source filtered to one caller, but the
    * stored table holds every caller's rows; these columns restore the intended
    * relation inside the merge's match.
    */
   scopeColumns: string[];
   /**
    * True when a stripped term contributes no column of this source (it reaches
    * through a join, or its field usage could not be read). A caller must refuse,
    * never partially scope: scoping by the other terms alone still matches across
    * callers.
    */
   scopeIncomplete: boolean;
   /** True when `merge_key=` repeats the watermark dimension. */
   watermarkInMergeKeys: boolean;
   /**
    * The strategy the keys imply, present only when the declaration is coherent
    * enough to derive one (incremental + a resolved watermark).
    */
   strategy?: IncrementalStrategy;
   malformed: MalformedValue[];
   /** Unrecognized persist-tag keys, in tag order. */
   unknownKeys: string[];
   /**
    * Names of `calculate:` (window) fields anywhere in the query definition.
    * Presence alone gates an incremental source for now (see the publish rules).
    */
   calculateFields: string[];
   /** Output column names, for "did you mean" context in messages. */
   outputColumns: string[];
   /**
    * A `#(materialize)` source's rolling windows (rolling_window.ts), set from
    * its plan's read-time terms by `collectIncrementalDeclarations`: each
    * refresh deletes the rows below every window's new lower bound.
    */
   rollingWindow?: RollingWindow[];
}

/**
 * The code on the warning for an incremental source's late rows: what the
 * late-row check found below a delta (`LateRows`, domain/types.ts), raised
 * while the run that found them is bound.
 */
export const INCREMENTAL_LATE_ROWS_CODE = "incremental-late-rows";

/**
 * The code on the warning for an incremental source whose `merge_key=` a
 * delta found repeated in the source's rows: its delta is rolled back and
 * the source rebuilt in full (`merge_key_not_unique`), on every refresh whose
 * delta repeats a key.
 */
export const INCREMENTAL_MERGE_KEY_NOT_UNIQUE_CODE =
   "incremental-merge-key-not-unique";

/**
 * The code on the warning for an incremental source a check of its refresh
 * could not run on, so it is rebuilt in full on every refresh until it can:
 * the repeated-key check after a merge source's full rebuild, or the read of
 * a delta's column types.
 */
export const INCREMENTAL_CHECK_FAILED_CODE = "incremental-check-failed";

/** A check an incremental refresh runs whose failure rebuilds in full. */
export type IncrementalCheck = "merge_key" | "delta_types";

/**
 * What a run found of one source's incremental check (see
 * IncrementalRunContext.noteIncrementalCheck): passed, a merge key repeated
 * in the source, or the check failed with an error's code (errorCodeOf,
 * never its message).
 */
export type IncrementalCheckFinding =
   | { check: IncrementalCheck; outcome: "passed" }
   | { check: "merge_key"; outcome: "not_unique" }
   | { check: IncrementalCheck; outcome: "failed"; errorCode: string };

/**
 * The code on the warning for an incremental extension the newest run
 * rebuilt in full because no record said which build of its parent's table
 * it last read (step reason `upstream_generation_skipped`).
 */
export const MATERIALIZE_EXTENSION_GENERATION_UNPROVEN_CODE =
   "materialize-extension-generation-unproven";

/**
 * Which build of its parent's table an extension's boundary was reached
 * over: the parent's `generation` when it was read, counted at the parent's
 * address (`sourceEntityId`), with what else the parent's entry recorded.
 */
export type LedgerParent = NonNullable<LedgerEntry["parent"]>;

/**
 * One delta of an incremental table since its last full rebuild, as its
 * ledger's opaque `advances` key lists it: the generation of the build it
 * started from (`from`), the generation it wrote (`generation`), and the
 * lowest watermark it restated (`start`, of type `startType`). An extension
 * that last read generation g re-reads the parent from no later than the
 * lowest `start` of the deltas that wrote a later one ({@link LedgerAdvanceChain}).
 */
interface LedgerAdvance {
   from: number;
   generation: number;
   start: string;
   startType: string;
}

/**
 * An incremental table's history since its last full rebuild, as its
 * ledger's opaque `seededGeneration` and `advances` keys hold it: the
 * generation that rebuild wrote (or, on a table rebuilt before these keys
 * existed, the generation its first recorded delta started from), and the
 * deltas since, oldest first, at most {@link LEDGER_ADVANCES_CAP}. Every
 * generation counts at the table's own address.
 *
 * Publisher-owned: written by a run, echoed verbatim by a host. A host is not
 * trusted, and a forged list can make an extension skip a reseed it needs,
 * as a forged `coveredThrough` already can; nothing defends against it
 * beyond that trust model.
 */
export interface LedgerAdvanceChain {
   seededGeneration: number;
   advances: LedgerAdvance[];
}

/**
 * The most deltas a ledger lists since its last full rebuild. An extension
 * that last read its parent before the oldest one listed rebuilds in full.
 */
export const LEDGER_ADVANCES_CAP = 8;

/**
 * The `seededGeneration` and `advances` keys of a ledger entry (or its
 * extension keys), when both are present and well formed; anything else,
 * the run-keyed history a release before generations wrote among it, reads
 * as absent, which proves nothing.
 */
export function readAdvanceChain(
   raw: Readonly<Record<string, unknown>> | undefined,
): LedgerAdvanceChain | undefined {
   if (!generationKeysCurrent(raw)) return undefined;
   const seededGeneration = raw?.seededGeneration;
   const advances = raw?.advances;
   if (!isGeneration(seededGeneration)) return undefined;
   if (!Array.isArray(advances) || advances.length > LEDGER_ADVANCES_CAP) {
      return undefined;
   }
   const out: LedgerAdvance[] = [];
   for (const a of advances) {
      if (typeof a !== "object" || a === null) return undefined;
      const { from, generation, start, startType } = a as Record<
         string,
         unknown
      >;
      if (
         !isGeneration(from) ||
         !isGeneration(generation) ||
         typeof start !== "string" ||
         typeof startType !== "string"
      ) {
         return undefined;
      }
      out.push({ from, generation, start, startType });
   }
   return { seededGeneration, advances: out };
}

/**
 * The generation of the build that last wrote a ledger entry's table, as
 * its opaque `generation` key records it (counted at the table's own
 * address), when it does: a delta's or a rebuild's, kept by a refresh that
 * applied nothing.
 */
export function ledgerGeneration(
   raw: Readonly<Record<string, unknown>> | undefined,
): number | undefined {
   if (!generationKeysCurrent(raw)) return undefined;
   const generation = raw?.generation;
   return isGeneration(generation) ? generation : undefined;
}

/**
 * The ledger key that pairs the generation keys (`generation`,
 * `seededGeneration`, `advances`) with the `advancedBy` they were written
 * beside. A release before generations carries keys it does not know
 * unchanged while it rewrites `advancedBy`, so after a rollback and a
 * refresh there, the generation keys describe a build that no longer
 * wrote the table.
 */
export const LEDGER_GENERATION_ADVANCED_BY = "generationAdvancedBy";

/**
 * Whether a ledger entry's generation keys still describe the build that
 * last advanced it: its `advancedBy` is the one they were written beside
 * ({@link LEDGER_GENERATION_ADVANCED_BY}). Otherwise they read as absent,
 * which proves nothing, so an extension rebuilds rather than taking deltas
 * over rows an older release restated.
 */
function generationKeysCurrent(
   raw: Readonly<Record<string, unknown>> | undefined,
): boolean {
   return raw?.[LEDGER_GENERATION_ADVANCED_BY] === raw?.advancedBy;
}

/** One extension whose last-read parent build no record names. */
export interface UnprovenGeneration {
   sourceName: string;
   sourceEntityId: string;
   parentName: string;
}
