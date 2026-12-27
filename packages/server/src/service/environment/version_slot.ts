// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import type { InputCheckState, InputVerdict } from "../inputs/verdict";
import { Lock } from "../locks";
import { logger } from "../../logger";
import { externalEnv } from "../../settings/external";
import type { TransientRetryEntry } from "../package/transient_retry";
import {
   isHostOwner,
   STANDALONE,
   type VersionOwner,
} from "../versions/version_owner";

/**
 * Where an aggregate is in its life (docs/design/server-domain.md §1.2,
 * SD-Q14). `creating`: reserved under its parent's registry lock and not yet
 * registered. `live`: registered. `deleting`: let go by the registry while
 * its locks are still held or awaited. `dead`: terminal; its registry entry
 * goes, and a later need of the name makes a new object.
 */
export type Life = "creating" | "live" | "deleting" | "dead";

/**
 * Why a version this cache does not hold is not loaded, when something other
 * than "never asked for" explains it: its last load failed, or it was taken
 * out of the cache under memory pressure, or because a rebind of its binding
 * failed. Held until the version next loads (or is put), so `/status` can
 * tell a version that will load on demand from one that cannot.
 */
export type NotLoadedCause =
   | { kind: "load_failed"; error: unknown }
   | { kind: "memory_unloaded" }
   | { kind: "bind_failed"; error: unknown };

/**
 * Where a version is in its loading (docs/design/server-domain.md §1.5): the
 * mirror of what the version cache holds for it, with the cause `/status`
 * reports for a version that is not loaded kept beside the phase. Deletion is
 * the slot's life, never a phase; `archived` is read from the row, never
 * mirrored.
 */
export type VersionPhase =
   | { kind: "registered"; cause: NotLoadedCause | null }
   | {
        kind: "loading";
        /** The cause reported while it loads: the one before the load. */
        prior: NotLoadedCause | null;
        /** The cache's generation the load started under. */
        generation: number;
     }
   | {
        kind: "serving";
        /**
         * A cause recorded while it served: a load that raced a publish's
         * copy and failed. A cause-less evict reports it, as the cache
         * always has (SD-G1 pins it).
         */
        stale: NotLoadedCause | null;
     };

/** The moves of a version's phase ({@link VersionSlot.apply}). */
type VersionPhaseEvent =
   /** A load started; `generation` is the cache's for the version. */
   | { type: "beginLoad"; generation: number }
   /** The load that started under `generation` was cached. */
   | { type: "loaded"; generation: number }
   /** A copy compiled elsewhere (a publish's) was cached. */
   | { type: "placed" }
   /** The load that started under `generation` failed for the version. */
   | { type: "loadFaulted"; generation: number; error: unknown }
   /**
    * A load made beside the one in flight under `generation` (off the
    * cache) failed for the version: the cause the load in flight reports
    * while it runs, and leaves if it ends without speaking.
    */
   | { type: "loadFaultedBeside"; generation: number; error: unknown }
   /**
    * The load that started under `generation` ended without speaking for
    * the version: an evict overtook it, or its failure was not the
    * version's.
    */
   | { type: "loadAborted"; generation: number }
   /** The copy served left the cache, released. */
   | { type: "evicted"; cause?: NotLoadedCause }
   /** The copy served left the cache, kept by a build that holds it. */
   | { type: "detached"; cause?: NotLoadedCause }
   /** Another copy took the served one's place (a load beside it). */
   | { type: "replaced" }
   /** Why it is not loaded, put back after a change was rolled back. */
   | { type: "restoreNotLoaded"; prior: NotLoadedCause | null }
   /** The version's row went: nothing explains it any more. */
   | { type: "forgetNotLoaded" };

/**
 * The cleanup events: each clears exactly the subset of the slot's state one
 * of today's cleanup paths clears (§1.5).
 */
export type VersionCleanupEvent =
   /**
    * A binding record discarded (forgetBindingRecord): its generation,
    * digest, passed-over generation, host refusals, the verdicts a later
    * load keeps and the copy a load accepted.
    */
   | { type: "recordDiscarded" }
   /**
    * Every record of the package retired (a package delete or reload,
    * forgetPackageBindingRecords): as `recordDiscarded`, and the query
    * re-check's cooldown.
    */
   | { type: "packageRetired" }
   /** The host mark forgotten (forgetHostMark, forgetPackageHostMarks). */
   | { type: "hostMarkCleared" }
   /**
    * The version was deleted, alone (onVersionDeleted) or with its package
    * (deletePackage): everything it held goes, timers included: its owner,
    * its binding record and verdicts, the query re-check's cooldown and
    * backoff, the timed re-check and its carried attempt, its bind attempts
    * and its transient retries.
    */
   | { type: "delete" }
   /**
    * The environment closed: every retry and timed re-check stopped, its
    * timers cleared, and the carried attempt dropped.
    */
   | { type: "closed" };

export type VersionSlotEvent = VersionPhaseEvent | VersionCleanupEvent;

type PhaseKind = VersionPhase["kind"];

/**
 * The phases each phase event may move from (§1.5). An event from any other
 * phase is a fault of the mirror: it throws under test, and production logs
 * it and leaves the phase as it was (SD-N3). Events that carry a generation
 * apply only to the load that started under it, so a load an evict overtook
 * never moves the phase of the load started after it.
 */
export const LEGAL_FROM: Readonly<
   Record<VersionPhaseEvent["type"], readonly PhaseKind[]>
> = {
   // A load starts on a version not held; one started while an overtaken
   // load still settles replaces it.
   beginLoad: ["registered", "loading"],
   // From serving: the load's copy replaces one a publish placed while it
   // ran (SD-RS-D17, mirrored).
   loaded: ["loading", "serving"],
   // A publish's copy, or a put racing a load (it keeps serving the copy
   // placed; the load's copy then replaces it, SD-RS-D17).
   placed: ["registered", "loading", "serving"],
   loadFaulted: ["loading", "serving"],
   loadFaultedBeside: ["loading"],
   loadAborted: ["loading", "registered", "serving"],
   evicted: ["serving", "loading", "registered"],
   detached: ["serving", "loading", "registered"],
   replaced: ["serving", "registered", "loading"],
   restoreNotLoaded: ["registered", "loading", "serving"],
   forgetNotLoaded: ["registered", "loading", "serving"],
};

/** Whether a phase move outside {@link LEGAL_FROM} throws: under test only. */
const strictPhaseMoves = externalEnv("NODE_ENV") === "test";

/** A binding record's applied state and the verdicts a version keeps (docs/inputs.md). */
interface VersionSlotInputs<C extends object = object> {
   /** The generation of the binding record last applied. */
   appliedGeneration?: number;
   /** A digest of that record: a retry of it applies nothing again. */
   appliedRecordDigest?: string;
   /** The generation of a record a load passed over for want of a contract. */
   passedOverGeneration?: number;
   /** The verdicts the version's last load reached, for that content only. */
   lastVerdicts?: {
      contentHash: string | undefined;
      verdicts: ReadonlyMap<string, InputVerdict>;
   };
   /** What its last check found, until the store has it. */
   unsavedCheck?: { contentHash: string; state: InputCheckState };
   /** The refusals its applied records set, for that content only. */
   hostRefusals?: {
      contentHash: string | undefined;
      verdicts: Map<string, InputVerdict>;
   };
   /** The query-started re-check's cooldown: when it last ran, and its backoff. */
   queryRecheck?: { at?: number; interval?: number };
   /** The attempt of a timed re-check under way, carried to the copy it loads. */
   refusedCarried?: number;
   /** A re-check under way. */
   recheck?: {
      /** The one running now. */
      running?: Promise<C>;
      /** The one after it, shared by all who asked while it ran and need reads newer than that. */
      next?: Promise<C>;
      /** Whether `next` was asked for by runs alone, which load nothing. */
      nextForRun?: { only: boolean };
      /** The running one is a background check or a run's, which never loads the version. */
      background?: true;
      /** Something asked for a check since the running one read. */
      again?: true;
      /** The verdicts of the copy it replaces, kept by the load. */
      previous?: { verdicts: ReadonlyMap<string, InputVerdict> | undefined };
      /** A query's warehouse rejection started it. */
      byQuery?: boolean;
   };
   /**
    * The timed re-check of a copy holding a refusal a missing table made,
    * or, with `sweep`, the opt-in sweep's re-check of a copy holding none.
    */
   refusedRecheck?: {
      copy: WeakRef<C>;
      attempt: number;
      timer: ReturnType<typeof setTimeout>;
      sweep?: boolean;
   };
}

/**
 * One version of a package (§1.5, SD-Q14), or the package's unversioned slot:
 * its locks, the lock on its rows and copy (`versionSlot`, SD-L3) and the
 * lock on its folder (`versionSlotFiles`, SD-L3′), and the runtime state the
 * environment holds for it. Keyed in its package by the version's spelling
 * key, so two spellings of one version (`1.0.0-RC1`, `1.0.0-rc1`) meet at
 * one slot. Made when one of its locks or its state is first needed, and let
 * go once neither lock is held or awaited and it holds no state, so version
 * strings that name nothing leave nothing behind.
 *
 * The state's fields are written by the environment as the maps it replaces
 * were, under the same locks; the phase moves only through {@link apply},
 * and the cleanup events clear exactly what today's cleanup paths clear.
 * The resident copy is the version cache's, never mirrored here.
 */
export class VersionSlot<C extends object = object> {
   readonly lock: Lock;
   readonly filesLock: Lock;
   /** Absent on the unversioned slot, whose phase is the package's lifecycle. */
   private phaseNow: VersionPhase | undefined;
   /** Binding records, verdicts and re-checks (docs/inputs.md). */
   inputs: VersionSlotInputs<C> = {};
   /**
    * Work a transient error stopped (a load, a rebind, a manifest bind), by
    * its retry key, each with its background retry's timer.
    */
   readonly retries = new Map<string, TransientRetryEntry>();
   /** For each manifest bind's retry, what the failures it counts were binding. */
   readonly bindAttempts = new Map<string, string>();
   /** Materializations of the version running now, and who waits for them. */
   readonly builds: {
      inFlight: number;
      waiters: Array<() => void>;
   } = { inFlight: 0, waiters: [] };
   readonly copies: {
      /**
       * The copy a load compiled and accepted, until a later load replaces
       * it; held weakly, so an evicted copy is not kept. Not necessarily
       * the one served.
       */
      accepted?: WeakRef<C>;
      /** Copies taken out of service while a build of the version ran. */
      retired: C[];
   } = { retired: [] };
   /**
    * Who controls the version (§1.4.1), as this server last read it from
    * the row or wrote it: `standalone` until a load reads a host's mark or
    * a host's bind or instructed run adopts it. The one home of ownership in
    * memory; every host-or-standalone branch asks its policy (ownerPolicy,
    * SD-H1). Unused on the unversioned slot, which has no owner.
    */
   owner: VersionOwner = STANDALONE;
   /**
    * The owner was changed here but its row write failed: the next bind
    * writes it again.
    */
   ownerUnrecorded = false;

   constructor(
      /** The package node's key and the version's spelling key. */
      readonly key: string,
      /** The version's id as first spelled here; undefined on the unversioned slot. */
      readonly versionId: string | undefined,
   ) {
      this.lock = new Lock("versionSlot", key);
      this.filesLock = new Lock("versionSlotFiles", key);
   }

   /** Whether either lock is held or awaited. */
   get locked(): boolean {
      return this.lock.isLocked() || this.filesLock.isLocked();
   }

   /** Whether it must be kept: a lock held or awaited, or state held. */
   get inUse(): boolean {
      return this.locked || this.holdsState;
   }

   /**
    * Whether any of its state is set. The copy a load accepted is not
    * state: it is held weakly, and matters only while the version loads or
    * serves, which the phase keeps.
    */
   get holdsState(): boolean {
      const phase = this.phaseNow;
      const i = this.inputs;
      return (
         (phase !== undefined &&
            !(phase.kind === "registered" && phase.cause === null)) ||
         this.retries.size > 0 ||
         this.bindAttempts.size > 0 ||
         this.builds.inFlight > 0 ||
         this.builds.waiters.length > 0 ||
         this.copies.retired.length > 0 ||
         isHostOwner(this.owner) ||
         this.ownerUnrecorded ||
         i.appliedGeneration !== undefined ||
         i.appliedRecordDigest !== undefined ||
         i.passedOverGeneration !== undefined ||
         i.lastVerdicts !== undefined ||
         i.unsavedCheck !== undefined ||
         i.hostRefusals !== undefined ||
         i.queryRecheck !== undefined ||
         i.refusedCarried !== undefined ||
         i.recheck !== undefined ||
         i.refusedRecheck !== undefined
      );
   }

   /** The version's phase; registered with no cause until one is recorded. */
   get phase(): VersionPhase {
      return this.phaseNow ?? { kind: "registered", cause: null };
   }

   /**
    * Why the version is not loaded, as `/status` reports it: the recorded
    * cause while it is registered, and the one before its load while it
    * loads. The version cache answers undefined for a version it holds.
    */
   get notLoadedCause(): NotLoadedCause | undefined {
      const phase = this.phase;
      if (phase.kind === "registered") return phase.cause ?? undefined;
      if (phase.kind === "loading") return phase.prior ?? undefined;
      return undefined;
   }

   /** The only mutator of the phase, and the cleanup events (§1.5). */
   apply(event: VersionSlotEvent): void {
      switch (event.type) {
         case "recordDiscarded":
            this.discardRecord();
            return;
         case "packageRetired":
            this.discardRecord();
            this.clearQueryRecheckAt();
            return;
         case "hostMarkCleared":
            this.owner = STANDALONE;
            this.ownerUnrecorded = false;
            return;
         case "delete":
            // Everything, timers included: nothing of the deleted version
            // runs or is reported after it, and one published again under
            // its id starts afresh.
            this.owner = STANDALONE;
            this.ownerUnrecorded = false;
            this.discardRecord();
            this.inputs.queryRecheck = undefined;
            this.inputs.refusedCarried = undefined;
            this.forgetTimers();
            this.bindAttempts.clear();
            if (this.inputs.recheck) this.inputs.recheck.previous = undefined;
            return;
         case "closed":
            this.forgetTimers();
            this.bindAttempts.clear();
            this.inputs.refusedCarried = undefined;
            return;
         default:
            this.movePhase(event);
      }
   }

   /**
    * Stop every timer this slot owns (the transient retries', the timed
    * re-check's), and drop the records they belong to.
    */
   private forgetTimers(): void {
      for (const entry of this.retries.values()) {
         if (entry.timer) clearTimeout(entry.timer);
      }
      this.retries.clear();
      const refused = this.inputs.refusedRecheck;
      if (refused) clearTimeout(refused.timer);
      this.inputs.refusedRecheck = undefined;
   }

   private discardRecord(): void {
      const i = this.inputs;
      i.appliedGeneration = undefined;
      i.appliedRecordDigest = undefined;
      i.passedOverGeneration = undefined;
      i.hostRefusals = undefined;
      i.lastVerdicts = undefined;
      i.unsavedCheck = undefined;
      this.copies.accepted = undefined;
   }

   private clearQueryRecheckAt(): void {
      const recheck = this.inputs.queryRecheck;
      if (!recheck) return;
      recheck.at = undefined;
      if (recheck.interval === undefined) this.inputs.queryRecheck = undefined;
   }

   private movePhase(event: VersionPhaseEvent): void {
      const from = this.phase;
      if (!LEGAL_FROM[event.type].includes(from.kind)) {
         const message = `Illegal version phase move: ${event.type} from ${from.kind} (${this.key})`;
         if (strictPhaseMoves) throw new Error(message);
         logger.error(message);
         return;
      }
      const next = nextPhase(from, event);
      if (next !== undefined) this.phaseNow = next;
   }
}

/** The cause a phase holds: reported while not served, kept while served. */
function causeOf(phase: VersionPhase): NotLoadedCause | null {
   if (phase.kind === "registered") return phase.cause;
   if (phase.kind === "loading") return phase.prior;
   return phase.stale;
}

/** `phase` with its cause set to `cause`. */
function withCause(
   phase: VersionPhase,
   cause: NotLoadedCause | null,
): VersionPhase {
   if (phase.kind === "registered") return { kind: "registered", cause };
   if (phase.kind === "loading") return { ...phase, prior: cause };
   return { kind: "serving", stale: cause };
}

/**
 * The phase `event` moves `from` to; undefined when it stays. The version
 * cache checks a load's generation before it reports `loaded` or
 * `loadFaulted`; `loadAborted` is checked here, so a load an evict overtook
 * never moves the phase of a load started after it.
 */
function nextPhase(
   from: VersionPhase,
   event: VersionPhaseEvent,
): VersionPhase | undefined {
   switch (event.type) {
      case "beginLoad":
         return {
            kind: "loading",
            prior: causeOf(from),
            generation: event.generation,
         };
      case "loaded":
      case "placed":
      case "replaced":
         return { kind: "serving", stale: null };
      case "loadFaulted": {
         const cause: NotLoadedCause = {
            kind: "load_failed",
            error: event.error,
         };
         return from.kind === "serving"
            ? { kind: "serving", stale: cause }
            : { kind: "registered", cause };
      }
      case "loadFaultedBeside":
         return from.kind === "loading" && from.generation === event.generation
            ? {
                 ...from,
                 prior: { kind: "load_failed", error: event.error },
              }
            : undefined;
      case "loadAborted":
         return from.kind === "loading" && from.generation === event.generation
            ? { kind: "registered", cause: from.prior }
            : undefined;
      case "evicted":
      case "detached":
         // Only a copy held leaves; a load in flight is overtaken, and says
         // so itself (loadAborted), with the cause it had.
         if (from.kind !== "serving") return undefined;
         return { kind: "registered", cause: event.cause ?? from.stale };
      case "restoreNotLoaded": {
         if (from.kind === "serving") return withCause(from, null);
         const now = causeOf(from);
         // An unload since (memory pressure, a failed rebind) is kept: it
         // happened beside the change, and says why itself.
         if (
            now !== null &&
            now !== event.prior &&
            now.kind !== "load_failed"
         ) {
            return undefined;
         }
         return withCause(from, event.prior);
      }
      case "forgetNotLoaded":
         return withCause(from, null);
   }
}
