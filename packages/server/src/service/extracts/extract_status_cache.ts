// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * `/status`'s extract states for one package (`ExtractStatusCache`):
 * answered from memory, read again in the background once a second old or
 * once the bound entries change, each read bounded, and reads that hang
 * capped, so an unreachable catalog neither stalls `/status` nor piles up
 * reads behind it.
 */

import { outsideQueryPin } from "./extract_pin";
import type { components } from "../../api";
import type { ManifestEntry } from "../materialization/domain/types";
import { entryGeneration } from "../materialization/domain/extract_generation";

type ExtractStatus = components["schemas"]["ExtractStatus"];

/** At most this many statuses reads hang at once, whatever their age. */
export const MAX_HUNG_STATUS_READS = 4;

/**
 * Whether a new statuses read may start, given when each read that hung
 * (abandoned at its bound, not yet settled) started: freely below two;
 * at two or more only once the oldest has hung past three ceilings
 * (`abandonMs` each), so reads that never settle cannot freeze `/status`;
 * and never at {@link MAX_HUNG_STATUS_READS}, a freeze the age text then
 * shows.
 */
export function mayStartStatusRead(
   hungSince: readonly number[],
   now: number,
   abandonMs: number,
): boolean {
   if (hungSince.length < 2) return true;
   if (hungSince.length >= MAX_HUNG_STATUS_READS) return false;
   return now - Math.min(...hungSince) >= 3 * abandonMs;
}

/**
 * `statuses`, read `ageMs` ago, as `/status` answers them: as they are while
 * fresh (within `freshMs`), otherwise each with its age in `problem`, saying
 * whether reading them again failed (`failedSince`: a read since failed
 * fast) or has not finished (reads hang).
 */
export function agedStatuses(
   statuses: readonly ExtractStatus[],
   ageMs: number,
   freshMs: number,
   failedSince: boolean,
): ExtractStatus[] {
   if (ageMs <= freshMs) return [...statuses];
   const age = Math.round(ageMs / 1000);
   const note = failedSince
      ? `these states were read ${age}s ago, and could not be read again since`
      : `these states were read ${age}s ago, and reading them again has not finished`;
   return statuses.map((s) => ({
      ...s,
      problem: `${s.problem ? `${s.problem}; ` : ""}${note}`,
   }));
}

/** What the cache reads: the binding's states, and the bound extract entries. */
export interface ExtractStatusSource {
   statuses(): Promise<ExtractStatus[]>;
   boundEntries(): readonly ManifestEntry[];
   /** Told of a read that failed or was abandoned at its bound. */
   readFailed(error: unknown): void;
}

/** How old states may be, how long one read may take, and how long an abandoned one holds the next off. */
export interface ExtractStatusTiming {
   staleMs: number;
   timeoutMs: number;
   abandonMs: number;
}

const TIMING: ExtractStatusTiming = {
   staleMs: 1000,
   timeoutMs: 10_000,
   abandonMs: 60_000,
};

export class ExtractStatusCache {
   private cache:
      | { at: number; bound: string; statuses: ExtractStatus[] }
      | undefined;
   private refreshing: Promise<void> | undefined;
   /** A read abandoned at its bound, while it still runs. */
   private abandoned: Promise<unknown> | undefined;
   /** When each read abandoned at its bound and not yet settled started. */
   private hungSince: number[] = [];
   /** Whether a read failed fast (not hung) since the cache was read. */
   private failedSince = false;

   constructor(
      private readonly source: ExtractStatusSource,
      private readonly timing: ExtractStatusTiming = TIMING,
   ) {}

   /** Read the states again; `bound` is the bound entries they are read under. */
   refresh(bound?: string): Promise<void> {
      if (this.refreshing) return this.refreshing;
      if (
         this.abandoned ||
         !mayStartStatusRead(this.hungSince, Date.now(), this.timing.abandonMs)
      ) {
         return Promise.resolve();
      }
      let timedOut = false;
      let timer: ReturnType<typeof setTimeout> | undefined;
      const read = this.source.statuses();
      const bounded = new Promise<never>((_, reject) => {
         timer = setTimeout(() => {
            timedOut = true;
            this.abandon(read);
            reject(new Error("extract status read timed out"));
         }, this.timing.timeoutMs);
      });
      this.refreshing = Promise.race([read, bounded])
         .then(
            (statuses) => {
               this.cache = {
                  at: Date.now(),
                  bound: bound ?? this.cache?.bound ?? "",
                  statuses,
               };
               this.failedSince = false;
            },
            (error: unknown) => {
               if (!timedOut) this.failedSince = true;
               this.source.readFailed(error);
            },
         )
         .finally(() => {
            clearTimeout(timer);
            this.refreshing = undefined;
         });
      return this.refreshing;
   }

   /**
    * Each target's state as last read, or undefined when none is read: a
    * state a second old, or read under other bound entries, is read again
    * in the background. Read under other bound entries, a generation it
    * reports may no longer be the one bound: each reports the generation
    * the bound entries name now, as not yet verified here.
    */
   now(): ExtractStatus[] | undefined {
      const cache = this.cache;
      const entries = this.source.boundEntries();
      const bound = JSON.stringify(
         // Every field a generation is read from, its top-level `generation`
         // included (namedGeneration).
         entries.map((e) => [
            e.physicalTableName,
            e.dataAsOf,
            e.generation,
            e.extract,
         ]),
      );
      if (
         !cache ||
         cache.bound !== bound ||
         Date.now() - cache.at > this.timing.staleMs
      ) {
         // A background read that outlives its caller: never under a
         // query's pin.
         void outsideQueryPin(() => this.refresh(bound));
      }
      if (!cache || cache.statuses.length === 0) return undefined;
      if (cache.bound === bound) {
         return agedStatuses(
            cache.statuses,
            Date.now() - cache.at,
            2 * this.timing.timeoutMs,
            this.failedSince,
         );
      }
      const named = new Map(
         entries.flatMap((e) =>
            e.extract ? [[e.extract.address, entryGeneration(e)]] : [],
         ),
      );
      return cache.statuses.map((s) => {
         if (s.state === "refused") return s;
         const {
            physicalTableName: _t,
            destination: _d,
            generation: _g,
            dataAsOf: _a,
            snapshot: _s,
            manifestGeneration: _m,
            problem: _p,
            expiresAt: _e,
            ...rest
         } = s;
         const generation = named.get(s.address);
         return {
            ...rest,
            state: "awaiting_build" as const,
            ...(generation !== undefined
               ? {
                    manifestGeneration: generation,
                    problem: `the bound manifest names generation ${generation}, not yet verified on this replica`,
                 }
               : {}),
         };
      });
   }

   /**
    * Count `read` as hung until it settles, and hold the next read off
    * until it does, or until its ceiling: a read that never returns must
    * not stop refreshes for good.
    */
   private abandon(read: Promise<unknown>): void {
      const started = Date.now() - this.timing.timeoutMs;
      this.hungSince.push(started);
      void read
         .catch(() => undefined)
         .finally(() => {
            const at = this.hungSince.indexOf(started);
            if (at >= 0) this.hungSince.splice(at, 1);
         });
      let ceiling: ReturnType<typeof setTimeout> | undefined;
      const abandoned: Promise<unknown> = Promise.race([
         read.catch(() => undefined),
         new Promise<void>((resolve) => {
            ceiling = setTimeout(resolve, this.timing.abandonMs);
            ceiling.unref?.();
         }),
      ]).finally(() => {
         clearTimeout(ceiling);
         if (this.abandoned === abandoned) this.abandoned = undefined;
      });
      this.abandoned = abandoned;
   }
}
