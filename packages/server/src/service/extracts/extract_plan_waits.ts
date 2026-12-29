// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What one extract plan waits for databases that do not answer. Each wait has
 * its own limit ({@link DEFAULT_DESCRIBE_TIMEOUT_MS}); here their sum has one
 * too, however many extracts such a database has. Time that a database takes
 * to answer is not counted, so a large package is planned in full.
 *
 * An extract that ran into a limit is late, and so is every extract of a
 * connection that was silent, until it answers one: later plans ask them
 * first, in turn, and wait for them out of a share of their own. So reads that
 * never end keep the others unplanned only until each such connection was
 * found, and each such read of one that otherwise answers: at worst one in
 * each plan.
 */

import type { ExtractDeclaration } from "./extract_scan";
import {
   DEFAULT_DESCRIBE_TIMEOUT_MS,
   DescribeDeadline,
   DescribeTimeoutError,
} from "./describe_timeout";

const WAIT_MS = DEFAULT_DESCRIBE_TIMEOUT_MS;

/** What each kind of wait may lose, in one plan, to waits that ran out: two minutes in all. */
const SHARE_MS = {
   /** Reads of extracts that are not late. */
   reads: 2 * WAIT_MS,
   /** Reads of late ones, and of the package's texts, which read them all. */
   lateReads: WAIT_MS,
   /** Comparisons with the live query, which compile a whole file. */
   comparisons: WAIT_MS,
};
type Share = keyof typeof SHARE_MS;

/** Not asked in this plan, whose waits were used up: its database may well answer. */
export class NotAskedYetError extends DescribeTimeoutError {}

/** The extracts that ran into a limit, and the silent connections, kept from plan to plan. */
export class LateExtracts {
   private readonly since = new WeakMap<ExtractDeclaration, number>();
   private readonly silent = new Map<
      string,
      { since: number; config: unknown }
   >();
   private count = 0;

   /** `configOf` a connection is another once it is edited: it is then not known to be silent. */
   constructor(
      private readonly configOf: (name: string) => unknown = () => {},
   ) {}

   has(d: ExtractDeclaration): boolean {
      return this.since.has(d);
   }

   /** `d` ran into a limit; `origin`, where given, is silent. */
   add(d: ExtractDeclaration, origin?: string): void {
      this.since.set(d, ++this.count);
      if (origin !== undefined) {
         const config = this.configOf(origin);
         this.silent.set(origin, { since: this.count, config });
      }
   }

   isSilent(origin: string): boolean {
      return this.silentSince(origin) > 0;
   }

   answered(origin: string): void {
      this.silent.delete(origin);
   }

   private silentSince(origin: string): number {
      const silent = this.silent.get(origin);
      return silent?.config === this.configOf(origin)
         ? (silent?.since ?? 0)
         : 0;
   }

   delete(d: ExtractDeclaration): void {
      this.since.delete(d);
   }

   /**
    * `items` with the late extracts' last, by when each, or a connection it
    * reads, was last late: each has its turn. Of one connection's, those that
    * were not late themselves come first.
    */
   last<T>(
      items: Iterable<T>,
      of: (item: T) => ExtractDeclaration,
      originsOf: (d: ExtractDeclaration) => Iterable<string> = () => [],
   ): T[] {
      return [...items]
         .map((item) => {
            const own = this.since.get(of(item)) ?? 0;
            const origins =
               this.silent.size === 0
                  ? []
                  : [...originsOf(of(item))].map((o) => this.silentSince(o));
            return { item, own, at: Math.max(own, ...origins) };
         })
         .sort((a, b) => a.at - b.at || a.own - b.own)
         .map(({ item }) => item);
   }
}

export class ExtractPlanWaits {
   private readonly lost: Record<Share, number> = {
      reads: 0,
      lateReads: 0,
      comparisons: 0,
   };
   /** The connections not waited for again in this plan, but for late extracts. */
   private readonly silent = new Set<string>();
   /** The connections that answered a read in this plan. */
   private readonly answered = new Set<string>();
   /** The extracts whose own read ran into its limit in this plan. */
   private readonly givenUp = new Set<ExtractDeclaration>();

   constructor(
      /** The databases `d` reads, through the copies it reads too. */
      private readonly originsOf: (
         d: ExtractDeclaration,
      ) => ReadonlySet<string>,
      private readonly lateReads: LateExtracts,
      private readonly lateComparisons: LateExtracts,
   ) {}

   /** The late ones of `all`, by turn, each only if it is still late once those before it were asked. */
   *lateOnes(all: readonly ExtractDeclaration[]): Iterable<ExtractDeclaration> {
      for (const d of this.lateReads.last(all, (one) => one, this.originsOf)) {
         if (this.isLate(d)) yield d;
      }
   }

   private isLate(d: ExtractDeclaration): boolean {
      return this.lateReads.has(d) || this.readsSilent(d);
   }

   /**
    * `items` in the order to compare their extracts in, the late ones last, and
    * after them those of a file where one of `all` reads a silent connection.
    */
   toCompare<T>(
      items: Iterable<T>,
      of: (item: T) => ExtractDeclaration,
      all: readonly ExtractDeclaration[],
   ): T[] {
      const files = new Set(
         all.filter((d) => this.readsSilent(d)).map((d) => d.modelPath),
      );
      const isLast = (item: T) => Number(files.has(of(item).modelPath));
      return this.lateComparisons
         .last(items, of)
         .sort((a, b) => isLast(a) - isLast(b));
   }

   /** Whether a read of one of `all` would wait for what is known not to answer. */
   meetsSilence(all: readonly ExtractDeclaration[]): boolean {
      return this.givenUp.size > 0 || all.some((d) => this.readsSilent(d));
   }

   private readsSilent(d: ExtractDeclaration): boolean {
      return [...this.originsOf(d)].some((o) => this.lateReads.isSilent(o));
   }

   /**
    * `work`, which reads `d`'s databases alone, within a wait's limit. Not
    * started, and a {@link DescribeTimeoutError}, once `d` or its connection
    * ran into a limit in this plan, or its share is used up.
    */
   async ownRead<T>(d: ExtractDeclaration, work: () => Promise<T>): Promise<T> {
      this.assertWorthAWait(d);
      const wasLate = this.lateReads.has(d);
      const origin = soleOriginOf(d);
      const deadline = this.deadline(
         this.isLate(d) ? "lateReads" : "reads",
         d.queryName,
         () => {
            // A late one's wait says nothing new of its connection, nor does
            // any where the connection answers other reads.
            const isSilent =
               origin !== undefined &&
               !this.answered.has(origin) &&
               (!wasLate || this.lateReads.isSilent(origin));
            this.lateReads.add(d, isSilent ? origin : undefined);
            this.givenUp.add(d);
            if (isSilent) this.silent.add(origin);
         },
      );
      const read = await deadline.bound(d.queryName, work());
      this.lateReads.delete(d);
      if (origin) this.answered.add(origin);
      for (const name of d.readsConnections) this.lateReads.answered(name);
      return read;
   }

   /**
    * A deadline to compare `d` with its live query, compiled in a file that
    * declares `beside`; throws as {@link ownRead} does.
    */
   comparison(
      d: ExtractDeclaration,
      beside: Iterable<ExtractDeclaration>,
   ): DescribeDeadline {
      for (const one of [d, ...beside]) this.assertWorthAWait(one);
      return this.deadline("comparisons", d.queryName, () =>
         this.lateComparisons.add(d),
      );
   }

   /** A deadline to make the package's texts, which read every extract's databases. */
   texts(): DescribeDeadline {
      return this.deadline("lateReads", "the package's extracts");
   }

   private assertWorthAWait(d: ExtractDeclaration): void {
      const silent = this.givenUp.has(d)
         ? d.queryName
         : this.lateReads.has(d)
           ? undefined
           : [...this.originsOf(d)].find((name) => this.silent.has(name));
      if (silent !== undefined) throw new DescribeTimeoutError(silent, WAIT_MS);
   }

   private deadline(
      share: Share,
      what: string,
      late: () => void = () => {},
   ): DescribeDeadline {
      const ms = Math.min(WAIT_MS, SHARE_MS[share] - this.lost[share]);
      if (ms <= 0) throw new NotAskedYetError(what, SHARE_MS[share]);
      let told = false;
      return new DescribeDeadline(ms, () => {
         if (told) return;
         told = true;
         this.lost[share] += ms;
         late();
      });
   }
}

/** The one connection that a read of `d` can wait for; none where it reads several, or a copy, whose own database it can be. */
function soleOriginOf(d: ExtractDeclaration): string | undefined {
   return d.copies?.length || d.readsConnections.length !== 1
      ? undefined
      : d.readsConnections[0];
}
