// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { logger } from "../../logger";
import type { Version } from "../../storage/DatabaseInterface";

/** One package's version rows, as `/status` lists them. */
export interface StatusVersionRecords {
   latest: string | null;
   /** In the registry's order: oldest publish first. */
   versions: Version[];
}

/**
 * What `GET /status` answers from, kept current as the environment changes so
 * that a poll builds nothing, reads no database and loads nothing.
 *
 * The expensive half of a status entry: each versioned package's registry
 * rows and `latest`, read once when the environment's versions are bound and
 * again after every write to them.
 *
 * The cheap half, what a reconcile reads (`status`, the manifest binding
 * with its URI and digest), is read live on each poll from what the
 * environment already holds.
 */
export class StatusSnapshot {
   private readonly versionRecords = new Map<string, StatusVersionRecords>();
   /** Orders version reads: each takes a ticket when it starts. */
   private tickets = 0;
   /** The ticket of the newest read that landed, per package. */
   private readonly landed = new Map<string, number>();
   /** Packages whose latest read failed, so their rows may be out of date. */
   private readonly dirty = new Set<string>();
   /**
    * The ticket of the newest read that failed, per package: a read that
    * started before it and lands after it leaves the package dirty.
    */
   private readonly failed = new Map<string, number>();

   constructor(private readonly environmentName: string) {}

   /** Take a ticket before a read of version rows starts. */
   ticket(): number {
      return ++this.tickets;
   }

   /**
    * Every package's version rows, read with `ticket`. A package a newer read
    * already landed for keeps those rows; every other package, listed or not,
    * takes what this read found.
    */
   replaceVersionRecords(
      rows: ReadonlyArray<Version & { latest: string | null }>,
      ticket: number,
   ): void {
      const read = new Map<string, StatusVersionRecords>();
      for (const row of rows) {
         const records = read.get(row.packageName) ?? {
            latest: row.latest,
            versions: [],
         };
         const { latest: _latest, ...version } = row;
         records.versions.push(version);
         read.set(row.packageName, records);
      }
      for (const packageName of new Set([
         ...this.versionRecords.keys(),
         ...read.keys(),
         ...this.dirty,
      ])) {
         this.land(packageName, read.get(packageName), ticket);
      }
   }

   /**
    * Re-read one package's version rows with `read`. Reads of one package land
    * in the order they started, so a slow read never puts back rows a later
    * write replaced. A failed read keeps the rows held, and marks the package
    * dirty until a later read of it lands. Returns whether this read landed.
    */
   async refreshVersionRecords(
      packageName: string,
      read: () => Promise<StatusVersionRecords>,
   ): Promise<boolean> {
      const ticket = this.ticket();
      let records: StatusVersionRecords;
      try {
         records = await read();
      } catch (error) {
         this.failed.set(
            packageName,
            Math.max(this.failed.get(packageName) ?? 0, ticket),
         );
         if ((this.landed.get(packageName) ?? 0) < ticket) {
            this.dirty.add(packageName);
         }
         logger.warn("Could not refresh a package's versions for /status", {
            environmentName: this.environmentName,
            packageName,
            error: error instanceof Error ? error.message : String(error),
         });
         return false;
      }
      return this.land(packageName, records, ticket);
   }

   /** Packages whose rows a failed read left possibly out of date. */
   dirtyPackages(): string[] {
      return [...this.dirty];
   }

   /** The package's version rows as last read, or undefined when it has none. */
   versionsOf(packageName: string): readonly Version[] | undefined {
      return this.versionRecords.get(packageName)?.versions;
   }

   /**
    * The package's `latest` as last read: null when it has none, undefined
    * when its rows have not been read.
    */
   latestOf(packageName: string): string | null | undefined {
      return this.versionRecords.get(packageName)?.latest;
   }

   /** Whether the package has any version row. */
   isVersioned(packageName: string): boolean {
      return this.versionRecords.has(packageName);
   }

   /** Whether the version's row is among those last read. */
   hasVersion(packageName: string, versionId: string): boolean {
      return (
         this.versionRecords
            .get(packageName)
            ?.versions.some((version) => version.versionId === versionId) ??
         false
      );
   }

   /**
    * Every version row with its package's `latest`, in the registry's order
    * (package name, then publish order).
    */
   versionRows(): Array<Version & { latest: string | null }> {
      return [...this.versionRecords.entries()]
         .sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0))
         .flatMap(([, { latest, versions }]) =>
            versions.map((version) => ({ ...version, latest })),
         );
   }

   private land(
      packageName: string,
      records: StatusVersionRecords | undefined,
      ticket: number,
   ): boolean {
      if ((this.landed.get(packageName) ?? 0) > ticket) return false;
      this.landed.set(packageName, ticket);
      // Only a read newer than the last that failed clears it: reads can
      // finish out of the order they started in.
      if ((this.failed.get(packageName) ?? 0) < ticket) {
         this.dirty.delete(packageName);
      }
      if (records === undefined || records.versions.length === 0) {
         this.versionRecords.delete(packageName);
      } else {
         this.versionRecords.set(packageName, records);
      }
      return true;
   }
}
