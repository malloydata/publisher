// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What the binding coordinator reads and calls on a loaded copy, declared
 * here so `service/environment/binding/` stays a leaf of the import graph: it imports
 * nothing outside this directory, and the copy (`Package`) and its
 * materialization satisfy these shapes structurally.
 */

/** A tier's entries, by source entity id: a database manifest or extract entries. */
export type BindEntries = Readonly<Record<string, unknown>>;

/** A bound extract entry, as a reload's copy reports it. */
export interface BoundExtractEntry {
   readonly sourceEntityId?: string;
   readonly physicalTableName: string;
}

/** A bind's update of the bound state (`BindingLifecycle.bindCompiled`). */
export interface BindableUpdate {
   database?: BindEntries;
   observed?: unknown;
   extracts?: BindEntries;
}

/** The binding of one copy (`BindingLifecycle`). */
export interface BindableBinding {
   hasBoundTableNameManifest(): boolean;
   servedTableIds(): ReadonlySet<string>;
   readDatabaseColumns(entries: BindEntries): Promise<unknown>;
   markServingLive(): void;
   markStoreBound(): void;
   markManifestBindFailed(): void;
   recordManifestBound(key: string): void;
}

/** One copy's materialization (`PackageMaterialization`). */
export interface BindableMaterialization {
   readonly binding: BindableBinding;
   hasBoundExtractEntries(): boolean;
   boundTables(): {
      boundDatabaseEntries(): BindEntries | undefined;
      boundExtractEntries(): readonly BoundExtractEntry[];
   };
   bindCompiled(update: BindableUpdate): Promise<void>;
   markManifestBound(
      uri: string,
      digest?: string,
      held?: ReadonlyMap<string, string>,
   ): void;
   markManifestSkippedUnderSimulation(): void;
}

/** A loaded copy (`Package`). */
export interface BindableCopy {
   getPackageName(): string;
   getVersionId(): string | undefined;
   getManifestLocation(): string | null | undefined;
   materialization(): BindableMaterialization;
   reloadAllModels(
      entries: BindEntries,
      options?: {
         ifChanged?: boolean;
         refuseTransientlyUnread?: ReadonlySet<string>;
         extracts?: BindEntries;
         onCommit?: () => void;
      },
   ): Promise<boolean>;
}

/** The message of a thrown value, for a log. */
export function messageOf(error: unknown): string {
   return error instanceof Error ? error.message : String(error);
}
