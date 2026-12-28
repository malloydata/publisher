// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What the binding coordinator reads and calls on a loaded copy, declared
 * here so `service/environment/binding/` stays a leaf of the import graph: it imports
 * nothing outside this directory, and the copy (`Package`) and its
 * materialization satisfy these shapes structurally.
 */

/** A loaded copy (`Package`). */
export interface BindableCopy {
   getManifestLocation(): string | null | undefined;
   materialization(): { markManifestSkippedUnderSimulation(): void };
}
