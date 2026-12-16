// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Which published version's package schedule the standalone scheduler
 * arms, read alike by the scheduler (materialization_scheduler.ts) and by
 * status (a version's `nextDueAt`): a version-scoped schedule fires for
 * each version, a package-scoped one only for its package's newest active
 * version.
 */

import { resolvePackageScope } from "../../package_manifest";
import type { Version } from "../../../storage/DatabaseInterface";
import { compareSemver } from "../../versions/semver";

/** When a version was created, in epoch ms; 0 when unknown. */
function createdMs(version: Version): number {
   return version.createdAt instanceof Date ? version.createdAt.getTime() : 0;
}

/**
 * Each package's newest active version, by SemVer precedence, ties broken
 * by when the version was created.
 */
export function newestVersions(
   active: readonly Version[],
): Map<string, Version> {
   const newest = new Map<string, Version>();
   for (const version of active) {
      const held = newest.get(version.packageName);
      const order = held
         ? compareSemver(version.versionId, held.versionId) ||
           createdMs(version) - createdMs(held)
         : 1;
      if (order > 0) newest.set(version.packageName, version);
   }
   return newest;
}

/**
 * A version's materialization scope, read from either home in its
 * publisher.json; null when the two conflict, which a publish refuses and
 * which arms nothing. One reading for a loaded version and an unloaded one.
 */
export function scopeOf(
   root: unknown,
   materialization: unknown,
): string | null {
   try {
      return resolvePackageScope(root, materialization).scope;
   } catch {
      return null;
   }
}
