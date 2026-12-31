// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { createHash } from "crypto";

/**
 * The names auto-run gave the tables it named before readable names
 * (materialization/domain/table_name.ts), for specs that build a table under
 * such a name. No production code names a table this way.
 *
 * - `scope: version`: `<base>__v1_2_3_<8 hex>`, the hex a hash of the
 *   environment, the package and the whole version;
 * - an unversioned package, or `scope: package`: `<base>__p<8 hex>`, the hex
 *   a hash of the environment and the package.
 */

/** The longest table segment a legacy version-owned name had. */
const LEGACY_TABLE_SEGMENT_MAX = 50;

/** The legacy `scope: version` suffix: `__v1_2_3_<8 hex>`. */
export function versionTableSuffix(owner: {
   environmentName: string;
   packageName: string;
   version: string;
}): string {
   const release = /^(\d+)\.(\d+)\.(\d+)/.exec(owner.version);
   const base = release
      ? `${release[1]}_${release[2]}_${release[3]}`
      : owner.version.replace(/[^A-Za-z0-9]/g, "_");
   const owned = JSON.stringify([
      owner.environmentName,
      owner.packageName,
      owner.version,
   ]);
   return `__v${base}_${shortHash(owned)}`;
}

/** The legacy package suffix: `__p<8 hex>`. */
export function packageTableSuffix(owner: {
   environmentName: string;
   packageName: string;
}): string {
   return `__p${shortHash(
      JSON.stringify(["package", owner.environmentName, owner.packageName]),
   )}`;
}

/**
 * `base` with `suffix` on its table segment (the part after the last dot),
 * kept within 50 characters: a segment too long for the suffix is cut and
 * given 8 hex of its hash.
 */
export function versionedTableName(base: string, suffix: string): string {
   const dot = base.lastIndexOf(".");
   const prefix = base.slice(0, dot + 1);
   const segment = base.slice(dot + 1);
   if (segment.length + suffix.length <= LEGACY_TABLE_SEGMENT_MAX) {
      return `${prefix}${segment}${suffix}`;
   }
   const digest = shortHash(segment);
   const room = LEGACY_TABLE_SEGMENT_MAX - suffix.length - digest.length - 1;
   return `${prefix}${segment.slice(0, Math.max(room, 1))}_${digest}${suffix}`;
}

function shortHash(text: string): string {
   return createHash("sha256").update(text).digest("hex").substring(0, 8);
}
