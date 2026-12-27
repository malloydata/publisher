// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A VersionHost's `prepareVersion` for a spec whose fake host only loads: the
 * copy is what `loadVersion` answers, bound to the manifest its row names.
 */

import { versionDirName } from "../semver";
import type { VersionHost } from "../service/versions/version_service";
import { VersionStore } from "../service/versions/version_store";

export function preparedByLoad<P>(
   /** Asked at each load: the environment's folder. */
   envPath: () => string,
   loadVersion: VersionHost<P>["loadVersion"],
   /** Runs as the copy is held, its row written. */
   duringHold?: () => Promise<void>,
): Pick<VersionHost<P>, "loadVersion" | "prepareVersion"> {
   return {
      loadVersion,
      prepareVersion: async (row) => ({
         loaded: await loadVersion(
            row.packageName,
            new VersionStore(envPath()).versionPath(
               row.packageName,
               versionDirName(row.versionId),
            ),
            row,
         ),
         commit: {},
         manifestRead: row.manifestPath !== null,
         hold: async () => {
            await duringHold?.();
            return true;
         },
         drop: () => {},
      }),
   };
}
