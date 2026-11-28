// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Settings that were removed. None is read any more; each name a deployment
 * may still set (its variables, flags and file key, the ones it shipped
 * under) is warned about at startup as ignored, rather than dropped in
 * silence. An entry stays for as long as a deployment may still carry the
 * name.
 */
export interface RetiredSetting {
   /** The removed setting's key. */
   key: string;
   /** The variables it was read from. */
   env: readonly string[];
   /** Its flags, both spellings of a switch. */
   flags: readonly string[];
   /** Its path in `publisher.config.json`. */
   file: string;
   /** The release that removed it. */
   removedIn: string;
   /** What happens now instead, for the warning. */
   now: string;
}

export const RETIRED_SETTINGS: readonly RetiredSetting[] = [
   {
      key: "materialize.enabled",
      env: ["PUBLISHER_MATERIALIZE_ENABLED", "PUBLISHER_MATERIALIZE"],
      flags: ["--materialize-enabled", "--no-materialize-enabled"],
      file: "materialize.enabled",
      removedIn: "0.18.7",
      now: "materialization v2 is always on",
   },
];

/** The warning for one name of a retired setting that is still set. */
export function retiredSettingWarning(
   name: string,
   retired: RetiredSetting,
): string {
   return `${name} is ignored, removed in ${retired.removedIn}: ${retired.key} no longer exists, and ${retired.now}.`;
}
