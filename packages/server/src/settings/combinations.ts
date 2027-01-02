// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import type { Settings } from "./settings";
import type { SettingKey, SettingValue } from "./registry";

/**
 * Settings that parse each on its own but cannot be used together, or on
 * this platform. Startup fails on any of them, beside the values that do not
 * parse, before anything opens.
 */
export function settingCombinationErrors(
   settings: Pick<Settings, "get">,
   platform: NodeJS.Platform = process.platform,
): Error[] {
   // A value that did not parse is reported by its own error: read here it
   // throws, so it counts as absent and no combination is judged on it.
   const value = <K extends SettingKey>(
      key: K,
   ): SettingValue<K> | undefined => {
      try {
         return settings.get(key);
      } catch {
         return undefined;
      }
   };
   const errors: Error[] = [];
   if (value("store.backend") === "postgres" && !value("store.postgresUrl")) {
      errors.push(
         new Error(
            "store.backend is postgres, but store.postgresUrl is not set: set it (PUBLISHER_STORE_POSTGRES_URL) to the store's Postgres database, or set store.backend back to duckdb.",
         ),
      );
   }
   if (platform === "win32" && (value("dlt.command") ?? []).length > 0) {
      errors.push(
         new Error(
            "dlt.command (PUBLISHER_DLT_COMMAND) is set, but the dlt child needs process groups, which Windows does not offer. Unset it, or run Publisher on Linux or macOS.",
         ),
      );
   }
   return errors;
}
