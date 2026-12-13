// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import type { Settings } from "./settings";

/**
 * Settings that parse each on its own but cannot be used together. Startup
 * fails on any of them, beside the values that do not parse, before anything
 * opens.
 */
export function settingCombinationErrors(
   settings: Pick<Settings, "get">,
): Error[] {
   const errors: Error[] = [];
   if (
      settings.get("store.backend") === "postgres" &&
      !settings.get("store.postgresUrl")
   ) {
      errors.push(
         new Error(
            "store.backend is postgres, but store.postgresUrl is not set: set it (PUBLISHER_STORE_POSTGRES_URL) to the store's Postgres database, or set store.backend back to duckdb.",
         ),
      );
   }
   return errors;
}
