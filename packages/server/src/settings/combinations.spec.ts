// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { Settings } from ".";
import { settingCombinationErrors } from "./combinations";

const load = (env: Record<string, string>) =>
   Settings.load({ argv: [], env, cwd: "/nonexistent" });

describe("settings that cannot be used together", () => {
   it("refuses store.backend=postgres without store.postgresUrl, naming both", () => {
      const errors = settingCombinationErrors(
         load({ PUBLISHER_STORE_BACKEND: "postgres" }),
      );
      expect(errors.map((e) => e.message)).toEqual([
         "store.backend is postgres, but store.postgresUrl is not set: set it (PUBLISHER_STORE_POSTGRES_URL) to the store's Postgres database, or set store.backend back to duckdb.",
      ]);
   });

   it("takes either backend when its settings are complete, and a URL alone under duckdb", () => {
      for (const env of <Record<string, string>[]>[
         {},
         { PUBLISHER_STORE_POSTGRES_URL: "postgres://u:pw@h/db" },
         {
            PUBLISHER_STORE_BACKEND: "postgres",
            PUBLISHER_STORE_POSTGRES_URL: "postgres://u:pw@h/db",
         },
      ]) {
         expect(settingCombinationErrors(load(env))).toEqual([]);
      }
   });
});
