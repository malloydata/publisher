// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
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

   it("judges no combination on a value that did not parse, which fails startup by its own error", () => {
      // Before, the validator read the bad value and threw, so startup failed
      // outside its structured failure (no PUBLISHER_INIT_FAILED line, and
      // check mode's exit code 2 was skipped).
      // A backend that is not one, and a secret written into the file
      // itself rather than as one ${VAR} reference.
      const dir = fs.mkdtempSync(path.join(os.tmpdir(), "combinations-"));
      try {
         fs.writeFileSync(
            path.join(dir, "publisher.config.json"),
            JSON.stringify({
               store: {
                  backend: "postgres",
                  postgresUrl: "postgres://u:pw@h/db",
               },
            }),
         );
         for (const settings of [
            load({ PUBLISHER_STORE_BACKEND: "mysql" }),
            Settings.load({ argv: [], env: {}, cwd: dir }),
         ]) {
            expect(settings.errors().length).toBeGreaterThan(0);
            expect(() => settingCombinationErrors(settings)).not.toThrow();
         }
      } finally {
         fs.rmSync(dir, { recursive: true, force: true });
      }
      expect(
         settingCombinationErrors(load({ PUBLISHER_STORE_BACKEND: "mysql" })),
      ).toEqual([]);
   });

   it("refuses dlt.command on Windows alone, naming the variable", () => {
      const env = { PUBLISHER_DLT_COMMAND: "python,dlt_sync.py,sync" };
      const messages = (platform: NodeJS.Platform, given = env) =>
         settingCombinationErrors(load(given), platform).map((e) => e.message);
      expect(messages("win32")).toEqual([
         "dlt.command (PUBLISHER_DLT_COMMAND) is set, but the dlt child needs process groups, which Windows does not offer. Unset it, or run Publisher on Linux or macOS.",
      ]);
      expect(messages("linux")).toEqual([]);
      expect(messages("darwin")).toEqual([]);
      expect(messages("win32", { PUBLISHER_DLT_COMMAND: "" })).toEqual([]);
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
