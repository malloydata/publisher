// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A failed connection read or write logs its detail as fields: the logger has
 * no splat format, so a detail passed positionally would be dropped.
 */

import { afterAll, afterEach, describe, expect, it, spyOn } from "bun:test";
import { logger } from "../../logger";
import type { CatalogDriver } from "../catalog_driver";
import { ConnectionRepository } from "./ConnectionRepository";

/** A driver whose every read and write, in a transaction or not, fails. */
function failingDriver(readError: string): CatalogDriver {
   const queries = {
      all: async () => {
         throw new Error(readError);
      },
      run: async () => {
         throw new Error("catalog write failed");
      },
   };
   return {
      ...queries,
      transaction: (work: (tx: typeof queries) => unknown) => work(queries),
   } as unknown as CatalogDriver;
}

const failing = failingDriver("catalog read failed");

const error = spyOn(logger, "error").mockImplementation(() => logger);

afterEach(() => error.mockClear());
afterAll(() => error.mockRestore());

describe("ConnectionRepository failure logs", () => {
   it("logs a failed list with the environment and the error as fields", async () => {
      const repo = new ConnectionRepository(failing);
      await expect(repo.listConnections("env-1")).rejects.toThrow(
         "catalog read failed",
      );
      expect(error.mock.calls as unknown[]).toEqual([
         [
            "Failed to get connections:",
            { environmentId: "env-1", error: "catalog read failed" },
         ],
      ]);
   });

   it("logs a failed create with the environment, connection and error as fields", async () => {
      const repo = new ConnectionRepository(failing);
      await expect(
         repo.createConnection({
            environmentId: "env-1",
            name: "wh",
            type: "duckdb",
            config: {},
         } as never),
      ).rejects.toThrow("catalog write failed");
      expect(error.mock.calls as unknown[]).toEqual([
         [
            "Failed to create connection:",
            {
               environmentId: "env-1",
               connectionName: "wh",
               error: "catalog write failed",
            },
         ],
      ]);
   });

   it("masks a credential in the logged error", async () => {
      const repo = new ConnectionRepository(
         failingDriver(
            "connect failed: postgres://admin:hunter2-repo-secret@db:5432/x",
         ),
      );
      await expect(repo.listConnections("env-1")).rejects.toThrow();
      const logged = JSON.stringify(error.mock.calls);
      expect(logged).toContain("connect failed");
      expect(logged).not.toContain("hunter2-repo-secret");
   });
});
