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

const failing = {
   all: async () => {
      throw new Error("catalog read failed");
   },
   transaction: async () => {
      throw new Error("catalog write failed");
   },
} as unknown as CatalogDriver;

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
      const repo = new ConnectionRepository({
         all: async () => {
            throw new Error(
               "connect failed: postgres://admin:hunter2-repo-secret@db:5432/x",
            );
         },
      } as unknown as CatalogDriver);
      await expect(repo.listConnections("env-1")).rejects.toThrow();
      const logged = JSON.stringify(error.mock.calls);
      expect(logged).toContain("connect failed");
      expect(logged).not.toContain("hunter2-repo-secret");
   });
});
