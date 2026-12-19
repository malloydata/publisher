// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import * as fs from "fs/promises";
import * as os from "os";
import * as path from "path";

import { Environment } from "./environment";
import { sessionBroker } from "../sessions/instance";

/**
 * An environment whose construction fails releases the connection config it
 * built: nothing else holds it, and its Postgres connections' broker members
 * would otherwise keep their database's cap lowered for everyone.
 */
describe("Environment.create, when construction fails", () => {
   let rootDir: string;

   beforeEach(async () => {
      rootDir = await fs.mkdtemp(path.join(os.tmpdir(), "publisher-envfail-"));
   });

   afterEach(async () => {
      await fs.rm(rootDir, { recursive: true, force: true }).catch(() => {});
   });

   it("withdraws its Postgres connections from the session broker", async () => {
      const refuse = spyOn(
         Environment.prototype as unknown as {
            setStorageDestinations: () => void;
         },
         "setStorageDestinations",
      ).mockImplementation(() => {
         throw new Error("conflicting destinations");
      });
      const listed = () =>
         sessionBroker()
            .status()
            .some((d) =>
               d.connections.some((c) => c.connection === "pg_env_fail"),
            );
      try {
         const created = Environment.create("env_fail", rootDir, [
            {
               name: "pg_env_fail",
               type: "postgres",
               sessionLimit: 1,
               postgresConnection: {
                  host: "127.0.0.1",
                  port: 1,
                  databaseName: "env_fail_db",
                  userName: "u",
               },
            },
         ]);
         await expect(created).rejects.toThrow("conflicting destinations");
         expect(listed()).toBe(false);
      } finally {
         refuse.mockRestore();
      }
   });
});
