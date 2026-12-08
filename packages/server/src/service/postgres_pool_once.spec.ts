// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { EnvironmentPooledPostgresConnection } from "./connection";

describe("EnvironmentPooledPostgresConnection's pool", () => {
   it("is one pool for callers that ask for it at once on a cold connection, so the session cap holds", async () => {
      // Creating a pool opens no session, so no database is needed.
      const connection = new EnvironmentPooledPostgresConnection({
         name: "pg_cold",
         host: "127.0.0.1",
         port: 1,
      });
      try {
         const pools = await Promise.all(
            Array.from({ length: 4 }, () => connection.getPool()),
         );
         expect(new Set(pools).size).toBe(1);
         expect(await connection.getPool()).toBe(pools[0]);
      } finally {
         await connection.drain();
      }
   });
});
