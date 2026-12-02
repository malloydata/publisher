// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A catalog read that times out while this server's own pool for the
 * connection is full waited on a session, not on the database: transient,
 * so a refresh keeps the stored tables over it. One that times out with
 * sessions free (the database itself was slow) is not.
 */
import { describe, expect, it } from "bun:test";
import { readTableColumns } from "./database_column_read";

/** A Postgres connection whose reads never answer, its pool as `saturated` says. */
function hangingConnection(saturated: boolean) {
   return {
      dialectName: "postgres",
      runSQL: () => new Promise<never>(() => {}),
      poolSaturated: () => saturated,
   };
}

const read = (saturated: boolean) =>
   readTableColumns({
      tables: [
         { key: "t", connectionName: "warehouse", tableName: "public.deals" },
      ],
      connection: async () => hangingConnection(saturated) as never,
      timeoutMs: 50,
   });

describe("a catalog read that times out", () => {
   it("is transient when this server's pool for the connection was full", async () => {
      expect((await read(true)).get("t")).toMatchObject({
         unread: "timed_out",
         transient: true,
      });
   });

   it("is not transient when the pool had sessions free", async () => {
      const observed = (await read(false)).get("t");
      expect(observed).toMatchObject({ unread: "timed_out" });
      expect(observed).not.toHaveProperty("transient");
   });
});
