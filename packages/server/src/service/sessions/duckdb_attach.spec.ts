// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { attachDatabaseKeys, reservePostgresAttach } from "./duckdb_attach";
import { sessionBroker } from "./instance";

describe("an attach whose connection lists several hosts", () => {
   it("is keyed on every host, with its own port or the one given", () => {
      expect(
         attachDatabaseKeys({
            connectionString:
               "host=pg-a,pg-b port=5432,6543 dbname=sales user=u",
         }),
      ).toEqual(["postgres:pg-a:5432/sales", "postgres:pg-b:6543/sales"]);
      expect(
         attachDatabaseKeys({
            host: "pg-a,pg-b",
            port: 5432,
            databaseName: "s",
         }),
      ).toEqual(["postgres:pg-a:5432/s", "postgres:pg-b:5432/s"]);
      expect(
         attachDatabaseKeys({ host: "pg-a", port: 5432, databaseName: "s" }),
      ).toEqual(["postgres:pg-a:5432/s"]);
   });

   it("reserves a slot on every listed host while it lasts, so no host's cap is exceeded", async () => {
      const reservation = await reservePostgresAttach({
         connectionName: "duck_hosts",
         target: { host: "hosts-a,hosts-b", port: 5432, databaseName: "sales" },
         kind: "long-lived",
      });
      try {
         const held = sessionBroker()
            .status()
            .filter((d) =>
               d.connections.some((c) => c.connection === "duck_hosts"),
            );
         // One database entry per host, each holding the attach's session.
         expect(held).toHaveLength(2);
         for (const d of held) expect(d.inUse).toBe(1);
      } finally {
         reservation.release();
      }
      expect(
         sessionBroker()
            .status()
            .some((d) =>
               d.connections.some((c) => c.connection === "duck_hosts"),
            ),
      ).toBe(false);
   });
});
