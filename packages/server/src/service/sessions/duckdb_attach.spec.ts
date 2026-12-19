// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import { installSettings } from "../../test_helpers/settings_env";
import { attachDatabaseKeys, reservePostgresAttach } from "./duckdb_attach";
import { postgresDatabaseKey } from "./postgres_sessions";
import { sessionBroker } from "./instance";

describe("an attach whose connection lists several hosts", () => {
   // The default caps, whatever the shell running the spec sets.
   let restore: (() => void) | undefined;
   beforeEach(() => {
      restore = installSettings({
         env: {
            PUBLISHER_SESSIONS_QUERY_POOL_SIZE: "4",
            PUBLISHER_SESSIONS_TOTAL: "64",
         },
      }).restore;
   });
   afterEach(() => restore?.());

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

   it("keeps the hosts' positions when pairing ports, and reserves a host listed twice once", () => {
      expect(
         attachDatabaseKeys({
            connectionString: "host=pg-a,,pg-b port=5432,6000,6543 dbname=s",
         }),
      ).toEqual([
         "postgres:pg-a:5432/s",
         "postgres:localhost:6000/s",
         "postgres:pg-b:6543/s",
      ]);
      expect(
         attachDatabaseKeys({
            connectionString: "host=h,h port=5432 dbname=s",
         }),
      ).toEqual(["postgres:h:5432/s"]);
   });

   it("reads a postgres:// URI with a host list, as libpq and DuckDB do", () => {
      expect(
         attachDatabaseKeys({
            connectionString: "postgres://u:p@h1:5432,h2:5433/db",
         }),
      ).toEqual(["postgres:h1:5432/db", "postgres:h2:5433/db"]);
      expect(
         attachDatabaseKeys({
            connectionString: "postgresql://u@[::1]:5432,h2/db",
         }),
      ).toEqual(["postgres:::1:5432/db", "postgres:h2:5432/db"]);
   });

   it("applies a URI's query parameters, as libpq does, before reserving", () => {
      expect(
         attachDatabaseKeys({
            connectionString: "postgres://u@a,b/db?port=6543",
         }),
      ).toEqual([
         postgresDatabaseKey({ host: "a", port: 6543, database: "db" }),
         postgresDatabaseKey({ host: "b", port: 6543, database: "db" }),
      ]);
      expect(
         attachDatabaseKeys({
            connectionString: "postgres://u@a,b/db?host=c,d&dbname=other",
         }),
      ).toEqual([
         postgresDatabaseKey({ host: "c", port: 5432, database: "other" }),
         postgresDatabaseKey({ host: "d", port: 5432, database: "other" }),
      ]);
      expect(
         attachDatabaseKeys({
            connectionString: "postgres://u@a/db?dbname=other",
         }),
      ).toEqual([
         postgresDatabaseKey({ host: "a", port: 5432, database: "other" }),
      ]);
   });

   it("keeps an empty host entry's position in a URI's host list", () => {
      expect(
         attachDatabaseKeys({
            connectionString: "postgres://u@a:5432,:6543/db",
         }),
      ).toEqual([
         postgresDatabaseKey({ host: "a", port: 5432, database: "db" }),
         postgresDatabaseKey({ host: "localhost", port: 6543, database: "db" }),
      ]);
   });

   it("keeps the client's resolved database over the user name", () => {
      const before = process.env.PGDATABASE;
      process.env.PGDATABASE = "sales";
      try {
         expect(
            attachDatabaseKeys({ connectionString: "host=h user=u" }),
         ).toEqual([
            postgresDatabaseKey({ host: "h", port: 5432, database: "sales" }),
         ]);
      } finally {
         if (before === undefined) delete process.env.PGDATABASE;
         else process.env.PGDATABASE = before;
      }
   });

   it("reserves a session for every listed host under its DuckDB connection while it lasts", async () => {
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
         // One entry, its DuckDB connection's, holding a session per host.
         expect(held).toHaveLength(1);
         expect(held[0]).toMatchObject({ open: 2, inUse: 2 });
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
