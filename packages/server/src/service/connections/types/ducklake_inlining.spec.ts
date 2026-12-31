// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import type { components } from "../../../api";
import { UNREADABLE_SECRET } from "../../../storage/sealed_values";
import {
   catalogHash,
   catalogKey,
   ducklakeCatalogIdentity,
} from "./ducklake_inlining";

type PostgresConnection = components["schemas"]["PostgresConnection"];

const asString = (connectionString: string): PostgresConnection => ({
   connectionString,
});

describe("catalogKey", () => {
   const fields: PostgresConnection = {
      host: "PG.internal",
      port: 5433,
      databaseName: "lake",
      userName: "writer",
      password: "one",
   };
   const spellings = [
      fields,
      asString(
         "host=pg.internal port=5433 dbname=lake user=reader password=two",
      ),
      asString("postgres://other:three@PG.internal:5433/lake"),
      asString(
         "postgresql://pg.internal:5433/lake?sslmode=require&options=-crole%3Downer",
      ),
      asString(
         "  dbname=lake host=pg.internal port=5433 sslmode=verify-full connect_timeout=1 ",
      ),
   ];

   it("is one key for one database, whatever its form, role, credentials or TLS and other settings", () => {
      const keys = new Set(spellings.map((pg) => catalogKey(pg)));
      expect([...keys]).toEqual(["pg.internal:5433/lake"]);
   });

   it("defaults the port to 5432 in a string and in fields", () => {
      expect(catalogKey(asString("host=pg dbname=lake"))).toBe("pg:5432/lake");
      expect(catalogKey({ host: "pg", databaseName: "lake" })).toBe(
         "pg:5432/lake",
      );
      expect(catalogKey(asString("postgres://u:p@pg/lake"))).toBe(
         "pg:5432/lake",
      );
   });

   it("differs for another database, host or port", () => {
      const base = catalogKey(asString("host=pg port=5432 dbname=lake"));
      for (const other of [
         "host=pg port=5432 dbname=other",
         "host=elsewhere port=5432 dbname=lake",
         "host=pg port=5433 dbname=lake",
      ]) {
         expect(catalogKey(asString(other))).not.toBe(base);
      }
   });

   it("sorts and lowercases a list of hosts, pairing each with its port", () => {
      expect(catalogKey(asString("host=B,a port=5433,5432 dbname=lake"))).toBe(
         catalogKey(asString("postgres://u@a:5432,b:5433/lake")),
      );
      expect(catalogKey(asString("host=b,a dbname=lake"))).toBe(
         "a:5432,b:5432/lake",
      );
   });

   it("falls back to the trimmed string when it cannot say which database the string names", () => {
      for (const raw of [
         "not a connection string",
         "host=pg port=5432",
         "dbname=lake",
         "service=prod dbname=lake host=pg",
         "host=pg hostaddr=10.0.0.1 dbname=lake",
         "host=a,b,c port=1,2 dbname=lake",
      ]) {
         expect(catalogKey(asString(`  ${raw}  `))).toBe(raw);
      }
   });

   it("ignores a session's application_name in the string fallback", () => {
      for (const raw of ["dbname=lake", "service=prod dbname=lake"]) {
         expect(
            catalogKey(asString(`${raw} application_name=publisher-admin`)),
         ).toBe(raw);
      }
   });

   it("is undefined for no connection, or fields without a database", () => {
      expect(catalogKey(undefined)).toBeUndefined();
      expect(catalogKey({ host: "pg" })).toBeUndefined();
   });

   it("makes a catalog's identity from the key and the metadata schema", () => {
      const identity = (connectionString: string, metadataSchema?: string) =>
         ducklakeCatalogIdentity({
            catalog: {
               postgresConnection: asString(connectionString),
               metadataSchema,
            },
         });
      expect(identity("host=pg dbname=lake user=a", "ds")).toBe(
         identity("postgres://b:c@pg/lake", "ds"),
      );
      expect(identity("host=pg dbname=lake", "ds")).not.toBe(
         identity("host=pg dbname=lake", "other"),
      );
      // Unset is where DuckLake keeps it: public.
      expect(identity("host=pg dbname=lake user=a")).toBe(
         identity("postgres://b:c@pg/lake", "public"),
      );
   });

   it("hashes one catalog to one value, whatever its form and login, and never shows the login", () => {
      const hash = (pg: PostgresConnection, metadataSchema?: string) =>
         catalogHash({ catalog: { postgresConnection: pg, metadataSchema } });
      const fields = { host: "PG", databaseName: "lake", password: "one" };
      const first = hash(fields);
      expect(first).toMatch(/^[0-9a-f]{64}$/);
      expect(hash(asString("host=pg dbname=lake user=b password=two"))).toBe(
         first,
      );
      expect(hash(asString("postgres://b:c@pg:5432/lake"), "public")).toBe(
         first,
      );
      expect(hash(fields, "other")).not.toBe(first);
      expect(hash({ ...fields, databaseName: "other" })).not.toBe(first);
   });

   it.each<[string, PostgresConnection | undefined]>([
      ["nothing", undefined],
      ["a service", asString("service=prod password=two")],
      ["a string with no database", asString("host=pg password=two")],
      ["a string with no host", asString("dbname=lake password=two")],
      ["a secret no key opens", asString(UNREADABLE_SECRET)],
      ["fields with no host", { databaseName: "lake" }],
      ["fields with no database", { host: "pg" }],
   ])("hashes no catalog for settings that name %s", (_, pg) => {
      expect(
         catalogHash(pg && { catalog: { postgresConnection: pg } }),
      ).toBeUndefined();
   });
});
