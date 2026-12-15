// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { PostgresConnection } from "@malloydata/db-postgres";
import { uncachedReader } from "./uncached_schema_read";

describe("uncachedReader", () => {
   it("reads a Postgres connection past its schema cache, though its fetch batches a schema's tables", () => {
      // Postgres's fetchSchemaForTables reads a request's tables one catalog
      // query per schema, and resolves and caches each one as the base fetch.
      // The fetch is the patch's own (malloydata/malloy#3357), not the base
      // one: without the patch this test would pass without the guard's
      // Postgres branch.
      expect(
         Object.prototype.hasOwnProperty.call(
            PostgresConnection.prototype,
            "fetchSchemaForTables",
         ),
      ).toBe(true);
      const connection = new PostgresConnection("pg_uncached");
      expect(uncachedReader(connection)).toBeDefined();
   });

   it("leaves a connection that fetches tables its own way to its own fetch", () => {
      // As an extract binding does: a fetch that resolves paths its own way.
      class OwnFetch extends PostgresConnection {
         override async fetchSchemaForTables(
            ...args: Parameters<PostgresConnection["fetchSchemaForTables"]>
         ): ReturnType<PostgresConnection["fetchSchemaForTables"]> {
            return super.fetchSchemaForTables(...args);
         }
      }
      expect(uncachedReader(new OwnFetch("pg_own"))).toBeUndefined();
   });
});
