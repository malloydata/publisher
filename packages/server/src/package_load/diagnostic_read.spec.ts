// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The binding check's reads (docs/inputs.md, §4) never change what a later
// compile on the connection reads: a connection with Malloy's base fetch is
// read past its schema cache without writing it, and one that overrides the
// fetch (an extract binding's) is read from its cache with no refresh.
import { DuckDBConnection } from "@malloydata/db-duckdb";
import type { Connection } from "@malloydata/malloy";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { ExtractBoundConnection } from "../service/extracts/extract_binding";
import { diagnosticTableRead } from "./package_load_pool";

let managed: DuckDBConnection;

/** `managed`, bound with no extract destination: it reads its own tables. */
function bound(): Connection {
   return new ExtractBoundConnection({
      name: "lake",
      managed,
      env: {} as never,
      destination: undefined,
      targets: new Map(),
      digest: "extract:test",
      predictor: {} as never,
      compile: async () => {
         throw new Error("not compiled here");
      },
      originDialect: async () => undefined,
      originEncoding: async () => undefined,
      manifestEntries: () => [],
      notices: () => {},
      outlasted: () => {},
      upstreamRefusal: () => undefined,
   }) as unknown as Connection;
}

/** `k`'s type in the schema a compile on `conn` reads now (its cache). */
async function compiledType(conn: Connection): Promise<unknown> {
   const read = await conn.fetchSchemaForTables({ t: "t" }, {});
   return read.schemas.t?.fields.find((f) => f.name === "k");
}

beforeAll(async () => {
   managed = new DuckDBConnection("lake", ":memory:");
});

afterAll(async () => {
   await managed.close();
});

describe("the binding check's schema reads", () => {
   it("leave an extract-bound connection's cached schema as the compile read it", async () => {
      await managed.runSQL(
         "CREATE OR REPLACE TABLE t AS SELECT 1::INTEGER AS k",
      );
      const conn = bound();
      const before = await compiledType(conn);
      await managed.runSQL("ALTER TABLE t ALTER k TYPE VARCHAR");
      // A refresh refetches only a schema cached before its timestamp.
      await new Promise((resolve) => setTimeout(resolve, 5));
      await diagnosticTableRead(
         conn,
         { t: "t" },
         { refreshTimestamp: Date.now() },
      );
      expect(await compiledType(conn)).toEqual(before);
   });

   it("read a base connection fresh, past its cache and without writing it", async () => {
      await managed.runSQL(
         "CREATE OR REPLACE TABLE t2 AS SELECT 1::INTEGER AS k",
      );
      const first = await managed.fetchSchemaForTables({ t2: "t2" }, {});
      await managed.runSQL("ALTER TABLE t2 ALTER k TYPE VARCHAR");
      const fresh = await diagnosticTableRead(
         managed,
         { t2: "t2" },
         { refreshTimestamp: Date.now() },
      );
      const k = (s: unknown) =>
         (s as { fields: { name: string; type: string }[] }).fields.find(
            (f) => f.name === "k",
         )?.type;
      expect(k(fresh.schemas.t2)).toBe("string");
      const after = await managed.fetchSchemaForTables({ t2: "t2" }, {});
      expect(k(after.schemas.t2)).toBe(k(first.schemas.t2));
   });
});
