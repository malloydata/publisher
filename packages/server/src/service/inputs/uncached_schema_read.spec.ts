// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// What a check reads of a table or a text is what it holds now, and never
// changes what a later compile on the connection reads: its schema cache.
import { DuckDBConnection } from "@malloydata/db-duckdb";
import type { Connection } from "@malloydata/malloy";
import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import { ExtractBoundConnection } from "../extracts/extract_binding";
import { hasUncachedSchemaRead, uncachedReader } from "./uncached_schema_read";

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
      upstreamRefusals: () => () => undefined,
   }) as unknown as Connection;
}

/** The read past the cache that a check makes of `conn`. */
function uncached(conn: Connection) {
   if (hasUncachedSchemaRead(conn)) {
      return {
         tables: (tables: Record<string, string>) =>
            conn.uncachedSchemaRead(tables),
         sql: (sentence: unknown) => conn.uncachedSqlRead(sentence),
      };
   }
   return uncachedReader(conn)!;
}

const typeOfK = (schema: unknown) =>
   (schema as { fields: { name: string; type: string }[] }).fields.find(
      ({ name }) => name === "k",
   )?.type;

describe.each([
   ["a connection", () => managed as unknown as Connection],
   ["a connection that extracts are bound to", bound],
])("a schema read past the cache of %s", (_of, connection) => {
   beforeEach(async () => {
      managed = new DuckDBConnection("lake", ":memory:");
      await managed.runSQL(
         "CREATE OR REPLACE TABLE t AS SELECT 1::INTEGER AS k",
      );
   });
   afterEach(() => managed.close());

   it("gives a table's columns as they are now, and leaves what a compile reads", async () => {
      const conn = connection();
      const compiled = async () =>
         typeOfK((await conn.fetchSchemaForTables({ t: "t" }, {})).schemas.t);
      expect(await compiled()).toBe("number");
      await managed.runSQL("ALTER TABLE t ALTER k TYPE VARCHAR");
      const { schemas } = await uncached(conn).tables({ t: "t" });
      expect(typeOfK(schemas.t)).toBe("string");
      expect(await compiled()).toBe("number");
   });

   it("gives a text's columns as they are now, and leaves what a compile reads", async () => {
      const conn = connection();
      const sentence = { connection: "lake", selectStr: "SELECT k FROM t" };
      const compiled = async () =>
         typeOfK((await conn.fetchSchemaForSQLStruct(sentence, {})).structDef);
      expect(await compiled()).toBe("number");
      await managed.runSQL("ALTER TABLE t ALTER k TYPE VARCHAR");
      const { structDef } = await uncached(conn).sql(sentence);
      expect(typeOfK(structDef)).toBe("string");
      expect(await compiled()).toBe("number");
   });
});
