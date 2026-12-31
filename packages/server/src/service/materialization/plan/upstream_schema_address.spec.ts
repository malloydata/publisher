// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// R-13: the tables a source's build reads, and the native column types a
// manifest entry records for them. The text address folds those types in
// (service/address/text_address_mutation.spec.ts pins that a retyped column
// moves it).

import { openTempDuckDB } from "../../../test_helpers/temp_storage";
import {
   FixedConnectionMap,
   InMemoryURLReader,
   type PersistSource,
   Runtime,
} from "@malloydata/malloy";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import {
   plannedSources,
   upstreamSchemasOfSource,
   upstreamTablesOf,
} from "./addressing";
import {
   type UpstreamSchemaReadings,
   upstreamTableKey,
} from "../domain/upstream_schemas";

const MODEL = `##! experimental.persistence
source: t is duckdb.table('t')

#@ persist name="by_cat"
source: by_cat is t -> { group_by: cat; aggregate: s is amt.sum() }

#@ persist name="from_sql"
source: from_sql is duckdb.sql("SELECT cat, amt FROM t") -> { group_by: cat; aggregate: s is amt.sum() }
`;

const temp = openTempDuckDB("upstream-address-", "duckdb", {
   file: "duckdb.db",
});
let sources: Record<string, PersistSource>;

beforeAll(async () => {
   await temp.connection.runSQL(
      "CREATE TABLE t AS SELECT * FROM (VALUES ('a', 1), ('b', 2)) AS x(cat, amt)",
   );
   const runtime = new Runtime({
      urlReader: new InMemoryURLReader(new Map([["file:///m.malloy", MODEL]])),
      connections: new FixedConnectionMap(
         new Map([["duckdb", temp.connection]]),
         "duckdb",
      ),
   });
   const model = await runtime
      .loadModel(new URL("file:///m.malloy"))
      .getModel();
   sources = Object.fromEntries(
      plannedSources(await runtime.getBuildTargets(model)).map((s) => [
         s.name,
         s,
      ]),
   );
});

afterAll(async () => {
   await temp.dispose();
});

const T = upstreamTableKey({ connectionName: "duckdb", table: "t" });

/** Readings of `t` with `amt` as `amtType`. */
function readingsWith(amtType: string): UpstreamSchemaReadings {
   return {
      [T]: {
         columns: [
            { name: "cat", nativeType: "VARCHAR" },
            { name: "amt", nativeType: amtType },
         ],
      },
   };
}

describe("R-13: the upstream tables a build reads, and their readings", () => {
   it("reads the table the source's build reads", () => {
      expect(upstreamTablesOf(sources.by_cat)).toEqual([
         { connectionName: "duckdb", table: "t" },
      ]);
   });

   it("records none for a source whose tables cannot be known (`.sql()`)", () => {
      expect(upstreamTablesOf(sources.from_sql)).toBeUndefined();
      expect(
         upstreamSchemasOfSource(sources.from_sql, readingsWith("DOUBLE")),
      ).toBeUndefined();
   });

   it("records the readings, as a manifest entry carries them", () => {
      expect(
         upstreamSchemasOfSource(sources.by_cat, readingsWith("DOUBLE")),
      ).toEqual([
         {
            connectionName: "duckdb",
            table: "t",
            columns: [
               { name: "cat", nativeType: "VARCHAR" },
               { name: "amt", nativeType: "DOUBLE" },
            ],
         },
      ]);
   });
});
