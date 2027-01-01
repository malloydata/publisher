// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterAll, describe, expect, it } from "bun:test";
import { SingleConnectionRuntime, type ModelDef } from "@malloydata/malloy";
import {
   DialectConnection,
   type StoredDialect,
} from "../../../test_helpers/dialect_connection";
import { reachingSources, stringReadsOf } from "./string_reads";

const opened: DialectConnection[] = [];
afterAll(async () => {
   for (const one of opened) await one.close();
});

const SHOP = `
source: shops is wh.table('s.shops') extend {
  primary_key: id
  dimension: town is lower(category)
}
source: orders is wh.table('s.orders') extend {
  join_one: shops on id = shops.id
  measure: last_category is max(category)
}
source: written is wh.sql("select category from s.written") extend {
  dimension: loud is upper(category)
}
query: by_category is shops -> { group_by: category }
query: by_loud is shops extend { dimension: loud is upper(category) } -> { group_by: loud }`;

/** What is asked for the source `name`, and how many queries were compiled. */
async function asked(
   dialect: StoredDialect,
   name: string,
   fails: (query: string) => Error | undefined = () => undefined,
) {
   const connection = new DialectConnection(dialect, process.cwd());
   opened.push(connection);
   const model = new SingleConnectionRuntime({ connection }).loadModel(
      SHOP.replaceAll("wh.", `${connection.name}.`),
   );
   const modelDef = (await model.getModel())._modelDef as ModelDef;
   const [source] = reachingSources(
      [{ modelPath: "m.malloy", modelDef }],
      [{ modelPath: "m.malloy", name, tables: ["stored@m.malloy"] }],
   );
   let compiles = 0;
   const reads = await stringReadsOf(source!, {
      load: (query) => {
         compiles++;
         const error = fails(query);
         if (error) throw error;
         return model.loadQuery(query);
      },
      mustThrow: (error) => error instanceof RangeError,
   });
   return { reads, compiles, sourceID: source!.source.sourceID };
}

describe("what a database is asked of a source's strings", () => {
   it("is one query of them all, those of its joins too", async () => {
      const { reads, compiles, sourceID } = await asked("postgres", "orders");
      expect(compiles).toBe(1);
      expect(reads!.sourceID).toBe(sourceID!);
      const [probe, ...others] = reads!.probes!;
      expect(others).toEqual([]);
      expect(probe!.fields).toContainEqual(["category"]);
      expect(probe!.fields).toContainEqual(["shops", "town"]);
      probe!.fields.forEach((_, i) =>
         expect(probe!.sql).toContain(`"probe_value_${i}"`),
      );
      // Rows made into JSON have no collation.
      expect(probe!.sql).not.toContain("row_to_json");
      // An aggregate is no column of the source.
      expect(reads!.unprobed).toEqual([["last_category"]]);
   });

   it("is, of a named query, what its source is asked", async () => {
      const { reads } = await asked("postgres", "shops");
      const fields = reads!.probes!.map((probe) => probe.fields);
      for (const name of ["by_category", "by_loud"]) {
         const query = await asked("postgres", name);
         expect(query.sourceID).toStartWith("shops@");
         expect(query.reads!.probes!.map((probe) => probe.fields)).toEqual(
            fields,
         );
      }
   });

   it("is a query for each field where the one for all does not compile", async () => {
      const { reads } = await asked("postgres", "shops", (query) =>
         query.includes("town") ? new Error("no") : undefined,
      );
      const fields = reads!.probes!.map((probe) => probe.fields);
      expect(fields).toContainEqual([["category"]]);
      expect(fields.every((of) => of.length === 1)).toBe(true);
      expect(reads!.unprobed).toEqual([["town"]]);
   });

   it("is not made when the machine failed, not the query", async () => {
      const failed = asked("postgres", "shops", () => new RangeError("stack"));
      expect(await failed.catch((error: unknown) => error)).toBeInstanceOf(
         RangeError,
      );
   });

   it("is the tables of a BigQuery source, and a query of one its author wrote in SQL", async () => {
      const tables = await asked("standardsql", "orders");
      expect(tables.reads!.tables).toEqual(["s.orders", "s.shops"]);
      expect(tables.reads!.probes).toBeUndefined();
      expect(tables.compiles).toBe(0);
      const written = await asked("standardsql", "written");
      expect(written.reads!.tables).toBeUndefined();
      expect(written.reads!.probes![0]!.fields).toContainEqual(["loud"]);
   });

   it("is only the tables of a DuckDB source and its connection's settings, and only the tables of a Snowflake one", async () => {
      const duckdb = await asked("duckdb", "orders");
      expect(Object.keys(duckdb.reads!).sort()).toEqual([
         "connection",
         "dialect",
         "reached",
         "sourceID",
         "tables",
      ]);
      const snowflake = await asked("snowflake", "orders");
      expect(snowflake.reads).toMatchObject({
         dialect: "snowflake",
         tables: ["s.orders", "s.shops"],
      });
      const trino = await asked("trino", "orders");
      expect(trino.reads).toBeUndefined();
      expect([duckdb.compiles, snowflake.compiles]).toEqual([0, 0]);
   });
});
