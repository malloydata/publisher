// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/** A name a model does not find says so when its DuckDB SQL picks columns by a pattern. */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { MalloyError, SingleConnectionRuntime } from "@malloydata/malloy";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import "../connections/connection";
import { fewerColumnsNote } from "../duckdb/duckdb_star_pattern";
import { explainFewerColumns } from "./fewer_columns_problem";

let connection: DuckDBConnection;
beforeAll(() => {
   connection = new DuckDBConnection("duckdb");
});
afterAll(() => connection.close());

async function errorOf(source: string): Promise<unknown> {
   const runtime = new SingleConnectionRuntime({ connection });
   return runtime
      .loadModel(source)
      .getModel()
      .then(
         () => undefined,
         (e: unknown) => e,
      );
}

const model = (sql: string) =>
   `source: s is duckdb.sql("${sql} from (select 1 as x, 2 as xa)") extend { dimension: y is xa + 1 }`;

describe("a column a model does not find", () => {
   it("is explained when a pattern picks the columns", async () => {
      const source = model("select * ~ 'x'");
      const explained = explainFewerColumns(await errorOf(source), [source]);
      expect(explained).toBeInstanceOf(MalloyError);
      const { message, problems } = explained as MalloyError;
      expect(message).toContain("'xa' is not defined");
      expect(message).toContain("write `COLUMNS('x')` instead");
      expect(problems[0].message).toContain("write `COLUMNS('x')` instead");
   });

   it("is read off each spelling of the pick, and no other SQL", () => {
      for (const text of [
         "select t.* ~ 'x'",
         "select (*)~'x'",
         "select * SIMILAR  TO 'x'",
         String.raw`duckdb.sql('select * ~ \'x\'')`,
      ]) {
         expect(fewerColumnsNote(text)).toBeDefined();
      }
      for (const text of [
         "select 2 * ~5",
         "select * !~ 'x'",
         "select * ~~ 'x'",
         "select * exclude (a) ~ 'x'",
         "select * like 'x'",
      ]) {
         expect(fewerColumnsNote(text)).toBeUndefined();
      }
   });

   it("is there with what the note says to write", async () => {
      expect(await errorOf(model("select columns('x')"))).toBeUndefined();
   });

   it("keeps its error otherwise", async () => {
      const source = model("select x");
      const error = await errorOf(source);
      expect(error).toBeInstanceOf(MalloyError);
      expect(explainFewerColumns(error, [source])).toBe(error);
      const other = new Error("no");
      expect(explainFewerColumns(other, [model("select * ~ 'x'")])).toBe(other);
   });
});
