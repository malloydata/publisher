// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { Runtime } from "@malloydata/malloy";
import { afterAll, expect, it } from "bun:test";
import { readKey } from "../model/ir/column_reads";
import { modelReadsOf } from "./model_reads";

const connection = new DuckDBConnection("duckdb", ":memory:");
afterAll(() => connection.close());

const modelOf = async (malloy: string) =>
   (await new Runtime({ connection }).loadModel(malloy).getModel())._modelDef;

const SQL = "SELECT 1 AS id, 'a' AS kind";
const MODEL = `
source: base is duckdb.sql("${SQL}")
#(authorize) "true"
source: gated is base extend { where: id > 0 }
source: joins is base extend { join_one: gated on id = gated.id }
query: q is joins -> { group_by: kind }
`;

it("tells what a file reads: its texts, what each source reaches, and which have a rule in reach", async () => {
   const model = await modelOf(MODEL);
   const reads = await modelReadsOf("m.malloy", [model]);
   expect(Object.keys(reads.reaches).sort()).toEqual([
      "base",
      "gated",
      "joins",
      "q",
   ]);
   for (const reached of Object.values(reads.reaches)) {
      expect(reached).toHaveLength(1);
   }
   expect(reads.reaches.q).toEqual(reads.reaches.base);
   expect([...reads.ruled].sort()).toEqual(["gated", "joins", "q"]);
   expect(reads.texts.map(([text]) => text)).toEqual([
      readKey("duckdb", "sql", SQL),
   ]);
   expect(reads.texts[0][1]).toMatchObject({ name: "base", path: "m.malloy" });
   expect(reads.virtual).toEqual([]);
   // It crosses from the worker.
   expect(structuredClone(reads)).toEqual(reads);
});

it("tells of a notebook's cells too what they read", async () => {
   const file = await modelOf(MODEL);
   const cell = await modelOf('source: other is duckdb.sql("SELECT 2 AS n")');
   const { texts, columns } = await modelReadsOf("n.malloynb", [file, cell]);
   expect(texts.map(([, { name }]) => name)).toEqual(["base", "other"]);
   expect(columns).toHaveLength(2);
});
