// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Which givens a report tile and a `suggest` read, against the real compiler.
// Both answers come from Malloy's `PreparedQuery.givens`: transitive (a given
// a joined source's `where:` reads counts) and keyed by the name the file
// binds (a given renamed on import answers to its new name).
import { DuckDBConnection } from "@malloydata/db-duckdb";
import {
   FixedConnectionMap,
   InMemoryURLReader,
   Runtime,
} from "@malloydata/malloy";
import type { ModelDef } from "@malloydata/malloy";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";

import { testFileURL } from "../../test_helpers/test_file_url";
import { suggestGivenLookup } from "../governance/given";
import {
   buildReportManifest,
   compileTileGivens,
   readReportModelFacts,
} from "./report_manifest";

const ROOT = testFileURL("tile-givens/");
let duckdb: DuckDBConnection;
let connections: FixedConnectionMap;

beforeAll(() => {
   duckdb = new DuckDBConnection("duckdb", ":memory:");
   connections = new FixedConnectionMap(
      new Map([["duckdb", duckdb]]),
      "duckdb",
   );
});

afterAll(async () => {
   await duckdb.close();
});

async function load(files: Record<string, string>, entry: string) {
   const urlReader = new InMemoryURLReader(
      new Map(
         Object.entries(files).map(([name, text]) => [`${ROOT}${name}`, text]),
      ),
   );
   const runtime = new Runtime({ urlReader, connections });
   const materializer = runtime.loadModel(new URL(`${ROOT}${entry}`), {
      importBaseURL: new URL(ROOT),
   });
   const model = await materializer.getModel();
   const modelDef = (model as unknown as { _modelDef: ModelDef })._modelDef;
   return { materializer, model, modelDef };
}

describe("a tile whose view reads a given through a join", () => {
   const MODEL = `##! experimental.givens
## artifact { title="Board" layout="grid" tiles=["s -> w"] }
given:
  B :: number is 3
  J :: number is 5
source: k is duckdb.sql("select 1 as kx") extend { where: kx < $J }
source: s is duckdb.sql("select 1 as x") extend {
  where: x < $B
  join_one: k on k.kx = x
  view: w is { group_by: k.kx }
}
`;

   it("gets a control for that given before the tile is compiled", async () => {
      const { modelDef } = await load({ "m.malloy": MODEL }, "m.malloy");
      const manifest = buildReportManifest(
         readReportModelFacts("m.malloy", modelDef, ["B", "J"]),
      );
      expect(manifest?.givens.map((given) => given.name).sort()).toEqual([
         "B",
         "J",
      ]);
   });

   it("names it among the compiled tile's reads", async () => {
      const { materializer, modelDef } = await load(
         { "m.malloy": MODEL },
         "m.malloy",
      );
      const facts = readReportModelFacts("m.malloy", modelDef, ["B", "J"]);
      const compiled = await compileTileGivens(
         ["s -> w"],
         materializer,
         () => undefined,
      );
      const manifest = buildReportManifest({
         ...facts,
         compiledTileGivens: compiled,
      });
      const tile = manifest?.tiles?.[0];
      expect(
         tile?.kind === "query" ? [...(tile.givenNames ?? [])].sort() : [],
      ).toEqual(["B", "J"]);
      expect(manifest?.givens.map((given) => given.name).sort()).toEqual([
         "B",
         "J",
      ]);
   });
});

describe("a given renamed on import", () => {
   const DECLARING = `##! experimental.givens
given:
  G :: string is 'a'
  # control=select suggest { query="q" dimension="org" }
  R :: string is 'r'
source: s is duckdb.sql("select 'a' as org") extend { where: org = $G }
query: q is s -> { group_by: org }
query: by_r is s -> { where: org = $R; group_by: org }
`;
   const ENTRY = `##! experimental.givens
## artifact { title="Board" layout="grid" tiles=["by_r"] }
import { s, q, by_r, H is G, R } from 'a.malloy'
`;
   const files = { "a.malloy": DECLARING, "m.malloy": ENTRY };

   it("is named by its surface name in a suggest over a named query", async () => {
      const { model, modelDef } = await load(files, "m.malloy");
      const surfaced = new Set(model.givens.keys());
      expect([...surfaced].sort()).toEqual(["H", "R"]);
      const lookup = suggestGivenLookup(modelDef, () => undefined, surfaced);
      expect(lookup.forQuery("q")).toEqual(["H"]);
   });

   it("gets its own control, and the suggest that reads it names it", async () => {
      const { model, modelDef } = await load(files, "m.malloy");
      const manifest = buildReportManifest(
         readReportModelFacts("m.malloy", modelDef, [...model.givens.keys()]),
      );
      const byName = new Map(
         (manifest?.givens ?? []).map((given) => [given.name, given]),
      );
      expect([...byName.keys()].sort()).toEqual(["H", "R"]);
      expect(byName.get("R")?.suggest?.givenNames).toEqual(["H"]);
   });
});
