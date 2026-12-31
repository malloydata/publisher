// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * G-P2: under an import rename (`import { s, H is G } from "a.malloy"`), the
 * public readers name the given by its surface name `H`: `Model.givens`, and
 * `PreparedQuery.givens` for a run over `s` and for a named query. The IR
 * still names it by its declaration `G`: `modelDef.givens[id].name` and the
 * `refName` of the source's filter.
 *
 * Malloy issue: none needed; the public answer is the right one.
 * Publisher reads the IR names, so a report control's suggestions are empty
 * under a rename. Delete the `byQuery` half of `suggestGivenLookup` and the
 * `collectGivenRefs` reads for `PreparedQuery.givens`; when Malloy exposes
 * `Explore.givens`, delete the `bySource` half too.
 */

import {
   FixedConnectionMap,
   InMemoryURLReader,
   Runtime,
} from "@malloydata/malloy";
import { DuckDBConnection } from "@malloydata/db-duckdb";
import { afterAll, describe, expect, it } from "bun:test";
import { testFileURL } from "../test_helpers/test_file_url";

const conn = new DuckDBConnection("duckdb", ":memory:");
afterAll(() => conn.close());

const RENAMED_GIVEN_FILES = new Map([
   [
      testFileURL("a.malloy"),
      `##! experimental.givens
given: G :: string is "acme"
source: s is duckdb.sql("select 'acme' as org") extend { where: org = $G }
`,
   ],
   [
      testFileURL("m.malloy"),
      `##! experimental.givens
import { s, H is G } from "a.malloy"
query: q is s -> { group_by: org }
`,
   ],
]);

describe("G-P2: a given renamed on import", () => {
   it("is H to the public readers and G in the IR", async () => {
      const runtime = new Runtime({
         urlReader: new InMemoryURLReader(RENAMED_GIVEN_FILES),
         connections: new FixedConnectionMap(
            new Map([["duckdb", conn]]),
            "duckdb",
         ),
      });
      const materializer = runtime.loadModel(new URL(testFileURL("m.malloy")));
      const model = await materializer.getModel();
      const queryGivens = async (query: string) => [
         ...(
            await materializer.loadQuery(query).getPreparedQuery()
         ).givens.keys(),
      ];

      expect([...model.givens.keys()]).toEqual(["H"]);
      expect(await queryGivens("run: s -> { group_by: org }")).toEqual(["H"]);
      expect(await queryGivens("run: q")).toEqual(["H"]);

      const md = model._modelDef;
      expect(Object.values(md.givens ?? {}).map((g) => g.name)).toEqual(["G"]);
      expect(
         JSON.stringify(
            (md.contents.s as { filterList?: unknown }).filterList,
         ).match(/"refName":"\w+"/g),
      ).toEqual(['"refName":"G"']);
   });
});
