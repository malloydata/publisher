// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * G-P3: an expression over a source is compiled in the scope it is written
 * in. In a file that imports `{ s, H is G }`, `$G` is not declared, so a
 * condition written against the declaring file's name does not compile there,
 * and the surface name `$H` does.
 *
 * Malloy issue: none filed yet.
 * Publisher compiles a source's `#(authorize)` gate from its text in the
 * importer's scope, so a gate on a given renamed on import fails the load, and
 * maps a given's id to its declaration name, so a gate written against the
 * surface name denies every caller. When Malloy compiles an annotation's
 * expression in its declaring scope, delete the one-import-hop workaround
 * (`filterGivensToModelSurface`, `givenNamesReadByQuery`) and the id-to-name
 * lookups in `gate_classification.ts` and `gate_dimension.ts`.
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

const importer = (given: string) => `##! experimental.givens
import { s, H is G } from "a.malloy"
source: t is s extend { where: 'admin' = $${given} }
`;

const runtime = new Runtime({
   urlReader: new InMemoryURLReader(
      new Map([
         [
            testFileURL("a.malloy"),
            `##! experimental.givens
given: G :: string is "acme"
source: s is duckdb.sql("select 'acme' as org") extend { where: org = $G }
`,
         ],
         [testFileURL("declaring_name.malloy"), importer("G")],
         [testFileURL("surface_name.malloy"), importer("H")],
      ]),
   ),
   connections: new FixedConnectionMap(new Map([["duckdb", conn]]), "duckdb"),
});

describe("G-P3: a condition in an importer that renamed the given", () => {
   it("does not compile against the declaring file's name", async () => {
      const error = await runtime
         .loadModel(new URL(testFileURL("declaring_name.malloy")))
         .getModel()
         .then(() => undefined)
         .catch((e: Error) => e.message);
      expect(error).toContain(
         "`$G` references a given named `G`, which is not declared in this model",
      );
   });

   it("compiles against the surface name", async () => {
      const model = await runtime
         .loadModel(new URL(testFileURL("surface_name.malloy")))
         .getModel();
      expect(model.problems.filter((p) => p.severity === "error")).toEqual([]);
   });
});
