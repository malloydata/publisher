// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT
// A file-level `##` gate note is refused wherever it sits in the import
// lineage, including when the importing file declares a `##` note of its own.
// The refusal and its sibling checks read every level of the model's `##`
// annotations, the same set Malloy's `Model.modelAnnotations.texts()` reports.
import { DuckDBConnection } from "@malloydata/db-duckdb";
import {
   FixedConnectionMap,
   InMemoryURLReader,
   Runtime,
   type ModelDef,
} from "@malloydata/malloy";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import {
   annotationTexts,
   modelAnnotations,
} from "../core/annotations/annotations";
import { collectRetiredRouteMarkers } from "../governance/gate_classification";
import { extractSourcesFromModelDef } from "./source_extraction";
import { testFileURL } from "../../test_helpers/test_file_url";

const SOURCE = 'source: s is duckdb.sql("select 1 as id")\n';

let duck: DuckDBConnection;
beforeAll(() => {
   duck = new DuckDBConnection("duckdb", ":memory:");
});
afterAll(async () => {
   await duck.close();
});

async function compile(
   base: string,
   importer: string,
): Promise<{ modelDef: ModelDef; publicNotes: string[] }> {
   const runtime = new Runtime({
      urlReader: new InMemoryURLReader(
         new Map([
            [testFileURL("base.malloy"), base],
            [testFileURL("top.malloy"), importer],
         ]),
      ),
      connections: new FixedConnectionMap(
         new Map([["duckdb", duck]]),
         "duckdb",
      ),
   });
   const model = await runtime
      .loadModel(new URL(testFileURL("top.malloy")))
      .getModel();
   return {
      modelDef: model._modelDef,
      publicNotes: model.modelAnnotations.texts(),
   };
}

const OWN_NOTE = '## title="Top"\n';

describe("an imported file's `##` gate note, under an importer with its own `##`", () => {
   it("is refused as a misplaced file-level authorize", async () => {
      const { modelDef, publicNotes } = await compile(
         `##(authorize) false\n${SOURCE}`,
         `${OWN_NOTE}import "base.malloy"\n`,
      );
      // Malloy's public read sees the imported note, and so does ours.
      expect(publicNotes.map((t) => t.trim())).toContain("##(authorize) false");
      expect(annotationTexts(modelAnnotations(modelDef))).toEqual(publicNotes);
      expect(
         extractSourcesFromModelDef(modelDef, undefined).misplacedAuthorize,
      ).toEqual([{ kind: "file", route: "authorize" }]);
   });

   it("is refused as a near-miss spelling", async () => {
      const { modelDef } = await compile(
         `##(authorise) false\n${SOURCE}`,
         `${OWN_NOTE}import "base.malloy"\n`,
      );
      expect(() => extractSourcesFromModelDef(modelDef, undefined)).toThrow(
         /never enforced/,
      );
   });

   it("is reported as a retired route", async () => {
      const { modelDef } = await compile(
         `##(partition) x\n${SOURCE}`,
         `${OWN_NOTE}import "base.malloy"\n`,
      );
      expect(collectRetiredRouteMarkers(modelDef)).toContain(
         "the model itself declares a retired `##(partition)` annotation",
      );
   });

   it("an importer with no gate anywhere in its lineage is not refused", async () => {
      const { modelDef } = await compile(
         `## title="Base"\n${SOURCE}`,
         `${OWN_NOTE}import "base.malloy"\n`,
      );
      expect(
         extractSourcesFromModelDef(modelDef, undefined).misplacedAuthorize,
      ).toEqual([]);
      expect(collectRetiredRouteMarkers(modelDef)).toEqual([]);
   });
});
