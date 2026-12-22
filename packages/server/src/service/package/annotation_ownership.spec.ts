// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Compile-backed cover for model-annotation ownership.
 *
 * `annotations.spec.ts` exercises `modelAnnotations` / `ownModelNoteObjects` against a
 * hand-built registry, which pins the fold but also encodes our assumption about
 * how malloy names compilation nodes. Both functions exist only because malloy
 * does not export `getModelAnnotations`, so that assumption is the load-bearing
 * part: if an upgrade renames the `internal://` scheme or stops giving each
 * statement of an all-inline compile chain its own node, a unit test over a
 * fixture keeps passing and such a chain silently reads the wrong tags.
 *
 * The compiler contract: a real `Runtime`, asserting the node scheme and that
 * an import's `##` is reachable through the folded reader but not through the
 * own-notes reader.
 */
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
   ownModelNoteObjects,
} from "../core/annotations/annotations";

/**
 * A shared include carrying a model-level `##(filters)`. This is the tag behind
 * the bug: the SDK reads it with `parseNotebookFilterAnnotation`
 * (`packages/sdk/src/components/filter/utils.ts`), which matches the literal
 * `##(filters)` prefix on the notebook response's `annotations`, so folding it
 * across imports configured the filter panel of every notebook that imported
 * this file.
 */
const SHARED_MALLOY = `##(filters) ["orders.state"]
## title="Shared include"
source: orders is duckdb.sql("select 'CA' as state, 1 as amt")`;

/** The predicate the SDK consumer actually applies. */
const isFilterTag = (text: string) => text.startsWith("##(filters)");

/**
 * Every `##` in the folded lineage, ancestral-first: the set
 * `source_extraction.ts`'s file-level `##(authorize)` detection reads, used
 * here to prove an import's tag really is reachable.
 */
const foldedTexts = (def: ModelDef): string[] =>
   annotationTexts(modelAnnotations(def)) ?? [];

describe("malloy model-annotation node scheme (compiler contract)", () => {
   const ROOT = "file:///probe/";
   let connections: FixedConnectionMap;
   let duckdb: DuckDBConnection;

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

   function runtimeFor(files: Record<string, string>): Runtime {
      return new Runtime({
         urlReader: new InMemoryURLReader(
            new Map(
               Object.entries(files).map(([name, text]) => [
                  `${ROOT}${name}`,
                  text,
               ]),
            ),
         ),
         connections,
      });
   }

   /* eslint-disable @typescript-eslint/no-explicit-any */
   const defOf = async (mm: {
      getModel: () => Promise<unknown>;
   }): Promise<ModelDef> =>
      ((await mm.getModel()) as any)._modelDef as ModelDef;
   /* eslint-enable @typescript-eslint/no-explicit-any */

   it("names an imported file by its URL, so its `##` is inherited but not owned", async () => {
      const runtime = runtimeFor({
         "shared.malloy": SHARED_MALLOY,
         // The importer declares a `##` of its own, so the assertions below
         // distinguish "reads this file's tags and excludes the import's" from
         // "returns nothing at all".
         "importer.malloy": `## title="Importer"
import "shared.malloy"
source: local is orders extend { dimension: two is 2 }`,
      });
      const def = await defOf(
         runtime.loadModel(new URL(`${ROOT}importer.malloy`), {
            importBaseURL: new URL(ROOT),
         }),
      );

      // A `.malloy` model compiled from a URL is named by that URL, and so is
      // each file it imports. One node per document, so `modelID` alone would
      // have been enough here.
      expect(def.modelID).toBe(`${ROOT}importer.malloy`);
      expect(Object.keys(def.modelAnnotations ?? {}).sort()).toEqual([
         `${ROOT}importer.malloy`,
         `${ROOT}shared.malloy`,
      ]);

      // The include's `##(filters)` is genuinely reachable, which is what made
      // the bug real rather than theoretical, and the own-notes reader is what
      // keeps it out while still reading this file's own tag.
      expect(foldedTexts(def).filter(isFilterTag)).toHaveLength(1);
      expect(
         ownModelNoteObjects(def)
            .map((n) => n.text)
            .map((t) => t.trim()),
      ).toEqual(['## title="Importer"']);
      expect(
         ownModelNoteObjects(def)
            .map((n) => n.text)
            .filter(isFilterTag),
      ).toEqual([]);
   });

   it("gives an all-inline chain's statements `internal://` nodes that the file import is not part of", async () => {
      const runtime = runtimeFor({ "shared.malloy": SHARED_MALLOY });

      // An all-inline compile chain: an inline `loadModel`, then an
      // `extendModel` on top of it.
      let mm = runtime.loadModel(
         `import "shared.malloy"\n## title="Sales report"`,
         { importBaseURL: new URL(ROOT) },
      );
      mm = mm.extendModel(`run: orders -> { select: * }`, {
         importBaseURL: new URL(ROOT),
      });
      const def = await defOf(mm);

      // `modelID` is the LAST statement, which declares nothing of its own:
      // reading it alone would find no tags. The scheme is what tells
      // "another statement of this document" from "a file it imported".
      expect(def.modelID).toStartWith("internal://extendModel/");
      const nodes = Object.keys(def.modelAnnotations ?? {});
      expect(
         nodes.filter((id) => id.startsWith("internal://loadModel/")).length,
      ).toBe(1);
      expect(nodes).toContain(`${ROOT}shared.malloy`);

      // The document's own tag is read; the include's `##(filters)` is not.
      expect(
         ownModelNoteObjects(def)
            .map((n) => n.text)
            .map((t) => t.trim()),
      ).toEqual(['## title="Sales report"']);
      expect(
         ownModelNoteObjects(def)
            .map((n) => n.text)
            .filter(isFilterTag),
      ).toEqual([]);
      // …and the folded reader, which file-level `##(authorize)` DETECTION
      // uses (to refuse a stray tag declared in an import too), still sees
      // it. That asymmetry is the whole point of the pair.
      expect(foldedTexts(def).filter(isFilterTag)).toHaveLength(1);
   });
});
