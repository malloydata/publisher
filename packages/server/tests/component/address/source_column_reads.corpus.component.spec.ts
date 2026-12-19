// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * `sourceColumnReads` over the hammer persist corpus: every source and named
 * query of every model that materializes, compiled against its DuckDB
 * stand-in, with the columns of each input it reads. The corpus holds joins,
 * extensions, query-shaped sources and `.sql()` reads, so a change to the
 * walk that moves any source's read set is a golden diff here; as an
 * address input, it is an epoch bump (docs/addressing-design.md §2).
 *
 * To regenerate after an intended change (from `packages/server`):
 *
 *    UPDATE_GOLDENS=1 bun test --timeout 200000 tests/component/address
 */

import { Runtime, FixedConnectionMap } from "@malloydata/malloy";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import { sourceColumnReads } from "../../../src/service/address/source_column_reads";
import { ColumnReads } from "../../../src/service/governance/ir/column_reads";
import { modelDefOf } from "../../../src/service/governance/ir/compiled_model";
import {
   closeCorpus,
   hammerModels,
   materializes,
   releasingEach,
} from "../../../src/test_helpers/persist_corpus";

const GOLDEN = path.resolve(
   import.meta.dir,
   "../../goldens/address/source_column_reads.corpus.json",
);

const reads: Record<string, unknown> = {};

beforeAll(async () => {
   const { models } = await hammerModels(materializes);
   for await (const model of releasingEach(models)) {
      const connections = new FixedConnectionMap(
         new Map([...model.connections]),
         [...model.connections.keys()][0],
      );
      const runtime = new Runtime({
         urlReader: {
            readURL: async (url: URL) => {
               const text = model.files.get(url.href);
               if (text === undefined)
                  throw new Error(`not found: ${url.href}`);
               return text;
            },
         },
         connections,
      });
      let modelDef: unknown;
      try {
         modelDef = modelDefOf(
            await runtime.loadModel(new URL(model.entry)).getModel(),
         );
      } catch (error) {
         const message = error instanceof Error ? error.message : String(error);
         reads[model.label] = { compileError: message.split("\n")[0] };
         continue;
      }
      const contents = (modelDef as { contents: Record<string, unknown> })
         .contents;
      const perSource: Record<string, unknown> = {};
      for (const name of Object.keys(contents).sort()) {
         const found = sourceColumnReads(new ColumnReads(), modelDef, name);
         if (found.length > 0) perSource[name] = found;
      }
      reads[model.label] = perSource;
   }
}, 180000);

afterAll(async () => {
   await closeCorpus();
});

describe("sourceColumnReads over the hammer persist corpus", () => {
   it("matches its golden", () => {
      // The corpus must be real: a loader regression that found nothing
      // would pass vacuously.
      expect(Object.keys(reads).length).toBeGreaterThan(100);
      const kinds = new Set(
         Object.values(reads).flatMap((perSource) =>
            Object.values(perSource as Record<string, { kind: string }[]>)
               .flat()
               .map((r) => r?.kind),
         ),
      );
      expect(kinds.has("table")).toBe(true);
      expect(kinds.has("sql")).toBe(true);
      const sorted = Object.fromEntries(
         Object.keys(reads)
            .sort()
            .map((k) => [k, reads[k]]),
      );
      const text = `${JSON.stringify(sorted, null, 3)}\n`;
      // eslint-disable-next-line no-restricted-syntax
      if (process.env.UPDATE_GOLDENS === "1") {
         fs.mkdirSync(path.dirname(GOLDEN), { recursive: true });
         fs.writeFileSync(GOLDEN, text);
      }
      expect(JSON.parse(text)).toEqual(
         JSON.parse(fs.readFileSync(GOLDEN, "utf8")),
      );
   });
});
