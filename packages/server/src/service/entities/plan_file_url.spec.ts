// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, test } from "bun:test";
import path from "node:path";
import {
   ConnectionLookup,
   packageCompilationService,
   writeWorkspace,
} from "../../test_helpers/entities_support";

/**
 * The entities plan names the model file by the URL the package compile gives
 * it (`pathToFileURL`), so a file-level gate is reported on the file's own
 * sources even when the package path holds a character a URL encodes.
 */
describe("entities plan: the model file's URL", () => {
   for (const prefix of ["entities r#1 ", "entities 100% "]) {
      test(`a file-level ##(authorize) is reported on its own source under "${prefix}"`, async () => {
         const ws = await writeWorkspace(
            [
               {
                  relpath: "m.malloy",
                  contents:
                     "##(authorize) false\n" +
                     "source: own_source is duckdb.sql('SELECT 1 AS id')\n",
               },
            ],
            prefix,
         );
         const lookup = await ConnectionLookup.getInstance([], ws.dir);
         try {
            const { results } = await packageCompilationService.extractPackage(
               {
                  modelFiles: [
                     {
                        packageRootPath: ws.dir,
                        absolutePath: path.join(ws.dir, "m.malloy"),
                        relativePath: "m.malloy",
                     },
                  ],
               },
               lookup,
            );
            const gates = results
               .flatMap((r) => r.sourceMetadataEntries)
               .filter(
                  (m) =>
                     m.metadataType === "AUTHORIZE" &&
                     m.sourceName === "own_source",
               );
            expect(gates.length).toBeGreaterThan(0);
         } finally {
            await lookup.dispose();
            await ws.cleanup();
         }
      });
   }
});
