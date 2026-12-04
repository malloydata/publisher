// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The served copy compiles a model's files as written, so a model that
 * reads a file an extract target is re-rooted in, however deep the import,
 * is never served from it: the copy would answer the target live.
 */
import { describe, expect, it } from "bun:test";
import { ExtractBinder } from "./extracts/extract_binding";
import { Model } from "./model";
import { testFileURL } from "../test_helpers/test_file_url";

/** Whether a model with `modelDef` reads a re-rooted file, when `rerooted` are. */
function readsRerooted(
   modelDef: { modelID: string; dependencies: unknown; contents?: unknown },
   rerooted: string[],
): boolean {
   const config = {};
   (
      ExtractBinder.prototype as unknown as {
         register(this: unknown, config: object): unknown;
      }
   ).register.call({ rerootedModelPaths: () => rerooted }, config);
   return (
      Model.prototype as unknown as {
         readsRerootedExtracts(this: unknown): boolean;
      }
   ).readsRerootedExtracts.call({
      servedCopyContext: [undefined, config],
      modelDef: { contents: {}, ...modelDef },
   });
}

describe("the served copy's switch-off for re-rooted extracts", () => {
   const root = testFileURL("pkg");

   it("is off for a model that reads a re-rooted file through an import of an import", () => {
      // b imports m, m imports a, a declares the target.
      expect(
         readsRerooted(
            {
               modelID: `${root}/b.malloy`,
               dependencies: {
                  [`${root}/m.malloy`]: { [`${root}/a.malloy`]: {} },
               },
            },
            ["a.malloy"],
         ),
      ).toBe(true);
   });

   it("is off for the declaring model itself, and for a path with an encoded character", () => {
      expect(
         readsRerooted({ modelID: `${root}/a.malloy`, dependencies: {} }, [
            "a.malloy",
         ]),
      ).toBe(true);
      expect(
         readsRerooted(
            {
               modelID: `${root}/b.malloy`,
               dependencies: { [`${root}/sub%20dir/a.malloy`]: {} },
            },
            ["sub dir/a.malloy"],
         ),
      ).toBe(true);
   });

   it("stays on for a model whose imports reach no re-rooted file", () => {
      expect(
         readsRerooted(
            {
               modelID: `${root}/b.malloy`,
               dependencies: {
                  [`${root}/m.malloy`]: { [`${root}/c.malloy`]: {} },
               },
            },
            ["a.malloy"],
         ),
      ).toBe(false);
      expect(
         readsRerooted({ modelID: `${root}/b.malloy`, dependencies: {} }, []),
      ).toBe(false);
   });
});
