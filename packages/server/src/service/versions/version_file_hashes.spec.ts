// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import type { VersionFiles } from "./package_content_hash";
import {
   decodeVersionFiles,
   encodeVersionFiles,
   selectFiles,
   versionFilesDiffer,
} from "./version_file_hashes";

const MANIFEST: VersionFiles = {
   files: new Map([
      ["data/a.csv", { size: 1, sha256: "aa" }],
      ["data/sub/b.csv", { size: 2, sha256: "bb" }],
      ["m.malloy", { size: 3, sha256: "cc" }],
   ]),
   refused: new Map([["data/out.csv", "leads out of the package"]]),
};

describe("selectFiles", () => {
   it("selects one file, a glob, or a directory's every file", () => {
      expect(selectFiles(MANIFEST, "data/a.csv")).toEqual({
         entries: [["data/a.csv", 1, "aa"]],
         refused: [],
      });
      expect(selectFiles(MANIFEST, "data/*.csv")).toEqual({
         entries: [["data/a.csv", 1, "aa"]],
         refused: ["data/out.csv"],
      });
      for (const dir of ["data", "data/"]) {
         expect(selectFiles(MANIFEST, dir)).toEqual({
            entries: [
               ["data/a.csv", 1, "aa"],
               ["data/sub/b.csv", 2, "bb"],
            ],
            refused: ["data/out.csv"],
         });
      }
   });

   it("selects nothing for a path the manifest does not hold", () => {
      expect(selectFiles(MANIFEST, "other/x.csv")).toEqual({
         entries: [],
         refused: [],
      });
   });
});

describe("a kept manifest", () => {
   it("encodes canonically and decodes to the same manifest", () => {
      const text = encodeVersionFiles(MANIFEST);
      expect(decodeVersionFiles(text)).toEqual(MANIFEST);
      const reordered: VersionFiles = {
         files: new Map([...MANIFEST.files].reverse()),
         refused: MANIFEST.refused,
      };
      expect(encodeVersionFiles(reordered)).toBe(text);
      expect(decodeVersionFiles(null)).toBeUndefined();
      expect(decodeVersionFiles('{"format":99}')).toBeUndefined();
   });

   it("names each path whose content differs", () => {
      const now: VersionFiles = {
         files: new Map([
            ["data/a.csv", { size: 1, sha256: "zz" }],
            ["m.malloy", { size: 3, sha256: "cc" }],
            ["new.csv", { size: 1, sha256: "nn" }],
         ]),
         refused: new Map(),
      };
      expect(versionFilesDiffer(MANIFEST, MANIFEST)).toEqual([]);
      expect(versionFilesDiffer(MANIFEST, now)).toEqual([
         "data/a.csv",
         "data/out.csv",
         "data/sub/b.csv",
         "new.csv",
      ]);
   });
});
