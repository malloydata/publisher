// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import type { VersionFiles } from "./package_content_hash";
import { selectFiles } from "./version_file_hashes";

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

   it("reads a bracket class as DuckDB's glob does", () => {
      const manifest: VersionFiles = {
         files: new Map([
            ["data/a.csv", { size: 1, sha256: "aa" }],
            ["data/b.csv", { size: 2, sha256: "bb" }],
            ["data/c.csv", { size: 3, sha256: "cc" }],
         ]),
         refused: new Map(),
      };
      const names = (pattern: string) =>
         selectFiles(manifest, pattern).entries.map(([file]) => file);
      expect(names("data/[ab].csv")).toEqual(["data/a.csv", "data/b.csv"]);
      expect(names("data/[!ab].csv")).toEqual(["data/c.csv"]);
      expect(names("data/[a-b]*.csv")).toEqual(["data/a.csv", "data/b.csv"]);
      expect(names("data/[ab.csv")).toEqual([]);
   });

   it("selects nothing for a path the manifest does not hold", () => {
      expect(selectFiles(MANIFEST, "other/x.csv")).toEqual({
         entries: [],
         refused: [],
      });
   });
});
