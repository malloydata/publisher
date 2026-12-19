// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import type { VersionFiles } from "./package_content_hash";
import {
   decodeVersionFiles,
   droppedEntryWarnings,
   encodeVersionFiles,
   selectFiles,
   versionFilesDiffer,
   withDropped,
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

describe("a manifest across normalizing", () => {
   const plainNow: VersionFiles = {
      files: new Map([
         ["in.csv", { size: 1, sha256: "aa" }],
         ["o.csv", { size: 1, sha256: "aa" }],
      ]),
      refused: new Map([["out.csv", "dropped: link-out-of-package"]]),
   };

   it("records each dropped entry by path, a dot path left out", () => {
      const files = withDropped({ files: new Map(), refused: new Map() }, [
         { path: "out.csv", reason: "link-out-of-package" },
         { path: ".hidden/x", reason: "link-dangling" },
      ]);
      expect([...files.refused]).toEqual([
         ["out.csv", "dropped: link-out-of-package"],
      ]);
      expect(droppedEntryWarnings(files)).toEqual([
         expect.objectContaining({
            code: "package-link-dropped",
            subject: "out.csv",
         }),
      ]);
   });

   it("holds a link an earlier manifest left unfollowed equal to its plain form", () => {
      const unfollowed: VersionFiles = {
         files: new Map([["o.csv", { size: 1, sha256: "aa" }]]),
         refused: new Map([
            ["in.csv", "is a link"],
            ["out.csv", "is a link"],
            ["gone.csv", "is a link"],
         ]),
      };
      expect(versionFilesDiffer(unfollowed, plainNow)).toEqual([]);
   });

   it("holds a directory link an earlier manifest left unfollowed equal to its copy", () => {
      const unfollowed: VersionFiles = {
         files: new Map(),
         refused: new Map([["d", "is a link"]]),
      };
      const copied: VersionFiles = {
         files: new Map([
            ["d/x.csv", { size: 1, sha256: "aa" }],
            ["d/sub/y.csv", { size: 1, sha256: "bb" }],
         ]),
         refused: new Map([["d/out.csv", "dropped: link-out-of-package"]]),
      };
      expect(versionFilesDiffer(unfollowed, copied)).toEqual([]);
   });

   it("holds an entry removed for another reason the same version", () => {
      // A link out of the package that dangles at the next publish: the
      // placed tree is the same, without it, either way.
      const dangling: VersionFiles = {
         ...plainNow,
         refused: new Map([["out.csv", "dropped: link-dangling"]]),
      };
      expect(versionFilesDiffer(plainNow, dangling)).toEqual([]);
      const kept: VersionFiles = {
         ...plainNow,
         refused: new Map(),
         files: new Map([
            ...plainNow.files,
            ["out.csv", { size: 1, sha256: "cc" }],
         ]),
      };
      expect(versionFilesDiffer(plainNow, kept)).toEqual(["out.csv"]);
   });

   it("still names a file whose content differs", () => {
      const changed: VersionFiles = {
         ...plainNow,
         files: new Map([
            ...plainNow.files,
            ["o.csv", { size: 1, sha256: "bb" }],
         ]),
      };
      expect(versionFilesDiffer(plainNow, changed)).toEqual(["o.csv"]);
   });
});
