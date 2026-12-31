// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import type { VersionFiles } from "./package_content_hash";
import {
   dataFilesDigest,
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

describe("dataFilesDigest", () => {
   const digestOf = (
      files: Record<string, string>,
      rest: Partial<VersionFiles> = {},
   ) =>
      dataFilesDigest({
         files: new Map(
            Object.entries(files).map(([f, sha256]) => [
               f,
               { size: 1, sha256 },
            ]),
         ),
         refused: new Map(),
         ...rest,
      });
   const files = { "a.csv": "aa", "m.malloy": "mm", "publisher.json": "pp" };
   const digest = digestOf(files);

   it("changes with a data file's content or path, and not with model text or the manifest", () => {
      expect(digest).toBeDefined();
      expect(
         digestOf({
            "publisher.json": "p2",
            "sub/n.malloynb": "nn",
            "m.malloy": "m2",
            "a.csv": "aa",
         }),
      ).toBe(digest!);
      expect(digestOf({ ...files, "a.csv": "a2" })).not.toBe(digest);
      expect(digestOf({ "b.csv": "aa" })).not.toBe(digest);
      expect(digestOf({ ...files, "sub/publisher.json": "x" })).not.toBe(
         digest,
      );
   });

   it("is none when a file is not named by its content", () => {
      expect(dataFilesDigest(undefined)).toBeUndefined();
      expect(digestOf(files, { overCaps: true })).toBeUndefined();
      expect(
         digestOf(files, { refused: new Map([["x.csv", "is a link"]]) }),
      ).toBeUndefined();
   });
});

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

/** The one wording of every removed link, whatever it led to. */
const LINK_MESSAGE = (file: string) =>
   `${file} was removed when this version was published: it is a link that leads to no file or directory in the package. A published version holds only regular files and directories, and a link inside the package is published as a copy of its target. Fix: put the file itself in the package.`;

describe("a manifest across normalizing", () => {
   const plainNow: VersionFiles = {
      files: new Map([
         ["in.csv", { size: 1, sha256: "aa" }],
         ["o.csv", { size: 1, sha256: "aa" }],
      ]),
      refused: new Map([["out.csv", "dropped: link-unresolved"]]),
   };

   it("records each dropped entry by path, a dot path left out", () => {
      const files = withDropped({ files: new Map(), refused: new Map() }, [
         { path: "out.csv", reason: "link-unresolved" },
         { path: ".hidden/x", reason: "link-unresolved" },
      ]);
      expect([...files.refused]).toEqual([
         ["out.csv", "dropped: link-unresolved"],
      ]);
      expect(droppedEntryWarnings(files)).toEqual([
         {
            code: "package-link-dropped",
            subject: "out.csv",
            message: LINK_MESSAGE("out.csv"),
            severity: "warn",
         },
      ]);
   });

   it("words a special file apart from a link", () => {
      const files = withDropped({ files: new Map(), refused: new Map() }, [
         { path: "s.sock", reason: "special-file" },
      ]);
      expect(droppedEntryWarnings(files)).toEqual([
         {
            code: "package-link-dropped",
            subject: "s.sock",
            message:
               "s.sock was removed when this version was published: it is not a regular file. A published version holds only regular files and directories, and a link inside the package is published as a copy of its target. Fix: put the file itself in the package.",
            severity: "warn",
         },
      ]);
   });

   it("words a reason an earlier build stored as every removed link is worded", () => {
      // Stored before every link had one reason: read alike, so a manifest
      // never says whether a path outside the package exists.
      const files: VersionFiles = {
         files: new Map(),
         refused: new Map([
            ["dang.csv", "dropped: link-dangling"],
            ["loop", "dropped: link-loop"],
            ["out.csv", "dropped: link-out-of-package"],
         ]),
      };
      expect(droppedEntryWarnings(files).map((w) => w.message)).toEqual([
         LINK_MESSAGE("dang.csv"),
         LINK_MESSAGE("loop"),
         LINK_MESSAGE("out.csv"),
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
         refused: new Map([["d/out.csv", "dropped: link-unresolved"]]),
      };
      expect(versionFilesDiffer(unfollowed, copied)).toEqual([]);
   });

   it("holds an entry removed for another reason the same version", () => {
      // A link out of the package that dangles at the next publish: the
      // placed tree is the same, without it, either way.
      const dangling: VersionFiles = {
         ...plainNow,
         refused: new Map([["out.csv", "dropped: link-unresolved"]]),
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
