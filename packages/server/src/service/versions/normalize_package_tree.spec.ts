// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, describe, expect, it } from "bun:test";
import { execFileSync } from "child_process";
import * as fs from "fs";
import { ArchiveTooLargeError, PackageVersionError } from "../../errors";
import * as net from "net";
import * as os from "os";
import * as path from "path";
import { packageFilesIdentity } from "../extracts/extract_binding";
import {
   copyResolvedFile,
   normalizePackageTree,
   PackageTreeChangedError,
} from "./normalize_package_tree";
import { hashPackageTree } from "./package_content_hash";

const roots: string[] = [];
afterEach(() => {
   for (const root of roots.splice(0)) {
      fs.rmSync(root, { recursive: true, force: true });
   }
});

function root(): string {
   const dir = fs.mkdtempSync(path.join(os.tmpdir(), "nt-"));
   roots.push(dir);
   return dir;
}

function plain(dir: string): void {
   fs.mkdirSync(path.join(dir, "data", "deep"), { recursive: true });
   fs.writeFileSync(path.join(dir, "m.malloy"), "source: s is x");
   fs.writeFileSync(path.join(dir, "data", "o.csv"), "id\n1\n");
   fs.writeFileSync(path.join(dir, "data", "deep", "p.csv"), "a\n");
}

const kind = (p: string) => {
   const s = fs.lstatSync(p);
   return s.isSymbolicLink() ? "link" : s.isDirectory() ? "dir" : "file";
};

describe("normalizePackageTree", () => {
   it("leaves a plain tree as it is: its hash and its extract identity", async () => {
      const dir = root();
      plain(dir);
      const hash = await hashPackageTree(dir);
      const identity = await packageFilesIdentity(dir, "**");
      expect(await normalizePackageTree(dir)).toEqual([]);
      expect(await hashPackageTree(dir)).toBe(hash);
      expect(await packageFilesIdentity(dir, "**")).toEqual(identity);
   });

   it("copies a link inside the package, to a file or a directory", async () => {
      const dir = root();
      plain(dir);
      fs.symlinkSync("o.csv", path.join(dir, "data", "in.csv"));
      fs.symlinkSync("data/deep", path.join(dir, "deeper"));
      expect(await normalizePackageTree(dir)).toEqual([]);
      expect(kind(path.join(dir, "data", "in.csv"))).toBe("file");
      expect(fs.readFileSync(path.join(dir, "data", "in.csv"), "utf8")).toBe(
         "id\n1\n",
      );
      expect(kind(path.join(dir, "deeper"))).toBe("dir");
      expect(fs.readFileSync(path.join(dir, "deeper", "p.csv"), "utf8")).toBe(
         "a\n",
      );
   });

   it("removes a link out, a dangling link, a loop and a special file, by path", async () => {
      const dir = root();
      const outside = root();
      plain(dir);
      fs.writeFileSync(path.join(outside, "x.csv"), "x\n");
      fs.symlinkSync(
         path.join(outside, "x.csv"),
         path.join(dir, "data", "out.csv"),
      );
      fs.symlinkSync("missing.csv", path.join(dir, "data", "gone.csv"));
      fs.symlinkSync("..", path.join(dir, "data", "up"));
      const server = net.createServer();
      await new Promise<void>((resolve) =>
         server.listen(path.join(dir, "data", "s.sock"), resolve),
      );
      try {
         expect(await normalizePackageTree(dir)).toEqual([
            { path: "data/gone.csv", reason: "link-unresolved" },
            { path: "data/out.csv", reason: "link-unresolved" },
            // Windows keeps a socket as a reparse point, which reads as a link.
            {
               path: "data/s.sock",
               reason:
                  process.platform === "win32"
                     ? "link-unresolved"
                     : "special-file",
            },
            { path: "data/up", reason: "link-unresolved" },
         ]);
      } finally {
         await new Promise<void>((resolve) => server.close(() => resolve()));
      }
      for (const gone of ["out.csv", "gone.csv", "up", "s.sock"]) {
         expect(fs.existsSync(path.join(dir, "data", gone))).toBe(false);
      }
      expect(kind(path.join(dir, "data", "o.csv"))).toBe("file");
   });

   it("reports a link out alike whether its target exists, is missing or cannot be read", async () => {
      const dir = root();
      const outside = root();
      plain(dir);
      fs.writeFileSync(path.join(outside, "x.csv"), "x\n");
      // Each name as long as `out.csv`, so the entries differ only in path.
      fs.symlinkSync(
         path.join(outside, "x.csv"),
         path.join(dir, "data", "out.csv"),
      );
      fs.symlinkSync(
         path.join(outside, "y.csv"),
         path.join(dir, "data", "abs.csv"),
      );
      const locked = path.join(outside, "locked");
      const posix = process.platform !== "win32";
      if (posix) {
         fs.mkdirSync(locked);
         fs.writeFileSync(path.join(locked, "x.csv"), "x\n");
         fs.symlinkSync(
            path.join(locked, "x.csv"),
            path.join(dir, "data", "lck.csv"),
         );
         fs.chmodSync(locked, 0);
      }
      try {
         const dropped = await normalizePackageTree(dir);
         expect(dropped).toEqual([
            { path: "data/abs.csv", reason: "link-unresolved" },
            ...(posix
               ? [{ path: "data/lck.csv", reason: "link-unresolved" as const }]
               : []),
            { path: "data/out.csv", reason: "link-unresolved" },
         ]);
      } finally {
         if (posix) fs.chmodSync(locked, 0o755);
      }
      for (const gone of ["out.csv", "abs.csv", "lck.csv"]) {
         expect(fs.existsSync(path.join(dir, "data", gone))).toBe(false);
      }
   });

   it("judges the links inside a copied directory too", async () => {
      const dir = root();
      const outside = root();
      plain(dir);
      fs.writeFileSync(path.join(outside, "x.csv"), "x\n");
      fs.symlinkSync("../o.csv", path.join(dir, "data", "deep", "back.csv"));
      fs.symlinkSync(
         path.join(outside, "x.csv"),
         path.join(dir, "data", "deep", "out.csv"),
      );
      fs.symlinkSync("data/deep", path.join(dir, "deeper"));
      const dropped = await normalizePackageTree(dir);
      expect(dropped.map((d) => d.path)).toContain("data/deep/out.csv");
      expect(kind(path.join(dir, "deeper", "back.csv"))).toBe("file");
      expect(fs.existsSync(path.join(dir, "deeper", "out.csv"))).toBe(false);
   });

   it("resolves a copied directory's own links from where they are, not from the copy", async () => {
      const dir = root();
      fs.mkdirSync(path.join(dir, "a", "sub"), { recursive: true });
      fs.writeFileSync(path.join(dir, "a", "x.csv"), "A-X");
      fs.writeFileSync(path.join(dir, "x.csv"), "ROOT-X");
      fs.symlinkSync("../x.csv", path.join(dir, "a", "sub", "link.csv"));
      // Sorts before the link it holds.
      fs.symlinkSync("a/sub", path.join(dir, "0"));
      const before = fs.readFileSync(path.join(dir, "0", "link.csv"), "utf8");
      expect(await normalizePackageTree(dir)).toEqual([]);
      expect(kind(path.join(dir, "0"))).toBe("dir");
      expect(kind(path.join(dir, "0", "link.csv"))).toBe("file");
      expect(fs.readFileSync(path.join(dir, "0", "link.csv"), "utf8")).toBe(
         before,
      );
      expect(before).toBe("A-X");
   });

   it("drops a link in a copied directory that leads out of the package or nowhere", async () => {
      const dir = root();
      const outside = root();
      fs.mkdirSync(path.join(dir, "a"));
      fs.writeFileSync(path.join(outside, "x.csv"), "x");
      fs.symlinkSync(
         path.join(outside, "x.csv"),
         path.join(dir, "a", "out.csv"),
      );
      fs.symlinkSync("missing.csv", path.join(dir, "a", "gone.csv"));
      fs.symlinkSync("a", path.join(dir, "0"));
      const dropped = await normalizePackageTree(dir);
      expect(dropped).toEqual([
         { path: "0/gone.csv", reason: "link-unresolved" },
         { path: "0/out.csv", reason: "link-unresolved" },
         { path: "a/gone.csv", reason: "link-unresolved" },
         { path: "a/out.csv", reason: "link-unresolved" },
      ]);
      expect(fs.readdirSync(path.join(dir, "0"))).toEqual([]);
   });

   it("ends a link cycle between directories, dropping the link that closes it", async () => {
      const dir = root();
      fs.mkdirSync(path.join(dir, "d1"));
      fs.mkdirSync(path.join(dir, "d2"));
      fs.writeFileSync(path.join(dir, "d1", "f.csv"), "1");
      fs.symlinkSync("../d2", path.join(dir, "d1", "to2"));
      fs.symlinkSync("../d1", path.join(dir, "d2", "to1"));
      const dropped = await normalizePackageTree(dir);
      expect(dropped.every((d) => d.reason === "link-unresolved")).toBe(true);
      expect(dropped.length).toBeGreaterThan(0);
      expect(kind(path.join(dir, "d1", "to2"))).toBe("dir");
      expect(
         fs.readFileSync(path.join(dir, "d2", "to1", "f.csv"), "utf8"),
      ).toBe("1");
   });

   it("refuses links that fan out past the copy limits, before they fill the disk", async () => {
      // Each level holds two links to the level below: 2^levels copies.
      const dir = root();
      const levels = 12;
      fs.mkdirSync(path.join(dir, "l0"));
      fs.writeFileSync(path.join(dir, "l0", "f.csv"), "x");
      for (let i = 1; i <= levels; i++) {
         fs.mkdirSync(path.join(dir, `l${i}`));
         fs.symlinkSync(`../l${i - 1}`, path.join(dir, `l${i}`, "a"));
         fs.symlinkSync(`../l${i - 1}`, path.join(dir, `l${i}`, "b"));
      }
      const error = await normalizePackageTree(dir, {
         entries: 1_000,
         bytes: 1024 ** 3,
      }).catch((e: unknown) => e);
      expect(error).toBeInstanceOf(ArchiveTooLargeError);
      // Nothing it copied is left beside the tree.
      expect(
         fs
            .readdirSync(path.dirname(dir))
            .filter((n) => n.startsWith(".normalize-")),
      ).toEqual([]);
   });

   it("counts the links a copied directory removes, so they cannot fan out either", async () => {
      const dir = root();
      fs.mkdirSync(path.join(dir, "l0"));
      for (let i = 0; i < 50; i++) {
         fs.symlinkSync(`../nowhere-${i}`, path.join(dir, "l0", `d${i}`));
      }
      for (let i = 1; i <= 8; i++) {
         fs.mkdirSync(path.join(dir, `l${i}`));
         fs.symlinkSync(`../l${i - 1}`, path.join(dir, `l${i}`, "a"));
         fs.symlinkSync(`../l${i - 1}`, path.join(dir, `l${i}`, "b"));
      }
      const error = await normalizePackageTree(dir, {
         entries: 2_000,
         bytes: 1024 ** 3,
      }).catch((e: unknown) => e);
      expect(error).toBeInstanceOf(ArchiveTooLargeError);
   });

   it("counts the loops a copied directory removes, too", async () => {
      const dir = root();
      fs.mkdirSync(path.join(dir, "l0"));
      for (let i = 0; i < 50; i++) {
         fs.symlinkSync(".", path.join(dir, "l0", `self${i}`));
      }
      for (let i = 1; i <= 8; i++) {
         fs.mkdirSync(path.join(dir, `l${i}`));
         fs.symlinkSync(`../l${i - 1}`, path.join(dir, `l${i}`, "a"));
         fs.symlinkSync(`../l${i - 1}`, path.join(dir, `l${i}`, "b"));
      }
      const error = await normalizePackageTree(dir, {
         entries: 2_000,
         bytes: 1024 ** 3,
      }).catch((e: unknown) => e);
      expect(error).toBeInstanceOf(ArchiveTooLargeError);
   });

   // Windows takes a path of tens of thousands of characters, so there the
   // copy is bounded by its entries and bytes alone.
   it.skipIf(process.platform === "win32")(
      "refuses links whose copies nest past the longest path, as a limit",
      async () => {
         const dir = root();
         const name = (i: number) => `${"d".repeat(200)}${i}`;
         // About 5,000 characters nested: past PATH_MAX on Linux (4096) too.
         const depth = 26;
         for (let i = 0; i < depth; i++) fs.mkdirSync(path.join(dir, name(i)));
         fs.writeFileSync(path.join(dir, name(depth - 1), "f.csv"), "x");
         for (let i = 0; i < depth - 1; i++) {
            fs.symlinkSync(
               `../${name(i + 1)}`,
               path.join(dir, name(i), `${"l".repeat(200)}`),
            );
         }
         const error = await normalizePackageTree(dir).catch((e: unknown) => e);
         expect(error).toBeInstanceOf(ArchiveTooLargeError);
      },
   );

   it("refuses links whose copies pass the byte limit", async () => {
      const dir = root();
      fs.writeFileSync(path.join(dir, "big.csv"), "x".repeat(600));
      fs.symlinkSync("big.csv", path.join(dir, "a.csv"));
      fs.symlinkSync("big.csv", path.join(dir, "b.csv"));
      const error = await normalizePackageTree(dir, {
         entries: 1_000,
         bytes: 1_000,
      }).catch((e: unknown) => e);
      expect(error).toBeInstanceOf(ArchiveTooLargeError);
   });

   // A staged copy may hold a directory link as a file-type link, which
   // Windows will not open: it is judged by the path it names.
   it.skipIf(process.platform !== "win32")(
      "copies a file-type link to an in-package directory, and drops one out alike whatever it leads to",
      async () => {
         const dir = root();
         const outside = root();
         plain(dir);
         fs.symlinkSync("data/deep", path.join(dir, "deeper"), "file");
         fs.symlinkSync(outside, path.join(dir, "away"), "file");
         fs.symlinkSync(
            path.join(outside, "nope"),
            path.join(dir, "gone"),
            "file",
         );
         expect(await normalizePackageTree(dir)).toEqual([
            { path: "away", reason: "link-unresolved" },
            { path: "gone", reason: "link-unresolved" },
         ]);
         expect(kind(path.join(dir, "deeper"))).toBe("dir");
         expect(
            fs.readFileSync(path.join(dir, "deeper", "p.csv"), "utf8"),
         ).toBe("a\n");
      },
   );

   // Node reads a Windows junction as a link: it is judged as one.
   it.skipIf(process.platform !== "win32")(
      "treats a Windows junction as a link: copied inside the package, dropped out of it",
      async () => {
         const dir = root();
         const outside = root();
         plain(dir);
         fs.writeFileSync(path.join(outside, "x.csv"), "x");
         fs.symlinkSync(
            path.join(dir, "data", "deep"),
            path.join(dir, "deeper"),
            "junction",
         );
         fs.symlinkSync(outside, path.join(dir, "away"), "junction");
         expect(await normalizePackageTree(dir)).toEqual([
            { path: "away", reason: "link-unresolved" },
         ]);
         expect(kind(path.join(dir, "deeper"))).toBe("dir");
         expect(
            fs.readFileSync(path.join(dir, "deeper", "p.csv"), "utf8"),
         ).toBe("a\n");
      },
   );
});

describe("copyResolvedFile", () => {
   const resolved = (file: string) => {
      const stats = fs.statSync(file, { bigint: true });
      return { file, dev: stats.dev, ino: stats.ino };
   };

   it("copies the file it resolved", async () => {
      const dir = root();
      fs.writeFileSync(path.join(dir, "x.csv"), "in");
      const source = resolved(path.join(dir, "x.csv"));
      await copyResolvedFile(source, path.join(dir, "copy.csv"));
      expect(fs.readFileSync(path.join(dir, "copy.csv"), "utf8")).toBe("in");
   });

   it("refuses a file swapped for a link out of the package after it was resolved", async () => {
      const dir = root();
      const outside = root();
      fs.writeFileSync(path.join(dir, "x.csv"), "in");
      fs.writeFileSync(path.join(outside, "secret.csv"), "OUTSIDE");
      const source = resolved(path.join(dir, "x.csv"));
      fs.rmSync(path.join(dir, "x.csv"));
      fs.symlinkSync(path.join(outside, "secret.csv"), path.join(dir, "x.csv"));
      await expect(
         copyResolvedFile(source, path.join(dir, "copy.csv")),
      ).rejects.toBeInstanceOf(PackageTreeChangedError);
      expect(fs.existsSync(path.join(dir, "copy.csv"))).toBe(false);
   });

   it.skipIf(process.platform === "win32")(
      "refuses a file swapped for a FIFO, without waiting on it",
      async () => {
         const dir = root();
         fs.writeFileSync(path.join(dir, "x.csv"), "in");
         const source = resolved(path.join(dir, "x.csv"));
         fs.rmSync(path.join(dir, "x.csv"));
         execFileSync("mkfifo", [path.join(dir, "x.csv")]);
         const error = await copyResolvedFile(
            source,
            path.join(dir, "copy.csv"),
         ).then(
            () => undefined,
            (e: unknown) => e,
         );
         expect(error).toBeInstanceOf(PackageTreeChangedError);
         expect((error as PackageVersionError).reason).toBe(
            "PACKAGE_TREE_CHANGED",
         );
         expect((error as PackageVersionError).status).toBe(409);
      },
   );

   it("refuses a file that grew after it was resolved, past the size counted", async () => {
      const dir = root();
      fs.writeFileSync(path.join(dir, "x.csv"), "in");
      const source = { ...resolved(path.join(dir, "x.csv")), size: 2 };
      fs.appendFileSync(path.join(dir, "x.csv"), "more");
      await expect(
         copyResolvedFile(source, path.join(dir, "copy.csv")),
      ).rejects.toBeInstanceOf(PackageTreeChangedError);
   });

   it("refuses a file that shrank after it was resolved, and leaves no short copy", async () => {
      const dir = root();
      fs.writeFileSync(path.join(dir, "x.csv"), "in");
      const source = { ...resolved(path.join(dir, "x.csv")), size: 2 };
      fs.truncateSync(path.join(dir, "x.csv"), 1);
      await expect(
         copyResolvedFile(source, path.join(dir, "copy.csv")),
      ).rejects.toBeInstanceOf(PackageTreeChangedError);
      expect(fs.existsSync(path.join(dir, "copy.csv"))).toBe(false);
   });

   it("refuses a file replaced by another after it was resolved", async () => {
      const dir = root();
      fs.writeFileSync(path.join(dir, "x.csv"), "in");
      const source = resolved(path.join(dir, "x.csv"));
      fs.writeFileSync(path.join(dir, "other.csv"), "other");
      fs.renameSync(path.join(dir, "other.csv"), path.join(dir, "x.csv"));
      await expect(
         copyResolvedFile(source, path.join(dir, "copy.csv")),
      ).rejects.toBeInstanceOf(PackageTreeChangedError);
   });
});
