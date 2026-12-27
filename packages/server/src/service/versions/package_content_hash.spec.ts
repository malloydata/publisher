// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import * as net from "net";
import {
   hashPackageTree,
   hashPackageTreeWithFiles,
} from "./package_content_hash";

describe("hashPackageTree", () => {
   let roots: string[];

   beforeEach(() => {
      roots = [];
   });

   afterEach(() => {
      for (const root of roots)
         fs.rmSync(root, { recursive: true, force: true });
   });

   function tree(files: Record<string, string>): string {
      const root = fs.mkdtempSync(path.join(os.tmpdir(), "content-hash-"));
      roots.push(root);
      for (const [relative, text] of Object.entries(files)) {
         const target = path.join(root, relative);
         fs.mkdirSync(path.dirname(target), { recursive: true });
         fs.writeFileSync(target, text);
      }
      return root;
   }

   const PACKAGE = {
      "publisher.json": '{"name":"sales","version":"1.0.0"}',
      "sales.malloy": "source: s is duckdb.table('s.parquet')",
      "dashboards/overview.malloy": "## artifact { kind=dashboard }",
   };

   it("is the same for the same content written separately", async () => {
      const a = tree(PACKAGE);
      const b = tree(Object.fromEntries(Object.entries(PACKAGE).reverse()));
      expect(await hashPackageTree(a)).toBe(await hashPackageTree(b));
   });

   it("ignores modification times", async () => {
      const a = tree(PACKAGE);
      const b = tree(PACKAGE);
      const past = new Date("2020-01-01T00:00:00Z");
      fs.utimesSync(path.join(b, "sales.malloy"), past, past);
      expect(await hashPackageTree(a)).toBe(await hashPackageTree(b));
   });

   it("changes when one byte of one file changes", async () => {
      const a = tree(PACKAGE);
      const b = tree({
         ...PACKAGE,
         "sales.malloy": PACKAGE["sales.malloy"] + " ",
      });
      expect(await hashPackageTree(a)).not.toBe(await hashPackageTree(b));
   });

   it("changes when a file moves, even with every byte the same", async () => {
      const a = tree({ "a/x.malloy": "same" });
      const b = tree({ "b/x.malloy": "same" });
      expect(await hashPackageTree(a)).not.toBe(await hashPackageTree(b));
   });

   it("changes when bytes move between files", async () => {
      const a = tree({ "x.malloy": "ab", "y.malloy": "c" });
      const b = tree({ "x.malloy": "a", "y.malloy": "bc" });
      expect(await hashPackageTree(a)).not.toBe(await hashPackageTree(b));
   });

   it("changes when a file is added", async () => {
      const a = tree(PACKAGE);
      const b = tree({ ...PACKAGE, "notes.md": "" });
      expect(await hashPackageTree(a)).not.toBe(await hashPackageTree(b));
   });

   it("skips .git, which is repository state rather than package content", async () => {
      const a = tree(PACKAGE);
      const b = tree({ ...PACKAGE, ".git/HEAD": "ref: refs/heads/main" });
      expect(await hashPackageTree(a)).toBe(await hashPackageTree(b));
   });

   it("hashes a symbolic link as its target and does not follow it", async () => {
      const outside = tree({ "secret.txt": "outside content" });
      const a = tree(PACKAGE);
      const b = tree(PACKAGE);
      fs.symlinkSync(path.join(outside, "secret.txt"), path.join(a, "link"));
      fs.symlinkSync(path.join(outside, "secret.txt"), path.join(b, "link"));
      const before = await hashPackageTree(a);
      fs.writeFileSync(path.join(outside, "secret.txt"), "changed");
      expect(await hashPackageTree(a)).toBe(before);
      expect(await hashPackageTree(b)).toBe(before);
   });

   it("gives the digest the registry already stores for this tree", async () => {
      // A published version's row keeps this digest, and a later publish of
      // the version is compared with it, so how the tree is read may change
      // but the digest of a given tree may not. The tree has every kind of
      // entry: nested folders, an empty file, a link, many small files and
      // one larger than any file read whole.
      const small: Record<string, string> = {};
      for (let i = 0; i < 40; i++) small[`data/part-${i}.csv`] = `id\n${i}\n`;
      const root = tree({ ...PACKAGE, ...small, "empty.txt": "" });
      const large = Buffer.alloc(3 * 1024 * 1024);
      for (let i = 0; i < large.length; i++) large[i] = i % 251;
      fs.writeFileSync(path.join(root, "data", "large.bin"), large);
      fs.symlinkSync("sales.malloy", path.join(root, "alias.malloy"));
      expect(await hashPackageTree(root)).toBe(GOLDEN_DIGEST);
   });
});

const GOLDEN_DIGEST =
   "6195e59fdf0bf87dec0618674ca2071d0643e0a0a708576a770a70129026846e";

describe("hashPackageTreeWithFiles", () => {
   const roots: string[] = [];
   afterEach(() => {
      for (const root of roots.splice(0)) {
         fs.rmSync(root, { recursive: true, force: true });
      }
   });

   function root(): string {
      const dir = fs.mkdtempSync(path.join(os.tmpdir(), "ch-"));
      roots.push(dir);
      return dir;
   }

   it("refuses every link by path, opening none, and never throws", async () => {
      const dir = root();
      const outside = root();
      fs.writeFileSync(path.join(outside, "x.csv"), "x\n");
      fs.mkdirSync(path.join(dir, "data"));
      fs.writeFileSync(path.join(dir, "data", "o.csv"), "id\n1\n");
      fs.writeFileSync(path.join(dir, "m.malloy"), "source: s is x");
      // In the package, out of it, and dangling.
      fs.symlinkSync("o.csv", path.join(dir, "data", "in.csv"));
      fs.symlinkSync(
         path.join(outside, "x.csv"),
         path.join(dir, "data", "out.csv"),
      );
      fs.symlinkSync("missing.csv", path.join(dir, "data", "gone.csv"));
      const { contentHash, files } = await hashPackageTreeWithFiles(dir);
      // The content hash is the one a publish has always taken.
      expect(contentHash).toBe(await hashPackageTree(dir));
      expect([...files.files.keys()]).toEqual(["data/o.csv", "m.malloy"]);
      expect([...files.refused]).toEqual([
         ["data/gone.csv", "is a link"],
         ["data/in.csv", "is a link"],
         ["data/out.csv", "is a link"],
      ]);
      expect(files.overCaps).toBeUndefined();
   });

   // Windows has no UNIX socket file a directory walk reaches.
   it.skipIf(process.platform === "win32")(
      "refuses a UNIX socket as not a regular file, opening none",
      async () => {
         const dir = root();
         fs.writeFileSync(path.join(dir, "m.malloy"), "source: s is x");
         const server = net.createServer();
         await new Promise<void>((resolve) =>
            server.listen(path.join(dir, "s.sock"), resolve),
         );
         try {
            const { contentHash, files } = await hashPackageTreeWithFiles(dir);
            expect(contentHash).toBe(await hashPackageTree(dir));
            expect([...files.files.keys()]).toEqual(["m.malloy"]);
            expect([...files.refused]).toEqual([
               ["s.sock", "is not a regular file"],
            ]);
         } finally {
            await new Promise<void>((resolve) => server.close(() => resolve()));
         }
      },
   );

   // Computed with the content hash as it was before the manifest shared
   // its read. A link is hashed as the target it holds, and on Windows a
   // link made to "/nowhere/out" holds "D:\nowhere\out" (the current
   // drive): a different link, so the pin holds only where it is written.
   it.skipIf(process.platform === "win32")(
      "pins the content hash of a tree with links to the value it has always had",
      async () => {
         const dir = root();
         fs.writeFileSync(path.join(dir, "m.malloy"), "source: s is x");
         fs.symlinkSync("m.malloy", path.join(dir, "in.malloy"));
         fs.symlinkSync("missing", path.join(dir, "gone"));
         fs.symlinkSync("/nowhere/out", path.join(dir, "out"));
         expect((await hashPackageTreeWithFiles(dir)).contentHash).toBe(
            "5e86ca75b97cc78733d09ff57ee95a484571e7e66f323ba30f12571ff9c01c3d",
         );
      },
   );
});
