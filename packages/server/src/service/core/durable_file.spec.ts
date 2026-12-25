// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import {
   afterEach,
   beforeEach,
   describe,
   expect,
   it,
   type Mock,
} from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { failFlushOf, recordFlushes } from "../../test_helpers/flushes";
import {
   flushDirectory,
   flushTree,
   makeDirectoryDurably,
} from "./durable_file";

const WINDOWS = process.platform === "win32";

let root: string;
let spied: Pick<Mock<() => unknown>, "mockRestore"> | undefined;

beforeEach(() => {
   root = fs.realpathSync(
      fs.mkdtempSync(path.join(os.tmpdir(), "durable-file-")),
   );
});

afterEach(() => {
   spied?.mockRestore();
   spied = undefined;
   fs.rmSync(root, { recursive: true, force: true });
});

function tree(files: string[]): void {
   for (const file of files) {
      const target = path.join(root, ...file.split("/"));
      fs.mkdirSync(path.dirname(target), { recursive: true });
      fs.writeFileSync(target, file);
   }
}

/** Flushed paths, relative to the root and `/`-separated. */
const relative = (flushed: string[]) =>
   flushed.map((p) => path.relative(root, p).split(path.sep).join("/"));

describe("flushTree", () => {
   it("flushes every file, then every folder, the root's included", async () => {
      tree(["a.malloy", "data/x.csv", "data/deep/y.csv", ".hidden/z"]);
      fs.mkdirSync(path.join(root, "empty"));
      const flushed: string[] = [];
      spied = recordFlushes((p) => flushed.push(p));

      await flushTree(root);

      const paths = relative(flushed);
      const files = [".hidden/z", "a.malloy", "data/deep/y.csv", "data/x.csv"];
      expect(paths.slice(0, files.length).sort()).toEqual(files);
      expect(paths.slice(files.length).sort()).toEqual(
         WINDOWS ? [] : ["", ".hidden", "data", "data/deep", "empty"],
      );
   });

   it("leaves out a skipped folder, and never follows a link", async () => {
      tree(["a.malloy", ".git/objects/1"]);
      const outside = fs.mkdtempSync(path.join(os.tmpdir(), "durable-out-"));
      try {
         fs.writeFileSync(path.join(outside, "secret"), "x");
         fs.symlinkSync(outside, path.join(root, "link"), "junction");
         const flushed: string[] = [];
         spied = recordFlushes((p) => flushed.push(p));

         await flushTree(root, { skip: new Set([".git"]) });

         expect(relative(flushed)).toEqual(
            WINDOWS ? ["a.malloy"] : ["a.malloy", ""],
         );
      } finally {
         fs.rmSync(outside, { recursive: true, force: true });
      }
   });

   it("flushes a tree of more files than it opens at once", async () => {
      tree(Array.from({ length: 200 }, (_, i) => `d${i % 7}/f${i}`));
      const flushed: string[] = [];
      spied = recordFlushes((p) => flushed.push(p));

      await flushTree(root);

      expect(new Set(flushed).size).toBe(WINDOWS ? 200 : 208);
   });

   it("flushes a read-only file and leaves it read-only", async () => {
      tree(["a.malloy"]);
      const file = path.join(root, "a.malloy");
      fs.chmodSync(file, 0o444);
      const flushed: string[] = [];
      spied = recordFlushes((p) => flushed.push(p));

      await flushTree(root);

      expect(flushed).toContain(file);
      expect(fs.statSync(file).mode & 0o222).toBe(0);
   });

   it("fails when a file cannot be flushed, once no other flush is running", async () => {
      tree(["bad", ...Array.from({ length: 50 }, (_, i) => `f${i}`)]);
      let running = 0;
      spied = failFlushOf(
         (p) => path.basename(p) === "bad",
         "EIO",
         (change) => (running += change),
      );

      await expect(flushTree(root)).rejects.toMatchObject({ code: "EIO" });
      expect(running).toBe(0);
   });

   it("stops when told to", async () => {
      tree(Array.from({ length: 50 }, (_, i) => `f${i}`));
      const flushed: string[] = [];
      spied = recordFlushes((p) => flushed.push(p));
      let calls = 0;

      await expect(
         flushTree(root, {
            check: () => {
               if (++calls > 10) throw new Error("cancelled");
            },
         }),
      ).rejects.toThrow("cancelled");
      expect(flushed.length).toBeLessThanOrEqual(10);
   });
});

describe("makeDirectoryDurably", () => {
   it("makes the folder, and flushes it with the one that holds it", async () => {
      const flushed: string[] = [];
      spied = recordFlushes((p) => flushed.push(p));

      await makeDirectoryDurably(path.join(root, "a"));

      expect(fs.statSync(path.join(root, "a")).isDirectory()).toBe(true);
      expect(relative(flushed)).toEqual(WINDOWS ? [] : ["a", ""]);
   });

   it("leaves a folder that is there alone, and flushes nothing", async () => {
      spied = failFlushOf(() => true, "EIO");
      await makeDirectoryDurably(root);
      expect(fs.existsSync(root)).toBe(true);
   });

   it("fails where a file has the name, and keeps the file", async () => {
      tree(["a"]);
      await expect(
         makeDirectoryDurably(path.join(root, "a")),
      ).rejects.toMatchObject({ code: "EEXIST" });
      expect(fs.readFileSync(path.join(root, "a"), "utf8")).toBe("a");
   });

   it.skipIf(WINDOWS).each(["a", ""])(
      "when the flush of <root>/%s fails, names it and removes the folder, so the next call flushes",
      async (fails) => {
         const dir = path.join(root, "a");
         const failing = path.join(root, fails);
         spied = failFlushOf((p) => p === failing, "EIO");
         const error = await makeDirectoryDurably(dir).then(
            () => undefined,
            (err: unknown) => err as Error,
         );
         expect(error?.message).toContain(`${failing} `);
         expect(error?.message).toContain("EIO");
         expect(error?.cause).toMatchObject({ code: "EIO" });
         expect(fs.existsSync(dir)).toBe(false);
         spied.mockRestore();

         const flushed: string[] = [];
         spied = recordFlushes((p) => flushed.push(p));
         await makeDirectoryDurably(dir);
         expect(relative(flushed)).toEqual(["a", ""]);
      },
   );

   it.skipIf(WINDOWS)(
      "keeps a folder something was put in meanwhile, and says so",
      async () => {
         const dir = path.join(root, "a");
         spied = failFlushOf((p) => {
            if (p === dir) fs.writeFileSync(path.join(dir, "kept"), "x");
            return p === dir;
         }, "EIO");
         await expect(makeDirectoryDurably(dir)).rejects.toThrow(
            /could not be removed/,
         );
         expect(fs.readdirSync(dir)).toEqual(["kept"]);
      },
   );
});

describe.skipIf(WINDOWS)("flushDirectory", () => {
   it.each(["EIO", "EACCES"])("fails on %s", async (code) => {
      spied = failFlushOf(() => true, code);
      await expect(flushDirectory(root)).rejects.toMatchObject({ code });
   });

   it.each(["EINVAL", "EBADF", "EISDIR", "ENOTSUP"])(
      "goes on where a folder cannot be flushed (%s)",
      async (code) => {
         spied = failFlushOf(() => true, code);
         await flushDirectory(root);
      },
   );
});
