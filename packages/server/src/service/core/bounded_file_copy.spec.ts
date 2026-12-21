// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import fs from "fs";
import os from "os";
import path from "path";
import { copyBoundedFile, SourceChangedError } from "./bounded_file_copy";

let scratch: string;
beforeAll(() => {
   scratch = fs.mkdtempSync(path.join(os.tmpdir(), "bounded-copy-"));
});
afterAll(() => fs.rmSync(scratch, { recursive: true, force: true }));

async function copy(
   content: string,
   mutate: (source: string) => void = () => undefined,
   measure: (stats: fs.Stats) => { dev: number; ino: number; size?: number } = (
      stats,
   ) => stats,
): Promise<string> {
   const dir = fs.mkdtempSync(path.join(scratch, "c-"));
   const source = path.join(dir, "source");
   const target = path.join(dir, "target");
   fs.writeFileSync(source, content);
   const measured = measure(fs.statSync(source));
   mutate(source);
   const handle = await fs.promises.open(source, "r");
   try {
      await copyBoundedFile(handle, target, measured, {
         flags: "wx",
         mode: 0o600,
      });
   } finally {
      await handle.close();
   }
   return target;
}

describe("copyBoundedFile", () => {
   it("copies the file it measured", async () => {
      const target = await copy("x".repeat(2 * 1024 * 1024 + 3));
      expect(fs.readFileSync(target, "utf8")).toBe(
         "x".repeat(2 * 1024 * 1024 + 3),
      );
      expect(fs.statSync(target).mode & 0o777).toBe(0o600);
   });

   it("refuses a file that grew past its measured size, and removes the partial copy", async () => {
      const dir = fs.mkdtempSync(path.join(scratch, "g-"));
      const source = path.join(dir, "source");
      const target = path.join(dir, "target");
      fs.writeFileSync(source, "abc");
      const measured = fs.statSync(source);
      fs.appendFileSync(source, "def");
      const handle = await fs.promises.open(source, "r");
      try {
         await expect(
            copyBoundedFile(handle, target, measured, { flags: "wx" }),
         ).rejects.toMatchObject({ detail: "grew while it was copied" });
      } finally {
         await handle.close();
      }
      expect(fs.existsSync(target)).toBe(false);
   });

   it("refuses another file than the one measured, creating nothing", async () => {
      const dir = fs.mkdtempSync(path.join(scratch, "s-"));
      const source = path.join(dir, "source");
      const target = path.join(dir, "target");
      fs.writeFileSync(source, "abc");
      const handle = await fs.promises.open(source, "r");
      try {
         const measured = fs.statSync(source);
         await expect(
            copyBoundedFile(
               handle,
               target,
               { ...measured, ino: measured.ino + 1 },
               { flags: "wx" },
            ),
         ).rejects.toBeInstanceOf(SourceChangedError);
      } finally {
         await handle.close();
      }
      expect(fs.existsSync(target)).toBe(false);
   });

   it("leaves a file already at a `wx` target alone when it cannot create it", async () => {
      const dir = fs.mkdtempSync(path.join(scratch, "e-"));
      const source = path.join(dir, "source");
      const target = path.join(dir, "target");
      fs.writeFileSync(source, "abc");
      fs.writeFileSync(target, "kept");
      const handle = await fs.promises.open(source, "r");
      try {
         await expect(
            copyBoundedFile(handle, target, fs.statSync(source), {
               flags: "wx",
            }),
         ).rejects.toMatchObject({ code: "EEXIST" });
      } finally {
         await handle.close();
      }
      expect(fs.readFileSync(target, "utf8")).toBe("kept");
   });

   it("copies without a bound when none is measured", async () => {
      const target = await copy("abc", undefined, ({ dev, ino }) => ({
         dev,
         ino,
      }));
      expect(fs.readFileSync(target, "utf8")).toBe("abc");
   });
});
