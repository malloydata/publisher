// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterAll, beforeAll, describe, expect, it, spyOn } from "bun:test";
import fs from "fs";
import os from "os";
import path from "path";
import {
   copyBoundedFile,
   type MeasuredFile,
   SourceChangedError,
} from "./bounded_file_copy";

let scratch: string;
beforeAll(() => {
   scratch = fs.mkdtempSync(path.join(os.tmpdir(), "bounded-copy-"));
});
afterAll(() => fs.rmSync(scratch, { recursive: true, force: true }));

const measuredFile = (file: string): MeasuredFile => {
   const { dev, ino, size } = fs.statSync(file, { bigint: true });
   return { dev, ino, size: Number(size) };
};

async function copy(
   content: string,
   mutate: (source: string) => void = () => undefined,
   measure: (measured: MeasuredFile) => MeasuredFile = (measured) => measured,
): Promise<string> {
   const dir = fs.mkdtempSync(path.join(scratch, "c-"));
   const source = path.join(dir, "source");
   const target = path.join(dir, "target");
   fs.writeFileSync(source, content);
   const measured = measure(measuredFile(source));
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
      if (process.platform !== "win32") {
         expect(fs.statSync(target).mode & 0o777).toBe(0o600);
      }
   });

   it("refuses a file that grew past its measured size, and removes the partial copy", async () => {
      const dir = fs.mkdtempSync(path.join(scratch, "g-"));
      const source = path.join(dir, "source");
      const target = path.join(dir, "target");
      fs.writeFileSync(source, "abc");
      const measured = measuredFile(source);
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

   it("refuses a file that shrank below its measured size, and removes the short copy", async () => {
      const dir = fs.mkdtempSync(path.join(scratch, "k-"));
      const source = path.join(dir, "source");
      const target = path.join(dir, "target");
      fs.writeFileSync(source, "abcdef");
      const measured = measuredFile(source);
      fs.truncateSync(source, 3);
      const handle = await fs.promises.open(source, "r");
      try {
         await expect(
            copyBoundedFile(handle, target, measured, { flags: "wx" }),
         ).rejects.toMatchObject({ detail: "shrank while it was copied" });
      } finally {
         await handle.close();
      }
      expect(fs.existsSync(target)).toBe(false);
   });

   it("removes the copy when its last close fails: what the disk refused then may be missing from it", async () => {
      const dir = fs.mkdtempSync(path.join(scratch, "l-"));
      const source = path.join(dir, "source");
      const target = path.join(dir, "target");
      fs.writeFileSync(source, "abc");
      const handle = await fs.promises.open(source, "r");
      const open = fs.promises.open.bind(fs.promises);
      const opened = spyOn(fs.promises, "open").mockImplementation(
         async (...args) => {
            const out = await open(...args);
            const close = out.close.bind(out);
            out.close = async () => {
               await close();
               throw Object.assign(new Error("full"), { code: "ENOSPC" });
            };
            return out;
         },
      );
      try {
         await expect(
            copyBoundedFile(handle, target, measuredFile(source), {
               flags: "wx",
            }),
         ).rejects.toMatchObject({ code: "ENOSPC" });
      } finally {
         opened.mockRestore();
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
         const measured = measuredFile(source);
         await expect(
            copyBoundedFile(
               handle,
               target,
               { ...measured, ino: measured.ino + 1n },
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
            copyBoundedFile(handle, target, measuredFile(source), {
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
