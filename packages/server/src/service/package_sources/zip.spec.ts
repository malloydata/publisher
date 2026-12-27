// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A `gs://` or `s3://` `.zip` publish downloads its archive into `.staging/`
 * and extracts it beside itself. The archive is removed after extracting and
 * on every failure (#1390), so nothing is left in `.staging/` for a restart to
 * sweep. Behaviour matrix row cor-zip.
 */
import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { deflateRawSync } from "zlib";
import {
   internalErrorToHttpError,
   PackageArchiveInvalidError,
   PayloadTooLargeError,
} from "../../errors";
import {
   deflatedZip,
   misdeclaredZip,
   storedZip,
} from "../../test_helpers/stored_zip";
import { logger } from "../../logger";
import { downloadAndUnzip, escapesRoot, extractZipInto } from "./zip";

const FIXTURE_ZIP = path.join(
   __dirname,
   "../../../tests/fixtures/publish-locations/zips/sales-1.0.0.zip",
);

describe("downloadAndUnzip removes the downloaded archive", () => {
   let staging: string;
   let archivePath: string;

   beforeEach(() => {
      staging = fs.mkdtempSync(path.join(os.tmpdir(), "zip-archive-"));
      archivePath = path.join(staging, "pkg.zip");
   });

   afterEach(() => {
      fs.rmSync(staging, { recursive: true, force: true });
   });

   it("after extracting it, leaving only the extracted folder", async () => {
      const extracted = await downloadAndUnzip(archivePath, async () => {
         fs.copyFileSync(FIXTURE_ZIP, archivePath);
      });

      expect(extracted).toBe(path.join(staging, "pkg"));
      expect(
         fs.readFileSync(path.join(extracted, "publisher.json"), "utf-8"),
      ).toContain("sales");
      expect(fs.existsSync(path.join(extracted, "models", "more.malloy"))).toBe(
         true,
      );
      expect(fs.existsSync(archivePath)).toBe(false);
      expect(fs.readdirSync(staging)).toEqual(["pkg"]);
   });

   it("when the download fails after writing part of it", async () => {
      await expect(
         downloadAndUnzip(archivePath, async () => {
            fs.writeFileSync(archivePath, "PK\u0003\u0004 half an archive");
            // Reachability: the partial archive exists when the failure lands.
            expect(fs.existsSync(archivePath)).toBe(true);
            throw new Error("connection reset mid-download");
         }),
      ).rejects.toThrow("connection reset mid-download");

      expect(fs.existsSync(archivePath)).toBe(false);
      expect(fs.readdirSync(staging)).toEqual([]);
   });

   it("when the archive cannot be extracted, with no partial folder left", async () => {
      const error = await downloadAndUnzip(archivePath, async () => {
         fs.writeFileSync(archivePath, "not a zip archive at all");
      }).then(
         () => undefined,
         (e: Error) => e,
      );
      expect(error).toBeInstanceOf(PackageArchiveInvalidError);
      // The library's text is the cause's, for the log; the message has none of it.
      expect((error!.cause as Error).message).toMatch(
         /end of central directory/i,
      );

      expect(fs.existsSync(archivePath)).toBe(false);
      expect(fs.readdirSync(staging)).toEqual([]);
   });
});

describe("extractZipInto bounds what an archive may write", () => {
   let dir: string;

   beforeEach(() => {
      dir = fs.mkdtempSync(path.join(os.tmpdir(), "zip-bomb-"));
   });

   afterEach(() => {
      fs.rmSync(dir, { recursive: true, force: true });
   });

   /** Extract `entries` under `limits`, returning the failure. */
   async function extractWith(
      entries: Parameters<typeof storedZip>[0],
      limits: { maxBytes: number; maxEntries: number },
   ): Promise<unknown> {
      const archive = path.join(dir, "a.zip");
      fs.writeFileSync(archive, storedZip(entries));
      const target = path.join(dir, "out");
      const error = await extractZipInto(archive, target, { limits }).then(
         () => undefined,
         (e: unknown) => e,
      );
      if (error) expect(fs.existsSync(target)).toBe(false);
      return error;
   }

   const big = { name: "big.bin", content: "x".repeat(100) };

   it("refuses with a 413 an archive whose declared sizes pass the byte cap, leaving nothing behind", async () => {
      const error = await extractWith([big, { ...big, name: "b2.bin" }], {
         maxBytes: 150,
         maxEntries: 10,
      });
      expect(error).toBeInstanceOf(PayloadTooLargeError);
      expect((error as Error).message).toContain("past 150 bytes");
      expect((error as Error).message).not.toContain(dir);
   });

   it("refuses with a 413 an archive with more entries than the cap", async () => {
      const error = await extractWith(
         [1, 2, 3].map((n) => ({ name: `f${n}`, content: "a" })),
         { maxBytes: 1000, maxEntries: 2 },
      );
      expect(error).toBeInstanceOf(PayloadTooLargeError);
      expect((error as Error).message).toContain("2 entries");
   });

   it("refuses before writing any entry, from what the archive declares at open", async () => {
      const create = fs.createWriteStream;
      let created = 0;
      const spy = spyOn(fs, "createWriteStream").mockImplementation(((
         ...args: Parameters<typeof fs.createWriteStream>
      ) => {
         created += 1;
         return create(...args);
      }) as never);
      try {
         const tooMany = await extractWith(
            [1, 2, 3].map((n) => ({ name: `f${n}`, content: "a" })),
            { maxBytes: 1000, maxEntries: 2 },
         );
         const tooBig = await extractWith([big, { ...big, name: "b2.bin" }], {
            maxBytes: 150,
            maxEntries: 10,
         });
         expect(tooMany).toBeInstanceOf(PayloadTooLargeError);
         expect(tooBig).toBeInstanceOf(PayloadTooLargeError);
         expect(created).toBe(0);
      } finally {
         spy.mockRestore();
      }
   });

   it("extracts an archive within both caps", async () => {
      const error = await extractWith([big], { maxBytes: 100, maxEntries: 1 });
      expect(error).toBeUndefined();
   });
});

describe("extractZipInto answers an archive it will not extract as PACKAGE_ARCHIVE_INVALID", () => {
   let dir: string;
   beforeEach(() => {
      dir = fs.mkdtempSync(path.join(os.tmpdir(), "zip-invalid-"));
   });
   afterEach(() => {
      fs.rmSync(dir, { recursive: true, force: true });
   });

   async function extractBytes(bytes: Buffer): Promise<Error> {
      const archive = path.join(dir, "a.zip");
      fs.writeFileSync(archive, bytes);
      const target = path.join(dir, "out");
      const error = await extractZipInto(archive, target).then(
         () => undefined,
         (e: Error) => e,
      );
      expect(fs.existsSync(target)).toBe(false);
      return error!;
   }

   const invalid = (error: Error) => {
      expect(error).toBeInstanceOf(PackageArchiveInvalidError);
      // The client message names the archive, never this server's work directory or the library's text.
      expect(error.message).not.toContain(dir);
      expect(error.message).not.toMatch(/\/tmp|end of central directory/i);
      const { status, json } = internalErrorToHttpError(error, { log: false });
      expect({ status, reason: (json as { reason?: string }).reason }).toEqual({
         status: 400,
         reason: "PACKAGE_ARCHIVE_INVALID",
      });
   };

   it("a file that is no zip", async () => {
      invalid(await extractBytes(Buffer.from("not a zip archive at all")));
   });

   it("a corrupt zip", async () => {
      const good = storedZip([{ name: "a.txt", content: "hello" }]);
      invalid(await extractBytes(good.subarray(0, good.length - 10)));
   });

   it.each([
      [
         "a file and then an entry under it",
         [
            { name: "a", content: "x" },
            { name: "a/b", content: "y" },
         ],
      ],
      [
         "a directory and then a file of the same name",
         [{ name: "a/" }, { name: "a", content: "x" }],
      ],
   ])("%s, a layout no folder can hold", async (_label, entries) => {
      invalid(await extractBytes(storedZip(entries)));
   });

   it("an entry whose name holds a NUL character", async () => {
      invalid(
         await extractBytes(storedZip([{ name: "a\u0000b", content: "x" }])),
      );
   });

   it.each([
      "../evil.txt",
      "a/../../evil.txt",
      "/abs/evil.txt",
      "..\\evil.txt",
      "a\\..\\..\\evil.txt",
   ])(
      "an entry named %s, which would land outside the target",
      async (name) => {
         invalid(await extractBytes(storedZip([{ name, content: "x" }])));
         // Only the archive is in the work directory: nothing was written beside the target.
         expect(fs.readdirSync(dir)).toEqual(["a.zip"]);
         expect(fs.existsSync("/abs/evil.txt")).toBe(false);
      },
   );

   // Resolved, as zip.ts passes it: an unresolved POSIX root never prefixes a win32 path.
   const ROOT = path.resolve("/work/target");
   it.each([
      ["../evil.txt", true],
      ["a/../../evil.txt", true],
      ["/abs/evil.txt", true],
      [path.join(ROOT, "a.txt"), true],
      ["a\u0000b", true],
      ["a/../b.txt", false],
      ["a/b.txt", false],
   ])("escapesRoot names %j as outside the target: %p", (name, outside) => {
      expect(escapesRoot(ROOT, name)).toBe(outside);
   });

   it("an archive holding a symbolic link", async () => {
      invalid(
         await extractBytes(
            storedZip([
               { name: "link", content: "/etc/passwd", mode: 0o120777 },
            ]),
         ),
      );
   });
});

describe("extractZipInto settles on an entry that lies about its size", () => {
   let dir: string;
   beforeEach(() => {
      dir = fs.mkdtempSync(path.join(os.tmpdir(), "zip-lie-"));
   });
   afterEach(() => {
      fs.rmSync(dir, { recursive: true, force: true });
   });

   /** The failure of extracting `bytes`, which fails the test rather than hanging it. */
   async function failure(bytes: Buffer): Promise<Error> {
      const archive = path.join(dir, "a.zip");
      const target = path.join(dir, "out");
      fs.writeFileSync(archive, bytes);
      const hung = Symbol("hung");
      const outcome = await Promise.race([
         extractZipInto(archive, target).then(
            () => undefined,
            (e: Error) => e,
         ),
         new Promise<symbol>((resolve) => setTimeout(resolve, 5000, hung)),
      ]);
      expect(outcome, "the extract never settled").not.toBe(hung);
      expect(outcome).toBeInstanceOf(PackageArchiveInvalidError);
      expect(fs.existsSync(target)).toBe(false);
      expect(
         internalErrorToHttpError(outcome as Error, { log: false }),
      ).toMatchObject({
         status: 400,
         json: { reason: "PACKAGE_ARCHIVE_INVALID" },
      });
      return outcome as Error;
   }

   it("rejects an entry that holds more bytes than it declares, 100,000 real over 10 declared", async () => {
      expect(
         (await failure(misdeclaredZip(100_000, 10))).message,
      ).not.toContain(dir);
   });

   it("rejects an entry that holds fewer bytes than it declares", async () => {
      await failure(misdeclaredZip(10, 100_000));
   });

   it("rejects a deflate stream cut short, with honest sizes", async () => {
      const data = Buffer.alloc(300_000, 0x62);
      const cut = deflateRawSync(data).subarray(0, 100);
      await failure(deflatedZip(cut, data.length));
   });

   it("rejects an entry whose method-8 data is not deflate at all", async () => {
      await failure(deflatedZip(Buffer.from("not deflate at all"), 1000));
   });

   it("refuses an entry that writes more than it declares, whatever the cap, before any of the excess reaches the file", async () => {
      const archive = path.join(dir, "a.zip");
      fs.writeFileSync(archive, misdeclaredZip(100_000, 10));
      // Counts what the extract forwards to the file, which the cleanup then removes.
      let forwarded = 0;
      const create = fs.createWriteStream;
      const spy = spyOn(fs, "createWriteStream").mockImplementation(((
         ...args: Parameters<typeof fs.createWriteStream>
      ) => {
         const out = create(...args);
         const write = out.write.bind(out) as (...a: unknown[]) => boolean;
         out.write = ((chunk: Buffer, ...rest: unknown[]) => {
            forwarded += chunk.length;
            return write(chunk, ...rest);
         }) as typeof out.write;
         return out;
      }) as never);
      let error: Error | undefined;
      try {
         error = await extractZipInto(archive, path.join(dir, "out"), {
            limits: { maxBytes: 50, maxEntries: 10 },
         }).then(
            () => undefined,
            (e: Error) => e,
         );
      } finally {
         spy.mockRestore();
      }
      expect(error).toBeInstanceOf(PackageArchiveInvalidError);
      expect(forwarded).toBeLessThanOrEqual(10);
      expect(fs.existsSync(path.join(dir, "out"))).toBe(false);
   });
});

describe("extractZipInto reads what an entry is by its attributes as well as its name", () => {
   let dir: string;
   beforeEach(() => {
      dir = fs.mkdtempSync(path.join(os.tmpdir(), "zip-dirs-"));
   });
   afterEach(() => {
      fs.rmSync(dir, { recursive: true, force: true });
   });

   it.each([
      ["a unix directory mode", { name: "data", mode: 0o040755 }],
      ["the DOS directory attribute", { name: "data", dosDirectory: true }],
      ["a trailing slash", { name: "data/" }],
   ])(
      "makes a directory of an entry marked by %s, so a file under it extracts",
      async (_label, directory) => {
         const archive = path.join(dir, "a.zip");
         fs.writeFileSync(
            archive,
            storedZip([directory, { name: "data/file.csv", content: "a,b" }]),
         );
         const target = path.join(dir, "out");
         await extractZipInto(archive, target);
         expect(fs.statSync(path.join(target, "data")).isDirectory()).toBe(
            true,
         );
         expect(
            fs.readFileSync(path.join(target, "data/file.csv"), "utf-8"),
         ).toBe("a,b");
      },
   );

   it("still refuses a symbolic link, whatever else its attributes say", async () => {
      const archive = path.join(dir, "a.zip");
      fs.writeFileSync(
         archive,
         storedZip([{ name: "data", content: "/etc", mode: 0o120777 }]),
      );
      await expect(
         extractZipInto(archive, path.join(dir, "out")),
      ).rejects.toBeInstanceOf(PackageArchiveInvalidError);
   });
});

describe("extractZipInto logs a refused archive by a code, never the library's text", () => {
   it("keeps yauzl's message, which can name the archive, out of the log", async () => {
      const dir = fs.mkdtempSync(path.join(os.tmpdir(), "zip-log-"));
      const warn = spyOn(logger, "warn").mockImplementation(
         (() => logger) as never,
      );
      try {
         const archive = path.join(dir, "a.zip");
         fs.writeFileSync(archive, "not a zip archive at all");
         await extractZipInto(archive, path.join(dir, "out")).catch(() => {});
         const logged = JSON.stringify(warn.mock.calls);
         expect(logged).toContain("not a readable zip archive");
         expect(logged).not.toMatch(/end of central directory/i);
      } finally {
         warn.mockRestore();
         fs.rmSync(dir, { recursive: true, force: true });
      }
   });
});

describe("extractZipInto answers a disk that fails under an entry as the disk's failure", () => {
   let dir: string;
   beforeEach(() => {
      dir = fs.mkdtempSync(path.join(os.tmpdir(), "zip-disk-"));
   });
   afterEach(() => {
      fs.rmSync(dir, { recursive: true, force: true });
   });

   it.each([
      [
         "a stored entry over 64 KB",
         () => storedZip([{ name: "big.bin", content: "x".repeat(300_000) }]),
      ],
      [
         "a deflated entry",
         () =>
            deflatedZip(deflateRawSync(Buffer.alloc(300_000, 0x62)), 300_000),
      ],
   ])(
      "reads ENOSPC under %s as a 500 with its code, not as an unreadable archive",
      async (_label, build) => {
         const archive = path.join(dir, "a.zip");
         fs.writeFileSync(archive, build());
         const create = fs.createWriteStream;
         const spy = spyOn(fs, "createWriteStream").mockImplementation(((
            ...args: Parameters<typeof fs.createWriteStream>
         ) => {
            const out = create(...args);
            const write = out.write.bind(out) as (...a: unknown[]) => boolean;
            out.write = ((chunk: Buffer, ...rest: unknown[]) => {
               // The disk fills after the first chunk, with the rest of the entry still to read.
               process.nextTick(() =>
                  out.destroy(
                     Object.assign(
                        new Error("ENOSPC: no space left on device"),
                        {
                           code: "ENOSPC",
                           syscall: "write",
                        },
                     ),
                  ),
               );
               return write(chunk, ...rest);
            }) as typeof out.write;
            return out;
         }) as never);
         try {
            const error = await extractZipInto(
               archive,
               path.join(dir, "out"),
            ).then(
               () => undefined,
               (e: unknown) => e,
            );
            expect(error).not.toBeInstanceOf(PackageArchiveInvalidError);
            expect((error as NodeJS.ErrnoException).code).toBe("ENOSPC");
            expect(
               internalErrorToHttpError(error as Error, { log: false }).status,
            ).toBe(500);
            expect(fs.existsSync(path.join(dir, "out"))).toBe(false);
         } finally {
            spy.mockRestore();
         }
      },
   );
});

describe("extractZipInto stops when its signal aborts", () => {
   let dir: string;
   beforeEach(() => {
      dir = fs.mkdtempSync(path.join(os.tmpdir(), "zip-abort-"));
   });
   afterEach(() => {
      fs.rmSync(dir, { recursive: true, force: true });
   });

   it("rejects with the signal's reason and removes the partial extract, writing no entry past the abort", async () => {
      const archive = path.join(dir, "a.zip");
      fs.writeFileSync(
         archive,
         storedZip(
            [1, 2, 3, 4, 5].map((n) => ({ name: `f${n}`, content: "x" })),
         ),
      );
      const controller = new AbortController();
      const reason = new Error("load abandoned");
      let created = 0;
      const create = fs.createWriteStream;
      const spy = spyOn(fs, "createWriteStream").mockImplementation(((
         ...args: Parameters<typeof fs.createWriteStream>
      ) => {
         created += 1;
         if (created === 2) controller.abort(reason);
         return create(...args);
      }) as never);
      try {
         const error = await extractZipInto(archive, path.join(dir, "out"), {
            signal: controller.signal,
         }).then(
            () => undefined,
            (e: unknown) => e,
         );
         expect(error).toBe(reason);
         expect(created).toBe(2);
         expect(fs.existsSync(path.join(dir, "out"))).toBe(false);
      } finally {
         spy.mockRestore();
      }
   });

   it("writes nothing of an entry whose open an abort overtook", async () => {
      const archive = path.join(dir, "a.zip");
      fs.writeFileSync(
         archive,
         storedZip(
            [1, 2, 3].map((n) => ({ name: `f${n}`, content: "x".repeat(64) })),
         ),
      );
      const controller = new AbortController();
      const create = fs.createWriteStream;
      let created = 0;
      let writtenToSecond = 0;
      const spy = spyOn(fs, "createWriteStream").mockImplementation(((
         ...args: Parameters<typeof fs.createWriteStream>
      ) => {
         created += 1;
         const out = create(...args);
         if (created === 2) {
            // The entry's stream is open and its pipe not yet built: the abort lands in that window.
            controller.abort(new Error("load abandoned"));
            const write = out.write.bind(out);
            out.write = ((...chunk: Parameters<typeof out.write>) => {
               writtenToSecond += 1;
               return write(...chunk);
            }) as typeof out.write;
         }
         return out;
      }) as never);
      try {
         await extractZipInto(archive, path.join(dir, "out"), {
            signal: controller.signal,
         }).catch(() => undefined);
         expect(writtenToSecond).toBe(0);
      } finally {
         spy.mockRestore();
      }
   });

   it("refuses at once when the signal is already aborted", async () => {
      const archive = path.join(dir, "a.zip");
      fs.writeFileSync(archive, storedZip([{ name: "f", content: "x" }]));
      const reason = new Error("already gone");
      await expect(
         extractZipInto(archive, path.join(dir, "out"), {
            signal: AbortSignal.abort(reason),
         }),
      ).rejects.toBe(reason);
   });
});
