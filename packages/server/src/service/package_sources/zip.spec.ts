// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A `gs://` or `s3://` `.zip` publish downloads its archive into `.staging/`
 * and extracts it beside itself. The archive is removed after extracting and
 * on every failure (#1390), so nothing is left in `.staging/` for a restart to
 * sweep. Behaviour matrix row cor-zip.
 */
import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import {
   internalErrorToHttpError,
   PackageArchiveInvalidError,
   PayloadTooLargeError,
} from "../../errors";
import { misdeclaredZip, storedZip } from "../../test_helpers/stored_zip";
import { downloadAndUnzip, extractZipInto } from "./zip";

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

   it("counts the bytes written, so the cap holds for an archive whose declared sizes are small", async () => {
      const archive = path.join(dir, "a.zip");
      fs.writeFileSync(archive, misdeclaredZip(100_000, 10));
      const error = await extractZipInto(archive, path.join(dir, "out"), {
         limits: { maxBytes: 50, maxEntries: 10 },
      }).then(
         () => undefined,
         (e: Error) => e,
      );
      // Over its declaration first; either refusal ends the extract.
      expect(error).toBeInstanceOf(Error);
      expect(fs.existsSync(path.join(dir, "out"))).toBe(false);
   });
});
