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
import { downloadAndUnzip } from "./zip";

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
      await expect(
         downloadAndUnzip(archivePath, async () => {
            fs.writeFileSync(archivePath, "not a zip archive at all");
         }),
      ).rejects.toThrow(/end of central directory/i);

      expect(fs.existsSync(archivePath)).toBe(false);
      expect(fs.readdirSync(staging)).toEqual([]);
   });
});

describe("downloadAndUnzip honors the fetch's deadline (#2643)", () => {
   let staging: string;
   let archivePath: string;

   beforeEach(() => {
      staging = fs.mkdtempSync(path.join(os.tmpdir(), "zip-deadline-"));
      archivePath = path.join(staging, "pkg.zip");
   });

   afterEach(() => {
      fs.rmSync(staging, { recursive: true, force: true });
   });

   it("starts no extraction once the deadline has passed", async () => {
      const controller = new AbortController();
      const why = new Error("the publish deadline passed");
      await expect(
         downloadAndUnzip(
            archivePath,
            async () => {
               fs.copyFileSync(FIXTURE_ZIP, archivePath);
               controller.abort(why);
            },
            controller.signal,
         ),
      ).rejects.toBe(why);
      expect(fs.readdirSync(staging)).toEqual([]);
   });

   it("stops an extraction the deadline passes during, and removes what it wrote", async () => {
      const controller = new AbortController();
      const why = new Error("the publish deadline passed");
      const extracted = path.join(staging, "pkg");
      // The deadline passes as the extractor reaches the archive's second
      // entry, `models/more.malloy`, with the first already written.
      let firstWritten: boolean | undefined;
      const realMkdir = fs.promises.mkdir;
      const mkdir = spyOn(fs.promises, "mkdir").mockImplementation(((
         target: fs.PathLike,
         options?: fs.MakeDirectoryOptions,
      ) => {
         if (String(target).endsWith(`${path.sep}models`)) {
            firstWritten = fs.existsSync(path.join(extracted, "model.malloy"));
            controller.abort(why);
         }
         return realMkdir(target, options);
      }) as typeof fs.promises.mkdir);
      try {
         await expect(
            downloadAndUnzip(
               archivePath,
               async () => {
                  fs.copyFileSync(FIXTURE_ZIP, archivePath);
               },
               controller.signal,
            ),
         ).rejects.toBe(why);
      } finally {
         mkdir.mockRestore();
      }
      expect(firstWritten).toBe(true);
      expect(fs.readdirSync(staging)).toEqual([]);
   });
});
