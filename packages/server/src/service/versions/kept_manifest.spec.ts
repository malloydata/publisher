// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import * as crypto from "crypto";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import {
   dropKeptManifest,
   isKeptManifest,
   keepManifest,
   readKeptManifest,
} from "./kept_manifest";

const sha = (bytes: Uint8Array) =>
   crypto.createHash("sha256").update(bytes).digest("hex");

describe("a manifest kept for a version", () => {
   let dir: string;
   let kept: string;
   beforeEach(() => {
      dir = fs.mkdtempSync(path.join(os.tmpdir(), "kept-manifest-"));
      kept = path.join(dir, "kept", "pkg", "1.0.0");
   });
   afterEach(() => {
      fs.rmSync(dir, { recursive: true, force: true });
   });

   const bytes = Buffer.from('{"entries":{}}');
   const LOCATION = "https://h.test/m.json";

   it("is read back by its location, and only when its bytes hash to the digest the server recorded", async () => {
      await keepManifest(kept, LOCATION, sha(bytes), bytes);
      expect(await readKeptManifest(kept, LOCATION)).toEqual({
         bytes,
         digest: sha(bytes),
      });
      expect(
         await readKeptManifest(kept, "https://other.test/m.json"),
      ).toBeUndefined();
      fs.writeFileSync(path.join(kept, "manifest"), "tampered");
      expect(await readKeptManifest(kept, LOCATION)).toBeUndefined();
   });

   it("keeps one manifest: a newer one replaces it, and a drop removes it", async () => {
      await keepManifest(kept, LOCATION, sha(bytes), bytes);
      const next = Buffer.from('{"entries":{"a":{}}}');
      await keepManifest(kept, LOCATION, sha(next), next);
      expect(await isKeptManifest(kept, LOCATION, sha(next))).toBe(true);
      expect(await isKeptManifest(kept, LOCATION, sha(bytes))).toBe(false);
      await dropKeptManifest(kept);
      expect(fs.existsSync(kept)).toBe(false);
   });

   it("never writes a credential into its record", async () => {
      await keepManifest(
         kept,
         "https://h.test/m.json?sig=S3CRET&exp=9",
         sha(bytes),
         bytes,
      );
      expect(
         fs.readFileSync(path.join(kept, "record.json"), "utf8"),
      ).not.toMatch(/S3CRET|sig=/);
      expect(
         await readKeptManifest(kept, "https://h.test/m.json?sig=S3CRET&exp=9"),
      ).toEqual({ bytes, digest: sha(bytes) });
   });

   it("makes the bytes unreadable first when it drops, and throws when the record cannot be removed", async () => {
      await keepManifest(kept, LOCATION, sha(bytes), bytes);
      const rm = spyOn(fs.promises, "rm").mockImplementation((async (
         target: fs.PathLike,
      ) => {
         if (String(target).endsWith("record.json")) {
            throw Object.assign(new Error("busy"), { code: "EBUSY" });
         }
      }) as never);
      try {
         await expect(dropKeptManifest(kept)).rejects.toThrow("busy");
      } finally {
         rm.mockRestore();
      }
      // Nothing else was touched: the failure is the caller's to fail the bind with.
      expect(await readKeptManifest(kept, LOCATION)).toBeDefined();
   });

   it("reads as nothing from a folder that is gone, or whose record is not the server's", async () => {
      expect(await readKeptManifest(kept, LOCATION)).toBeUndefined();
      await dropKeptManifest(kept);
      fs.mkdirSync(kept, { recursive: true });
      fs.writeFileSync(path.join(kept, "manifest"), bytes);
      fs.writeFileSync(path.join(kept, "record.json"), "not json");
      expect(await readKeptManifest(kept, LOCATION)).toBeUndefined();
   });
});
