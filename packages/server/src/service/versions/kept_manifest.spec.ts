// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, beforeEach, describe, expect, it } from "bun:test";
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

   it("reads as nothing from a folder that is gone, or whose record is not the server's", async () => {
      expect(await readKeptManifest(kept, LOCATION)).toBeUndefined();
      await dropKeptManifest(kept);
      fs.mkdirSync(kept, { recursive: true });
      fs.writeFileSync(path.join(kept, "manifest"), bytes);
      fs.writeFileSync(path.join(kept, "record.json"), "not json");
      expect(await readKeptManifest(kept, LOCATION)).toBeUndefined();
   });
});
