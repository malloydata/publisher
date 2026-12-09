// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * F-56: the served copy's overlay of a package's extract re-rooted files
 * holds each under every spelling of the package's directory, so a model
 * that imports a declaring file through the package's realpath (a watched
 * package is mounted as a symlink) reads its re-rooted text, never the
 * file as written.
 */
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { overlayKeyOfPath } from "../../overlay_key";
import { rerootedOverlay } from "./served_copy_serve";

describe("the served copy's overlay of re-rooted extract files", () => {
   let real: string;
   let link: string;
   beforeAll(() => {
      real = fs.realpathSync(
         fs.mkdtempSync(path.join(os.tmpdir(), "rerooted-overlay-")),
      );
      link = `${real}-link`;
      fs.symlinkSync(real, link);
   });
   afterAll(() => {
      fs.rmSync(link, { force: true });
      fs.rmSync(real, { recursive: true, force: true });
   });

   it("F-56: keys each file under the package's path as linked and as its realpath", () => {
      const overlay = rerootedOverlay(
         [link, fs.realpathSync(link)],
         new Map([["sub/a.malloy", "rerooted"]]),
      );
      expect(
         overlay.get(overlayKeyOfPath(path.join(link, "sub/a.malloy"))),
      ).toBe("rerooted");
      expect(
         overlay.get(overlayKeyOfPath(path.join(real, "sub/a.malloy"))),
      ).toBe("rerooted");
      expect(overlay.size).toBe(2);
   });

   it("F-56: keys each file once when the path is its own realpath", () => {
      expect(
         rerootedOverlay([real, real], new Map([["a.malloy", "t"]])).size,
      ).toBe(1);
   });
});
