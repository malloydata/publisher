// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import * as path from "path";
import { pathToFileURL } from "url";
import {
   fileKey,
   overlayKey,
   overlayKeyOfPath,
   sameFileURL,
} from "./overlay_key";

describe("overlayKey", () => {
   const root = path.resolve("/tmp/pkg");

   it("gives a file the same key from its path and from the URL the compiler asks for", () => {
      for (const name of [
         "model.malloy",
         "a b.malloy",
         "a%b.malloy",
         "q#1.malloy",
         "x?y.malloy",
      ]) {
         const file = path.join(root, name);
         expect(overlayKey(pathToFileURL(file))).toBe(overlayKeyOfPath(file));
      }
   });

   it("leaves a URL that is not a file's alone", () => {
      expect(overlayKey("https://example.com/m.malloy")).toBe(
         "https://example.com/m.malloy",
      );
   });
});

describe("sameFileURL", () => {
   it("matches each spelling of a file's URL, and no other file's", () => {
      for (const name of [
         "a b.malloy",
         "é.malloy",
         "a~b.malloy",
         "a[1].malloy",
      ]) {
         const asked = pathToFileURL(path.resolve("/pkg", name)).href;
         const decoded = decodeURI(asked);
         for (const other of [decoded, new URL(decoded).href]) {
            expect(sameFileURL(asked, other)).toBe(true);
            expect(sameFileURL(asked, `${other}x`)).toBe(false);
         }
      }
   });

   it("compares what is no URL as text", () => {
      expect(fileKey("a b")).toBe("a b");
      expect(sameFileURL("a b", "a%20b")).toBe(false);
   });
});
