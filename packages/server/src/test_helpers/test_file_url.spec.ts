// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * `testImportOf` spells an absolute path's import as Malloy reads it on every
 * platform. A Windows path spliced into the quotes as it is loses its
 * backslashes to Malloy's string escapes, so the import names no file.
 */
import { describe, expect, it } from "bun:test";
import * as path from "path";
import { FixedConnectionMap, Runtime } from "@malloydata/malloy";
import { testFilePath, testFileURL, testImportOf } from "./test_file_url";

const WINDOWS_PATH = "D:\\Temp\\publisher-x\\pkg\\i.txt";

/** The URLs Malloy asks for when it compiles `text` as a model. */
async function urlsRead(text: string): Promise<string[]> {
   const modelURL = new URL(testFileURL("pkg", "m.malloy"));
   const read: string[] = [];
   const runtime = new Runtime({
      urlReader: {
         readURL: async (url: URL) => {
            read.push(url.href);
            return url.href === modelURL.href ? text : "";
         },
      },
      connections: new FixedConnectionMap(new Map(), "duckdb"),
   });
   await runtime
      .loadModel(modelURL)
      .getModel()
      .catch(() => undefined);
   return read.filter((u) => u !== modelURL.href);
}

describe("testImportOf", () => {
   it("reads a Windows path as its file URL", async () => {
      expect(await urlsRead(testImportOf(WINDOWS_PATH, path.win32))).toEqual([
         "file:///D:/Temp/publisher-x/pkg/i.txt",
      ]);
   });

   it("is needed: a Windows path spliced into the quotes loses its backslashes", async () => {
      expect(await urlsRead(`import "${WINDOWS_PATH}"`)).toEqual([
         "d:Temppublisher-xpkgi.txt",
      ]);
   });

   it("reads a path on this platform as its file URL", async () => {
      expect(
         await urlsRead(testImportOf(testFilePath("tmp", "a b", "i.txt"))),
      ).toEqual([testFileURL("tmp", "a b", "i.txt")]);
   });
});
