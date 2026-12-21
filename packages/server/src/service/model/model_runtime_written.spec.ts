// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * createModelRuntime's `written` keys: an overlay entry named there is read
 * as written, never re-rooted; a key the overlay does not hold is read from
 * disk and re-rooted as any other file is.
 */
import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import fs from "fs/promises";
import os from "os";
import path from "path";
import { pathToFileURL } from "url";
import { MalloyConfig } from "@malloydata/malloy";
import { writePackageFiles } from "../../test_helpers/temp_package";
import { registerExtractRerooter } from "../extracts/extract_rerooter";
import { createModelRuntime } from "./model_runtime";
import { overlayKey } from "../core/overlay_key";

const DISK = "source: on_disk is duckdb.sql('SELECT 1 AS a')\n";
const GENERATED = "source: generated is duckdb.sql('SELECT 2 AS a')\n";

describe("a runtime's written overlay keys", () => {
   let pkgDir: string;
   let config: MalloyConfig;
   /** Every text the rerooter was asked for, by package path. */
   let asked: [string, string][];

   beforeEach(async () => {
      pkgDir = await fs.realpath(
         await fs.mkdtemp(path.join(os.tmpdir(), "publisher-written-")),
      );
      writePackageFiles(pkgDir, { "m.malloy": DISK, "d.malloy": DISK });
      config = new MalloyConfig({ connections: {} });
      asked = [];
      registerExtractRerooter(config, {
         rerootedText: async (modelPath, text) => {
            asked.push([modelPath, text]);
            return `-- rerooted\n${text}`;
         },
      });
   });

   afterEach(async () => {
      await fs.rm(pkgDir, { recursive: true, force: true }).catch(() => {});
   });

   async function read(
      file: string,
      overlay: Map<string, string>,
      written: Set<string>,
   ): Promise<string> {
      const { runtime } = await createModelRuntime(pkgDir, "m.malloy", config, {
         overlay,
         written,
      });
      const url = pathToFileURL(path.join(pkgDir, file));
      const contents = await runtime.urlReader.readURL(url);
      return typeof contents === "string" ? contents : contents.contents;
   }

   it("reads an overlay entry it names as written, without asking the rerooter", async () => {
      const key = overlayKey(pathToFileURL(path.join(pkgDir, "d.malloy")));
      expect(
         await read("d.malloy", new Map([[key, GENERATED]]), new Set([key])),
      ).toBe(GENERATED);
      expect(asked).toEqual([]);
   });

   it("re-roots an overlay entry it does not name", async () => {
      const key = overlayKey(pathToFileURL(path.join(pkgDir, "d.malloy")));
      expect(
         await read("d.malloy", new Map([[key, GENERATED]]), new Set()),
      ).toBe(`-- rerooted\n${GENERATED}`);
      expect(asked).toEqual([["d.malloy", GENERATED]]);
   });

   it("re-roots the disk text of a key it names that the overlay does not hold", async () => {
      const key = overlayKey(pathToFileURL(path.join(pkgDir, "d.malloy")));
      expect(await read("d.malloy", new Map(), new Set([key]))).toBe(
         `-- rerooted\n${DISK}`,
      );
      expect(asked).toEqual([["d.malloy", DISK]]);
   });
});
