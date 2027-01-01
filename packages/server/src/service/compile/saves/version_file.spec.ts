// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { withSettings } from "../../../test_helpers/settings_env";
import { SaveStore } from "./save_store";
import {
   emptySavesIfAsked,
   VersionFiles,
   type VersionFile,
} from "./version_file";

const directory = fs.mkdtempSync(path.join(os.tmpdir(), "version-file-"));
afterAll(() => fs.rmSync(directory, { recursive: true, force: true }));

const key = (digit: string) => digit.repeat(64);
const VERSION: VersionFile = {
   contentHash: key("c"),
   compilerOutput: key("d"),
   files: [
      {
         path: "a.malloy",
         key: key("1"),
         state: "saved",
         exports: {
            sources: [
               {
                  name: "a",
                  declaredAt: { path: "a.malloy", line: 0, character: 8 },
               },
            ],
            queries: [],
         },
         authorSql: [],
      },
      {
         path: "b.malloy",
         key: key("2"),
         state: "failed",
         failed: { message: "it does not compile", status: 424 },
      },
      {
         path: "c.malloy",
         key: key("3"),
         state: "refused",
         inputs: [
            { kind: "table", connection: "wh", dialect: "postgres", name: "t" },
         ],
      },
   ],
   readAt: [{ connection: "wh", asked: "t", held: "t" }],
   dialects: [{ name: "wh", dialect: "postgres" }],
};

describe("the file of a version", () => {
   it("comes back with the files whose saves are gone", async () => {
      const files = new VersionFiles(directory);
      expect(await files.get(key("a"))).toEqual({
         found: false,
         reason: "missing",
      });
      // It answers what it read back, and not what it was given.
      const written = await files.put(key("a"), VERSION);
      expect(written).toEqual(VERSION);
      expect(written).not.toBe(VERSION);
      // A file that does not answer needs no save.
      expect(await files.get(key("a"))).toEqual({
         found: true,
         version: VERSION,
         gone: ["a.malloy"],
      });

      const saves = new SaveStore(directory);
      await saves.put(key("1"), {});
      expect(await files.get(key("a"))).toMatchObject({
         found: true,
         gone: [],
      });
      expect([...(await saves.list()).keys()]).toEqual([key("1")]);
      expect([...(await files.store.list()).keys()]).toEqual([key("a")]);
   });

   it("keeps what was worked out of its extracts beside tables that were not planned", async () => {
      const files = new VersionFiles(path.join(directory, "both"));
      const storedTables = { failed: "no plan", refusing: [], sourceBases: {} };
      const refusedSql = [
         { connection: "wh", dialect: "postgres", sql: "SELECT 1" },
      ];
      const extracts = { job: {}, targets: [], readerStored: [] } as never;
      const version = { ...VERSION, storedTables, refusedSql };
      const answered = { ...version, hasExtracts: true };
      const written = { ...version, extracts };
      expect(await files.put(key("a"), written)).toEqual(answered as never);
      expect(await files.get(key("a"))).toMatchObject({ version: answered });
      expect(await files.extractsOf(key("a"))).toEqual(extracts);

      // What its sources are written over is not known, so it is made again.
      const { sourceBases, ...unknown } = storedTables;
      expect(sourceBases).toEqual({});
      await files.put(key("b"), { ...written, storedTables: unknown as never });
      expect(await files.get(key("b"))).toMatchObject({ found: false });
   });

   it("goes with every save when the start is asked to make them again", async () => {
      const own = path.join(directory, "again");
      const files = new VersionFiles(own);
      const saves = new SaveStore(own);
      await files.put(key("a"), VERSION);
      await saves.put(key("1"), {});
      const left = async () => [
         (await files.store.list()).size,
         (await saves.list()).size,
      ];
      await emptySavesIfAsked(own);
      expect(await left()).toEqual([1, 1]);
      const env = { PUBLISHER_PACKAGE_LOAD_REBUILD_COMPILED_MODELS: "true" };
      await withSettings({ env }, () => emptySavesIfAsked(own));
      expect(await left()).toEqual([0, 0]);
      // The first start has no folder yet.
      await withSettings({ env }, () =>
         emptySavesIfAsked(path.join(directory, "none")),
      );
   });

   it("is missing when it does not say where its tables are read, and not when it reads none", async () => {
      const files = new VersionFiles(path.join(directory, "lists"));
      const none = { ...VERSION, files: [], readAt: [], dialects: [] };
      await files.put(key("a"), none);
      expect(await files.get(key("a"))).toEqual({
         found: true,
         version: none,
         gone: [],
      });
      for (const list of ["readAt", "dialects"] as const) {
         const { [list]: _, ...lacking } = none;
         await files.put(key("b"), lacking as unknown as VersionFile);
         expect(await files.get(key("b"))).toEqual({
            found: false,
            reason: "missing",
         });
      }
      const [place] = VERSION.readAt;
      const [dialect] = VERSION.dialects;
      for (const wrong of [
         { readAt: {} },
         { readAt: [place, null] },
         { readAt: [{ ...place, held: undefined }] },
         { dialects: "postgres" },
         { dialects: [{ ...dialect, dialect: 1 }] },
      ]) {
         const file = { ...VERSION, ...wrong } as unknown as VersionFile;
         await files.put(key("b"), file);
         expect(await files.get(key("b"))).toEqual({
            found: false,
            reason: "missing",
         });
      }
   });

   it("is told damaged from missing", async () => {
      const files = new VersionFiles(directory);
      await files.put(key("b"), VERSION);
      const file = path.join(directory, "versions", key("b"));
      fs.truncateSync(file, fs.statSync(file).size - 5);
      expect(await files.get(key("b"))).toMatchObject({
         found: false,
         reason: "damaged",
      });
   });
});
