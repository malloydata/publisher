// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What a bind says when the models over a version's stored tables could not be saved.
 * Where the key of a model file is no longer the key its save was made under, no later
 * bind of the same tables saves them either, and the warning says that and names the
 * file. For any other cause it says what it said before.
 */

import { afterAll, expect, it, spyOn } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { logger } from "../../logger";
import type { VersionMaker } from "../compile/saves/version_maker";
import { writerOf } from "./load_versions";

const directory = fs.mkdtempSync(path.join(os.tmpdir(), "key-moved-"));
afterAll(() => fs.rmSync(directory, { recursive: true, force: true }));

const NAME = { environmentName: "e", packageName: "pkg", versionId: "1.0.0" };
const UNSAVED = {
   state: "unsaved" as const,
   key: "a".repeat(64),
   modelPath: "orders.malloy",
   reason: "orders.malloy is not the file its save was made of.",
};

/** What a bind warns of, when the job that writes answers `write`. */
async function warned(write: VersionMaker["write"]) {
   const said = spyOn(logger, "warn");
   try {
      const writer = writerOf(
         {
            ...NAME,
            toMake: async () => {
               throw new Error("The job is not given here.");
            },
         },
         { directory, maker: { write } },
      );
      const { isWhole } = await writer([]);
      return { isWhole, calls: said.mock.calls as unknown[][] };
   } finally {
      said.mockRestore();
   }
}

it("says that no later bind saves a model whose file has another key, and names the file", async () => {
   const { isWhole, calls } = await warned(async () => [
      { ...UNSAVED, keyMoved: true },
   ]);
   expect(isWhole).toBe(false);
   expect(calls).toEqual([
      [
         "Models over a version's stored tables could not be saved: the key of a model file is not the key its save was made under. Its sources answer live there, and a later bind of the same tables does not save them either",
         {
            ...NAME,
            models: [
               {
                  key: UNSAVED.key,
                  modelPath: "orders.malloy",
                  reason: UNSAVED.reason,
               },
            ],
         },
      ],
   ]);
});

it("says of any other failure what it said before", async () => {
   const other = await warned(async () => [
      { ...UNSAVED, reason: "The disk is full." },
   ]);
   const thrown = await warned(async () => {
      throw new Error("The worker exited.");
   });
   for (const { isWhole, calls } of [other, thrown]) {
      expect(isWhole).toBe(false);
      expect(calls.map(([message]) => message)).toEqual([
         "Models over a version's stored tables could not be saved, so its sources answer live there until a later bind",
      ]);
   }
   expect(thrown.calls[0]![1]).toMatchObject({
      ...NAME,
      error: expect.any(Error),
   });
});

it("says nothing when every model is saved", async () => {
   expect(await warned(async () => [])).toEqual({ isWhole: true, calls: [] });
});
