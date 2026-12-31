// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A version with a file whose SQL text could not be read: a bind saves the models over
 * the stored tables of its other files all the same, now and after a restart.
 */

import { afterEach, beforeEach, expect, it } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import { answerTo } from "../../test_helpers/every_query";
import { type HeldServer, heldServer } from "../../test_helpers/held_server";
import { writePackageFiles } from "../../test_helpers/temp_package";
import { SaveStore } from "../compile/saves/save_store";
import type { WrittenSave } from "../compile/saves/written_saves";
import { withModel } from "../package/load_package";

const FILES = {
   "good.malloy": `source: base is warehouse.table('orders')
#(materialize)
source: kept is base -> { select: id }`,
   "over.malloy": `import "good.malloy"
source: over is kept extend {}`,
   "bad.malloy": `source: bad is warehouse.sql("SELECT * FROM gone")`,
};
const KEY = ["pkg", "2.0.0"] as const;
const NAME = { environmentName: "e1", packageName: "pkg", versionId: "2.0.0" };

let stand: HeldServer;
/** What each job that writes over stored tables answered. */
let written: WrittenSave[][];
beforeEach(async () => {
   written = [];
   stand = await heldServer((makeSaves) => async (request) => {
      const answer = await makeSaves(request);
      if ("written" in (request.job as object)) {
         written.push(answer as WrittenSave[]);
      }
      return answer;
   });
});
afterEach(() => stand.close());

const versions = () => stand.server.environment.getVersionService()!;
const ask = async (file: string, source: string) =>
   withModel((await versions().getLoaded(...KEY))!.loaded, file, (model) =>
      answerTo(model!, `run: ${source} -> { select: id }`, {}),
   );

/** Publishes `files` as a version that an earlier server accepted. */
async function publishAccepted(version: string, files: Record<string, string>) {
   const source = path.join(stand.directory, `source-${version}`);
   writePackageFiles(source, files, {
      manifest: { name: "pkg", version, materialization: { scope: "package" } },
   });
   await versions().publish(
      "pkg",
      (to) => fs.promises.cp(source, to, { recursive: true }),
      { sourceLocation: source, promotion: "on-publish", accepted: true },
   );
}

it("saves the models over the stored tables of the other files", async () => {
   const { "bad.malloy": bad, ...good } = FILES;
   await publishAccepted("1.0.0", good);
   expect((await stand.server.build()).built).toHaveLength(1);
   written = [];
   // The table is of the package, so this version is bound to it at its load.
   await publishAccepted("2.0.0", { ...good, "bad.malloy": bad });
   expect(await ask("bad.malloy", "bad")).toMatchObject({
      refused: { message: expect.stringContaining("could not be read") },
   });
   const saved = () => {
      const each = written.flat();
      written = [];
      expect(each).toEqual(each.map(({ key }) => ({ key, state: "saved" })));
      return each.map(({ key }) => key).sort();
   };
   const keys = saved();
   expect(keys.length).toBeGreaterThan(0);

   // A later bind makes them the same again.
   const store = new SaveStore(stand.directory);
   for (const key of keys) await store.delete(key);
   await stand.held.rebind(NAME);
   expect(saved()).toEqual(keys);

   for (let restarts = 0; restarts < 2; restarts++) {
      expect([
         await ask("good.malloy", "kept"),
         await ask("over.malloy", "over"),
      ]).toMatchObject([
         { servedFrom: "database" },
         { servedFrom: "database" },
      ]);
      expect(await stand.restart()).toBe(0);
   }
   expect(written).toEqual([]);
}, 90_000);
