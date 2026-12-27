// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What a held version with a refused model file compiles when its stored tables
 * are bound again: nothing for the tables that it has, and nothing after an edit of
 * their connection. Neither gives the refused file back, nor what imports it.
 */

import { Malloy } from "@malloydata/malloy";
import { afterEach, beforeEach, expect, it, spyOn } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import { answerTo } from "../../test_helpers/every_query";
import { type HeldServer, heldServer } from "../../test_helpers/held_server";
import { pollUntil } from "../../test_helpers/poll";
import { writePackageFiles } from "../../test_helpers/temp_package";
import { withModel } from "../package/load_package";

const FILES = {
   "kept.malloy": `source: base is warehouse.table('orders')
#(materialize)
source: kept is base -> { select: id }
`,
   "broken.malloy": `import "kept.malloy"
source: docs is warehouse.table('docs') extend {
  join_one: k is kept on k.id = id
  dimension: owner is org
}
`,
   "importer.malloy": `import "broken.malloy"
source: more_docs is docs extend {}
`,
};
const KEY = ["pkg", "1.0.0"] as const;
const NAME = { environmentName: "e1", packageName: "pkg", versionId: "1.0.0" };

let stand: HeldServer;
/** The files of each job that makes saves, and each model compiled on this thread. */
let compiled: unknown[];
let restore: () => void;

beforeEach(async () => {
   compiled = [];
   stand = await heldServer((makeSaves) => (request) => {
      compiled.push(request.job);
      return makeSaves(request);
   });
   const compile = Malloy.compile;
   const spy = spyOn(Malloy, "compile").mockImplementation(((
      request: Parameters<typeof compile>[0],
   ) => {
      // A query over a model is compiled here; a model is not.
      if (!request.restrictedMode && !request.model) compiled.push(request.url);
      return compile.call(Malloy, request as never);
   }) as typeof compile);
   restore = () => spy.mockRestore();
});
afterEach(async () => {
   restore();
   await stand.close();
});

const versions = () => stand.server.environment.getVersionService()!;
const ask = async (file: string, source: string) =>
   withModel((await versions().getLoaded(...KEY))!.loaded, file, (model) =>
      answerTo(model!, `run: ${source} -> { select: id }`, {}),
   );

/** The stored table answers, and the refused file and its importer do not. */
async function onlyKeptAnswers(): Promise<void> {
   expect(await ask("kept.malloy", "kept")).toMatchObject({
      servedFrom: "database",
   });
   const refused = { refused: { name: "ModelRefusedError" } };
   expect(await ask("broken.malloy", "docs")).toMatchObject(refused);
   expect(await ask("importer.malloy", "more_docs")).toMatchObject(refused);
}

it("compiles nothing for the tables that it has, nor after an edit of their connection, and stays refused", async () => {
   const { server, held, directory } = stand;
   // The column that `broken.malloy` names is missing.
   await server.warehouse.runSQL("CREATE TABLE docs AS SELECT 1 AS id");
   const source = path.join(directory, "source");
   writePackageFiles(source, FILES, {
      manifest: { name: "pkg", version: "1.0.0" },
   });
   await versions().publish(
      "pkg",
      (to) => fs.promises.cp(source, to, { recursive: true }),
      // As a version that an earlier server accepted.
      { sourceLocation: source, promotion: "on-publish", accepted: true },
   );
   expect((await server.build()).built).toHaveLength(1);
   await onlyKeptAnswers();

   expect(compiled).not.toEqual([]);
   compiled.length = 0;
   await held.rebind(NAME);
   await onlyKeptAnswers();
   expect(compiled).toEqual([]);

   held.connectionsChanged("e1", new Set(["warehouse"]));
   // The edit takes the table out of use, and binds it again by itself.
   expect(await ask("kept.malloy", "kept")).toMatchObject({ servedFrom: null });
   expect(
      await pollUntil(async () => {
         const answer = await ask("kept.malloy", "kept");
         return (answer as { servedFrom?: string }).servedFrom === "database";
      }, 20_000),
   ).toBe(true);
   await onlyKeptAnswers();
   expect(compiled).toEqual([]);
}, 90_000);
