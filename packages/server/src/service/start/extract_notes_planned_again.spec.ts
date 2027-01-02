// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A start over the saves of a release before the `planChanges` of
 * address/compiler_output.json: each version's file is made again once, so a version
 * with an extract is checked by what its copy says of its outputs now.
 */

import { afterEach, beforeEach, expect, it, spyOn } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import { type FileLake, fileLake } from "../../test_helpers/extract_lake";
import { type HeldServer, heldServer } from "../../test_helpers/held_server";
import { compiledVersionKey } from "../address/compiled_model_key";
import { outputsOf, VERSION_OUTPUT } from "../address/compiler_output";
import stated from "../address/compiler_output.json";
import { VersionFiles } from "../compile/saves/version_file";
import { DUCKLAKE } from "../connections/types/ducklake";
import { ExtractBinder } from "../extracts/extract_binding";

/** What a release before those changes states. */
const BEFORE = outputsOf({ ...stated, planChanges: [] }).versionOutput;
const NAME = { environmentName: "e1", packageName: "pkg", versionId: "1.0.0" };

const files = (classOfCopy: string) => ({
   "m.malloy": `source: people is warehouse.table('main.customers') extend {
   #(classification) "pii"
   dimension: who is name
}
#(extract) into="lake.people_x"
source: people_x is people -> { select: who }
`,
   "o.malloy": `import "m.malloy"
#(carries) ["${classOfCopy}"]
source: s is people_x -> {
   group_by:
      #(classification) "${classOfCopy}"
      out is who
}
`,
});

let lake: FileLake;
let stand: HeldServer;
let spies: { mockRestore(): void }[];
beforeEach(async () => {
   lake = await fileLake();
   // The managed connection, of which these specs read no copy.
   const attach = spyOn(DUCKLAKE.destination!, "attach").mockImplementation(
      async (session, alias) => {
         await session.runSQL(`ATTACH IF NOT EXISTS ':memory:' AS "${alias}"`);
         return true;
      },
   );
   stand = await heldServer(undefined, undefined, [
      { ...lake.destination, managed: true } as never,
   ]);
   const { environment } = stand.server;
   await environment.update({
      storageDestinations: [
         {
            ...lake.destination,
            ducklakeConnection: {
               ...lake.destination.ducklakeConnection!,
               destinationSchema: "extracts",
            },
         },
      ],
   });
   // An extract reads no DuckDB connection that has `setupSQL`, which this one has.
   const own = environment.extractEnvironment();
   const extracts = spyOn(environment, "extractEnvironment").mockReturnValue({
      ...own,
      connections: () =>
         own.connections!().map((each) =>
            each.name === "warehouse"
               ? { ...each, duckdbConnection: {} }
               : each,
         ),
   });
   spies = [attach, extracts];
});
afterEach(async () => {
   await stand.close();
   for (const spy of spies) spy.mockRestore();
   lake.restore();
});

/** Publishes `classOfCopy`'s files as a release before makes them, and keeps what it saved. */
async function publishedBefore(classOfCopy: string): Promise<void> {
   type Written = { outputsAsWritten(...given: unknown[]): Promise<unknown> };
   const plain = spyOn(
      ExtractBinder.prototype as unknown as Written,
      "outputsAsWritten",
   ).mockResolvedValue({ notes: new Map(), classes: () => new Map() });
   try {
      await stand.server.publish(files(classOfCopy));
   } finally {
      plain.mockRestore();
   }
   const kept = new VersionFiles(stand.directory);
   const [key] = [...(await kept.store.list()).keys()];
   const read = await kept.get(key!);
   if (!read.found) throw new Error(read.reason);
   const { version } = read;
   const { inputsHash } = (await stand.server.store.getWholeVersionContract!(
      "env-1",
      "pkg",
      "1.0.0",
   ))!;
   fs.rmSync(path.join(stand.directory, "versions"), { recursive: true });
   const named = { contentHash: version.contentHash, inputsHash: inputsHash! };
   expect(
      compiledVersionKey({ ...named, compilerOutput: VERSION_OUTPUT }),
   ).toBe(key!);
   await kept.put(compiledVersionKey({ ...named, compilerOutput: BEFORE }), {
      ...version,
      compilerOutput: BEFORE,
   });
}

it("refuses a version whose notes do not agree, at this start and the next", async () => {
   await publishedBefore("none");
   expect(stand.held.get(NAME)).toMatchObject({ state: "loaded" });
   for (let start = 0; start < 2; start++) {
      await stand.restart();
      expect(stand.held.get(NAME)).toMatchObject({
         state: "failed",
         reason: expect.stringContaining(
            "declared none over a plain copy of who (pii)",
         ),
      });
   }
}, 60_000);

it("serves a version whose notes agree, made again once", async () => {
   await publishedBefore("pii");
   expect(await stand.restart()).toBe(1);
   expect(stand.held.get(NAME)).toMatchObject({ state: "loaded" });
   expect(await stand.restart()).toBe(0);
   expect(stand.held.get(NAME)).toMatchObject({ state: "loaded" });
}, 60_000);
