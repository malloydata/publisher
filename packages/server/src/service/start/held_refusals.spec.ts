// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A source or a query that must not be answered live, of a version that the server
 * holds: whatever its table is, no answer of it is a live one.
 */

import { Malloy } from "@malloydata/malloy";
import { afterEach, beforeEach, expect, it, spyOn } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import { answerTo } from "../../test_helpers/every_query";
import { pollUntil } from "../../test_helpers/poll";
import { type HeldServer, heldServer } from "../../test_helpers/held_server";
import { withNativeSchema } from "../../test_helpers/host_manifest";
import { sha256Hex } from "../address/digest";
import type { StartingEnvironment } from "../environment/environment";
import { unrecordedAudit } from "../governance/access_record";
import { withModel } from "../package/load_package";
import type { Package } from "../package/package";

const FILES = {
   "orders.malloy": `source: orders is warehouse.table('orders') extend { measure: n is count() }
#(materialize) freshness.window=1h freshness.fallback=refuse
source: strict is orders -> { group_by: region; aggregate: n }
#(materialize)
source: lenient is orders -> { group_by: region; aggregate: n; order_by: region }
source: beside is orders extend { join_one: strict on region = strict.region }
#(materialize) freshness.window=1h freshness.fallback=refuse
query: top is orders -> { group_by: region; aggregate: n; limit: 1 }`,
};
const KEY = ["pkg", "1.0.0"] as const;
const NAME = { environmentName: "e1", packageName: "pkg", versionId: "1.0.0" };

let stand: HeldServer;
let told: Partial<StartingEnvironment>;
/** What a job that makes models over stored tables waits for before it begins. */
let writtenAfter: Promise<void>;
/** The keys of the models that such jobs were asked for. */
let writtenKeys: string[];
beforeEach(async () => {
   told = {};
   writtenAfter = Promise.resolve();
   writtenKeys = [];
   stand = await heldServer(
      (makeSaves) => async (request) => {
         const { written } = request.job as { written?: { key: string }[] };
         if (written) {
            writtenKeys.push(...written.map(({ key }) => key));
            await writtenAfter;
         }
         return makeSaves(request);
      },
      () => told,
   );
});
afterEach(() => stand.close());

const versions = () => stand.server.environment.getVersionService()!;
const now = async () => (await versions().getLoaded(...KEY))!.loaded;
const ask = async (query: string, pkg?: Package) =>
   withModel(pkg ?? (await now()), "orders.malloy", (model) =>
      answerTo(model!, query),
   );
const all = (source: string) => `run: ${source} -> { select: * }`;
const joined = "run: beside -> { aggregate: m is strict.n.sum() }";
const named = async () =>
   withModel(await now(), "orders.malloy", async (model) => {
      try {
         const { servedFrom } = await model!.runQuery(unrecordedAudit(), {
            queryName: "top",
         });
         return { servedFrom };
      } catch (error) {
         return { refused: { name: (error as Error).name } };
      }
   });

const REFUSED = { refused: { name: "SourceRefusedError" } };
const WAITS = { refused: { name: "StoredTableUnavailableError" } };
const LIVE = { servedFrom: null };
const STORED = { servedFrom: "database" };

/** A manifest that names a table for `strict` and for `lenient`, and where it is to be. */
async function hostsManifest(pkg: Package) {
   await stand.server.warehouse.runSQL(
      "CREATE TABLE built AS SELECT 'east' AS region, 9::BIGINT AS n",
   );
   const sources = Object.values(pkg.getBuildPlan()!.sources!).filter(
      ({ name }) => name === "strict" || name === "lenient",
   );
   const manifest = path.join(stand.directory, "manifest.json");
   const text = JSON.stringify({
      strict: false,
      entries: Object.fromEntries(
         sources.map(({ sourceEntityId, name }) => [
            sourceEntityId,
            {
               ...withNativeSchema(
                  {
                     sourceEntityId,
                     sourceName: name,
                     physicalTableName: "built",
                     connectionName: "warehouse",
                  },
                  [
                     { name: "region", type: "VARCHAR" },
                     { name: "n", type: "BIGINT" },
                  ],
               ),
               dataAsOf: new Date().toISOString(),
            },
         ]),
      ),
   });
   return { manifest, text };
}

/** Its host names its contract again, while its manifest cannot be read. */
async function reloadWithoutManifest() {
   const { store, environment } = stand.server;
   const kept = await store.getWholeVersionContract!("env-1", ...KEY);
   const row = await versions().getVersion(...KEY);
   const location = path.join(
      await versions().folderPath(row),
      "..",
      "contract.json",
   );
   fs.writeFileSync(location, kept!.file);
   await environment.reloadVersionInputs("pkg", row, {
      contract: { location, hash: sha256Hex(kept!.file) },
   });
}

/** Waits for the later bind that finds the manifest. */
async function boundAgain() {
   const stop = stand.held.bindEvery(5);
   try {
      for (let i = 0; i < 400; i++) {
         const entry = stand.held.get(NAME)!;
         if (entry.state === "loaded" && !entry.lacks) break;
         await Bun.sleep(5);
      }
   } finally {
      stop();
   }
}

it("is refused until it is built, by its name too, and is answered from its table then", async () => {
   const pkg = await stand.server.publish(FILES);
   expect(await ask(all("strict"), pkg)).toMatchObject(REFUSED);
   expect(await ask(joined, pkg)).toMatchObject(REFUSED);
   expect(await named()).toMatchObject(REFUSED);
   expect(await ask("run: top")).toMatchObject(REFUSED);
   expect(await ask(all("lenient"))).toMatchObject(LIVE);

   await stand.server.build();
   expect(await ask(all("strict"))).toMatchObject(STORED);
   expect(await ask(joined)).toMatchObject(STORED);
   expect(await named()).toMatchObject(STORED);
   expect(await ask(all("lenient"))).toMatchObject(STORED);
}, 60_000);

it("is not answered where what the query reaches is not known", async () => {
   const pkg = await stand.server.publish(FILES);
   for (const isBuilt of [false, true]) {
      if (isBuilt) await stand.server.build();
      const answer = await withModel(
         isBuilt ? await now() : pkg,
         "orders.malloy",
         async (model) => {
            const reach = spyOn(
               (
                  model as unknown as {
                     servedCopy: { sourcesBuiltOn(): unknown };
                  }
               ).servedCopy,
               "sourcesBuiltOn",
            ).mockImplementation(() => {
               throw new Error("It cannot be told.");
            });
            try {
               return await answerTo(model!, all("strict"));
            } finally {
               reach.mockRestore();
            }
         },
      );
      expect(answer).toHaveProperty("refused");
   }
}, 60_000);

it("waits from the edit of its connection until its table is bound again", async () => {
   await stand.server.publish(FILES);
   await stand.server.build();
   const own = stand.server.environment.atStart();
   const reads = Promise.withResolvers<void>();
   told = {
      runTables: async (...of) => {
         await reads.promise;
         return own.runTables(...of);
      },
   };
   stand.held.connectionsChanged("e1", new Set(["warehouse"]));
   expect(await ask(all("strict"))).toMatchObject(WAITS);
   expect(await ask(joined)).toMatchObject(WAITS);
   expect(await named()).toHaveProperty("refused");
   expect(await ask(all("lenient"))).toMatchObject(LIVE);
   reads.resolve();
   // The edit binds it again by itself, once the binds that it found running end.
   await pollUntil(async () => {
      const answer = await ask(all("strict"));
      return (answer as { servedFrom?: string }).servedFrom === "database";
   }, 20_000);
   expect(await ask(all("lenient"))).toMatchObject(STORED);
}, 60_000);

it("waits, and is not live, while no file is at its manifest's location, and is back with the file", async () => {
   const pkg = await stand.server.publish(FILES);
   const { manifest, text } = await hostsManifest(pkg);
   fs.writeFileSync(manifest, text);
   await versions().setManifest(...KEY, manifest);
   expect(await ask(all("strict"))).toMatchObject(STORED);
   expect(await ask(all("lenient"))).toMatchObject(STORED);

   fs.rmSync(manifest);
   await reloadWithoutManifest();
   const unread = { refused: { name: "PackageManifestUnavailableError" } };
   expect(await ask(all("strict"))).toMatchObject(unread);
   expect(await ask(joined)).toMatchObject(unread);
   expect(await ask(all("lenient"))).toMatchObject(LIVE);

   fs.writeFileSync(manifest, text);
   await boundAgain();
   expect(await ask(all("strict"))).toMatchObject(STORED);
   expect(await ask(all("lenient"))).toMatchObject(STORED);
}, 60_000);

it("waits, and what may be live is, while the server cannot read what its runs built", async () => {
   await stand.server.publish(FILES);
   await stand.server.build();
   told = {
      runTables: async () => {
         throw new Error("The store did not answer.");
      },
   };
   const row = await versions().getVersion(...KEY);
   versions().cache.evict(...KEY);
   stand.held.release(NAME);
   await stand.held.load("e1", row);
   const unread = { refused: { name: "PackageManifestUnavailableError" } };
   expect(await ask(all("strict"))).toMatchObject(unread);
   expect(await ask(all("lenient"))).toMatchObject(LIVE);

   told = {};
   await boundAgain();
   expect(await ask(all("strict"))).toMatchObject(STORED);
   expect(await ask(all("lenient"))).toMatchObject(STORED);
}, 60_000);

it("answers while a later bind makes its models again, in a worker and never on this thread", async () => {
   const pkg = await stand.server.publish(FILES);
   const { manifest, text } = await hostsManifest(pkg);
   fs.writeFileSync(manifest, text);
   await versions().setManifest(...KEY, manifest);
   expect(await ask(all("strict"))).toMatchObject(STORED);
   fs.rmSync(manifest);
   await reloadWithoutManifest();
   // What a start removes while no binding names them.
   const lost = writtenKeys.splice(0);
   const files = fs
      .readdirSync(stand.directory, { recursive: true, encoding: "utf8" })
      .filter((file) => lost.some((key) => path.basename(file).includes(key)));
   expect(files.length).toBeGreaterThan(0);
   for (const file of files) fs.rmSync(path.join(stand.directory, file));

   const compiled: unknown[] = [];
   const compile = Malloy.compile;
   const spy = spyOn(Malloy, "compile").mockImplementation(((
      request: Parameters<typeof compile>[0],
   ) => {
      // A query over a model is compiled here; a model is not.
      if (!request.restrictedMode && !request.model) compiled.push(request.url);
      return compile.call(Malloy, request as never);
   }) as typeof compile);
   const { promise, resolve } = Promise.withResolvers<void>();
   writtenAfter = promise;
   try {
      fs.writeFileSync(manifest, text);
      const bound = boundAgain();
      expect(await pollUntil(async () => writtenKeys.length > 0, 10_000)).toBe(
         true,
      );
      expect(await ask(all("lenient"))).toMatchObject(LIVE);
      expect(await ask(all("strict"))).toMatchObject({
         refused: { name: "PackageManifestUnavailableError" },
      });
      resolve();
      await bound;
      expect(await ask(all("strict"))).toMatchObject(STORED);
      expect(await ask(all("lenient"))).toMatchObject(STORED);
      expect(compiled).toEqual([]);
   } finally {
      resolve();
      spy.mockRestore();
   }
}, 60_000);
