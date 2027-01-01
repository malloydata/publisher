// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What was worked out for a version's extracts is in the version's file. A later job
 * takes it from there, so it makes the same keys and opens no connection for them.
 */

import { afterEach, beforeEach, expect, it, spyOn } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import { heldLake, type HeldLake } from "../../test_helpers/held_lake";
import { writePackageFiles } from "../../test_helpers/temp_package";
import { SaveStore } from "../compile/saves/save_store";
import { type VersionFile, VersionFiles } from "../compile/saves/version_file";
import type { VersionRecord } from "../compile/saves/version_record";
import type { WrittenSave } from "../compile/saves/written_saves";
import { VersionMaker } from "../compile/saves/version_maker";
import type { StartingEnvironment } from "../environment/environment";
import { Package } from "../package/package";

const NAME = {
   environmentName: "e1",
   packageName: "pkg",
   versionId: "2.0.0",
};
const FILES = {
   "m.malloy": `source: orders is warehouse.table('orders')
#(materialize)
source: kept is orders -> { select: id, amount }
source: raw is origin.table('main.src') extend {
   # label="The number"
   dimension: num is id
}
#(extract) into="lake.src_x"
query: src_x is raw -> { select: num, amount }
source: copied is lake.table('src_x') extend { measure: n is count() }
`,
   "over.malloy": `import "m.malloy"\nsource: over is kept extend {}`,
};

let stand: HeldLake;
let files: Record<string, string>;
/** What each job that writes over stored tables answered. */
let written: WrittenSave[][];
/** The connections that do not open now, and which were asked for. */
let away: Set<string>;
let opened: string[];
beforeEach(async () => {
   files = FILES;
   written = [];
   away = new Set();
   opened = [];
   stand = await heldLake(
      (makeSaves) => async (request) => {
         const answer = await makeSaves(request);
         if ("written" in (request.job as object)) {
            written.push(answer as WrittenSave[]);
         }
         return answer;
      },
      () => told(),
      [
         {
            name: "origin",
            type: "duckdb",
            duckdbConnection: {
               setupSQL:
                  "CREATE TABLE IF NOT EXISTS src AS SELECT 1 AS id, 2.5 AS amount",
            },
         } as never,
      ],
   );
});
afterEach(() => stand.close());

/** The environment's connections, but for those that are away. */
function told(): Partial<StartingEnvironment> {
   const own = stand?.server.environment.atStart();
   if (!own) return {};
   return {
      malloyConfig: () => {
         const config = own.malloyConfig();
         const lookupConnection = async (name: string) => {
            opened.push(name);
            if (away.has(name)) throw new Error(`${name} does not answer`);
            return config.connections.lookupConnection(name);
         };
         return new Proxy(config, {
            get: (target, field) => {
               if (field === "connections") return { lookupConnection };
               const value = Reflect.get(target, field) as unknown;
               return typeof value === "function" ? value.bind(target) : value;
            },
         });
      },
   };
}

async function publish(version: string): Promise<void> {
   const source = path.join(stand.directory, `source-${version}`);
   writePackageFiles(source, files, {
      manifest: {
         name: "pkg",
         version,
         materialization: { scope: "package" },
      },
   });
   await stand.server.environment
      .getVersionService()!
      .publish("pkg", (to) => fs.promises.cp(source, to, { recursive: true }), {
         sourceLocation: source,
         promotion: "on-publish",
         accepted: true,
      });
}

/** The keys that the jobs saved. All that they were asked for are. */
function saved(): string[] {
   const each = written.flat();
   written = [];
   expect(each).toEqual(each.map(({ key }) => ({ key, state: "saved" })));
   return each.map(({ key }) => key).sort();
}

/** Two versions over one stored table, and the keys of what the second one answers with from it. */
async function bound(): Promise<string[]> {
   await publish("1.0.0");
   await stand.server.build();
   await publish("2.0.0");
   const keys = saved();
   expect(keys).toHaveLength(2);
   return keys;
}

/** Has the connections in `names` go away as soon as a bind writes, while `run` runs. */
async function awayAtTheWrite<T>(
   names: string[],
   run: () => Promise<T>,
): Promise<T> {
   const write = VersionMaker.prototype.write;
   const spy = spyOn(VersionMaker.prototype, "write").mockImplementation(
      function (this: VersionMaker, ...of) {
         away = new Set(names);
         opened = [];
         return write.apply(this, of);
      },
   );
   try {
      return await run();
   } finally {
      spy.mockRestore();
   }
}

it.each([["origin"], ["lake"]])(
   "writes the models over stored tables while %s does not open",
   async (name) => {
      const keys = await bound();
      const store = new SaveStore(stand.directory);
      for (const key of keys) await store.delete(key);
      const error = await awayAtTheWrite([name], () => stand.held.rebind(NAME));
      expect(error).toBeUndefined();
      expect(saved()).toEqual(keys);
      expect(opened).toEqual([]);
   },
   60_000,
);

/** The key of the version's file, and what became of each model file. */
function compiled(versionId = "2.0.0") {
   const held = stand.held.all().find(({ row }) => row.versionId === versionId);
   if (held?.state !== "loaded") return held;
   const { key, version } = (held.record as VersionRecord).current.compiled!;
   return { key, files: version.files };
}

async function loseTheVersionFiles(): Promise<void> {
   const { store } = new VersionFiles(stand.directory);
   for (const key of (await store.list()).keys()) await store.delete(key);
}

it("works the extracts out again only for a file that reads another table on their connection", async () => {
   const scan = spyOn(Package, "extractsToMakeWith");
   try {
      for (const [version, more, scans] of [
         ["1.0.0", {}, 0],
         // The contract can hold it under a name that only this connection gives.
         [
            "2.0.0",
            { "gone.malloy": "source: gone is lake.table('main.gone')" },
            1,
         ],
      ] as const) {
         files = { ...FILES, ...more };
         await publish(version);
         const before = compiled(version);
         const { files: made } = before as Pick<VersionFile, "files">;
         const over = made.find(({ path }) => path === "over.malloy")!;
         await new SaveStore(stand.directory).delete(over.key!);
         scan.mockClear();
         await stand.restart({ captures: false });
         expect(scan).toHaveBeenCalledTimes(scans);
         expect(compiled(version)).toEqual(before);
      }
   } finally {
      scan.mockRestore();
   }
}, 60_000);

it("does not keep the texts of a held version in memory, and gives them on demand", async () => {
   await publish("2.0.0");
   const { key } = compiled() as { key: string };
   const versions = new VersionFiles(stand.directory);
   const read = await versions.get(key);
   expect(read.found && "extracts" in read.version).toBe(false);
   expect(await versions.extractsOf(key)).toMatchObject({
      job: { rewrites: [{ modelPath: "m.malloy" }] },
      targets: [{ kind: "table", connection: "lake", name: "src_x" }],
   });
}, 60_000);

it("makes a version with no file again later, not with other texts, while an origin does not open", async () => {
   await publish("2.0.0");
   const before = compiled();
   await loseTheVersionFiles();
   away = new Set(["origin"]);
   await stand.restart({ captures: false });
   expect(compiled()).toMatchObject({
      state: "failed",
      triesAgain: true,
      reason: expect.stringContaining(
         'Connection "origin", from which it extracts, cannot be opened now.',
      ),
   });
   away = new Set();
   await stand.restart({ captures: false });
   expect(compiled()).toEqual(before);
}, 60_000);

it("records one sentence for each extract whose query gives no columns", async () => {
   files = {
      ...FILES,
      "bad.malloy": `#(extract) into="lake.bad_x"
query: bad_x is origin.sql("SELECT * FROM gone_marker") -> { select: * }
source: reader is lake.table('bad_x') extend {}`,
   };
   await publish("2.0.0");
   const { key } = compiled() as { key: string };
   const recorded = await new VersionFiles(stand.directory).extractsOf(key);
   expect(recorded!.targets).toContainEqual(
      expect.objectContaining({
         name: "bad_x",
         refused:
            "its extract's query gave no columns when the version was made",
      }),
   );
   expect(JSON.stringify(recorded!.targets)).not.toContain("gone_marker");
}, 60_000);

it("makes the same keys again beside an extract whose own query does not compile", async () => {
   files = {
      ...FILES,
      "bad.malloy": `#(extract) into="lake.bad_x"
query: bad_x is origin.table('main.src') -> { select: not_there }`,
   };
   await publish("2.0.0");
   const before = compiled();
   const { key } = before as { key: string };
   const versions = new VersionFiles(stand.directory);
   const recorded = await versions.extractsOf(key);
   // Compiled with no label of its own, as it was written.
   expect(recorded).toMatchObject({
      job: {
         rewrites: [{ modelPath: "bad.malloy" }, { modelPath: "m.malloy" }],
      },
   });
   expect(before).toMatchObject({
      files: [
         {
            path: "bad.malloy",
            state: "refused",
            inputs: [{ kind: "table", connection: "lake", name: "bad_x" }],
         },
         { path: "m.malloy", state: "saved" },
         { path: "over.malloy", state: "saved" },
      ],
   });
   await loseTheVersionFiles();
   await stand.restart({ captures: false });
   expect(compiled()).toEqual(before);
   expect(await versions.extractsOf(key)).toEqual(recorded);
}, 60_000);
