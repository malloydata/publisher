// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The job that makes a version's saves compiles both sides of the comparison of each
 * extract with its live query. The verdicts are in the version's file, and a load
 * without them compares for itself: the two must say the same.
 */

import { afterEach, beforeEach, expect, it, spyOn } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import { answerTo } from "../../test_helpers/every_query";
import { heldLake, type HeldLake } from "../../test_helpers/held_lake";
import { writePackageFiles } from "../../test_helpers/temp_package";
import { unloadVersion } from "../../test_helpers/unload_version";
import { SaveStore } from "../compile/saves/save_store";
import { type VersionFile, VersionFiles } from "../compile/saves/version_file";
import type { VersionRecord } from "../compile/saves/version_record";
import { BuildPlanRefreshingError } from "../../errors";
import {
   ExtractBinder,
   type ExtractBoundConnection,
   extractBinderOf,
} from "../extracts/extract_binding";
import { LIVE_CHECK } from "../extracts/extract_live_check";
import { withModel } from "../package/load_package";
import { Package } from "../package/package";

const NAME = { environmentName: "e1", packageName: "pkg", versionId: "1.0.0" };
const FILES = {
   "m.malloy": `##! experimental.parameters
source: raw is origin.table('main.src')
source: bounded(p::number is 1) is raw extend { where: id >= p }
source: again(p::number is 2) is bounded extend { dimension: twice is id * 2 }
#(extract) into="lake.same_x"
query: same_x is raw -> { select: id, amount }
#(extract) into="lake.other_x"
query: other_x is again -> { select: id, twice }
#(extract) into="lake.copy_x"
query: copy_x is lake.table('other_x') -> { select: id }
source: reader is lake.table('other_x') extend { measure: n is count() }
`,
   "over.malloy": `import "m.malloy"\nsource: over is reader extend {}`,
};

let stand: HeldLake;
beforeEach(async () => {
   stand = await heldLake(undefined, undefined, [
      {
         name: "origin",
         type: "duckdb",
         duckdbConnection: {
            setupSQL:
               "CREATE TABLE IF NOT EXISTS src AS SELECT 1 AS id, 2.5 AS amount",
         },
      } as never,
   ]);
});
afterEach(() => stand.close());

/** How often the main thread compared an extract, while `run` ran. */
async function comparedWhile(run: () => Promise<unknown>): Promise<number> {
   const spy = spyOn(
      ExtractBinder.prototype as unknown as {
         liveMismatch(): Promise<unknown>;
      },
      "liveMismatch",
   );
   try {
      await run();
      return spy.mock.calls.length;
   } finally {
      spy.mockRestore();
   }
}

async function publish(files: Record<string, string>): Promise<void> {
   const source = path.join(stand.directory, "source");
   writePackageFiles(source, files, {
      manifest: { name: "pkg", version: NAME.versionId },
   });
   await stand.server.environment
      .getVersionService()!
      .publish("pkg", (to) => fs.promises.cp(source, to, { recursive: true }), {
         sourceLocation: source,
         promotion: "on-publish",
         accepted: true,
      });
}

/** Loads the version anew, and answers why each of its extracts is refused. */
async function refusals(): Promise<Record<string, unknown>> {
   unloadVersion(stand.server.environment, NAME.packageName, NAME.versionId);
   const { loaded } = (await stand.server.environment
      .getVersionService()!
      .getLoaded(NAME.packageName, NAME.versionId))!;
   const binder = extractBinderOf((loaded as Package)["malloyConfig"])!;
   const planned = await binder.planExtracts();
   return Object.fromEntries(
      planned.map(({ queryName, refusal }) => [
         queryName,
         refusal && [refusal.code, refusal.message],
      ]),
   );
}

function compiled(): { key: string; version: VersionFile } {
   const held = stand.held.all()[0];
   if (held?.state !== "loaded") throw new Error("The version is not held.");
   return (held.record as VersionRecord).current.compiled!;
}

/** The version's file on disk, with `change` made in it. */
async function changeFile(
   change: (file: VersionFile) => VersionFile,
): Promise<void> {
   const { key } = compiled();
   const { store } = new VersionFiles(stand.directory);
   const read = await store.get(key);
   if (!read.found) throw new Error("The version has no file.");
   await store.delete(key);
   await store.put(key, change(read.value as VersionFile));
}

it("keeps what the job found, and no load, start or run compares again", async () => {
   let found: Record<string, unknown> = {};
   const count = await comparedWhile(async () => {
      await publish(FILES);
      found = await refusals();
      await stand.restart({ captures: false });
      expect(await refusals()).toEqual(found);
   });
   expect(count).toBe(0);
   expect(found).toEqual({
      same_x: undefined,
      other_x: [
         "extract-invalid",
         expect.stringContaining("their SQL is not the same"),
      ],
      copy_x: [
         "extract-invalid",
         expect.stringContaining(
            "copy_x reads other_x, an extract that is refused: ",
         ),
      ],
   });
   expect(compiled().version.files.map(({ state }) => state)).toEqual([
      "saved",
      "saved",
   ]);
}, 60_000);

it.each([
   [
      "has no verdict",
      ({ liveCheck: _, ...file }: VersionFile): VersionFile => file,
   ],
   [
      "has one of an earlier comparison",
      (file: VersionFile): VersionFile => ({
         ...file,
         liveCheck: { check: 0, verdicts: file.liveCheck!.verdicts },
      }),
   ],
   [
      "says that it has verdicts, and has none",
      (file: VersionFile): VersionFile => ({
         ...file,
         liveCheck: { check: LIVE_CHECK } as never,
      }),
   ],
   [
      "has an empty verdict",
      (file: VersionFile): VersionFile => ({
         ...file,
         liveCheck: {
            check: LIVE_CHECK,
            verdicts: [...file.liveCheck!.verdicts, null as never],
         },
      }),
   ],
])(
   "compares in a load whose version file %s, and says the same",
   async (_name, change) => {
      await publish(FILES);
      const found = await refusals();
      await changeFile(change);
      await stand.restart({ captures: false });
      let again: unknown;
      const count = await comparedWhile(async () => (again = await refusals()));
      expect(count).toBeGreaterThan(0);
      expect(again).toEqual(found);
   },
   60_000,
);

it("keeps the verdicts of a version whose lost save is made again", async () => {
   await publish(FILES);
   const { key, version } = compiled();
   expect(version.liveCheck!.verdicts).toHaveLength(3);
   await new SaveStore(stand.directory).delete(version.files[1]!.key);
   expect(await comparedWhile(() => stand.restart({ captures: false }))).toBe(
      0,
   );
   expect(compiled()).toEqual({ key, version });
}, 60_000);

it("makes the same version file again without the first one", async () => {
   await publish(FILES);
   const before = compiled();
   const { store } = new VersionFiles(stand.directory);
   for (const key of (await store.list()).keys()) await store.delete(key);
   expect(await comparedWhile(() => stand.restart({ captures: false }))).toBe(
      0,
   );
   expect(compiled()).toEqual(before);
}, 60_000);

it("compares them all at once when one has no columns, so the file of their readers compiles", async () => {
   await publish({
      "a.malloy": `source: base is origin.table('main.src') -> { select: id }`,
      "b.malloy": `source: base is origin.table('main.src') -> { select: amount }`,
      "m.malloy": `import { base } from "a.malloy"
#(extract) into="lake.bad_x"
query: bad_x is base -> { select: not_there }
#(extract) into="lake.worse_x"
query: worse_x is base -> { select: nor_this }
#(extract) into="lake.deep_x"
query: deep_x is lake.table('bad_x') -> { select: gone }
source: reads_bad is lake.table('bad_x') extend { measure: n is count() }
source: reads_worse is lake.table('worse_x') extend { measure: n is count() }
source: reads_deep is lake.table('deep_x') extend { measure: n is count() }`,
   });
   // Refused alone, each answers its readers with a stand-in column.
   expect(compiled().version.files.map(({ state }) => state)).toEqual([
      "saved",
      "saved",
      "saved",
   ]);
   const refused = ["extract-invalid", expect.any(String)];
   expect(await refusals()).toEqual({
      bad_x: refused,
      worse_x: refused,
      deep_x: refused,
   });
}, 60_000);

/** The refusal that an extract's text alone gives is taken away while `run` runs. */
async function withoutTextRefusal<T>(run: () => Promise<T>): Promise<T> {
   type Scan = { declarations: { callerDependent?: string }[] };
   const binder = ExtractBinder.prototype as unknown as {
      assertLoadOutcomes(scan: Scan): Promise<unknown>;
   };
   const own = binder.assertLoadOutcomes;
   const spy = spyOn(binder, "assertLoadOutcomes").mockImplementation(function (
      this: typeof binder,
      scan: Scan,
   ) {
      for (const d of scan.declarations) delete d.callerDependent;
      return own.call(this, scan);
   });
   try {
      return await run();
   } finally {
      spy.mockRestore();
   }
}

const perCaller = (query: string) => ({
   "m.malloy": `##! experimental.givens
given: ROLE :: string
given: LOW_ID :: number is 1
#(authorize) 'admin' = $ROLE
source: gated is origin.table('main.src')
source: joins_gated is origin.table('main.src') extend { join_one: g is gated on id = g.id }
source: derived is gated extend { dimension: twice is id * 2 }
source: low is origin.table('main.src') extend { where: id >= $LOW_ID }
source: joins_low is origin.table('main.src') extend { join_one: l is low on id = l.id }
#(extract) into="lake.x_x"
query: x_x is ${query}`,
});

it.each([
   ["a joined source", "joins_gated -> { group_by: gid is g.id }", "g"],
   ["an extended source", "derived -> { select: twice }", "derived"],
])(
   "refuses an extract that reads the gate of %s by its text, and the job's own check agrees with a load's",
   async (_name, query, reads) => {
      const files = perCaller(query);
      await expect(publish(files)).rejects.toThrow(
         "[extract-caller-dependent]",
      );
      await withoutTextRefusal(async () => {
         let found: unknown;
         const inJob = async () => {
            await publish(files);
            found = await refusals();
         };
         expect(await comparedWhile(inJob)).toBe(0);
         expect(found).toEqual({
            x_x: [
               "extract-caller-dependent",
               expect.stringContaining(`x_x reads ${reads}, `),
            ],
         });
         await changeFile(({ liveCheck: _, ...file }) => file);
         await stand.restart({ captures: false });
         let again: unknown;
         const inLoad = async () => (again = await refusals());
         expect(await comparedWhile(inLoad)).toBeGreaterThan(0);
         expect(again).toEqual(found);
      });
   },
   60_000,
);

it("refuses an extract that reads a joined source's given by its text, and else leaves it to each load, which refuses it", async () => {
   const files = perCaller("joins_low -> { group_by: k is l.id }");
   await expect(publish(files)).rejects.toThrow("[extract-caller-dependent]");
   await withoutTextRefusal(async () => {
      await publish(files);
      // Its query does not compile outside its file, so the job has no verdict.
      for (const _load of ["first", "after a restart"]) {
         let found: unknown;
         const load = async () => (found = await refusals());
         expect(await comparedWhile(load)).toBeGreaterThan(0);
         expect(found).toEqual({
            x_x: [
               "extract-origin-incompatible",
               "x_x cannot be built now: it does not compile",
            ],
         });
         await stand.restart({ captures: false });
      }
   });
}, 60_000);

/** `depth` copies, each of the one before, the first of `of`; each has a reader. */
const copiesOf = (of: string, depth: number) =>
   Array.from({ length: depth }, (_, i) => {
      const name = `c${i + 1}_x`;
      return `#(extract) into="lake.${name}"
query: ${name} is lake.table('${i ? `c${i}_x` : of}') -> { select: * }
source: reads_${name} is lake.table('${name}') extend { measure: n is count() }`;
   })
      // A reader, and a copy before what it copies: each is asked for first.
      .reverse()
      .join("\n");

// One comparison that waits for itself ends at its own limit, which is longer than this.
const STEP_MS = 25_000;

it.each([
   ["an extract without columns", 2, "not_there"],
   ["an extract without columns", 3, "not_there"],
   ["an extract without columns", 10, "not_there"],
   ["a sound extract", 2, "id"],
   ["a sound extract", 3, "id"],
   ["a sound extract", 10, "id"],
])(
   "publishes, loads, runs and starts with copies of %s %i deep, and waits for nothing",
   async (_name, depth, column) => {
      const inTime = async <T>(step: () => Promise<T>): Promise<T> => {
         const since = performance.now();
         const done = await step();
         expect(performance.now() - since).toBeLessThan(STEP_MS);
         return done;
      };
      await inTime(() =>
         publish({
            "a.malloy": `source: base is origin.table('main.src') -> { select: id }`,
            "b.malloy": `source: base is origin.table('main.src') -> { select: amount }`,
            "m.malloy": `import { base } from "a.malloy"
${copiesOf("first_x", depth)}
#(extract) into="lake.first_x"
query: first_x is base -> { select: ${column} }`,
         }),
      );
      expect(compiled().version.files.map(({ state }) => state)).toEqual([
         "saved",
         "saved",
         "saved",
      ]);
      const found = await inTime(refusals);
      const names = Array.from({ length: depth }, (_, i) => `c${i + 1}_x`);
      const isSound = column === "id";
      const each = isSound
         ? undefined
         : ["extract-invalid", expect.any(String)];
      expect(found).toEqual(
         Object.fromEntries(["first_x", ...names].map((name) => [name, each])),
      );
      // The catalog of this stand keeps no copy: the run itself is what is timed.
      await inTime(() => stand.server.build());
      await inTime(() => stand.restart({ captures: false }));
      expect(await inTime(refusals)).toEqual(found);
      // And made again, as at a start that finds no file of the version.
      const { store } = new VersionFiles(stand.directory);
      for (const key of (await store.list()).keys()) await store.delete(key);
      await inTime(() => stand.restart());
      expect(await inTime(refusals)).toEqual(found);
   },
   200_000,
);

const OWN_SQL = `source: raw is origin.table('main.src')
#(extract) into="lake.same_x"
query: same_x is raw -> { select: id, amount }
source: orders is warehouse.table('orders')
source: one is lake.sql("SELECT 1 AS one")`;

it("compiles a file that has an SQL source of its own on the managed connection", async () => {
   await publish({ "m.malloy": OWN_SQL });
   expect(compiled().version.files).toMatchObject([{ state: "saved" }]);
   const answers = async () => {
      const { loaded } = (await stand.server.environment
         .getVersionService()!
         .getLoaded(NAME.packageName, NAME.versionId))!;
      const ask = (text: string) =>
         withModel(loaded, "m.malloy", (model) => answerTo(model!, text, {}));
      return [
         await ask("run: orders -> { aggregate: n is count() }"),
         await ask("run: one -> { select: * }"),
      ];
   };
   const expected = [
      expect.objectContaining({ rows: ['{"n":3}'] }),
      expect.objectContaining({ rows: ['{"one":1}'] }),
   ];
   expect(await answers()).toEqual(expected);
   await stand.restart();
   expect(await answers()).toEqual(expected);
}, 60_000);

it("refuses a publish with an SQL source that names an extract's target, as ever", async () => {
   await expect(
      publish({
         "m.malloy": `${OWN_SQL}
source: named is lake.sql("SELECT * FROM same_x")`,
      }),
   ).rejects.toThrow("read an extract through its target's .table()");
}, 60_000);

it("neither builds nor reads over a scan that waits for its comparison", async () => {
   await publish(FILES);
   const { environment } = stand.server;
   const folder = await environment
      .atStart()
      .folderOf(stand.held.all()[0]!.row as never);
   await Package.withConnectionsOf(
      { packageName: "pkg", packagePath: folder },
      environment.atStart().malloyConfig,
      {
         ...environment.extractEnvironment(),
         lastOriginFindings: {},
         comparedLater: true,
      },
      async (config) => {
         const binder = extractBinderOf(config)!;
         await expect(binder.planExtracts()).rejects.toThrow(
            BuildPlanRefreshingError,
         );
         const lake = await config.connections.lookupConnection("lake");
         const { targets } = (lake as ExtractBoundConnection)["args"];
         const { qualified } = [...targets.values()][0]!;
         await expect(
            lake.runSQL(`SELECT * FROM ${qualified}`),
         ).rejects.toThrow("not compared with their live queries yet");
      },
   );
}, 60_000);

const JOINED_TO_ITS_DESTINATION = `source: raw is origin.table('main.src')
#(extract) into="lake.t"
source: t is raw -> { select: id }
source: e is t extend { join_one: c is lake.sql("SELECT 1 AS id") on id = c.id }`;

it("leaves an extract that its file joins to a text of its destination to each load, which compares it there", async () => {
   // Such a file compiles only where the extract is read from its copy, so
   // the job has no verdict for it. A file that merely reads an extract's
   // target there gets its verdict in the job.
   const atPublish = await comparedWhile(async () => {
      await publish({ "m.malloy": JOINED_TO_ITS_DESTINATION });
      expect(await refusals()).toEqual({ t: undefined });
   });
   expect(atPublish).toBeGreaterThan(0);
   expect(compiled().version.files).toMatchObject([{ state: "saved" }]);
   const afterRestart = await comparedWhile(async () => {
      await stand.restart({ captures: false });
      expect(await refusals()).toEqual({ t: undefined });
   });
   expect(afterRestart).toBeGreaterThan(0);
}, 60_000);
