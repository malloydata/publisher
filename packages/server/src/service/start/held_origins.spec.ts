// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * When the origins of a held version's extracts are asked (docs/extracts.md, "When the
 * origin is asked"), and what is served by what they answered.
 */

import { unloadVersion } from "../../test_helpers/unload_version";
import { afterEach, beforeEach, expect, it, spyOn } from "bun:test";
import { answerTo } from "../../test_helpers/every_query";
import { type FileLake, fileLake } from "../../test_helpers/extract_lake";
import { type HeldServer, heldServer } from "../../test_helpers/held_server";
import { pollUntil } from "../../test_helpers/poll";
import { writePackageFiles } from "../../test_helpers/temp_package";
import { DUCKLAKE } from "../connections/types/ducklake";
import { ExtractBinder } from "../extracts/extract_binding";
import { withModel } from "../package/load_package";

const FILES = {
   "names.csv": "id,name\n1,a\n",
   "m.malloy": `source: names is duckdb.table('names.csv')
#(extract) into="lake.names_copy"
query: names_copy is names -> { select: id, name }
source: copied is lake.table('names_copy') extend { measure: n is count() }
`,
};
const KEY = ["pkg", "1.0.0"] as const;
const NAME = { environmentName: "e1", packageName: "pkg", versionId: "1.0.0" };
const UNACKNOWLEDGED = "extract-collation-unacknowledged";
const UNREACHABLE = "extract-origin-unreachable";

let lake: FileLake;
let stand: HeldServer;
let restores: (() => void)[];
/** How often an origin was asked, and what it answers. */
let asked: number;
let finding: string | undefined;
/** Holds what the origin answers. */
let until: Promise<void> | undefined;
/** The seconds that have passed since the spec began, beside those of the clock. */
let passed: number;

beforeEach(async () => {
   asked = 0;
   finding = undefined;
   until = undefined;
   passed = 0;
   lake = await fileLake();
   const now = Date.now;
   const clock = spyOn(Date, "now").mockImplementation(
      () => now() + passed * 1000,
   );
   // The managed connection, of which these specs read no copy.
   const attach = spyOn(DUCKLAKE.destination!, "attach").mockImplementation(
      async (session, alias) => {
         await session.runSQL(`ATTACH IF NOT EXISTS ':memory:' AS "${alias}"`);
         await session.runSQL(
            `CREATE SCHEMA IF NOT EXISTS "${alias}".extracts`,
         );
         return true;
      },
   );
   stand = await heldServer(undefined, undefined, [
      { ...lake.destination, managed: true } as never,
   ]);
   await environment().update({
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
   const own = environment().extractEnvironment();
   const extracts = spyOn(environment(), "extractEnvironment").mockReturnValue({
      ...own,
      describe: async (...of) => {
         asked++;
         const code = finding;
         await until;
         const described = await own.describe!(...of);
         return code === undefined
            ? described
            : {
                 ...described,
                 findings: [
                    { code, message: `lake.names_copy: ${code}`, fix: [] },
                 ] as never,
              };
      },
   });
   restores = [clock, attach, extracts].map((spy) => () => spy.mockRestore());
});
afterEach(async () => {
   await stand.close();
   for (const restore of restores) restore();
   lake.restore();
});

const environment = () => stand.server.environment;
const versions = () => environment().getVersionService()!;
const loaded = async () => (await versions().getLoaded(...KEY))!.loaded;
const ask = async (query: string) =>
   withModel(await loaded(), "m.malloy", (model) =>
      answerTo(model!, query, {}),
   );
const askNames = () => ask("run: names -> { select: id }");
const askCopy = () => ask("run: copied -> { aggregate: n }");
/** What `/status` says of the extract. */
const found = async () => {
   const [one] = (await loaded()).extractStatusesNow() ?? [];
   return one?.finding?.code;
};
const becomes = (code: string | undefined) =>
   pollUntil(async () => (await found()) === code, 10_000);

/** Loads it as a start does. */
async function startAgain(): Promise<void> {
   stand.held.release(NAME);
   unloadVersion(environment(), ...KEY);
   await loaded();
}

it("are asked by a publish, a dry run, a reload and a request to check, and by no load, bind or run", async () => {
   await stand.server.publish(FILES);
   expect(asked).toBe(1);
   await startAgain();
   await stand.held.rebind(NAME);
   await environment().recheckVersion(...KEY, "run");
   expect(asked).toBe(1);

   for (const [i, trigger] of (["reload", "route"] as const).entries()) {
      await environment().recheckVersion(...KEY, trigger);
      expect(asked).toBe(2 + i);
   }
   await environment().dryRunInstall(
      "pkg",
      async (staging) =>
         void writePackageFiles(staging, FILES, {
            manifest: { name: "pkg", version: "1.0.1" },
         }),
      { describe: () => undefined },
   );
   expect(asked).toBe(4);
}, 90_000);

it("are asked beside a query, one at a time, and again once an interval has passed or a connection was edited", async () => {
   await stand.server.publish(FILES);
   await askNames();
   // The publish has just asked.
   expect(asked).toBe(1);

   await startAgain();
   const answered = Promise.withResolvers<void>();
   until = answered.promise;
   for (let i = 0; i < 3; i++) {
      expect(await askNames()).toMatchObject({ rows: ['{"id":"1"}'] });
   }
   expect(await pollUntil(async () => asked === 2, 5_000)).toBe(true);
   answered.resolve();
   await environment().recheckVersion(...KEY, "route");
   expect(asked).toBe(3);
   await askNames();
   expect(asked).toBe(3);

   passed = 901;
   finding = UNACKNOWLEDGED;
   // Nothing has asked the version since.
   expect(await found()).toBeUndefined();
   await askCopy();
   expect(await becomes(UNACKNOWLEDGED)).toBe(true);
   expect(asked).toBe(4);
   expect(JSON.stringify(await askCopy())).toContain(UNACKNOWLEDGED);
   await askNames();
   expect(asked).toBe(4);

   finding = undefined;
   await environment().update({
      connections: [
         ...environment().listApiConnections(),
         {
            name: "other",
            type: "duckdb",
            duckdbConnection: { setupSQL: "SELECT 1" },
         } as never,
      ],
   });
   // A query made while the check before still ends starts none.
   expect(
      await pollUntil(async () => {
         await askNames();
         return (await found()) === undefined;
      }, 10_000),
   ).toBe(true);
   expect(asked).toBe(5);
}, 90_000);

it("are known after a load by what the last check found", async () => {
   finding = UNACKNOWLEDGED;
   await stand.server.publish(FILES);
   expect(await found()).toBe(UNACKNOWLEDGED);
   await startAgain();
   expect(asked).toBe(1);
   expect(await found()).toBe(UNACKNOWLEDGED);

   finding = undefined;
   await environment().recheckVersion(...KEY, "route");
   expect(await found()).toBeUndefined();
   await startAgain();
   expect(asked).toBe(2);
   expect(await found()).toBeUndefined();
}, 90_000);

it("are asked again after a minute where one was down, which says nothing of what it had answered", async () => {
   finding = UNACKNOWLEDGED;
   await stand.server.publish(FILES);
   finding = UNREACHABLE;
   await environment().recheckVersion(...KEY, "route");
   expect(asked).toBe(2);
   expect(await found()).toBe(UNACKNOWLEDGED);
   await startAgain();
   expect(await found()).toBe(UNACKNOWLEDGED);

   await environment().recheckVersion(...KEY, "route");
   await askNames();
   expect(asked).toBe(3);
   finding = undefined;
   passed = 61;
   await askNames();
   expect(await becomes(undefined)).toBe(true);
   expect(asked).toBe(4);
}, 90_000);

it("keep what they answered where a check of them fails, and are asked again after a minute", async () => {
   finding = UNACKNOWLEDGED;
   await stand.server.publish(FILES);
   const fails = spyOn(
      ExtractBinder.prototype,
      "describeOrigins",
   ).mockRejectedValue(new Error("the catalog did not attach"));
   restores.push(() => fails.mockRestore());
   await environment().recheckVersion(...KEY, "route");
   expect(fails).toHaveBeenCalled();
   expect(await found()).toBe(UNACKNOWLEDGED);
   expect(JSON.stringify(await askCopy())).toContain(UNACKNOWLEDGED);
   fails.mockRestore();

   finding = undefined;
   await askNames();
   expect(asked).toBe(1);
   passed = 61;
   await askNames();
   expect(await becomes(undefined)).toBe(true);
   expect(asked).toBe(2);
}, 90_000);

it("are asked of an extract whose origin was down at its publish, by a query that it refuses", async () => {
   finding = UNREACHABLE;
   await stand.server.publish(FILES);
   expect(await found()).toBe(UNREACHABLE);
   finding = undefined;
   passed = 61;
   await askCopy();
   expect(await becomes(undefined)).toBe(true);
   expect(asked).toBe(2);
}, 90_000);
