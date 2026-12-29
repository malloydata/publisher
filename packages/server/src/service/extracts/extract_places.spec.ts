// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { beforeEach, describe, expect, it } from "bun:test";
import type { components } from "../../api";
import { ExtractPlaces, modelsOfRow, type PlacesRow } from "./extract_places";

type ApiConnection = components["schemas"]["Connection"];

const BUILD = { address: "orders__x1", generation: 1, snapshot: 7 };
const COMMIT = { address: BUILD.address, generation: 1, nonce: "own" };

const lake = (bucketUrl: string, host = "one.test") =>
   ({
      name: "lake",
      type: "ducklake",
      ducklakeConnection: {
         catalog: {
            postgresConnection: {
               host,
               databaseName: "l",
               password: "hunter2",
            },
         },
         storage: { bucketUrl, s3Connection: { secretAccessKey: "hunter2" } },
      },
   }) as ApiConnection;
const HERE = lake("s3://here/data");
const MOVED = lake("s3://moved/data");
const NEW_SERVER = lake("s3://here/data", "two.test");

let stored: Awaited<ReturnType<PlacesRow["read"]>>;
let registered: boolean;
let down: boolean;
let failures: string[];
const row: PlacesRow = {
   content: "first",
   read: async () => {
      if (down) throw new Error("the store is away");
      return stored;
   },
   write: async (text) => {
      if (down) throw new Error("the store is away");
      if (registered) stored = text;
      return registered;
   },
   failed: (what) => failures.push(what),
};
/** A server that loads the version: a second one is a restart. */
async function server(): Promise<ExtractPlaces> {
   const places = new ExtractPlaces();
   await places.keepIn(row);
   return places;
}

beforeEach(() => {
   stored = undefined;
   registered = true;
   down = false;
   failures = [];
});

describe("where a version's extract builds are, over a restart", () => {
   it("sees a move made while the server was down", async () => {
      const before = await server();
      before.bound(BUILD, HERE);
      await before.save();
      const after = await server();
      after.bound(BUILD, MOVED);
      expect(after.standing(BUILD, MOVED, COMMIT)).toBe("elsewhere");
      expect(after.standing(BUILD, HERE, COMMIT)).toBe("here");
   });

   it("knows a build by its id at a new server, and does not take another's", async () => {
      const before = await server();
      expect(before.standing(BUILD, HERE, COMMIT)).toBe("here");
      await before.save();
      const after = await server();
      expect(after.bound(BUILD, NEW_SERVER)).toBe(false);
      expect(after.standing(BUILD, NEW_SERVER)).toBe("unconfirmed");
      const other = { ...COMMIT, nonce: "another" };
      expect(after.standing(BUILD, NEW_SERVER, other)).toBe("elsewhere");
      expect(after.standing(BUILD, NEW_SERVER, COMMIT)).toBe("here");
      await after.save();
      // Found there: not read again after the next restart.
      expect((await server()).standing(BUILD, NEW_SERVER)).toBe("here");
   });

   it("holds no credential, and no place that only this process knows", async () => {
      const places = await server();
      places.bound(BUILD, HERE);
      for (const [generation, url] of [
         [3, "abfss://acct/c/d?sv=1&sig=hunter2"],
         [4, "s3://KEY:hunter2/RET@b/d"],
      ] as const) {
         places.bound({ ...BUILD, generation }, lake(url));
      }
      const unknown = { name: "lake", type: "ducklake" } as ApiConnection;
      places.bound({ ...BUILD, generation: 2 }, unknown);
      await places.save();
      expect(JSON.stringify(stored)).not.toContain("hunter2");
      const { format, extracts } = JSON.parse(stored!.binding);
      expect(format).toBe(1);
      expect(extracts).toEqual([
         expect.objectContaining({ address: BUILD.address, generation: 1 }),
         expect.objectContaining({ generation: 3 }),
         expect.objectContaining({ generation: 4 }),
      ]);
   });

   it("is not written again by a restart that learns nothing", async () => {
      const before = await server();
      before.bound(BUILD, HERE);
      await before.save();
      let writes = 0;
      const after = new ExtractPlaces();
      await after.keepIn({ ...row, write: async () => ++writes > 0 });
      after.bound(BUILD, HERE);
      await after.save();
      expect(writes).toBe(0);
   });

   it("is written once the version is registered, or the store is back", async () => {
      registered = false;
      const places = await server();
      places.bound(BUILD, HERE);
      await places.save();
      expect(stored).toBeUndefined();
      registered = true;
      down = true;
      await places.save();
      expect(failures).toEqual(["write"]);
      down = false;
      await places.save();
      expect((await server()).standing(BUILD, MOVED)).toBe("elsewhere");
   });

   it("is kept for other content, published under the id after a refused try", async () => {
      registered = false;
      const places = await server();
      places.bound(BUILD, HERE);
      await places.save();
      const written: unknown[] = [];
      await places.keepIn({
         ...row,
         content: "second",
         write: async (text) => written.push(text) > 0,
      });
      await places.save();
      expect(written).toHaveLength(1);
      expect(places.standing(BUILD, MOVED)).toBe("elsewhere");
   });

   it("is not written over a row that could not be read", async () => {
      const before = await server();
      before.bound(BUILD, HERE);
      await before.save();
      const held = stored;
      down = true;
      const after = await server();
      expect(failures).toEqual(["read"]);
      after.bound(BUILD, MOVED);
      after.bound({ ...BUILD, generation: 2 }, MOVED);
      down = false;
      await after.save();
      expect(stored).toBe(held);
      // The next load reads it: the older place stands, the newer build too.
      await after.keepIn(row);
      await after.save();
      expect(after.standing(BUILD, MOVED)).toBe("elsewhere");
      expect((await server()).size).toBe(1);
      expect(JSON.parse(stored!.binding).extracts).toHaveLength(2);
   });

   it("starts anew from a row it cannot use, and after a delete", async () => {
      for (const text of ["{", '{"format":2,"extracts":[]}']) {
         stored = { manifestPath: null, manifestDigest: null, binding: text };
         const places = await server();
         places.bound(BUILD, HERE);
         await places.save();
         expect(JSON.parse(stored!.binding).format).toBe(1);
         places.clear();
         stored = undefined;
         places.bound(BUILD, MOVED);
         await places.save();
         expect(stored).toBeUndefined();
      }
      expect(failures).toEqual(["read"]);
   });

   describe("holds the tables of the version's manifest", () => {
      const TABLES = {
         location: "s3://m/one.json",
         digest: "d1",
         tables: { a1: { tableName: "s.t", connectionName: "wh" } },
         extracts: {},
      };

      it("beside the places, whichever is written last", async () => {
         const places = await server();
         expect(await places.keepTables(TABLES)).toBe(true);
         places.bound(BUILD, HERE);
         await places.save();
         expect(stored).toMatchObject({
            manifestPath: TABLES.location,
            manifestDigest: "d1",
         });
         const after = await server();
         expect(after.tablesOf(TABLES.location)).toEqual(TABLES);
         expect(after.standing(BUILD, MOVED)).toBe("elsewhere");
      });

      it("for that manifest alone, and not for other content", async () => {
         const places = await server();
         await places.keepTables(TABLES);
         expect(places.tablesOf("s3://m/other.json")).toBeUndefined();
         await places.keepIn({
            ...row,
            content: "second",
            read: async () => undefined,
         });
         expect(places.tablesOf(TABLES.location)).toBeUndefined();
      });

      it("not under other content after a row that could not be read", async () => {
         down = true;
         const places = await server();
         await places.keepTables(TABLES);
         down = false;
         await places.keepIn({ ...row, content: "second" });
         await places.save();
         expect(places.tablesOf(TABLES.location)).toBeUndefined();
         expect(stored).toBeUndefined();
      });

      it("with no credential of the manifest's link, and finds them by any signed link to it", async () => {
         const places = await server();
         const signed = (by: string) =>
            `https://user:${by}@m.test/one.json?X-Signature=${by}`;
         expect(
            await places.keepTables({ ...TABLES, location: signed("hunter2") }),
         ).toBe(true);
         expect(JSON.stringify(stored)).not.toContain("hunter2");
         expect(stored!.manifestPath).toBe("https://m.test/one.json");
         expect(places.tablesOf(signed("later"))?.digest).toBe("d1");
      });

      it("answers for its own manifest alone, when another is kept meanwhile", async () => {
         const places = await server();
         const first = places.keepTables(TABLES);
         const second = places.keepTables({ ...TABLES, digest: "d2" });
         expect(await Promise.all([first, second])).toEqual([false, true]);
         expect(stored!.manifestDigest).toBe("d2");
      });

      it("says when the row does not hold them, and writes them once", async () => {
         let writes = 0;
         const places = new ExtractPlaces();
         await places.keepIn({
            ...row,
            write: (text) => (writes++, row.write(text)),
         });
         down = true;
         expect(await places.keepTables(TABLES)).toBe(false);
         down = false;
         expect(await places.keepTables(TABLES)).toBe(true);
         expect(await places.keepTables({ ...TABLES })).toBe(true);
         expect(writes).toBe(2);
         expect(await places.keepTables({ ...TABLES, digest: "d2" })).toBe(
            true,
         );
         expect(stored!.manifestDigest).toBe("d2");
      });

      it("not where the row could not be read, and none for a package under development", async () => {
         down = true;
         const places = await server();
         down = false;
         expect(await places.keepTables(TABLES)).toBe(false);
         expect(stored).toBeUndefined();
         expect(await new ExtractPlaces().keepTables(TABLES)).toBe(true);
      });
   });

   describe("holds the keys of the models that its bind uses", () => {
      it("those of the last whole bind, and all of those since that lacked something", async () => {
         const places = await server();
         places.keepModels(["b", "a", "b"], true);
         await places.save();
         expect(modelsOfRow(stored!)).toEqual(["a", "b"]);
         const after = await server();
         after.keepModels(["c"], false);
         await after.save();
         expect(modelsOfRow(stored!)).toEqual(["a", "b", "c"]);
         after.keepModels(["c"], true);
         await after.save();
         expect(modelsOfRow(stored!)).toEqual(["c"]);
      });

      it("with a bind's, those of a row that could be read only later", async () => {
         const before = await server();
         before.keepModels(["a"], true);
         await before.save();
         down = true;
         const places = await server();
         places.keepModels(["b"], false);
         await places.save();
         down = false;
         expect(modelsOfRow(stored!)).toEqual(["a"]);
         await places.keepIn(row);
         await places.save();
         expect(modelsOfRow(stored!)).toEqual(["a", "b"]);
      });

      it("not under other content, and none that another compiler or format made", async () => {
         const places = await server();
         places.keepModels(["a"], true);
         await places.save();
         const held = JSON.parse(stored!.binding);
         for (const other of [
            { ...held, format: 2 },
            { ...held, models: { ...held.models, compilerOutput: "older" } },
         ]) {
            expect(modelsOfRow({ binding: JSON.stringify(other) })).toEqual([]);
         }
         await places.keepIn({
            ...row,
            content: "second",
            read: async () => undefined,
         });
         places.keepModels(["b"], false);
         await places.save();
         expect(modelsOfRow(stored!)).toEqual(["b"]);
      });
   });
});
