// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A host that names the manifest a version serves, again, with the same entries and
 * nothing moved since: no copy of the version is made and no table is read, while the
 * digest becomes that of the new bytes (docs/package-versions.md, "Confirm that a bind
 * landed"). Anything else binds in full, which makes another copy.
 */

import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import { createHash } from "crypto";
import * as fs from "fs";
import * as path from "path";
import { ManifestBindFailedError } from "../../src/errors";
import type { VersionBindingStore } from "../../src/storage/DatabaseInterface";
import { Environment } from "../../src/service/environment/environment";
import { unrecordedAudit } from "../../src/service/governance/access_record";
import type { VersionRecord } from "../../src/service/compile/saves/version_record";
import type { Package } from "../../src/service/package/package";
import { QueryPrivileges } from "../../src/service/query/model_query_request";
import { withNativeSchema } from "../../src/test_helpers/host_manifest";
import { withModel } from "../../src/service/package/load_package";
import { answerTo } from "../../src/test_helpers/every_query";
import { heldModel } from "../../src/test_helpers/spec_environment";
import { pollUntil } from "../../src/test_helpers/poll";
import { writePackageFiles } from "../../src/test_helpers/temp_package";
import {
   disposeTempStorage,
   openTempStorage,
   type TempStorage,
} from "../../src/test_helpers/temp_storage";

const PKG = "pkg";
const V = "1.0.0";
const MODEL = `source: base is warehouse.table('t')

#(materialize) name="one"
source: one is base -> { group_by: a; aggregate: n is count() }

#(materialize) name="two"
source: two is base -> { group_by: a; aggregate: m is count() }
`;

/** The edit of the attached database's name moves the addresses, over one DuckDB file. */
const connection = (attached: string, secretAccessKey = "y") =>
   ({
      name: "warehouse",
      type: "duckdb",
      duckdbConnection: {
         attachedDatabases: [
            {
               name: attached,
               type: "s3",
               s3Connection: {
                  accessKeyId: "x",
                  secretAccessKey,
                  region: "us-east-1",
               },
            },
         ],
      },
   }) as never;

type Source = "one" | "two";
type Entries = Record<string, object>;

let storage: TempStorage;
let env: Environment;
let manifest: string;
/** The address of each stored source. */
let addresses: Record<Source, string>;

const versions = () => env.getVersionService()!;
const copy = () => versions().cache.peek(PKG, V)!;
const warehouse = () => env.getMalloyConnection("warehouse");
const digest = () => copy().getOperationalFields().boundManifestDigest;
const sha256 = () =>
   createHash("sha256").update(fs.readFileSync(manifest)).digest("hex");

const entry = (source: Source, over: object = {}) => ({
   ...withNativeSchema(
      {
         sourceEntityId: addresses[source],
         sourceName: source,
         physicalTableName: `${source}_host`,
         connectionName: "warehouse",
         dataAsOf: "2026-12-01T00:00:00Z",
         builtAt: "2026-12-01T00:00:00Z",
      },
      [
         { name: "a", type: "INTEGER" },
         { name: source === "one" ? "n" : "m", type: "BIGINT" },
      ],
   ),
   ...over,
});

const both = (over: object = {}): Entries => ({
   [addresses.one]: entry("one", over),
   [addresses.two]: entry("two"),
});

/** Writes the manifest, and names it for the version as a host does. */
function put(
   entries: Entries,
   builtAt = "2026-12-01T00:00:00Z",
   location = manifest,
): Promise<Package> {
   fs.writeFileSync(
      location,
      JSON.stringify({ builtAt, strict: false, entries }),
   );
   return versions().setManifest(PKG, V, location);
}

/** The total of `source`: 1 live, 42 from its stored table. */
async function total(source: Source) {
   const column = source === "one" ? "n" : "m";
   const result = await (await heldModel(copy(), "m.malloy"))!.runQuery(
      unrecordedAudit(),
      { query: `run: ${source} -> { aggregate: t is ${column}.sum() }` },
      QueryPrivileges.of({ bypassFilters: true }),
   );
   return Number((result.compactResult as unknown as { t: number }[])[0]!.t);
}

const makeTable = async (source: Source, type = "BIGINT") =>
   (await warehouse()).runSQL(
      `CREATE OR REPLACE TABLE ${source}_host AS SELECT 1 AS a, 42::${type} AS ${source === "one" ? "n" : "m"}`,
   );

const recordNow = (): VersionRecord =>
   (
      env as unknown as {
         versionHolder: {
            versionOf(...name: string[]): { record: VersionRecord };
         };
      }
   ).versionHolder.versionOf("testEnv", PKG, V).record;

/** The stored sources' addresses in the plan of now. */
const planned = (): Record<Source, string> =>
   Object.fromEntries(
      Object.values(copy().getBuildPlan()?.sources ?? {}).map((each) => [
         each.name,
         each.sourceEntityId,
      ]),
   ) as Record<Source, string>;

/** Edits the connection, and closes the one before, which holds the same file. */
async function edit(to: never): Promise<void> {
   await env.update({ name: "testEnv", connections: [to] } as never);
   await (
      env as unknown as {
         releaseAllRetiredConnectionGenerations(): Promise<void>;
      }
   ).releaseAllRetiredConnectionGenerations();
}

beforeEach(async () => {
   storage = await openTempStorage("same-manifest-", {
      id: "env-1",
      name: "testEnv",
   });
   manifest = path.join(storage.root, "manifest.json");
   env = await Environment.create(
      "testEnv",
      storage.envPath,
      [connection("a")],
      [],
   );
   env.bindVersions(storage.repo, "env-1", {
      downloaderFor: (_name, location) => async (staging) => {
         await fs.promises.cp(location, staging, { recursive: true });
      },
      bindings: storage.repo as VersionBindingStore,
   });
   await (await warehouse()).runSQL("CREATE TABLE t AS SELECT 1 AS a");
   await makeTable("one");
   await makeTable("two");
   const source = path.join(storage.root, "sources");
   writePackageFiles(
      source,
      { "m.malloy": MODEL },
      { manifest: { name: PKG, version: V } },
   );
   await versions().publish(
      PKG,
      async (staging) => fs.promises.cp(source, staging, { recursive: true }),
      { sourceLocation: source, promotion: "on-publish" },
   );
   addresses = planned();
   await put(both());
   expect([await total("one"), await total("two")]).toEqual([42, 42]);
});
afterEach(async () => {
   await env.closeAllConnections();
   await disposeTempStorage(storage);
});

describe("the entries that are bound, named again", () => {
   it("reads no table, makes no copy, and leaves the row as it is", async () => {
      const before = copy();
      const row = await versions().getVersion(PKG, V);
      const sent = spyOn(await warehouse(), "runSQL");
      expect(await put(both())).toBe(before);
      expect(copy()).toBe(before);
      expect(sent).toHaveBeenCalledTimes(0);
      sent.mockRestore();
      expect(await versions().getVersion(PKG, V)).toEqual(row);
      expect([await total("one"), await total("two")]).toEqual([42, 42]);
   });

   it("takes the digest of bytes that differ in `builtAt` or in the order alone", async () => {
      const before = copy();
      const first = digest();
      const revision = before.getServedRevision();
      const reversed = Object.fromEntries(Object.entries(both()).reverse());
      for (const [entries, builtAt] of [
         [both(), "2026-12-02T00:00:00Z"],
         [reversed, "2026-12-02T00:00:00Z"],
      ] as const) {
         const last = digest();
         expect(await put(entries, builtAt)).toBe(before);
         expect(digest()).toBe(sha256());
         expect(digest()).not.toBe(last);
         // What a restart falls back on, and what it says is bound.
         const held = await storage.db.all<{ manifest_digest: string }>(
            "SELECT manifest_digest FROM version_bindings",
         );
         expect(held.map((each) => each.manifest_digest)).toEqual([sha256()]);
      }
      expect(digest()).not.toBe(first);
      expect(before.getServedRevision()).not.toBe(revision);
      expect([await total("one"), await total("two")]).toEqual([42, 42]);

      // And the next bind in full says the same.
      const last = before.getServedRevision();
      versions().cache.evict(PKG, V);
      const again = await put(reversed, "2026-12-02T00:00:00Z");
      expect(again.getServedRevision()).toBe(last);
   });

   /** As docs/materialization.md says: nothing is read, so nothing is noticed. */
   it("does not notice a table altered outside, which another entry makes it read", async () => {
      const before = copy();
      await makeTable("one", "VARCHAR");
      expect(await put(both())).toBe(before);
      expect(await put(both({ builtAt: "2026-12-03T00:00:00Z" }))).not.toBe(
         before,
      );
      expect(await total("one")).toBe(1);

      // It was left out, so the same entries are bound in full until it is right.
      await makeTable("one");
      await put(both({ builtAt: "2026-12-03T00:00:00Z" }));
      expect(await total("one")).toBe(42);
   });
});

describe("binds in full", () => {
   it.each([
      [
         "an entry's own `builtAt`",
         () => both({ builtAt: "2026-12-02T00:00:00Z" }),
         42,
      ],
      ["an entry removed", () => ({ [addresses.one]: entry("one") }), 1],
   ] as const)("with %s", async (_what, entries, two) => {
      const before = copy();
      const next = await put(entries());
      expect(next).not.toBe(before);
      expect([await total("one"), await total("two")]).toEqual([42, two]);
      // An entry added.
      expect(await put(both())).not.toBe(next);
      expect([await total("one"), await total("two")]).toEqual([42, 42]);
   });

   it("from another location", async () => {
      const before = copy();
      const other = path.join(storage.root, "other.json");
      expect(await put(both(), undefined, other)).not.toBe(before);
      expect(copy().getOperationalFields().boundManifestUri).toBe(other);
   });

   it("while a table could not be read, until it is", async () => {
      await (await warehouse()).runSQL("DROP TABLE one_host");
      const changed = both({ builtAt: "2026-12-04T00:00:00Z" });
      const before = await put(changed);
      expect(await total("one")).toBe(1);
      await makeTable("one");
      const bound = await put(changed);
      expect(bound).not.toBe(before);
      expect(await total("one")).toBe(42);
      expect(await put(changed)).toBe(bound);
   });

   it("where the database had no room to read a table, which is as it was last read", async () => {
      const connection = await warehouse();
      const read = connection.runSQL;
      let turnedAway = 0;
      connection.runSQL = function (sql, options) {
         if (!sql.includes("one_host")) return read.call(this, sql, options);
         turnedAway += 1;
         return Promise.reject(new Error("sorry, too many clients already"));
      };
      const entries = {
         ...both(),
         [addresses.two]: entry("two", { dataAsOf: "2026-12-07T00:00:00Z" }),
      };
      let before: Package;
      try {
         before = await put(entries);
      } finally {
         connection.runSQL = read;
      }
      expect(turnedAway).toBeGreaterThan(0);
      expect(await total("one")).toBe(42);
      const bound = await put(entries);
      expect(bound).not.toBe(before);
      expect(await put(entries)).toBe(bound);
   });

   it("once more after a later try went on from what a bind had read in part", async () => {
      await put({ [addresses.one]: entry("one") });
      const connection = await warehouse();
      const read = connection.runSQL;
      let isFull = true;
      connection.runSQL = function (sql, options) {
         return isFull && /(one|two)_host/.test(sql)
            ? Promise.reject(new Error("sorry, too many clients already"))
            : read.call(this, sql, options);
      };
      const { versionHolder } = env as unknown as {
         versionHolder: { bindEvery(ms: number): () => void };
      };
      try {
         // The one is as it was last read, and the other is unread.
         await put(both());
         isFull = false;
         const stop = versionHolder.bindEvery(5);
         try {
            await pollUntil(
               () =>
                  Object.keys(recordNow().current.binding.tables).length === 2,
               20_000,
            );
         } finally {
            stop();
         }
      } finally {
         connection.runSQL = read;
      }
      const before = copy();
      const bound = await put(both());
      expect(bound).not.toBe(before);
      expect([await total("one"), await total("two")]).toEqual([42, 42]);
      expect(await put(both())).toBe(bound);
   }, 60_000);

   it("after the key checks of a table were forgotten, as a run about to write it does", async () => {
      const before = copy();
      before.forgetKeyUniqueness([addresses.one]);
      const bound = await put(both());
      expect(bound).not.toBe(before);
      expect(await put(both())).toBe(bound);
   });

   it("where a compiled model is gone, which is made again", async () => {
      // A copy that no query has asked, whose model is not in memory.
      const anew = both({ builtAt: "2026-12-06T00:00:00Z" });
      const before = await put(anew);
      // As its store has it where the save is gone and could not be made again. Asked
      // through `withModel`, since a model that is in use stays in memory.
      const rowsOf = (pkg: Package) =>
         withModel(pkg, "m.malloy", (model) =>
            answerTo(model!, "run: one -> { aggregate: t is n.sum() }"),
         );
      const { current } = recordNow();
      for (const { key } of current.compiled!.version.files) {
         if (key) current.lost.set(key, new Error("It is gone."));
      }
      expect(await rowsOf(before)).toMatchObject({
         refused: { message: expect.stringContaining("is gone") },
      });

      const bound = await put(anew);
      expect(bound).not.toBe(before);
      expect(await rowsOf(bound)).toMatchObject({
         rows: [expect.stringContaining("42")],
      });
      expect(await put(anew)).toBe(bound);
   });

   it("once after an edit of the connection that leads nowhere else", async () => {
      const before = copy();
      const { binding } = recordNow().current;
      await edit(connection("a", "z"));
      // The edit binds the version again by itself, and makes no other copy.
      expect(
         await pollUntil(() => {
            const now = recordNow().current.binding;
            return now !== binding && now.isSettled === true;
         }, 30_000),
      ).toBe(true);
      expect(copy()).toBe(before);
      const bound = await put(both());
      expect(bound).not.toBe(before);
      expect(await put(both())).toBe(bound);
      expect([await total("one"), await total("two")]).toEqual([42, 42]);
   }, 60_000);

   it("once cleared", async () => {
      const cleared = await versions().setManifest(PKG, V, null);
      expect(await total("one")).toBe(1);
      expect(await put(both())).not.toBe(cleared);
      expect(await total("one")).toBe(42);
   });
});

describe("a manifest with an entry that is left out", () => {
   const unplanned = "f".repeat(64);
   it.each([
      [
         "the version does not plan",
         (): Entries => ({
            ...both(),
            [unplanned]: entry("one", { sourceEntityId: unplanned }),
         }),
         42,
      ],
      [
         "its dialect cannot quote",
         () => both({ physicalTableName: '"one_host' }),
         1,
      ],
      ["names no table", () => both({ physicalTableName: undefined }), 1],
      [
         "was built for another definition",
         () => both({ builtAddress: unplanned }),
         1,
      ],
      [
         "was built on another connection",
         () => both({ connectionName: "elsewhere" }),
         1,
      ],
      [
         "is in a destination and no extract",
         () => both({ storageDestinationName: "lake" }),
         1,
      ],
      [
         "says nothing of its columns",
         () => both({ nativeSchema: undefined, contract: undefined }),
         1,
      ],
   ] as const)(
      "as what %s, is bound in full each time",
      async (_what, entries, one) => {
         const bound = await put(entries());
         expect([await total("one"), await total("two")]).toEqual([one, 42]);
         expect(await put(entries())).not.toBe(bound);
         expect([await total("one"), await total("two")]).toEqual([one, 42]);
         // Until it is right.
         const right = await put(both());
         expect(await total("one")).toBe(42);
         expect(await put(both())).toBe(right);
      },
   );
});

it("says nothing of another version of the package", async () => {
   const V2 = "1.1.0";
   const source = path.join(storage.root, "sources-2");
   writePackageFiles(
      source,
      { "m.malloy": `${MODEL}\nsource: three is base` },
      { manifest: { name: PKG, version: V2 } },
   );
   const first = copy();
   await versions().publish(
      PKG,
      async (staging) => fs.promises.cp(source, staging, { recursive: true }),
      { sourceLocation: source, promotion: "on-publish" },
   );
   // The one that was there keeps its bind, and the new one has its first, of the
   // same file, in full.
   expect(await put(both())).toBe(first);
   const before = versions().cache.peek(PKG, V2);
   const second = await versions().setManifest(PKG, V2, manifest);
   expect(second).not.toBe(before);
   expect(await versions().setManifest(PKG, V2, manifest)).toBe(second);

   // Another entry, named for the second alone, is the second's alone.
   await put(both());
   const other = path.join(storage.root, "second.json");
   fs.writeFileSync(
      other,
      JSON.stringify({
         strict: false,
         entries: { [addresses.two]: entry("two") },
      }),
   );
   const changed = await versions().setManifest(PKG, V2, other);
   expect(changed).not.toBe(second);
   expect(await put(both())).toBe(first);
   expect(await total("one")).toBe(42);
}, 60_000);

it("answers as a full bind does after an edit of the connection", async () => {
   // To another database: no stored table of the one before is read.
   await edit(connection("b"));
   await put(both());
   expect([await total("one"), await total("two")]).toEqual([1, 1]);
   // And back, with the host's PUT right behind it.
   await edit(connection("a"));
   await put(both());
   expect([await total("one"), await total("two")]).toEqual([42, 42]);
   // A new secret moves no address. What it unbinds is bound again by then.
   await edit(connection("a", "z"));
   await put(both());
   expect([await total("one"), await total("two")]).toEqual([42, 42]);
}, 60_000);

it("refuses a manifest that cannot be read, and serves on", async () => {
   const before = copy();
   fs.rmSync(manifest);
   const refused = versions().setManifest(PKG, V, manifest);
   await expect(refused).rejects.toBeInstanceOf(ManifestBindFailedError);
   expect(copy()).toBe(before);
   expect(await total("one")).toBe(42);
   expect(await put(both())).toBe(before);
});
