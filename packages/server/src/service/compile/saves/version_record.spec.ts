// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterAll, beforeAll, describe, expect, it, spyOn } from "bun:test";
import { DuckDBConnection } from "@malloydata/db-duckdb";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { ModelsInMemory } from "./models_in_memory";
import { SaveStore } from "./save_store";
import type { VersionFile } from "./version_file";
import { REPORT_SURFACE_FILES } from "../../entities/__fixtures__/report_surface_package";
import { ModelCache } from "../../model/model_cache";
import { publishedSurface } from "../../model/published_surface";
import { versionFact } from "../../model/version_facts";
import { packageFromFolder } from "../../package/load_package";
import type { Package } from "../../package/package";
import { savesOf } from "../../../test_helpers/models_from_saves";
import { VersionRecord } from "./version_record";

const key = (digit: string) => digit.repeat(64);
const folder = fs.mkdtempSync(path.join(os.tmpdir(), "version-record-"));
afterAll(() => fs.rmSync(folder, { recursive: true, force: true }));

const TABLE = {
   kind: "table",
   connection: "wh",
   dialect: "postgres",
   name: "t",
} as const;
const NO_EXPORTS = { sources: [], queries: [] };
const file = { authorSql: [], exports: NO_EXPORTS, state: "saved" } as const;
const VERSION = {
   contentHash: key("c"),
   compilerOutput: key("d"),
   files: [
      { ...file, path: "a.malloy", key: key("1") },
      {
         path: "b.malloy",
         key: key("2"),
         authorSql: [],
         state: "failed",
         failed: { message: "it does not compile", status: 424 },
      },
      {
         path: "c.malloy",
         key: key("3"),
         authorSql: [],
         state: "refused",
         inputs: [TABLE],
      },
   ],
   warnings: [],
} as unknown as VersionFile;
const COMPILED = { key: key("a"), version: VERSION };
const never = async () => {
   throw new Error("nothing is made here");
};

/** A binding of `tables`, with the answer `said` of the connection `wh` under `identity`. */
const bound = (
   tables: Record<string, object>,
   identity?: string,
   said?: string,
) => ({
   tables,
   identities: new Map(identity ? [["wh", identity]] : []),
   answers: new Map(said ? [[key("1"), new Map([["wh", said]])]] : []),
});

describe("the record of a version", () => {
   it("says what there is of each file", () => {
      const record = new VersionRecord<string>();
      expect(record.current.file("a.malloy", never)).toBeUndefined();
      record.compile({ ...COMPILED, whyUnread: ({ kind }) => `no ${kind}` });
      const { current } = record;
      expect(current.file("a.malloy", never)).toMatchObject({
         state: "saved",
         file: { key: key("1") },
      });
      expect(current.file("b.malloy", never)).toEqual({
         state: "failed",
         failed: { message: "it does not compile", status: 424 },
      });
      expect(current.file("c.malloy", never)).toEqual({
         state: "refused",
         inputs: [{ ...TABLE, why: "no table" }],
      });
      expect(current.file("d.malloy", never)).toBeUndefined();
   });

   it("has one compile for ten queries when the save cannot be written", async () => {
      const store = new SaveStore(path.join(folder, "full"));
      const full = new Error("the disk is full");
      const put = spyOn(store, "put").mockRejectedValue(full);
      const models = new ModelsInMemory(
         store,
         new ModelCache({ maxBytes: 1 << 30 }),
      );
      const record = new VersionRecord<string>();
      record.compile(COMPILED);
      const query = async () => {
         const found = record.current.file("a.malloy", async () => {
            await store.put(key("1"), {});
         });
         if (found?.state === "lost") throw found.error;
         if (found?.state !== "saved") throw new Error("it has a save");
         await models.use([found.file], () => {});
      };
      for (let i = 0; i < 10; i++) {
         await expect(query()).rejects.toThrow("could not be made");
         // A bind makes no room on the disk.
         if (i === 5) record.bind(bound({}));
      }
      expect(put).toHaveBeenCalledTimes(1);

      // A reload tries again.
      record.compile(COMPILED);
      await expect(query()).rejects.toThrow("could not be made");
      expect(put).toHaveBeenCalledTimes(2);
   });

   it("keeps what it worked out about a model that left memory, until a bind", async () => {
      const store = new SaveStore(path.join(folder, "facts"));
      await store.put(key("1"), { text: "" });
      // Under this limit a model leaves when its query ends.
      const models = new ModelsInMemory(store, new ModelCache({ maxBytes: 0 }));
      let made = 0;
      const record = new VersionRecord<string>();
      record.compile(COMPILED);
      const fact = versionFact<number>("a fact");
      const get = spyOn(store, "get");
      const query = async () => {
         const { current } = record;
         const found = current.file("a.malloy", never);
         if (found?.state !== "saved") throw new Error("it has a save");
         return models.use([found.file], () =>
            current.factsOf(found.file.key).getOrMake(fact, () => ++made),
         );
      };
      expect(await query()).toBe(1);
      expect(await query()).toBe(1);
      expect(get).toHaveBeenCalledTimes(2);

      record.bind(bound({}));
      expect(await query()).toBe(2);
   });

   it("keeps a database's answer only while the connection is the same", () => {
      const record = new VersionRecord<string>();
      record.compile(COMPILED);
      const answer = (identity: string) =>
         record.current.answer(key("1"), "wh", identity);
      record.bind(bound({}, "here", "first"));
      expect([answer("here"), answer("there")]).toEqual(["first", undefined]);

      // A bind that got no answer keeps the last; one that got one takes it.
      record.bind(bound({}, "here"));
      expect(answer("here")).toBe("first");
      record.bind(bound({}, "here", "second"));
      expect(answer("here")).toBe("second");

      // Another database under the same name was never asked.
      record.bind(bound({}, "there"));
      expect([answer("here"), answer("there")]).toEqual([undefined, undefined]);
      record.bind(bound({}, "there", "third"));
      record.bind(bound({}));
      record.bind(bound({}, "there"));
      expect(answer("there")).toBeUndefined();
   });

   it("has one revision for equal content and tables, over a restart too", () => {
      const revision = (
         compiled: typeof COMPILED | undefined,
         binding = bound({}),
      ) => {
         const record = new VersionRecord<string>();
         if (compiled) record.compile(compiled);
         record.bind(binding);
         return record.current.servedRevision;
      };
      expect(revision(undefined)).toBeUndefined();
      const all = [
         revision(COMPILED),
         revision({ ...COMPILED, key: key("b") }),
         revision(COMPILED, bound({ id: { tablePath: "one" } })),
         revision(COMPILED, bound({ id: { tablePath: "two" } })),
         revision(COMPILED, {
            ...bound({}),
            manifestDigest: key("e"),
         } as never),
      ];
      expect(new Set(all).size).toBe(all.length);
      // An answer of a database is not what is served.
      expect(revision(COMPILED, bound({}, "here", "said"))).toBe(all[0]);
   });

   it("lists a report that does not compile, with its layout", () => {
      const record = new VersionRecord<string>();
      const [saved, failed] = VERSION.files;
      const report = { layout: "grid" } as const;
      record.compile({
         ...COMPILED,
         version: { ...VERSION, files: [saved, { ...failed, report }] },
      });
      expect(record.current.surfaceFiles().map(({ report }) => report)).toEqual(
         [undefined, report],
      );
   });

   it("leaves a query with what it took, whole", () => {
      const record = new VersionRecord<string>();
      record.compile(COMPILED);
      const before = record.current;
      record.bind(bound({ id: {} }));
      expect(before.binding.tables).toEqual({});
      expect(record.current.binding.tables).toEqual({ id: {} });
   });
});

const TAGGED_INDEX = {
   ...REPORT_SURFACE_FILES,
   "index.malloy": `## artifact { layout="linear" tiles=["orders -> { aggregate: order_count }"] }
${REPORT_SURFACE_FILES["index.malloy"]}`,
};

describe.each([
   ["reports of every kind", REPORT_SURFACE_FILES],
   ["a tag in index.malloy", TAGGED_INDEX],
])("the names a caller may reach, with %s", (name, texts) => {
   const dir = path.join(folder, name.replaceAll(" ", "-"));
   const duckdb = new DuckDBConnection("duckdb", ":memory:");
   let pkg: Package;
   beforeAll(async () => {
      for (const [name, text] of Object.entries(texts)) {
         fs.mkdirSync(path.dirname(path.join(dir, name)), { recursive: true });
         fs.writeFileSync(path.join(dir, name), text);
      }
      fs.writeFileSync(path.join(dir, "publisher.json"), '{"name":"surface"}');
      pkg = await packageFromFolder({
         environmentName: "env",
         packageName: "surface",
         packagePath: dir,
         connections: new Map([["duckdb", duckdb]]),
      });
   }, 60_000);
   afterAll(() => duckdb.close());

   it("are those of the loaded models, from the version's file alone", async () => {
      const served = pkg["modelPolicy"]["boundaries"]!;
      const made = await savesOf(dir, [...served.keys()], duckdb);
      const record = new VersionRecord<string>();
      record.compile({
         key: key("a"),
         version: { ...VERSION, files: made as VersionFile["files"] },
      });
      const { boundaries, sourceAddresses } = publishedSurface(
         record.current.surfaceFiles(),
         {
            mode: "declared",
            explores: new Set(["index.malloy"]),
            indexModel: true,
         },
      );
      // The report's text is with its model, which the query has at hand.
      const withoutText = [...served].map(
         ([name, boundary]) =>
            [name, { ...boundary, derivationText: undefined }] as const,
      );
      expect(boundaries).toEqual(new Map(withoutText));
      expect(sourceAddresses).toEqual(pkg["servedSourceAddresses"]);
      expect(sourceAddresses.size).toBeGreaterThan(0);
      expect([...boundaries.values()].some(({ layout }) => layout)).toBe(true);
      expect(boundaries.get("index.malloy")!.layout).toBeUndefined();
   }, 60_000);
});
