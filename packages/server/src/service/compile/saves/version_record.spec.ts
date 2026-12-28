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
import { packageFromFolder } from "../../../test_helpers/package_from_folder";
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
} as unknown as VersionFile;
const COMPILED = { key: key("a"), version: VERSION };
const never = async () => {
   throw new Error("nothing is made here");
};

const bound = (tables: Record<string, object>) => ({ tables });

describe("the record of a version", () => {
   it("says what there is of each file", () => {
      const record = new VersionRecord();
      expect(record.current.file("a.malloy", never)).toBeUndefined();
      record.compile(COMPILED);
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
         inputs: [TABLE],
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
      const record = new VersionRecord();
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
      const record = new VersionRecord();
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

   it("has one revision for equal content and tables, over a restart too", () => {
      const revision = (
         compiled: typeof COMPILED | undefined,
         binding = bound({}),
      ) => {
         const record = new VersionRecord();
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
      // How a database compares strings is not what is served.
      const strings = { questions: [], answers: new Map() };
      expect(revision(COMPILED, { ...bound({}), strings } as never)).toBe(
         all[0],
      );
   });

   it("lists a report that does not compile, with its layout", () => {
      const record = new VersionRecord();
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
      const record = new VersionRecord();
      record.compile(COMPILED);
      const before = record.current;
      record.bind(bound({ id: {} }));
      expect(before.binding.tables).toEqual({});
      expect(record.current.binding.tables).toEqual({ id: {} });
   });

   it("tells a query that runs when its tables are bound no more, and only that one", () => {
      const record = new VersionRecord();
      record.compile(COMPILED);
      const binds = () =>
         record.bind({
            tables: { a: {} },
            bound: { snapshot: { entries: {} } } as never,
         });
      const isLost = ({ binding }: typeof record.current) =>
         binding.bound!.snapshot.lost!("a");
      binds();
      const before = record.current;
      expect(isLost(before)).toBe(false);

      // A later bind takes nothing from it.
      binds();
      expect(isLost(before)).toBe(false);

      record.unbind();
      expect(isLost(before)).toBe(true);
      expect(isLost(record.current)).toBe(true);
      expect(record.current.binding.tables).toEqual({});

      binds();
      expect(isLost(record.current)).toBe(false);
      expect(isLost(before)).toBe(true);
   });

   it("relies on no key check of a table that is about to be written, whichever bind lands", async () => {
      const passed = (name: string) => {
         const keyUniqueness = { unique: true, parentKeys: { [name]: true } };
         const entries = { one: { keyUniqueness }, two: { keyUniqueness } };
         const of = (virtualHandle: string) => ({
            virtualHandle,
            primaryKeys: { [name]: true, repeated: false },
         });
         const bindings = [of("one"), of("two")];
         return {
            tables: {},
            // Counts through an inlined join are compiled on the check.
            written: [
               ...bindings.map((binding) => ({
                  kind: "form",
                  key: binding.virtualHandle,
                  bindings: [binding],
               })),
               { kind: "rollup", key: "small" },
            ],
            bound: {
               admitted: entries,
               snapshot: { entries, bindings, handles: new Map() },
            },
         } as never;
      };
      const record = new VersionRecord();
      const checks = () => {
         const { bound, written } = record.current.binding;
         const { entries, bindings } = bound!.snapshot;
         return {
            entries: Object.values(entries).map((e) => e.keyUniqueness?.unique),
            bindings: bindings.map((b) => Object.keys(b.primaryKeys!)),
            written: written!.map(({ key }) => key),
         };
      };
      record.compile(COMPILED);
      record.bind(passed("a"));
      const before = record.beginBind();
      record.forgetPassedKeys(new Set(["one"]));
      const forgotten = (name: string) => ({
         entries: [undefined, true],
         bindings: [["repeated"], [name, "repeated"]],
         written: ["two", "small"],
      });
      expect(checks()).toEqual(forgotten("a"));
      const after = record.beginBind();
      await before(async () => record.bind(passed("b")));
      expect(checks()).toEqual(forgotten("b"));
      await after(async () => record.bind(passed("c")));
      expect(checks().entries).toEqual([true, true]);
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
      const paths = Object.keys(texts).filter((file) =>
         /\.malloy(nb)?$/.test(file),
      );
      const surface = {
         mode: "declared" as const,
         explores: new Set(["index.malloy"]),
         indexModel: true,
      };
      // What the loaded models themselves say that they define, and where.
      const served = publishedSurface(
         paths.map((file) => {
            const model = pkg.getModel(file)!;
            const defined = (entries: readonly { name?: string }[] = []) =>
               entries.map(({ name }) => ({
                  name: name!,
                  identity: model.definitionIdentity(name!),
               }));
            return {
               path: file,
               exports: () => ({
                  sources: defined(model.getSources()),
                  queries: defined(model.getQueries()),
               }),
               report: file.endsWith(".malloy")
                  ? pkg["reports"].get(file)
                  : undefined,
            };
         }),
         surface,
      );
      const made = await savesOf(dir, paths, duckdb);
      const record = new VersionRecord();
      record.compile({
         key: key("a"),
         version: { ...VERSION, files: made as VersionFile["files"] },
      });
      const { boundaries, sourceAddresses } = publishedSurface(
         record.current.surfaceFiles(),
         surface,
      );
      // The report's text is with its model, which the query has at hand.
      const withoutText = [...served.boundaries].map(
         ([name, boundary]) =>
            [name, { ...boundary, derivationText: undefined }] as const,
      );
      expect(boundaries).toEqual(new Map(withoutText));
      expect(sourceAddresses).toEqual(served.sourceAddresses);
      expect(pkg["servedSourceAddresses"]).toEqual(served.sourceAddresses);
      expect(sourceAddresses.size).toBeGreaterThan(0);
      expect([...boundaries.values()].some(({ layout }) => layout)).toBe(true);
      expect(boundaries.get("index.malloy")!.layout).toBeUndefined();
   }, 60_000);
});
