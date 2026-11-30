// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The text half of a chained `storage=` build (chain_build_files.ts): the
 * files a downstream's build compiles from, each with only the declarations
 * on the downstream's path kept, and the persistence flag its entry file
 * needs. Over models compiled from files, as the served copy reads them.
 */

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { DuckDBConnection } from "@malloydata/db-duckdb";
import { FixedConnectionMap, Runtime } from "@malloydata/malloy";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { pathToFileURL } from "url";
import { compiledImports, compiledTextReader } from "../../../utils";
import { testSourceID } from "../../../test_helpers/test_file_url";
import { authorModelLiftContext } from "./author_model";
import {
   chainBuildFileSet,
   rollupBuildFileSet,
   withPersistenceFlag,
} from "./chain_build_files";

const FILES: Record<string, string> = {
   "a.malloy": `source: raw is duckdb.sql("""select 1 as id, 'x' as cat""")
source: a is raw -> { select: id, cat }
source: unrelated is raw extend { dimension: z is 1 }
`,
   "m.malloy": `import "a.malloy"
source: b is a extend { dimension: k is cat }
source: other is raw extend { dimension: o is 2 }
source: named is b extend {}
`,
};

const duckdb = new DuckDBConnection("duckdb", ":memory:");
let dir: string;
let lift: ReturnType<typeof authorModelLiftContext>;
let importsOf: (url: string) => string[];
let url: (file: string) => string;

beforeAll(async () => {
   dir = fs.realpathSync(
      fs.mkdtempSync(path.join(os.tmpdir(), "chain-files-")),
   );
   for (const [name, text] of Object.entries(FILES)) {
      fs.writeFileSync(path.join(dir, name), text);
   }
   url = (file) => pathToFileURL(path.join(dir, file)).href;
   const runtime = new Runtime({
      urlReader: { readURL: async (u: URL) => fs.readFileSync(u, "utf8") },
      connections: new FixedConnectionMap(
         new Map([["duckdb", duckdb]]),
         "duckdb",
      ),
   });
   const model = await runtime.loadModel(new URL(url("m.malloy"))).getModel();
   const modelDef = model._modelDef;
   lift = authorModelLiftContext(modelDef, compiledTextReader(modelDef));
   importsOf = compiledImports(modelDef);
});

afterAll(async () => {
   await duckdb.close();
   fs.rmSync(dir, { recursive: true, force: true });
});

const idOf = (name: string) =>
   String((lift.contents[name] as { sourceID?: unknown }).sourceID);
const rerootOf = (name: string) => ({
   sourceID: idOf(name),
   url: lift.contents[name]?.location?.url,
   range: lift.contents[name]?.location?.range,
});
/** The names a kept file still declares. */
const declared = (text: string | undefined) =>
   [...(text ?? "").matchAll(/source:\s*(\w+)/g)].map((m) => m[1]);

describe("chainBuildFileSet", () => {
   it("keeps the downstream and its re-rooted upstream, across an import, and blanks the rest", () => {
      const set = chainBuildFileSet({
         lift,
         downstreamSourceID: idOf("b"),
         bindings: [],
         reroots: [rerootOf("a")],
         importsOf,
      });
      if ("declined" in set) throw new Error(set.declined);
      expect(set.entry).toBe(url("m.malloy"));
      expect(set.downstreamName).toBe("b");
      expect([...set.files.keys()].sort()).toEqual(
         [url("a.malloy"), url("m.malloy")].sort(),
      );
      expect(declared(set.files.get(url("m.malloy")))).toEqual(["b"]);
      expect(declared(set.files.get(url("a.malloy")))).toEqual(["a"]);
      // Blanked in place: every line keeps its number.
      expect(set.files.get(url("m.malloy"))!.split("\n").length).toBe(
         FILES["m.malloy"].split("\n").length,
      );
   });

   it("keeps a source in between the downstream and the upstream", () => {
      const set = chainBuildFileSet({
         lift,
         downstreamSourceID: idOf("named"),
         bindings: [],
         reroots: [rerootOf("a")],
         importsOf,
      });
      if ("declined" in set) throw new Error(set.declined);
      expect(declared(set.files.get(url("m.malloy")))).toEqual(["b", "named"]);
   });

   it("keeps a declaration it is asked to keep as written", () => {
      const set = chainBuildFileSet({
         lift,
         downstreamSourceID: idOf("b"),
         keepAlso: ["other"],
         bindings: [],
         reroots: [rerootOf("a")],
         importsOf,
      });
      if ("declined" in set) throw new Error(set.declined);
      expect(declared(set.files.get(url("m.malloy")))).toEqual(["b", "other"]);
   });

   it("declines a downstream that reads past every re-rooted upstream", () => {
      const set = chainBuildFileSet({
         lift,
         downstreamSourceID: idOf("b"),
         bindings: [],
         reroots: [],
         importsOf,
      });
      expect(set).toEqual({
         declined: expect.stringContaining(
            "which no re-rooted upstream stands in for",
         ),
      });
   });

   it("treats an upstream bound by name as stored, without re-rooting it", () => {
      const set = chainBuildFileSet({
         lift,
         downstreamSourceID: idOf("b"),
         bindings: [{ sourceName: "a" }],
         reroots: [],
         importsOf,
      });
      if ("declined" in set) throw new Error(set.declined);
      expect(declared(set.files.get(url("m.malloy")))).toEqual(["b"]);
   });

   it("declines when the downstream, or a declaration to keep, cannot be found", () => {
      expect(
         chainBuildFileSet({
            lift,
            downstreamSourceID: testSourceID("nowhere", "x.malloy"),
            bindings: [],
            reroots: [rerootOf("a")],
            importsOf,
         }),
      ).toEqual({
         declined: "the downstream's declaration could not be found",
      });
      expect(
         chainBuildFileSet({
            lift,
            downstreamSourceID: idOf("b"),
            keepAlso: ["missing"],
            bindings: [],
            reroots: [rerootOf("a")],
            importsOf,
         }),
      ).toEqual({ declined: "'missing''s declaration could not be found" });
   });
});

describe("rollupBuildFileSet", () => {
   it("keeps only the base's declaration, in its file and every file it reaches", () => {
      const set = rollupBuildFileSet({
         lift,
         baseSourceID: idOf("a"),
         reroot: rerootOf("a"),
         importsOf,
      });
      if ("declined" in set) throw new Error(set.declined);
      expect([...set.files.keys()]).toEqual([url("a.malloy")]);
      expect(declared(set.files.get(url("a.malloy")))).toEqual(["a"]);
   });

   it("declines a base it cannot find", () => {
      expect(
         rollupBuildFileSet({
            lift,
            baseSourceID: testSourceID("nowhere", "x.malloy"),
            reroot: rerootOf("a"),
            importsOf,
         }),
      ).toEqual({ declined: "the base's declaration could not be found" });
   });
});

describe("withPersistenceFlag", () => {
   it("prepends the flag to the entry file and shifts its spans past it, and only its", () => {
      const files = new Map([
         ["e", "source: x is y\n"],
         ["o", "source: z is w\n"],
      ]);
      const spans = [
         { url: "e", start: 8, end: 9 },
         { url: "o", start: 8, end: 9 },
      ];
      withPersistenceFlag(files, "e", spans);
      const flag = "##! experimental.persistence\n";
      expect(files.get("e")).toBe(`${flag}source: x is y\n`);
      expect(files.get("o")).toBe("source: z is w\n");
      expect(spans).toEqual([
         { url: "e", start: 8 + flag.length, end: 9 + flag.length },
         { url: "o", start: 8, end: 9 },
      ]);
      expect(files.get("e")!.slice(spans[0].start, spans[0].end)).toBe("x");
   });

   it("leaves an entry that already sets the flag, in any experimental list", () => {
      const text = "##! experimental { givens persistence }\nsource: x is y\n";
      const files = new Map([["e", text]]);
      const spans = [{ url: "e", start: 3, end: 4 }];
      withPersistenceFlag(files, "e", spans);
      expect(files.get("e")).toBe(text);
      expect(spans[0]).toEqual({ url: "e", start: 3, end: 4 });
   });
});
