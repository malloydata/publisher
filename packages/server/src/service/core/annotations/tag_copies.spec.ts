// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { SingleConnectionRuntime } from "@malloydata/malloy";
import { DuckDBConnection } from "@malloydata/db-duckdb";
import { parseAnnotation, type Tag } from "@malloydata/malloy-tag";
import { afterAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import { BadRequestError, ModelCompilationError } from "../../../errors";
import {
   deserializeError,
   serializeError,
} from "../../package/load/error_wire";
import { walkForLoadChecks } from "../../governance/load_walk";
import { parseBounded } from "./motly";
import {
   assertModelTagCopies,
   assertResultTagCopies,
   lastCopiedForTests,
   MAX_COPIED_NODES,
   MAX_COPIED_NODES_PER_RESULT,
   MAX_TAG_COPIES,
   TagCopiesError,
} from "./tag_copies";

/** Lines whose tag makes `copies` copies of `size` nodes each. */
function flat(size: number, copies: number): string[] {
   const values = Array.from({ length: size - 1 }, (_, i) => `k${i}`);
   return [
      `# base { ${values.join(" ")} }\n`,
      ...Array.from({ length: copies }, (_, i) => `# c${i} := $base\n`),
   ];
}

/** {@link flat}, with one copy more than a tag may hold. */
const PAST = flat(100, MAX_COPIED_NODES / 100 + 1);

/** Reads `lines`, for `toThrow`, which prints what its function returns. */
const reading = (lines: string[]) => () => void parseAnnotation(lines);

/** `lines` as the text of one line, without its marker. */
const joined = (lines: string[]) =>
   lines.map((line) => line.slice(2, -1)).join(" ");

/** `tag` as plain data, for comparing. */
function plain(tag: Tag): unknown {
   return {
      eq: Array.isArray(tag.eq) ? tag.eq.map(plain) : tag.eq,
      properties: Object.fromEntries(
         Object.entries(tag.properties ?? {}).map(([k, v]) => [k, plain(v)]),
      ),
   };
}

describe("a tag's copies", () => {
   it("read as written within the bound", () => {
      const { tag, log } = parseAnnotation([
         "# base { color=red sizes=[1, 2] }\n",
         "# a := $base { color=blue }\n",
         "# b := $base\n",
         "# later := $after.inner\n",
         "# after { inner { deep=yes } }\n",
         "# list=[{ one { x=1 } two := $one }]\n",
         "# link=$base missing := $nowhere\n",
      ]);
      expect(log).toEqual([]);
      expect(tag.text("a", "color")).toBe("blue");
      expect(tag.has("a", "sizes")).toBe(false);
      expect(plain(tag.tag("b")!)).toEqual(plain(tag.tag("base")!));
      expect(tag.text("later", "deep")).toBe("yes");
      expect(tag.array("list")![0].numeric("two", "x")).toBe(1);
      expect(tag.has("missing")).toBe(false);
   });

   it("are read up to the bound, and refused one past it", () => {
      const size = 100;
      const most = MAX_COPIED_NODES / size;
      const { tag } = parseAnnotation(flat(size, most));
      expect(tag.has(`c${most - 1}`, "k0")).toBe(true);
      expect(reading(flat(size, most + 1))).toThrow(TagCopiesError);
   });

   it("are bounded in number too", () => {
      const missing = (n: number) =>
         Array.from({ length: n }, (_, i) => `# c${i} := $none\n`);
      expect(reading(missing(MAX_TAG_COPIES))).not.toThrow();
      expect(reading(missing(MAX_TAG_COPIES + 1))).toThrow(TagCopiesError);
   });

   const copies = PAST.length - 1;
   const forms: Record<string, string[]> = {
      "by a relative reference": PAST.map((line, i) =>
         i === 0 ? line : `# in${i} { c := $^.base }\n`,
      ),
      "on one line": [`# ${joined(PAST)}\n`],
      "written before what they copy": [...PAST].reverse(),
      "in an array's element": [`# a=[{ ${joined(PAST)} }]\n`],
      "in nested arrays": [`# a=[[{ b=[{ ${joined(PAST)} }] }]]\n`],
      "through a link": [
         ...PAST.slice(0, 1),
         "# link=$base\n",
         ...Array.from({ length: copies }, (_, i) => `# c${i} := $link\n`),
      ],
      "of a tag that holds copies": [
         ...flat(100, 1),
         "# five { a := $base b := $base c := $base d := $base e := $base }\n",
         "# more { a := $five b := $five c := $five }\n",
      ],
      "into the tag they copy": [
         ...PAST.slice(0, 1),
         ...Array.from({ length: 5 }, (_, i) => `# base.c${i} := $base\n`),
      ],
   };
   for (const [form, lines] of Object.entries(forms)) {
      it(`are counted ${form}`, () => {
         expect(reading(lines)).toThrow(TagCopiesError);
      });
   }

   /**
    * Elements that hold a value and `props` copies of themselves, nested
    * `levels` deep around `value`.
    */
   const nested = (
      levels: number,
      props: number,
      value: string,
      copy = true,
   ) => {
      const p = Array.from({ length: props }, (_, i) =>
         copy ? `p${i} { a := $^ }` : `p${i}`,
      ).join(" ");
      let text = value;
      for (let i = 0; i < levels; i++) text = `[${text} { ${p} }]`;
      return [`# x=${text}\n`];
   };
   const wide = `[${Array.from({ length: 60 }, (_, i) => i).join(", ")}]`;
   for (const [levels, props, value] of [
      [1, 6, wide],
      [2, 7, "1"],
      [3, 5, "1"],
   ] as const) {
      it(`are counted with the value of an element, ${levels} deep`, () => {
         expect(reading(nested(levels, props, value))).toThrow(TagCopiesError);
      });
   }

   it("are counted as many as the parser makes", () => {
      const size = (tag: Tag): number =>
         1 +
         [
            ...(Array.isArray(tag.eq) ? tag.eq : []),
            ...Object.values(tag.properties ?? {}),
         ].reduce((sum: number, inner) => sum + size(inner as Tag), 0);
      const pairs = [
         ["# a { x y }\n# b { c := $^.a }\n# d := $b\n", "# a { x y }\n# b\n"],
         ["# l=[1, 2 { x }]\n# b := $l\n# c := $l[1]\n", "# l=[1, 2 { x }]\n"],
         ["# a { x y }\n# a := $nowhere\n", "# a { x y }\n"],
         ...(
            [
               [1, 3, wide],
               [1, 4, "1"],
               [2, 2, "1"],
               [2, 3, "[1, 2]"],
               [3, 2, "1"],
            ] as const
         ).map(([levels, props, value]) => [
            nested(levels, props, value)[0],
            nested(levels, props, value, false)[0],
         ]),
      ];
      const lines = (text: string) => text.match(/.*\n/g)!;
      for (const [text, without] of pairs) {
         const made = size(parseAnnotation(lines(text)).tag);
         const counted = lastCopiedForTests();
         expect([text, counted]).toEqual([
            text,
            made - size(parseAnnotation(lines(without)).tag),
         ]);
      }
   });

   it("and its references are bounded together", () => {
      const refer = (n: number) =>
         `# a ${Array.from({ length: n }, () => "b=$a").join(" ")}\n`;
      const past = [refer(1_600), refer(1_600)];
      expect(reading([refer(1_600)])).not.toThrow();
      expect(reading(past)).toThrow(TagCopiesError);
      expect(reading([...past, "# c := $a\n"])).toThrow(TagCopiesError);
      expect(reading([`# x=[1 { ${joined(past)} }]\n`])).toThrow(
         TagCopiesError,
      );
   });

   it("past the bound are a 400 that names the fix, and a message where a tag is read for its problems", () => {
      let thrown: unknown;
      try {
         parseAnnotation(PAST);
      } catch (error) {
         thrown = error;
      }
      expect(thrown).toBeInstanceOf(BadRequestError);
      expect((thrown as Error).message).toContain("Fix: ");
      const bounded = parseBounded(PAST);
      expect(bounded.messages).toEqual([(thrown as Error).message]);
      expect(bounded.tag === undefined).toBe(true);
   });

   it("are counted where Malloy reads a tag itself", async () => {
      const connection = new DuckDBConnection("duckdb");
      try {
         const model = await new SingleConnectionRuntime({ connection })
            .loadModel(
               `${PAST.join("").replaceAll("# ", "## ")}source: s is duckdb.sql('select 1 as a')\n`,
            )
            .getModel();
         expect(() => void model.modelAnnotations.parseAsTag()).toThrow(
            TagCopiesError,
         );
      } finally {
         await connection.close();
      }
   });
});

describe("a model's tags", () => {
   const connection = new DuckDBConnection("duckdb");
   afterAll(() => connection.close());
   const compile = async (text: string) => {
      const runtime = new SingleConnectionRuntime({ connection });
      const model = await runtime.loadModel(text).getModel();
      const { referring } = walkForLoadChecks(model._modelDef);
      return () => assertModelTagCopies(model.modelAnnotations, referring);
   };
   /** A model with `lines`, on `route`, where `place` says. */
   const modelWith = (place: string, lines: string[], route = "") => {
      const at = (here: string, mark = "#") =>
         here === place
            ? lines.join("").replaceAll("# ", `${mark}${route} `)
            : "";
      return `${at("model", "##")}
${at("source")}source: s is duckdb.sql('select 1 as a') extend {
  dimension:
    ${at("dimension")}    d is a
  view:
    ${at("view")}    v is { group_by:
      ${at("column")}      x is a }
}
${at("query")}query: q is s -> v
`;
   };

   for (const place of [
      "model",
      "source",
      "dimension",
      "view",
      "column",
      "query",
   ]) {
      it(`on a ${place} load within the bound and are a compilation error past it`, async () => {
         const within = await compile(modelWith(place, flat(10, 10)));
         expect(within).not.toThrow();
         const past = await compile(modelWith(place, PAST));
         expect(past).toThrow(ModelCompilationError);
      });
   }

   it("are counted with the lines they inherit", async () => {
      const lines = flat(100, MAX_COPIED_NODES / 100);
      const text = (last: string) =>
         `${lines.join("")}source: s is duckdb.sql('select 1 as a')\n${last}source: t is s extend {}\n`;
      const within = await compile(text(""));
      const past = await compile(text("# last := $base\n"));
      expect(within).not.toThrow();
      expect(past).toThrow(ModelCompilationError);
   });

   it("cross from a load worker as the model's compilation error", () => {
      expect(deserializeError(serializeError(new TagCopiesError()))).toEqual(
         expect.any(ModelCompilationError),
      );
   });
});

describe("a result's tags", () => {
   const notes = (lines: string[]) => lines.map((value) => ({ value }));
   const result = (...fields: unknown[]) => ({
      schema: { fields },
      connection_name: "c",
   });

   it("are counted wherever the schema holds them, and in each list of the result", () => {
      const inner = { name: "y", annotations: notes(PAST) };
      const outer = {
         name: "x",
         annotations: notes(["# a=1\n"]),
         type: { element_type: { fields: [inner] } },
      };
      expect(() => assertResultTagCopies(result(outer))).toThrow(
         TagCopiesError,
      );
      for (const key of [
         "annotations",
         "model_annotations",
         "source_annotations",
      ]) {
         expect(() =>
            assertResultTagCopies({
               ...result(),
               [key]: notes(PAST),
            }),
         ).toThrow(TagCopiesError);
      }
   });

   it("add up over the fields", () => {
      const each = MAX_COPIED_NODES / 2;
      const field = { name: "x", annotations: notes(flat(each / 10, 10)) };
      const most = MAX_COPIED_NODES_PER_RESULT / each;
      const fields = Array.from({ length: most }, () => field);
      expect(() => assertResultTagCopies(result(...fields))).not.toThrow();
      expect(() => assertResultTagCopies(result(...fields, field))).toThrow(
         TagCopiesError,
      );
   });

   it("add up their references over the fields", () => {
      const refer = `# a ${Array.from({ length: 1_000 }, () => "b=$a").join(" ")}\n`;
      const field = { name: "x", annotations: notes([refer]) };
      const fields = (n: number) => Array.from({ length: n }, () => field);
      expect(() => assertResultTagCopies(result(...fields(5)))).not.toThrow();
      expect(() => assertResultTagCopies(result(...fields(20)))).toThrow(
         TagCopiesError,
      );
   });

   it("leave data alone", () => {
      expect(() =>
         assertResultTagCopies({
            ...result(),
            data: { array_value: notes(PAST) },
         }),
      ).not.toThrow();
   });
});

it("the bound applies in every file that parses a tag or compiles Malloy", () => {
   const src = path.resolve(__dirname, "../../..");
   const reads =
      /new (Malloy\.)?(Single\w*)?Runtime\(|\bMalloy\.compile\(|^import \{[^}]*\b(parseAnnotation|parseTag|TagParser)\b[^}]*\} from "@malloydata\/malloy-tag"/m;
   const files = fs
      .readdirSync(src, { recursive: true, encoding: "utf8" })
      .map((file) => file.replaceAll("\\", "/"))
      .filter(
         (file) =>
            file.endsWith(".ts") &&
            !file.endsWith(".spec.ts") &&
            !file.startsWith("test_helpers/") &&
            !file.endsWith("/tag_copies.ts") &&
            reads.test(fs.readFileSync(path.join(src, file), "utf8")),
      );
   expect(files).toContain("service/package/load/package_load_worker.ts");
   expect(files).toContain("service/core/annotations/motly.ts");
   expect(
      files.filter(
         (file) =>
            !/^import "[./\w]*\/tag_copies";$/m.test(
               fs.readFileSync(path.join(src, file), "utf8"),
            ),
      ),
   ).toEqual([]);
});
