// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * @fileoverview Tests for field_helpers entity classification.
 */

import { describe, spyOn, test } from "bun:test";
import assert from "node:assert";
import * as path from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";
import type { Explore, Field } from "@malloydata/malloy";
import * as lexerCore from "../core/malloy_lexer_core";
import { Runtime, InMemoryURLReader } from "@malloydata/malloy";
import { DuckDBConnection } from "@malloydata/db-duckdb";
import { AccessModifierEnum, EntityTypeEnum } from "./internal_types";
import {
   getAccessModifier,
   getDescriptionFromTags,
   getDirectTaglines,
   getEntityFromMalloyField,
   inferType,
   isFilePath,
   parseDocAnnotation,
} from "./field_helpers";
import { withModelTextCache } from "./model_text";

describe("inferType (compile-backed)", () => {
   const MODEL = `source: s is duckdb.sql("select 1 as x, 2 as z, 3 as w") extend {
  rename: y is x
  dimension: d is z + 1
  dimension: \`Major Recall\` is w > 100000
  dimension: e is '\u{1F600}\u{1F600}\u{1F600}\u{1F600}\u{1F600}\u{1F600}'; dimension: ff is 1
  dimension: alias_w is w
  measure: c is count()
}
source: q is s -> { group_by: y, g is z + 1 }
`;

   async function kinds(source: string): Promise<Record<string, string>> {
      const url = "file:///internal.malloy";
      const conn = new DuckDBConnection("duckdb", ":memory:");
      try {
         const runtime = new Runtime({
            urlReader: new InMemoryURLReader(new Map([[url, MODEL]])),
            connection: conn,
         });
         const model = await runtime.getModel(new URL(url));
         const out: Record<string, string> = {};
         for (const field of model.getExploreByName(source).allFields) {
            out[field.name] = inferType(field);
         }
         return out;
      } finally {
         await conn.close();
      }
   }

   test("a raw column and a renamed column are columns", async () => {
      const s = await kinds("s");
      assert.strictEqual(s.z, EntityTypeEnum.Column);
      assert.strictEqual(s.y, EntityTypeEnum.Column);
   });

   test("a defined dimension is a dimension, however it is spelled or placed", async () => {
      const s = await kinds("s");
      assert.strictEqual(s.d, EntityTypeEnum.Dimension);
      assert.strictEqual(s["Major Recall"], EntityTypeEnum.Dimension);
      assert.strictEqual(s.alias_w, EntityTypeEnum.Dimension);
      // After characters outside the Basic Multilingual Plane on its line.
      assert.strictEqual(s.ff, EntityTypeEnum.Dimension);
      assert.strictEqual(s.c, EntityTypeEnum.Measure);
   });

   test("a query's output fields are its columns", async () => {
      const q = await kinds("q");
      assert.strictEqual(q.y, EntityTypeEnum.Column);
      assert.strictEqual(q.g, EntityTypeEnum.Column);
   });
});

// Minimal Field stand-ins exercising the three Malloy subclasses:
//   - AtomicField  carries the modifier on `fieldTypeDef`
//   - QueryField   (view / turtle) carries it on `turtleDef`
//   - ExploreField (join) carries it on `_structDef` (inherited from Explore)
const atomicField = (accessModifier?: string): Field =>
   ({
      fieldTypeDef: accessModifier === undefined ? {} : { accessModifier },
   }) as unknown as Field;

const queryField = (accessModifier?: string): Field =>
   ({
      turtleDef: accessModifier === undefined ? {} : { accessModifier },
   }) as unknown as Field;

const exploreField = (accessModifier?: string): Field =>
   ({
      _structDef: accessModifier === undefined ? {} : { accessModifier },
   }) as unknown as Field;

describe("getAccessModifier", () => {
   test("atomic field with no modifier is Public", () => {
      assert.strictEqual(
         getAccessModifier(atomicField()),
         AccessModifierEnum.Public,
      );
   });

   test("atomic field marked public is Public", () => {
      assert.strictEqual(
         getAccessModifier(atomicField("public")),
         AccessModifierEnum.Public,
      );
   });

   test("atomic field marked private is Private", () => {
      assert.strictEqual(
         getAccessModifier(atomicField("private")),
         AccessModifierEnum.Private,
      );
   });

   test("atomic field marked internal is Internal", () => {
      assert.strictEqual(
         getAccessModifier(atomicField("internal")),
         AccessModifierEnum.Internal,
      );
   });

   test("query (view) field with no modifier is Public", () => {
      assert.strictEqual(
         getAccessModifier(queryField()),
         AccessModifierEnum.Public,
      );
   });

   // Guards that view access modifiers are actually read (not defaulted
   // to Public), so private/internal views don't leak into summaries or
   // the entity index.
   test("query (view) field marked private is Private", () => {
      assert.strictEqual(
         getAccessModifier(queryField("private")),
         AccessModifierEnum.Private,
      );
   });

   test("query (view) field marked internal is Internal", () => {
      assert.strictEqual(
         getAccessModifier(queryField("internal")),
         AccessModifierEnum.Internal,
      );
   });

   test("explore (join) field with no modifier is Public", () => {
      assert.strictEqual(
         getAccessModifier(exploreField()),
         AccessModifierEnum.Public,
      );
   });

   // Guards that join access modifiers are actually read; for
   // inline-defined joins a missed modifier would leak the entire
   // nested source.
   test("explore (join) field marked private is Private", () => {
      assert.strictEqual(
         getAccessModifier(exploreField("private")),
         AccessModifierEnum.Private,
      );
   });

   test("explore (join) field marked internal is Internal", () => {
      assert.strictEqual(
         getAccessModifier(exploreField("internal")),
         AccessModifierEnum.Internal,
      );
   });

   test("unknown modifier value falls back to Public", () => {
      assert.strictEqual(
         getAccessModifier(atomicField("something-new")),
         AccessModifierEnum.Public,
      );
   });
});

describe("parseDocAnnotation", () => {
   test("does not read another route that starts like #(doc)", () => {
      assert.strictEqual(parseDocAnnotation("#(docs) Not a doc."), null);
   });

   test("line form #(doc) strips prefix", () => {
      assert.strictEqual(parseDocAnnotation("#(doc) A name."), "A name.");
   });

   test("line form tolerates a trailing newline", () => {
      assert.strictEqual(parseDocAnnotation("#(doc) A name.\n"), "A name.");
   });

   test("block form #|(doc) preserves internal newlines", () => {
      assert.strictEqual(
         parseDocAnnotation("#|(doc)\nFirst line.\nSecond line."),
         "First line.\nSecond line.",
      );
   });

   test("bare block prefix yields empty body", () => {
      assert.strictEqual(parseDocAnnotation("#|(doc)"), "");
   });

   test("text on the block prefix line is kept as the first body line", () => {
      assert.strictEqual(
         parseDocAnnotation("#|(doc) First line\nSecond line"),
         "First line\nSecond line",
      );
   });

   test("prefix-line-only block text works without following lines", () => {
      assert.strictEqual(parseDocAnnotation("#|(doc) Only line"), "Only line");
   });

   test("CRLF line endings are normalized to \\n", () => {
      assert.strictEqual(
         parseDocAnnotation("#|(doc)\r\nFirst.\r\nSecond."),
         "First.\nSecond.",
      );
   });

   test("non-doc annotations return null", () => {
      assert.strictEqual(parseDocAnnotation("#(filter) name=X"), null);
      assert.strictEqual(parseDocAnnotation("#(agent-hidden)"), null);
   });

   test("empty / undefined returns null", () => {
      assert.strictEqual(parseDocAnnotation(undefined), null);
      assert.strictEqual(parseDocAnnotation(""), null);
   });
});

describe("getDescriptionFromTags", () => {
   test("single doc tag, skipping non-doc tags", () => {
      assert.strictEqual(
         getDescriptionFromTags(["#(agent-hidden)", "#(doc) Real doc."]),
         "Real doc.",
      );
   });

   test("joins repeated legacy #(doc) lines with \\n (back-compat)", () => {
      assert.strictEqual(
         getDescriptionFromTags([
            "#(doc) Line one.",
            "#(doc) Line two.",
            "#(doc) Line three.",
         ]),
         "Line one.\nLine two.\nLine three.",
      );
   });

   test("ignores interleaved non-doc tags when joining", () => {
      assert.strictEqual(
         getDescriptionFromTags([
            "#(doc) Line one.",
            "# bar_chart",
            "#(doc) Line two.",
         ]),
         "Line one.\nLine two.",
      );
   });

   test("returns undefined when no doc tag present", () => {
      assert.strictEqual(getDescriptionFromTags(["#(filter) x"]), undefined);
   });
});

// Compile-backed: feed the block-annotation form through the REAL Malloy
// compiler (not a mocked tagline) and assert the multi-line body survives with
// its `\n` intact. This is the oracle the string-only mocks couldn't be.
describe("getDescriptionFromTags (compile-backed)", () => {
   async function describeField(model: string, fieldName: string) {
      const conn = new DuckDBConnection("duckdb");
      try {
         const runtime = new Runtime({
            urlReader: new InMemoryURLReader(new Map()),
            connection: conn,
         });
         await conn.runRawSQL(
            "CREATE OR REPLACE TABLE t AS SELECT 'a' as label",
         );
         const compiled = await runtime.getModel(model);
         const explore = compiled.getExploreByName("nums");
         const field = explore.allFields.find((f) => f.name === fieldName)!;
         return getDescriptionFromTags(field.getTaglines());
      } finally {
         await conn.close();
      }
   }

   test("block #|(doc) on a dimension yields a multi-line description", async () => {
      const model = `
source: nums is duckdb.table('t') extend {
  #|(doc)
  The customer's first name.
  Used as a join key.
  |#
  dimension: pub_label is label
}`;
      assert.strictEqual(
         await describeField(model, "pub_label"),
         "The customer's first name.\nUsed as a join key.",
      );
   });

   test("legacy single-line #(doc) still works", async () => {
      const model = `
source: nums is duckdb.table('t') extend {
  #(doc) Single line.
  dimension: pub_label is label
}`;
      assert.strictEqual(
         await describeField(model, "pub_label"),
         "Single line.",
      );
   });

   test("block #|(doc) with text on the prefix line keeps that first line", async () => {
      // The compiler emits `#|(doc) First line\nSecond line` as ONE tagline —
      // the prefix-line text is part of the body, not a stray remainder.
      const model = `
source: nums is duckdb.table('t') extend {
  #|(doc) First line
  Second line
  |#
  dimension: pub_label is label
}`;
      assert.strictEqual(
         await describeField(model, "pub_label"),
         "First line\nSecond line",
      );
   });

   test("legacy #(doc) repeated per line joins into a multi-line description", async () => {
      const model = `
source: nums is duckdb.table('t') extend {
  #(doc) Line one.
  #(doc) Line two.
  #(doc) Line three.
  dimension: pub_label is label
}`;
      assert.strictEqual(
         await describeField(model, "pub_label"),
         "Line one.\nLine two.\nLine three.",
      );
   });
});

// An absolute file URL on every platform: on Windows a drive-less file:///
// URL has no path, so the model-text cache, keyed by path, would miss it.
const ROOT = `${pathToFileURL(path.resolve("/")).href.replace(/\/?$/, "/")}`;

describe("getDirectTaglines (compile-backed)", () => {
   /** Each source's direct taglines, read as package load reads them: from `file:` models with their texts. */
   async function direct(
      model: string,
      others: Record<string, string> = {},
   ): Promise<Record<string, string[]>> {
      const files = { "main.malloy": model, ...others };
      const conn = new DuckDBConnection("duckdb");
      try {
         const runtime = new Runtime({
            urlReader: new InMemoryURLReader(
               new Map(
                  Object.entries(files).map(([name, text]) => [
                     `${ROOT}${name}`,
                     text,
                  ]),
               ),
            ),
            connection: conn,
         });
         const compiled = await runtime.getModel(new URL(`${ROOT}main.malloy`));
         const texts = new Map(
            Object.entries(files).map(([name, text]) => [
               fileURLToPath(`${ROOT}${name}`),
               text,
            ]),
         );
         // Each source, and each join in it as `source.join`.
         const explores = compiled.explores.flatMap((e) => [
            [e.name, e] as const,
            ...e.allFields
               .filter((f) => f.isExplore())
               .map((f) => [`${e.name}.${f.name}`, f as Explore] as const),
         ]);
         return withModelTextCache(
            () =>
               Object.fromEntries(
                  explores.map(([name, e]) => [
                     name,
                     getDirectTaglines(e).map((t) => t.trim()),
                  ]),
               ),
            texts,
         );
      } finally {
         await conn.close();
      }
   }

   test("keeps a source's own notes across a blank line or a comment", async () => {
      const notes = await direct(`
#(doc) Gap
#(agent-hidden)

source: gap is duckdb.sql("select 1 as a")

#(doc) Commented
// a note
source: commented is duckdb.sql("select 1 as a")

#(doc) smile 😀😀

SOURCE: shouted is duckdb.sql("select 1 as a")
`);
      assert.deepStrictEqual(notes.gap, ["#(doc) Gap", "#(agent-hidden)"]);
      assert.deepStrictEqual(notes.commented, ["#(doc) Commented"]);
      assert.deepStrictEqual(notes.shouted, ["#(doc) smile 😀😀"]);
   });

   test("keeps a note whose reported end is skewed by emoji earlier in the file", async () => {
      const notes = await direct(`
#(doc) ${"🚀".repeat(20)}
source: earlier is duckdb.sql("select 1 as a")

#(agent-hidden)
source: later is duckdb.sql("select 1 as a")

source: p is duckdb.sql("select 1 as a") extend {
  #(doc) J
  join_cross: j is earlier extend {}
}

source:
  #(agent-hidden)
  per_def is duckdb.sql("select 1 as a")
`);
      assert.deepStrictEqual(notes.later, ["#(agent-hidden)"]);
      assert.deepStrictEqual(notes["p.j"], ["#(doc) J"]);
      assert.deepStrictEqual(notes.per_def, ["#(agent-hidden)"]);
   });

   test("gives a note on a statement to definitions written without commas", async () => {
      const notes = await direct(`
source: base is duckdb.sql("select 1 as a")

#(agent-hidden)
source: c1 is base c2 is base extend {}

#(doc) Lines
source:
  l1 is base
  l2 is base extend {}
`);
      assert.deepStrictEqual(notes.c1, ["#(agent-hidden)"]);
      assert.deepStrictEqual(notes.c2, ["#(agent-hidden)"]);
      assert.deepStrictEqual(notes.l1, ["#(doc) Lines"]);
      assert.deepStrictEqual(notes.l2, ["#(doc) Lines"]);
   });

   test("keeps a join's own notes across a blank line, never its base's", async () => {
      const notes = await direct(`
#(authorize) false
source: base is duckdb.sql("select 1 as a")

source: parent is duckdb.sql("select 1 as a") extend {
  #(doc) Own join

  join_cross: own_join is base extend {}
  join_cross: bare_join is base extend {}
}
`);
      assert.deepStrictEqual(notes["parent.own_join"], ["#(doc) Own join"]);
      assert.deepStrictEqual(notes["parent.bare_join"], []);
   });

   test("reads a statement with space before its colon, or an access label in capitals", async () => {
      const notes = await direct(`
#(doc) Base
source: base is duckdb.sql("select 1 as a")

#(agent-hidden)
source : spaced is base extend {}

#(doc) Broken
source
:
  b1 is base
  b2 is base extend {}

source: parent is duckdb.sql("select 1 as a") extend {
  #(authorize) false
  PUBLIC join_cross: guarded is base extend {}
}
`);
      assert.deepStrictEqual(notes.spaced, ["#(agent-hidden)"]);
      assert.deepStrictEqual(notes.b1, ["#(doc) Broken"]);
      assert.deepStrictEqual(notes.b2, ["#(doc) Broken"]);
      assert.deepStrictEqual(notes["parent.guarded"], ["#(authorize) false"]);
   });

   test("never takes a base's notes, declared above it or right above it", async () => {
      const notes = await direct(`
#(doc) Base
#(agent-hidden)
source: base is duckdb.sql("select 1 as a")

source: below is base extend {}
source: right_below is base extend {}
`);
      assert.deepStrictEqual(notes.base, ["#(doc) Base", "#(agent-hidden)"]);
      assert.deepStrictEqual(notes.below, []);
      assert.deepStrictEqual(notes.right_below, []);
   });

   test("never takes the notes of a base it reaches without extend, or that is written on its definition", async () => {
      const notes = await direct(`
#(agent-hidden)
source: base is duckdb.sql("select 1 as a")

source: plain is base

source:
  #(agent-hidden)
  per_def is duckdb.sql("select 1 as a"),
  per_def_child is per_def extend {}

source: per_def_next is per_def extend {}
`);
      assert.deepStrictEqual(notes.plain, []);
      assert.deepStrictEqual(notes.per_def, ["#(agent-hidden)"]);
      assert.deepStrictEqual(notes.per_def_child, []);
      assert.deepStrictEqual(notes.per_def_next, []);
   });

   test("never takes a base's notes when only the child is imported", async () => {
      const notes = await direct(`import { child } from "other.malloy"\n`, {
         "other.malloy": `#(agent-hidden)
#(doc) Base doc
source: base is duckdb.sql("select 1 as a")

source: child is base extend {}
`,
      });
      assert.deepStrictEqual(notes.child, []);
   });

   test("gives a note on a statement to every source it defines", async () => {
      const notes = await direct(`
source: base is duckdb.sql("select 1 as a")

#(doc) Shared
source: a1 is base, a2 is base
`);
      assert.deepStrictEqual(notes.a1, ["#(doc) Shared"]);
      assert.deepStrictEqual(notes.a2, ["#(doc) Shared"]);
   });

   test("gives a note on a multi-line statement to every source it defines, past a blank line", async () => {
      const notes = await direct(`
#(doc) Base
source: base is duckdb.sql("select 1 as a")

#(doc) Shared

source:
  m1 is base,
  #(doc) Second
  m2 is base extend { dimension: b is 1 },
  m3 is base extend {}
`);
      assert.deepStrictEqual(notes.m1, ["#(doc) Shared"]);
      assert.deepStrictEqual(notes.m2, ["#(doc) Shared", "#(doc) Second"]);
      assert.deepStrictEqual(notes.m3, ["#(doc) Shared"]);
   });

   test("lexes each file once, not once per source or note", async () => {
      const lex = spyOn(lexerCore, "lexAll");
      try {
         const children = Array.from(
            { length: 200 },
            (_, i) => `source: s${i} is base extend {}`,
         ).join("\n");
         const notes = await direct(`
#(doc) Base
#(agent-hidden)
source: base is duckdb.sql("select 1 as a")

${children}
`);
         assert.deepStrictEqual(notes.s199, []);
         assert.strictEqual(lex.mock.calls.length, 1);
      } finally {
         lex.mockRestore();
      }
   });
});

// A computed boolean dimension `d`, whose code is the whole of the
// `internal.malloy` text the caller passes.
const dimensionField = {
   name: "d",
   location: {
      url: "file:///internal.malloy",
      range: {
         start: { line: 0, character: 0 },
         end: { line: 0, character: 20 },
      },
   },
   isAtomicField: () => true,
   isExploreField: () => false,
   isCalculation: () => false,
   isIntrinsic: () => false,
   type: { toString: () => "boolean" },
   getTaglines: () => [],
   parentExplore: { getTaglines: () => [] },
} as unknown as Field;

describe("getEntityFromMalloyField table", () => {
   const tableOf = (tablePath: string, dialect: string) =>
      getEntityFromMalloyField(
         dimensionField,
         "s",
         "dimension: d is true",
         "conn",
         tablePath,
         null,
         null,
         dialect,
      ).table_info;

   test("a DuckDB file is reported whole", () => {
      assert.deepStrictEqual(tableOf("orders.csv", "duckdb"), {
         connection_name: "conn",
         catalog_name: null,
         schema_name: null,
         table_name: "orders.csv",
      });
   });

   test("a warehouse name splits, a BigQuery wildcard table included", () => {
      assert.deepStrictEqual(tableOf("proj.ds.events_*", "standardsql"), {
         connection_name: "conn",
         catalog_name: "proj",
         schema_name: "ds",
         table_name: "events_*",
      });
      assert.strictEqual(
         tableOf("warehouse.data.csv", "snowflake")?.table_name,
         "csv",
      );
   });
});

describe("isFilePath", () => {
   test("a file, URL or glob is a file; a dotted name is not", () => {
      for (const path of [
         "orders.csv",
         "data/orders.parquet",
         "s3://bucket/orders.json",
         "logs/*.jsonl",
      ]) {
         assert.strictEqual(isFilePath(path), true, path);
      }
      for (const path of ["orders", "sales.orders", "proj.sales.orders"]) {
         assert.strictEqual(isFilePath(path), false, path);
      }
   });
});
