// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import * as ts from "typescript";
import type { Binding } from "../materialization/domain/binding";
import {
   compiledModelKey,
   compiledVersionKey,
   compileInputsHash,
   servedRevisionKey,
   type AuthorModelInput,
   type CompileInput,
   type WrittenModelInput,
} from "./compiled_model_key";
import { sha256Hex } from "./digest";
import { testFileURL } from "../../test_helpers/test_file_url";

const HASH = sha256Hex("a");
const OTHER = sha256Hex("b");

const ID = { name: "id", type: "number", numberType: "bigint" };
const AMT = { name: "amt", type: "number", numberType: "float" };
const table: CompileInput = {
   kind: "table",
   connection: "wh",
   dialect: "postgres",
   name: "sales.orders",
   schema: { tablePath: "sales.orders", fields: [ID, AMT] },
};
const sql: CompileInput = {
   kind: "sql",
   connection: "wh",
   dialect: "postgres",
   sql: "SELECT 1 AS one",
   schema: { fields: [{ name: "one", type: "number" }] },
};
const author: AuthorModelInput = {
   kind: "author",
   path: "reports/orders.malloy",
   textHash: HASH,
   imports: [
      { path: "base.malloy", key: HASH },
      { path: "dates.malloy", key: OTHER },
   ],
   inputs: [table, sql],
   connections: ["duckdb", "wh"],
   styles: [
      { path: "a.styles.json", hash: HASH },
      { path: "b.styles.json", hash: OTHER },
   ],
   queriesLimited: false,
   compilerOutput: "one",
};
const binding: Binding = {
   kind: "persist",
   tier: "database",
   sourceName: "daily",
   sourceIDs: ["daily@orders.malloy"],
   connectionName: "wh",
   virtualHandle: HASH,
   tablePath: "daily__b7",
   schema: [{ name: "day", type: "date" }],
};
const written: WrittenModelInput = {
   kind: "form",
   baseKey: HASH,
   storedTables: [binding, { ...binding, sourceName: "weekly" }],
   block: 0,
   compilerOutput: "one",
};

/** For each field of T, values other than the one the spec starts from. */
type Changes<T> = { [K in keyof Required<T>]: unknown[] };

/** Every change moves the key, and no two changes meet in one. */
function expectEachMoves<T extends object>(
   start: T,
   changes: { [field: string]: unknown[] },
   keyOf: (input: T) => string,
): void {
   const keys = new Map([[keyOf(start), "no change"]]);
   for (const [field, values] of Object.entries(changes)) {
      expect(values.length).toBeGreaterThan(0);
      for (const [i, value] of values.entries()) {
         const change = `${field}, change ${i}`;
         const key = keyOf({ ...start, [field]: value });
         expect({ change, sameAs: keys.get(key) }).toEqual({
            change,
            sameAs: undefined,
         });
         keys.set(key, change);
      }
   }
}

const inputChanges = {
   kind: ["sql"],
   connection: ["other"],
   dialect: ["duckdb"],
   name: ["sales.orders2"],
   schema: [
      null,
      { ...table.schema, fields: [] },
      { ...table.schema, fields: [AMT, ID] },
      { ...table.schema, fields: [{ ...ID, type: "string" }, AMT] },
      { ...table.schema, fields: [{ ...ID, name: "key" }, AMT] },
      { ...table.schema, fields: [{ name: "id", type: "number" }, AMT] },
      // Another default project, and another description of the table.
      { ...table.schema, tablePath: "project.sales.orders" },
      { ...table.schema, annotations: { notes: [{ text: "Orders" }] } },
   ],
} satisfies Changes<Extract<CompileInput, { kind: "table" }>>;

describe("the key of a compiled model", () => {
   it("moves with each part of an author's text", () => {
      expectEachMoves(
         author,
         {
            path: ["orders.malloy"],
            textHash: [OTHER],
            imports: [
               [],
               [author.imports[0]],
               [author.imports[0], { path: "dates.malloy", key: HASH }],
               [author.imports[0], { path: "dates.malloy", key: null }],
               [author.imports[0], { path: "days.malloy", key: OTHER }],
            ],
            inputs: [[], [table], [sql], [table, { ...sql, sql: "SELECT 2" }]],
            connections: [[], ["duckdb"], ["duckdb", "wh2"]],
            dialects: [
               [{ name: "wh", dialect: "postgres" }],
               [{ name: "wh", dialect: "duckdb" }],
            ],
            styles: [
               [],
               [author.styles[0]],
               [author.styles[0], { path: "b.styles.json", hash: HASH }],
               [author.styles[0], { path: "b.styles.json", hash: null }],
               [author.styles[0], { path: "c.styles.json", hash: OTHER }],
            ],
            queriesLimited: [true],
            unboundExtract: [true],
            compilerOutput: ["other"],
         } satisfies Changes<Omit<AuthorModelInput, "kind">>,
         compiledModelKey,
      );
   });

   it("moves with each part of an input", () => {
      expectEachMoves(table, inputChanges, (input) =>
         compiledModelKey({ ...author, inputs: [input] }),
      );
   });

   it("stays where a schema holds the places that an earlier compile wrote into it", () => {
      const at = {
         url: testFileURL("m.malloy"),
         range: {
            start: { line: 1, character: 0 },
            end: { line: 1, character: 9 },
         },
      };
      const compiled: CompileInput = {
         ...table,
         schema: {
            ...table.schema,
            location: at,
            fields: [ID, AMT].map((field) => ({ ...field, location: at })),
         },
      };
      expect(compiledModelKey({ ...author, inputs: [compiled, sql] })).toBe(
         compiledModelKey(author),
      );
      expect(compileInputsHash([compiled, sql], [])).toBe(
         compileInputsHash([table, sql], []),
      );
   });

   it("is one key for a SQL text asked for as written, or as its connection names its tables", () => {
      const schema = {
         ...sql.schema,
         selectStr: "SELECT one FROM lake.main.t",
      };
      const written = { ...sql, sql: "SELECT one FROM t", schema };
      const inFull = { ...sql, sql: schema.selectStr, schema };
      const inputs = [table, written];
      const other = {
         ...written,
         schema: { ...schema, selectStr: "SELECT 2" },
      };
      for (const same of [
         [table, inFull],
         [inFull, table, written],
      ]) {
         expect(compiledModelKey({ ...author, inputs: same })).toBe(
            compiledModelKey({ ...author, inputs }),
         );
         expect(compileInputsHash(same, [])).toBe(
            compileInputsHash(inputs, []),
         );
      }
      expect(compiledModelKey({ ...author, inputs: [table, other] })).not.toBe(
         compiledModelKey({ ...author, inputs }),
      );
   });

   it("moves with each part of a text Publisher writes", () => {
      expectEachMoves(
         written,
         {
            kind: ["rollup", "view", "query"],
            baseKey: [OTHER],
            storedTables: [[], [binding]],
            block: [1],
            compilerOutput: ["other"],
         } satisfies Changes<WrittenModelInput>,
         compiledModelKey,
      );
   });

   it("is one key whatever order its sets are in", () => {
      expect(
         compiledModelKey({
            ...author,
            imports: [...author.imports].reverse(),
            inputs: [...author.inputs].reverse(),
            connections: [...author.connections].reverse(),
            styles: [...author.styles].reverse(),
         }),
      ).toBe(compiledModelKey(author));
      expect(
         compiledModelKey({
            ...written,
            storedTables: [...written.storedTables].reverse(),
         }),
      ).toBe(compiledModelKey(written));
   });

   it("holds a field nobody has sorted yet", () => {
      const unsorted = { addedLater: 1 };
      expect(compiledModelKey({ ...author, ...unsorted })).not.toBe(
         compiledModelKey(author),
      );
      expect(compiledModelKey({ ...written, ...unsorted })).not.toBe(
         compiledModelKey(written),
      );
      expect(
         compiledModelKey({
            ...written,
            storedTables: [{ ...binding, ...unsorted }],
         }),
      ).not.toBe(compiledModelKey({ ...written, storedTables: [binding] }));
   });
});

/**
 * Every field of a binding, with a value other than `binding`'s and whether a
 * compile reads it. A new field fails the first test below until it is sorted
 * here; one no compile reads is also listed in compiled_model_key.ts.
 */
const BINDING_FIELDS = {
   kind: ["materialize", "in the key"],
   asOfBuild: [true, "in the key"],
   tier: ["extract", "in the key"],
   sourceName: ["hourly", "in the key"],
   sourceIDs: [["other@orders.malloy"], "in the key"],
   primaryKeys: [{ daily: true }, "in the key"],
   primaryKeyColumns: [{ daily: "day" }, "in the key"],
   retypedColumns: [[{ name: "day", type: "TIMESTAMP" }], "in the key"],
   connectionName: ["other", "in the key"],
   virtualHandle: [OTHER, "in the key"],
   tablePath: ["daily__b8", "not in the key"],
   schema: [[{ name: "day", type: "timestamp" }], "in the key"],
   nativeSchema: [[{ name: "day", type: "DATE" }], "in the key"],
   freshAsOf: ["2026-01-01T00:00:00Z", "not in the key"],
   freshnessWindowSeconds: [60, "not in the key"],
   freshnessFallback: ["refuse", "not in the key"],
   freshnessMaxSeconds: [60, "not in the key"],
   storeFailureFallback: ["refuse", "not in the key"],
} satisfies Record<
   keyof Required<Binding>,
   [unknown, "in the key" | "not in the key"]
>;

describe("a stored table in the key", () => {
   it("has every field of a binding sorted", () => {
      const file = path.join(
         import.meta.dir,
         "../materialization/domain/binding.ts",
      );
      const declared = ts
         .createSourceFile(
            file,
            fs.readFileSync(file, "utf8"),
            ts.ScriptTarget.Latest,
            true,
         )
         .statements.filter(ts.isInterfaceDeclaration)
         .find((statement) => statement.name.text === "Binding");
      expect(declared?.heritageClauses).toBeUndefined();
      expect(declared!.members.map((m) => m.name!.getText()).sort()).toEqual(
         Object.keys(BINDING_FIELDS).sort(),
      );
   });

   it("moves the key with each field a compile reads, and no other", () => {
      const keyOf = (storedTable: object) =>
         compiledModelKey({ ...written, storedTables: [storedTable] });
      for (const [field, [value, sorted]] of Object.entries(BINDING_FIELDS)) {
         const moved = keyOf({ ...binding, [field]: value }) !== keyOf(binding);
         expect({ field, moved }).toEqual({
            field,
            moved: sorted === "in the key",
         });
      }
   });
});

describe("the keys of a version", () => {
   const version = {
      contentHash: HASH,
      inputsHash: OTHER,
      compilerOutput: "one",
   };

   it("moves with the content, the inputs and what the compiler makes of them", () => {
      expectEachMoves(
         version,
         {
            contentHash: [OTHER],
            inputsHash: [HASH],
            compilerOutput: ["other"],
         } satisfies Changes<typeof version>,
         compiledVersionKey,
      );
   });

   it("has an inputs hash that moves with each part of each input", () => {
      expectEachMoves(table, inputChanges, (input) =>
         compileInputsHash([sql, input], []),
      );
      expect(compileInputsHash([table], [])).not.toBe(
         compileInputsHash([table, sql], []),
      );
      expect(compileInputsHash([sql, table], [])).toBe(
         compileInputsHash([table, sql], []),
      );
      const one = { path: "a.malloy", hash: HASH };
      const two = { path: "b.malloy", hash: OTHER };
      const hashes = [[], [one], [{ ...one, hash: OTHER }], [one, two]].map(
         (rewritten) => compileInputsHash([table], rewritten),
      );
      expect(new Set(hashes).size).toBe(hashes.length);
      expect(compileInputsHash([table], [two, one])).toBe(hashes[3]);
   });

   it("has a served revision that moves with the version and what is bound", () => {
      const revisions = [
         servedRevisionKey(HASH, null),
         servedRevisionKey(OTHER, null),
         servedRevisionKey(HASH, { manifestDigest: HASH }),
         servedRevisionKey(HASH, { manifestDigest: OTHER }),
         servedRevisionKey(HASH, { binding: HASH }),
         servedRevisionKey(HASH, { binding: { daily: "daily__b7" } }),
         servedRevisionKey(HASH, { binding: { daily: "daily__b8" } }),
      ];
      expect(new Set(revisions).size).toBe(revisions.length);
   });
});

describe("the keys that name files on disk", () => {
   it("keep their values, or every save is made again", () => {
      expect({
         author: compiledModelKey(author),
         written: compiledModelKey(written),
         inputs: compileInputsHash([table, sql], []),
         version: compiledVersionKey({
            contentHash: HASH,
            inputsHash: OTHER,
            compilerOutput: "one",
         }),
         revision: servedRevisionKey(HASH, { manifestDigest: OTHER }),
      }).toEqual({
         author:
            "ef6a6a67ffdcd00b2e417fb60e1140be438742180a9882d592f896a092693c55",
         written:
            "b2a088530ec2194713ee36485ed1ea09a25784ce301a421fdc5bfaffe19dcb6c",
         inputs:
            "8470f9c7469000e3f4ddc3ddf745043c65f04638af28f3978932c95b9892cd3b",
         version:
            "481b6d3c8c416213e7d12fac7b0b868d7228b1b75db7a684ee8abf3e91c96d3d",
         revision:
            "0335dc35bf7f85eeae6feae95a7b24cd14cf3b6debc0e234d5e40abc55859312",
      });
   });
});
