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

const HASH = sha256Hex("a");
const OTHER = sha256Hex("b");

const table: CompileInput = {
   kind: "table",
   connection: "wh",
   dialect: "postgres",
   name: "sales.orders",
   schema: [
      { name: "id", type: "number", numberType: "bigint" },
      { name: "amt", type: "number", numberType: "float" },
   ],
};
const sql: CompileInput = {
   kind: "sql",
   connection: "wh",
   dialect: "postgres",
   sql: "SELECT 1 AS one",
   schema: [{ name: "one", type: "number" }],
};
const author: AuthorModelInput = {
   kind: "author",
   path: "reports/orders.malloy",
   textHash: HASH,
   over: null,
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
   outputNumber: 1,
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
   outputNumber: 1,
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
      [],
      [...table.schema!].reverse(),
      [{ name: "id", type: "string" }, table.schema![1]],
      [{ name: "key", type: "number", numberType: "bigint" }, table.schema![1]],
      [{ name: "id", type: "number" }, table.schema![1]],
   ],
} satisfies Changes<Extract<CompileInput, { kind: "table" }>>;

describe("the key of a compiled model", () => {
   it("moves with each part of an author's text", () => {
      expectEachMoves(
         author,
         {
            path: ["orders.malloy"],
            textHash: [OTHER],
            over: [HASH, OTHER],
            imports: [
               [],
               [author.imports[0]],
               [author.imports[0], { path: "dates.malloy", key: HASH }],
               [author.imports[0], { path: "dates.malloy", key: null }],
               [author.imports[0], { path: "days.malloy", key: OTHER }],
            ],
            inputs: [[], [table], [sql], [table, { ...sql, sql: "SELECT 2" }]],
            connections: [[], ["duckdb"], ["duckdb", "wh2"]],
            styles: [
               [],
               [author.styles[0]],
               [author.styles[0], { path: "b.styles.json", hash: HASH }],
               [author.styles[0], { path: "b.styles.json", hash: null }],
               [author.styles[0], { path: "c.styles.json", hash: OTHER }],
            ],
            queriesLimited: [true],
            outputNumber: [2],
         } satisfies Changes<Omit<AuthorModelInput, "kind">>,
         compiledModelKey,
      );
   });

   it("moves with each part of an input", () => {
      expectEachMoves(table, inputChanges, (input) =>
         compiledModelKey({ ...author, inputs: [input] }),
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
            outputNumber: [2],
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
   const version = { contentHash: HASH, inputsHash: OTHER, outputNumber: 1 };

   it("moves with the content, the inputs and the output number", () => {
      expectEachMoves(
         version,
         {
            contentHash: [OTHER],
            inputsHash: [HASH],
            outputNumber: [2],
         } satisfies Changes<typeof version>,
         compiledVersionKey,
      );
   });

   it("has an inputs hash that moves with each part of each input", () => {
      expectEachMoves(table, inputChanges, (input) =>
         compileInputsHash([sql, input]),
      );
      expect(compileInputsHash([table])).not.toBe(
         compileInputsHash([table, sql]),
      );
      expect(compileInputsHash([sql, table])).toBe(
         compileInputsHash([table, sql]),
      );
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
         inputs: compileInputsHash([table, sql]),
         version: compiledVersionKey({
            contentHash: HASH,
            inputsHash: OTHER,
            outputNumber: 1,
         }),
         revision: servedRevisionKey(HASH, { manifestDigest: OTHER }),
      }).toEqual({
         author:
            "860d23b2226b4e869aae85b1d73014a6f7a5eb336934703ea94f2687316999e1",
         written:
            "4de5b62e3ac2eae890a43da1171a5a6433b13ecd2d70025f2622ecef94a3aea6",
         inputs:
            "49a153e4e65e98c7a996a30d92564b4aefb14e1daac67012bb280e72c3583082",
         version:
            "bb472a59ed48431244eefc727c9175d7c6e995dc3543c06d4137d5774495c1f5",
         revision:
            "0335dc35bf7f85eeae6feae95a7b24cd14cf3b6debc0e234d5e40abc55859312",
      });
   });
});
