// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { incrementalRefusal } from "./extract_binding";
import type { ExtractDeclaration } from "./extract_scan";

const decl = (
   over: Partial<ExtractDeclaration> & {
      incrementalBuild: ExtractDeclaration["incrementalBuild"];
   },
): ExtractDeclaration =>
   ({
      modelPath: "m.malloy",
      queryName: "orders_x",
      connection: "credible",
      target: "orders",
      targetKind: "query",
      exactCompare: [],
      ...over,
   }) as ExtractDeclaration;

const columns = [
   { name: "id", type: "number" },
   { name: "updated_at", type: "timestamptz" },
   { name: "day", type: "date" },
   { name: "naive", type: "timestamp" },
   { name: "code", type: "string" },
   { name: "flag", type: "boolean" },
];

describe("an incremental extract's load refusals", () => {
   it("accepts a fitting watermark, merge key and lookback", () => {
      expect(
         incrementalRefusal(
            decl({
               incrementalBuild: {
                  watermark: "updated_at",
                  mergeKey: "id",
                  lookback: "2d",
               },
            }),
            columns,
            "pg",
            "postgres",
         ),
      ).toBeUndefined();
   });

   it("refuses a key that is not an output column", () => {
      const r = incrementalRefusal(
         decl({ incrementalBuild: { watermark: "updated_at", mergeKey: "k" } }),
         columns,
         "pg",
         "postgres",
      );
      expect(r).toEqual({
         code: "extract-key-not-output",
         message:
            "orders_x's merge_key=\"k\" is not an output column of orders_x: an incremental extract reads its watermark and merge key on its stored copy, which holds only orders_x's output columns. Name one of them, or add k to orders_x's output",
         why: "each delta is found and merged on the stored copy, so its keys must be columns the copy holds",
         fix: [],
      });
   });

   it("names a view as s.v", () => {
      const r = incrementalRefusal(
         decl({
            targetKind: "view",
            sourceName: "s",
            viewName: "v",
            incrementalBuild: { watermark: "nope" },
         }),
         columns,
         "pg",
         "postgres",
      );
      expect(r?.message.startsWith(`s.v's watermark="nope"`)).toBe(true);
   });

   it("refuses an unsupported type, offering compare=exact on a string", () => {
      const s = incrementalRefusal(
         decl({ incrementalBuild: { watermark: "code" } }),
         columns,
         "pg",
         "postgres",
      );
      expect(s?.code).toBe("extract-watermark-unsupported");
      expect(s?.message).toBe(
         'orders_x\'s watermark="code" is string on pg, which an incremental extract cannot bound exactly: a watermark is a date, a timestamp, a timestamptz, a number, or a string declared #(column) compare="exact"',
      );
      expect(s?.fix).toEqual([
         {
            requiresConfirmation: true,
            edits: [
               {
                  kind: "set_column_compare",
                  queryName: "orders_x",
                  column: "code",
                  value: "exact",
               },
            ],
         },
      ]);
      const b = incrementalRefusal(
         decl({ incrementalBuild: { watermark: "flag" } }),
         columns,
         "pg",
         "postgres",
      );
      expect(b?.fix).toEqual([]);
      expect(
         incrementalRefusal(
            decl({
               exactCompare: ["code"],
               incrementalBuild: { watermark: "code" },
            }),
            columns,
            "pg",
            "postgres",
         ),
      ).toBeUndefined();
   });

   it("refuses a lookback that does not fit the watermark's type", () => {
      const r = incrementalRefusal(
         decl({ incrementalBuild: { watermark: "id", lookback: "2d" } }),
         columns,
         "pg",
         "postgres",
      );
      expect(r?.message).toBe(
         'orders_x\'s lookback="2d" does not fit its number watermark="id": a date, timestamp or timestamptz watermark takes a duration, a number one a number, and a string one none',
      );
      expect(
         incrementalRefusal(
            decl({ incrementalBuild: { watermark: "id", lookback: "100" } }),
            columns,
            "pg",
            "postgres",
         ),
      ).toBeUndefined();
   });

   it("takes a BigQuery DATETIME (sql native, origin type datetime) as a naive timestamp, and refuses another native type", () => {
      const native = [
         { name: "civil", type: "sql native", originType: "datetime" },
         { name: "geo", type: "sql native", originType: "geography" },
      ];
      expect(
         incrementalRefusal(
            decl({ incrementalBuild: { watermark: "civil", lookback: "1h" } }),
            native,
            "bq",
            "standardsql",
         ),
      ).toBeUndefined();
      expect(
         incrementalRefusal(
            decl({ incrementalBuild: { watermark: "geo" } }),
            native,
            "bq",
            "standardsql",
         )?.code,
      ).toBe("extract-watermark-unsupported");
   });

   it("takes a Malloy timestamp on BigQuery, its TIMESTAMP, with no origin type", () => {
      expect(
         incrementalRefusal(
            decl({ incrementalBuild: { watermark: "naive", lookback: "1h" } }),
            columns,
            "bq",
            "standardsql",
         ),
      ).toBeUndefined();
      expect(
         incrementalRefusal(
            decl({ incrementalBuild: { watermark: "ts" } }),
            [{ name: "ts", type: "timestamp", originType: "timestamp" }],
            "bq",
            "standardsql",
         ),
      ).toBeUndefined();
   });

   it("refuses a string watermark where its comparison cannot be made bytewise, and names a native type by its origin's name", () => {
      const r = incrementalRefusal(
         decl({
            exactCompare: ["code"],
            incrementalBuild: { watermark: "code" },
         }),
         columns,
         "my",
         "mysql",
      );
      expect(r?.code).toBe("extract-watermark-unsupported");
      expect(r?.message).toContain("cannot make bytewise");
      const geo = incrementalRefusal(
         decl({ incrementalBuild: { watermark: "geo" } }),
         [{ name: "geo", type: "sql native", originType: "geography" }],
         "bq",
         "standardsql",
      );
      expect(
         geo?.message.startsWith(
            `orders_x's watermark="geo" is geography on bq,`,
         ),
      ).toBe(true);
   });

   it("refuses a string watermark on a Postgres server whose encoding is not UTF8", () => {
      const at = (encoding: string) =>
         incrementalRefusal(
            decl({
               exactCompare: ["code"],
               incrementalBuild: { watermark: "code" },
            }),
            columns,
            "pg",
            "postgres",
            encoding,
         );
      expect(at("LATIN1")?.message).toBe(
         'orders_x\'s watermark="code" is a string on pg, whose server_encoding is LATIN1, not UTF8, so COLLATE "C" does not order it as its copy\'s code points do and its bound would not select the rows its bytewise copy replaces',
      );
      expect(at("UTF8")).toBeUndefined();
   });

   it("refuses a naive timestamp on a dialect whose zone is not pinned", () => {
      const r = incrementalRefusal(
         decl({ incrementalBuild: { watermark: "naive" } }),
         columns,
         "pr",
         "presto",
      );
      expect(r?.message).toBe(
         'orders_x\'s watermark="naive" is a timestamp without a time zone on pr, whose session time zone Publisher cannot pin to UTC, so its bound cannot be read exactly',
      );
      expect(
         incrementalRefusal(
            decl({ incrementalBuild: { watermark: "naive" } }),
            columns,
            "pg",
            "postgres",
         ),
      ).toBeUndefined();
      // MySQL's read pins its session's zone to UTC.
      expect(
         incrementalRefusal(
            decl({ incrementalBuild: { watermark: "naive" } }),
            columns,
            "my",
            "mysql",
         ),
      ).toBeUndefined();
   });
});
