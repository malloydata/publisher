// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { contractDigest } from "../../address/contract_digest";
import { describe, expect, it } from "bun:test";
import {
   compatible,
   declaredMoves,
   deriveContract,
   keyCheckPassed,
   mergesSpellings,
   recordedRealColumns,
   parseContract,
   contractKeyName,
   keyUniquenessOfContract,
} from "./column_contract";

const one = {
   v: 1,
   dialect: "duckdb",
   columns: [
      {
         name: "name",
         nativeType: "VARCHAR",
         collation: "binary",
         compare: "exact",
         gateExact: true,
      },
   ],
};

describe("parseContract", () => {
   it("reads no contract from an absent, empty or version-less value", () => {
      for (const raw of [undefined, null, {}, { columns: [] }, "", "{}", 3]) {
         expect(parseContract(raw)).toBeUndefined();
      }
   });

   it("reads a host's text the same as the object it holds", () => {
      expect(parseContract(JSON.stringify(one))).toEqual(parseContract(one));
      expect(parseContract("{not json")).toBeUndefined();
   });

   it("ignores keys it does not know, at every level", () => {
      const read = parseContract({
         ...one,
         later: { x: 1 },
         columns: [{ ...one.columns[0], later: true }],
         keys: { k: { unique: true, level: "leaf", later: 1 } },
      });
      expect(read).toEqual({
         v: 1,
         dialect: "duckdb",
         columns: [one.columns[0]] as never,
         keys: { k: { unique: true, level: "leaf" } },
      });
   });

   it("reads an unknown compare as none and a missing gateExact as false", () => {
      const read = parseContract({
         v: 1,
         columns: [{ name: "a", nativeType: "TEXT", compare: "fuzzy" }],
      })!;
      expect(read.columns[0]).toEqual({
         name: "a",
         nativeType: "TEXT",
         collation: null,
         compare: "none",
         gateExact: false,
      });
   });

   it("drops a column with no name or no native type", () => {
      const read = parseContract({
         v: 1,
         columns: [{ name: "a" }, { nativeType: "TEXT" }, "junk"],
      })!;
      expect(read.columns).toEqual([]);
   });
});

describe("keyCheckPassed", () => {
   it("passes only a check recorded unique", () => {
      const c = parseContract({
         ...one,
         keys: { a: { unique: true }, b: { unique: false } },
      });
      expect(keyCheckPassed(c, "a")).toBe(true);
      expect(keyCheckPassed(c, "b")).toBe(false);
      expect(keyCheckPassed(c, "c")).toBe(false);
      expect(keyCheckPassed(undefined, "a")).toBe(false);
   });
});

describe("deriveContract", () => {
   const stored = (
      columns: { name: string; nativeType: string; isString: boolean }[],
      collation: string | null = "binary",
   ) => ({
      dialect: "duckdb",
      columns,
      collations: { byColumn: new Map(), otherwise: collation },
   });
   const name = { name: "name", nativeType: "VARCHAR", isString: true };
   const n = { name: "n", nativeType: "BIGINT", isString: false };
   const d = { name: "d", nativeType: "DOUBLE", isString: false };

   it("records every non-string column exact", () => {
      const c = deriveContract({ stored: stored([n, d]) });
      expect(c.columns.map((x) => x.compare)).toEqual(["exact", "exact"]);
      expect(c.v).toBe(1);
   });

   it("records a database string exact once its collation is read", () => {
      const c = deriveContract({
         stored: {
            dialect: "postgres",
            columns: [name],
            collations: {
               byColumn: new Map([["name", "postgres:db|c|en_US"]]),
               otherwise: null,
            },
         },
      });
      expect(c.columns[0]).toMatchObject({
         collation: "postgres:db|c|en_US",
         compare: "exact",
      });
   });

   it("records a column gate-exact unless it is stored as a double", () => {
      const database = deriveContract({
         stored: {
            dialect: "duckdb",
            columns: [d, { ...n, storedAsDouble: true }],
         },
      });
      expect(database.columns.map((x) => x.gateExact)).toEqual([true, false]);
   });

   it("round-trips through the reader", () => {
      const c = deriveContract({
         stored: stored([name, n]),
         keys: { "items.id": { unique: true, level: "leaf" } },
         producer: "0.0.0",
      });
      expect(parseContract(JSON.parse(JSON.stringify(c)))).toEqual(c);
   });
});

describe("compatible: the one comparator", () => {
   const contract = parseContract({
      v: 1,
      dialect: "postgres",
      columns: [
         {
            name: "id",
            nativeType: "bigint",
            collation: null,
            compare: "exact",
         },
         {
            name: "name",
            nativeType: "text",
            collation: "postgres:db|en_US",
            compare: "exact",
         },
      ],
   })!;
   const collations = {
      byColumn: new Map([["name", "postgres:db|en_US"]]),
      otherwise: null,
   };

   it("passes a table as recorded, and one that gained a column", () => {
      expect(
         compatible(contract, {
            columns: [
               { name: "id", nativeType: "BIGINT" },
               { name: "name", nativeType: "text" },
               { name: "more", nativeType: "int" },
            ],
            collations,
         }),
      ).toEqual({ ok: true });
   });

   it("reports gone before retyped before recollated, naming every such column", () => {
      expect(
         compatible(contract, {
            columns: [{ name: "name", nativeType: "integer" }],
            collations,
         }),
      ).toEqual({ ok: false, code: "column_gone", columns: ["id"] });
      expect(
         compatible(contract, {
            columns: [
               { name: "id", nativeType: "integer" },
               { name: "name", nativeType: "integer" },
            ],
            collations,
         }),
      ).toEqual({ ok: false, code: "column_retyped", columns: ["id", "name"] });
      expect(
         compatible(contract, {
            columns: [
               { name: "id", nativeType: "bigint" },
               { name: "name", nativeType: "text" },
            ],
            collations: {
               byColumn: new Map([["name", "binary"]]),
               otherwise: null,
            },
         }),
      ).toEqual({ ok: false, code: "collation_changed", columns: ["name"] });
   });

   it("passes a type spelled another way, and a lossless widening, naming the columns it widened", () => {
      // A synonym of bigint, and text read as varchar: the same types.
      expect(
         compatible(contract, {
            columns: [
               { name: "id", nativeType: "INT8" },
               { name: "name", nativeType: "character varying" },
            ],
            collations,
         }),
      ).toEqual({ ok: true });
      // A widening holds as built, and is named (load-type-field-widened).
      expect(
         compatible(contract, {
            columns: [
               { name: "id", nativeType: "numeric(38,0)" },
               { name: "name", nativeType: "text" },
            ],
            collations,
         }),
      ).toEqual({ ok: true, widened: ["id"] });
   });

   it("names apart a column that holds less, and answers it as a wider one", () => {
      const verdict = (dialect: string, built: string, now: string) =>
         compatible(
            parseContract({
               v: 1,
               dialect,
               columns: [{ name: "n", nativeType: built, compare: "exact" }],
            })!,
            { columns: [{ name: "n", nativeType: now }] },
         );
      const narrowed = { ok: true as const, narrowed: ["n"] };
      expect(verdict("standardsql", "BIGNUMERIC", "NUMERIC")).toEqual(narrowed);
      expect(verdict("duckdb", "DECIMAL(20,3)", "DECIMAL(18,3)")).toMatchObject(
         { ok: false },
      );
      expect(verdict("duckdb", "DECIMAL(10,2)", "DECIMAL(12,2)")).toEqual({
         ok: true,
         widened: ["n"],
      });
   });

   it("retypes an integer read now as a float: a served sum could differ from live's past 2^53", () => {
      const ints = parseContract({
         v: 1,
         dialect: "duckdb",
         columns: [{ name: "n", nativeType: "INTEGER", compare: "exact" }],
      })!;
      expect(
         compatible(ints, { columns: [{ name: "n", nativeType: "DOUBLE" }] }),
      ).toEqual({ ok: false, code: "column_retyped", columns: ["n"] });
      // An integer widening still holds.
      expect(
         compatible(ints, { columns: [{ name: "n", nativeType: "BIGINT" }] }),
      ).toEqual({ ok: true, widened: ["n"] });
   });

   it("compares a Postgres collation by case, and another dialect's without", () => {
      expect(
         compatible(contract, {
            columns: [
               { name: "id", nativeType: "bigint" },
               { name: "name", nativeType: "text" },
            ],
            collations: {
               byColumn: new Map([["name", "postgres:db|EN_US"]]),
               otherwise: null,
            },
         }),
      ).toEqual({ ok: false, code: "collation_changed", columns: ["name"] });
      const duckdb = parseContract({
         v: 1,
         dialect: "duckdb",
         columns: [
            {
               name: "name",
               nativeType: "VARCHAR",
               collation: "duckdb:nocase",
               compare: "exact",
            },
         ],
      })!;
      expect(
         compatible(duckdb, {
            columns: [{ name: "name", nativeType: "VARCHAR" }],
            collations: {
               byColumn: new Map([["name", "duckdb:NOCASE"]]),
               otherwise: null,
            },
         }),
      ).toEqual({ ok: true });
   });

   it("does not judge collations its engine did not read", () => {
      expect(
         compatible(contract, {
            columns: [
               { name: "id", nativeType: "bigint" },
               { name: "name", nativeType: "text" },
            ],
         }),
      ).toEqual({ ok: true });
   });
});

describe("declaredMoves", () => {
   it("names a column whose source now declares another type than was built", () => {
      const contract = parseContract({
         v: 1,
         columns: [
            { name: "d", nativeType: "TIMESTAMP", declaredType: "date" },
            { name: "n", nativeType: "BIGINT", declaredType: "number" },
            { name: "x", nativeType: "VARCHAR" },
         ],
      })!;
      expect(
         declaredMoves(contract, [
            { name: "d", type: "date" },
            { name: "n", type: "string" },
            { name: "x", type: "number" },
         ]),
      ).toEqual(["n"]);
   });
});

describe("the key checks a contract records", () => {
   it("names each check by its level, subject and key column", () => {
      expect(contractKeyName("leaf", "items.options", "option_id")).toBe(
         "leaf:items.options.option_id",
      );
      expect(contractKeyName("leaf", "", "id")).toBe("leaf:id");
      expect(contractKeyName("rollup", "", "category")).toBe("rollup:category");
      expect(contractKeyName("parent", "orders@m/orders.malloy", "id")).toBe(
         "parent:orders@m/orders.malloy.id",
      );
   });

   const contract = (keys: Record<string, unknown>) => ({
      v: 1,
      dialect: "duckdb",
      columns: [],
      keys,
   });
   const ORDERS = {
      sourceID: "orders@file:///pkg/m/orders.malloy",
      relativeID: "orders@m/orders.malloy",
      primaryKey: "id",
   };
   const USERS = {
      sourceID: "users@file:///pkg/m/users.malloy",
      relativeID: "users@m/users.malloy",
      primaryKey: "user_id",
   };

   it("reads a rollup's own check and each source's under its current key, by sourceID", () => {
      expect(
         keyUniquenessOfContract(
            contract({
               "rollup:category": { unique: true, level: "rollup" },
               "parent:orders@m/orders.malloy.id": {
                  unique: true,
                  level: "parent",
               },
               "parent:users@m/users.malloy.user_id": {
                  unique: false,
                  level: "parent",
               },
               "leaf:items.item_id": { unique: true, level: "leaf" },
            }),
            [ORDERS, USERS],
         ),
      ).toEqual({
         keyColumn: "category",
         unique: true,
         parentKeys: { [ORDERS.sourceID]: true, [USERS.sourceID]: false },
         parentKeyColumns: {
            [ORDERS.sourceID]: "id",
            [USERS.sourceID]: "user_id",
         },
      });
   });

   it("reads nothing for a check of another key, a level that does not match, or none", () => {
      expect(
         keyUniquenessOfContract(
            contract({
               // The key the source declared when the table was built.
               "parent:orders@m/orders.malloy.old_id": {
                  unique: true,
                  level: "parent",
               },
               "parent:users@m/users.malloy.user_id": {
                  unique: true,
                  level: "leaf",
               },
            }),
            [ORDERS, USERS],
         ),
      ).toBeUndefined();
      expect(keyUniquenessOfContract(contract({}), [ORDERS])).toBeUndefined();
      expect(keyUniquenessOfContract(undefined, [ORDERS])).toBeUndefined();
   });

   const ITEMS = {
      sourceID: "items@file:///pkg/m/items.malloy",
      relativeID: "items@m/items.malloy",
      primaryKey: "item_id",
   };
   const OPTIONS = {
      sourceID: "options@file:///pkg/m/options.malloy",
      relativeID: "options@m/options.malloy",
      primaryKey: "option_id",
   };
   const LEAVES = [
      { joinPath: "items", sourceID: ITEMS.sourceID },
      { joinPath: "items.options", sourceID: OPTIONS.sourceID },
   ];

   it("reads a pair leaf's check by the join path the plan names, as the leaf source's", () => {
      expect(
         keyUniquenessOfContract(
            contract({
               "leaf:items.item_id": { unique: true, level: "leaf" },
               "leaf:items.options.option_id": { unique: false, level: "leaf" },
            }),
            [ITEMS, OPTIONS],
            LEAVES,
         ),
      ).toEqual({
         parentKeys: { [ITEMS.sourceID]: true, [OPTIONS.sourceID]: false },
         parentKeyColumns: {
            [ITEMS.sourceID]: "item_id",
            [OPTIONS.sourceID]: "option_id",
         },
      });
   });

   it("reads no leaf check recorded for another key, or for a leaf the plan does not name", () => {
      expect(
         keyUniquenessOfContract(
            contract({
               // The key `items` declared when the table was built.
               "leaf:items.old_id": { unique: true, level: "leaf" },
               "leaf:other.option_id": { unique: true, level: "leaf" },
            }),
            [ITEMS, OPTIONS],
            LEAVES,
         ),
      ).toBeUndefined();
      // A leaf source the models no longer declare.
      expect(
         keyUniquenessOfContract(
            contract({ "leaf:items.item_id": { unique: true, level: "leaf" } }),
            [OPTIONS],
            LEAVES,
         ),
      ).toBeUndefined();
   });

   it("reads a check that could not run (unverified) as not passed", () => {
      expect(
         keyUniquenessOfContract(
            contract({
               "leaf:items.item_id": {
                  unique: true,
                  level: "leaf",
                  unverified: true,
               },
               "rollup:category": {
                  unique: true,
                  level: "rollup",
                  unverified: true,
               },
            }),
            [ITEMS],
            LEAVES,
         ),
      ).toEqual({
         keyColumn: "category",
         unique: false,
         parentKeys: { [ITEMS.sourceID]: false },
         parentKeyColumns: { [ITEMS.sourceID]: "item_id" },
      });
   });
});

/**
 * A DuckDB GEOMETRY with a CRS: a build reads `GEOMETRY('OGC:CRS84')` inside
 * the transaction that wrote it, and DuckLake's catalog, which keeps no CRS,
 * reads `GEOMETRY` after the commit. The two are one committed type.
 */
describe("a GEOMETRY's CRS, on DuckDB", () => {
   const geometryContract = (nativeType: string, dialect = "duckdb") =>
      parseContract({
         v: 1,
         dialect,
         columns: [
            { name: "id", nativeType: "BIGINT", collation: null },
            { name: "g", nativeType, collation: null },
         ],
      })!;
   const read = (g: string) => ({
      columns: [
         { name: "id", nativeType: "BIGINT" },
         { name: "g", nativeType: g },
      ],
      collations: { byColumn: new Map(), otherwise: "binary" },
   });

   it("holds a GEOMETRY('OGC:CRS84') contract compatible with a GEOMETRY read", () => {
      expect(
         compatible(
            geometryContract("GEOMETRY('OGC:CRS84')"),
            read("GEOMETRY"),
         ),
      ).toEqual({ ok: true });
      // A legacy contract with another CRS, spelled with spacing, alike.
      expect(
         compatible(
            geometryContract("geometry ( 'EPSG:4326' )"),
            read("GEOMETRY"),
         ),
      ).toEqual({ ok: true });
   });

   it("still finds a GEOMETRY retyped to another type", () => {
      expect(
         compatible(geometryContract("GEOMETRY('OGC:CRS84')"), read("VARCHAR")),
      ).toEqual({ ok: false, code: "column_retyped", columns: ["g"] });
   });

   it("folds nothing on another dialect", () => {
      expect(
         compatible(
            geometryContract("GEOMETRY('OGC:CRS84')", "postgres"),
            read("GEOMETRY"),
         ),
      ).toEqual({ ok: false, code: "column_retyped", columns: ["g"] });
   });

   it("records the committed type at capture, and digests a legacy contract as a new one", () => {
      const captured = deriveContract({
         stored: {
            dialect: "duckdb",
            columns: [
               { name: "id", nativeType: "BIGINT", isString: false },
               {
                  name: "g",
                  nativeType: "GEOMETRY('OGC:CRS84')",
                  isString: false,
               },
               {
                  name: "gs",
                  nativeType: "STRUCT(g GEOMETRY('OGC:CRS84'))",
                  isString: false,
               },
            ],
            collations: { byColumn: new Map(), otherwise: "binary" },
         },
      });
      expect(captured.columns.map((c) => c.nativeType)).toEqual([
         "BIGINT",
         "GEOMETRY",
         "STRUCT(g GEOMETRY)",
      ]);
      const legacy = geometryContract("GEOMETRY('OGC:CRS84')");
      expect(contractDigest(legacy)).toBe(
         contractDigest(geometryContract("GEOMETRY")),
      );
   });
});

/**
 * BigQuery reports an uncollated column's `collation_name` as the string
 * `'NULL'`; builds of 0.18.0 to 0.18.2 recorded it as `bigquery:NULL`. Read
 * back, that is `binary`, what such a column compares as.
 */
describe("a recorded bigquery:NULL collation", () => {
   const legacy = parseContract({
      v: 1,
      dialect: "standardsql",
      columns: [
         { name: "id", nativeType: "INT64", collation: null },
         { name: "region", nativeType: "STRING", collation: "bigquery:NULL" },
         { name: "ci", nativeType: "STRING", collation: "bigquery:und:ci" },
      ],
   })!;

   it("reads as binary, and a real collation as itself", () => {
      expect(legacy.columns.map((c) => c.collation)).toEqual([
         null,
         "binary",
         "bigquery:und:ci",
      ]);
   });

   it("stays compatible with the table as a bind reads it now", () => {
      expect(
         compatible(legacy, {
            columns: [
               { name: "id", nativeType: "INT64" },
               { name: "region", nativeType: "STRING" },
               { name: "ci", nativeType: "STRING" },
            ],
            collations: {
               byColumn: new Map([
                  ["id", "binary"],
                  ["region", "binary"],
                  ["ci", "bigquery:und:ci"],
               ]),
               otherwise: null,
            },
         }),
      ).toEqual({ ok: true });
   });
});

describe("compatible: a type spelled another way by another release", () => {
   // The synonyms an input's check folds (native_synonyms.ts releaseSpelling,
   // C2): a stored table whose reader spells one of them another way still
   // holds every value it was built with, so it is not retyped.
   const cases: [string, string, string][] = [
      ["duckdb", "TIMESTAMPTZ", "TIMESTAMP WITH TIME ZONE"],
      ["duckdb", "BOOL", "BOOLEAN"],
      ["postgres", "timestamptz", "timestamp with time zone"],
      ["postgres", "bool", "boolean"],
   ];
   for (const [dialect, recorded, now] of cases) {
      it(`${dialect}: ${recorded} read as ${now}, and back, is the same type`, () => {
         for (const [a, b] of [
            [recorded, now],
            [now, recorded],
         ]) {
            const contract = parseContract({
               v: 1,
               dialect,
               columns: [
                  {
                     name: "c",
                     nativeType: a,
                     collation: null,
                     compare: "exact",
                  },
               ],
            })!;
            expect(
               compatible(contract, {
                  columns: [{ name: "c", nativeType: b }],
               }),
            ).toEqual({ ok: true });
         }
      });
   }

   it("reads a quoted member's name as a name: a renamed member is retyped, a quoted plain name is not", () => {
      const holds = (recorded: string, now: string) =>
         compatible(
            parseContract({
               v: 1,
               dialect: "duckdb",
               columns: [
                  {
                     name: "c",
                     nativeType: recorded,
                     collation: null,
                     compare: "exact",
                  },
               ],
            })!,
            { columns: [{ name: "c", nativeType: now }] },
         );
      expect(
         holds(
            'STRUCT("DOUBLE PRECISION" INTEGER)',
            'STRUCT("DOUBLE" INTEGER)',
         ),
      ).toEqual({ ok: false, code: "column_retyped", columns: ["c"] });
      expect(
         holds('STRUCT("DOUBLE" INTEGER)', "STRUCT(DOUBLE INTEGER)"),
      ).toEqual({ ok: true });
      // A word inside a multi-word quoted name is never folded either.
      expect(
         holds('STRUCT("a INT" INTEGER)', 'STRUCT("a INTEGER" INTEGER)'),
      ).toEqual({ ok: false, code: "column_retyped", columns: ["c"] });
   });

   it("folds a type beside a multi-word quoted member name the same on both sides", () => {
      // Each pair: the member types are synonyms, the quoted names are kept
      // whole, so the stored table is not retyped in either direction.
      const pairs: [string, string][] = [
         ['STRUCT("first name" INTEGER)', 'STRUCT("first name" INT)'],
         ['STRUCT("first name" INTEGER)', 'STRUCT("first name" INT4)'],
         ['STRUCT("a b" STRUCT(x INTEGER))', 'STRUCT("a b" STRUCT(x INT4))'],
         ['STRUCT(a INTEGER, "b c" INTEGER)', 'STRUCT("a" INT4, "b c" INT4)'],
         [
            'STRUCT(a INTEGER, "b c" INTEGER[])',
            'STRUCT("a" INT4, "b c" INT4[])',
         ],
         ['STRUCT("b c" VARCHAR, d INTEGER)', 'STRUCT("b c" VARCHAR, d INT4)'],
         ['STRUCT("x y" DOUBLE)', 'STRUCT("x y" FLOAT8)'],
      ];
      const holds = (recorded: string, now: string) =>
         compatible(
            parseContract({
               v: 1,
               dialect: "duckdb",
               columns: [
                  {
                     name: "c",
                     nativeType: recorded,
                     collation: null,
                     compare: "exact",
                  },
               ],
            })!,
            { columns: [{ name: "c", nativeType: now }] },
         );
      for (const [a, b] of pairs) {
         expect(holds(a, b)).toEqual({ ok: true });
         expect(holds(b, a)).toEqual({ ok: true });
      }
   });

   it("still reports a change of type family as retyped", () => {
      const contract = parseContract({
         v: 1,
         dialect: "duckdb",
         columns: [
            {
               name: "c",
               nativeType: "BOOL",
               collation: null,
               compare: "exact",
            },
         ],
      })!;
      expect(
         compatible(contract, {
            columns: [{ name: "c", nativeType: "TIMESTAMPTZ" }],
         }),
      ).toEqual({ ok: false, code: "column_retyped", columns: ["c"] });
   });
});

describe("recordedRealColumns", () => {
   const of = (dialect: string, collation: string | null, real?: object) => {
      const compare = collation === null ? "none" : "exact";
      return recordedRealColumns([
         parseContract({
            v: 1,
            dialect,
            columns: [{ name: "c", nativeType: "STRING", collation, compare }],
            ...(real && { realColumns: real }),
         })!,
      ]);
   };

   it("is what the build recorded, and of an older BigQuery build unknown where its text may merge", () => {
      const real = { t: ["c"] };
      expect(of("standardsql", "und:ci", real)).toEqual([real]);
      expect(of("standardsql", "binary")).toEqual([]);
      expect(of("standardsql", "und:ci")).toEqual(["unknown"]);
      expect(of("standardsql", null)).toEqual(["unknown"]);
      expect(of("duckdb", null)).toEqual([]);
      expect(of("snowflake", null)).toEqual([]);
   });
});

describe("mergesSpellings", () => {
   const contract = (dialect: string, ...columns: object[]) =>
      parseContract({
         v: 1,
         dialect,
         columns: columns.map((c, i) => ({
            name: `c${i}`,
            nativeType: "text",
            collation: null,
            compare: "exact",
            gateExact: true,
            ...c,
         })),
      })!;
   const merges = (dialect: string, column: object) =>
      mergesSpellings(
         contract(dialect, { nativeType: "integer" }, column, {
            collation: "binary",
         }),
      );
   const ICU = "|||und-u-ks-level2|||153.144";
   const DEFAULT = "postgres:db|c|en_US.UTF-8|en_US.UTF-8||||";

   for (const [what, dialect, column, merged] of [
      [
         "a nondeterministic Postgres collation",
         "postgres",
         { collation: `postgres:coll|i|false${ICU}` },
         true,
      ],
      [
         "a deterministic one",
         "postgres",
         { collation: `postgres:coll|i|true${ICU}` },
         false,
      ],
      ["the database's default", "postgres", { collation: DEFAULT }, false],
      ["citext", "postgres", { nativeType: "citext" }, true],
      [
         "citext out of the search path",
         "postgres",
         { nativeType: "ext.citext" },
         true,
      ],
      [
         "a type that only ends in citext",
         "postgres",
         { nativeType: "notcitext" },
         false,
      ],
      ["bpchar with no length", "postgres", { nativeType: "bpchar" }, true],
      [
         "character(n), padded to one spelling",
         "postgres",
         { nativeType: "character(5)", collation: DEFAULT },
         false,
      ],
      [
         "a BigQuery collation",
         "standardsql",
         { nativeType: "STRING", collation: "bigquery:und:ci" },
         true,
      ],
      [
         "BigQuery's absent collation, as older builds recorded it",
         "standardsql",
         { nativeType: "STRING", collation: "bigquery:NULL" },
         false,
      ],
      [
         "a domain over text, whose collation is not recorded",
         "postgres",
         { nativeType: "app.label", declaredType: "string" },
         true,
      ],
      [
         "an enum",
         "postgres",
         { nativeType: "app.status", declaredType: "sql native" },
         false,
      ],
      [
         "interval",
         "postgres",
         { nativeType: "interval", compare: "none", declaredType: "string" },
         true,
      ],
      [
         "inet, a string that has no collation",
         "postgres",
         { nativeType: "inet", compare: "none", declaredType: "string" },
         false,
      ],
      ["an unread string", "postgres", { compare: "none" }, true],
      ["an unread string", "standardsql", { compare: "none" }, true],
      ["an unread string", "duckdb", { compare: "none" }, false],
      ["an unread string", "snowflake", { compare: "none" }, false],
   ] as const) {
      it(`${merged ? "is so for" : "is not so for"} ${what} (${dialect})`, () => {
         expect(merges(dialect, column)).toBe(merged);
      });
   }
});
