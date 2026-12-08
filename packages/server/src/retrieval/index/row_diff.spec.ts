// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import type { DuckDBConnection } from "../../storage/duckdb/DuckDBConnection";
import { createCatalogTables } from "../../storage/duckdb/schema";
import { openTempDb } from "../../test_helpers/fcj_fixture";
import type { Catalog } from "../model/catalog";
import { saveCatalog } from "./catalog_store";
import {
   saveReads,
   saveValues,
   type IndexedValue,
   type StoredRead,
} from "./values_index";

const ENV = "env";
const PKG = "pkg";

/**
 * The same connection, with every write statement (in a transaction or not) recorded
 * and, when `failOn` matches one, that statement failing.
 */
function spied(db: DuckDBConnection, failOn?: RegExp) {
   const writes: string[] = [];
   const record = (query: string) => {
      if (!/^\s*(INSERT|UPDATE|DELETE)/i.test(query)) return;
      // The diff's temporary staging table is not one of the store's tables.
      if (/^\s*INSERT INTO row_diff_staging_/i.test(query)) return;
      if (failOn?.test(query)) throw new Error("injected failure");
      writes.push(query.trim().split(/\s+/).slice(0, 3).join(" "));
   };
   const spy = Object.create(db) as DuckDBConnection;
   spy.run = async (query: string, params?: unknown[]) => {
      record(query);
      return db.run(query, params);
   };
   spy.transaction = ((fn: Parameters<DuckDBConnection["transaction"]>[0]) =>
      db.transaction((tx) =>
         fn({
            ...tx,
            run: async (query: string, params?: unknown[]) => {
               record(query);
               return tx.run(query, params);
            },
         }),
      )) as DuckDBConnection["transaction"];
   return { db: spy, writes };
}

type Node = { key: string; text: string; kind?: string };

function catalogOf(
   nodes: Node[],
   edges: Array<[string, string]> = [],
): [Catalog, (k: string) => string] {
   const catalog = {
      nodes: new Map(
         nodes.map((n) => [
            n.key,
            {
               key: n.key,
               id: `id:${n.key}`,
               kind: n.kind ?? "dimension",
               sourceKey: "s@m.malloy",
               name: n.key,
               modelPaths: ["m.malloy"],
            },
         ]),
      ),
      edges: edges.map(([from, to]) => ({ kind: "of", from, to })),
   } as unknown as Catalog;
   const text = new Map(nodes.map((n) => [n.key, n.text]));
   return [catalog, (k) => text.get(k) ?? ""];
}

const dump = (db: DuckDBConnection, sql: string) =>
   db.all<Record<string, unknown>>(sql);

const BASE_NODES: Node[] = [
   { key: "a", text: "alpha" },
   { key: "b", text: "beta" },
   { key: "c", text: "gamma" },
];
const BASE_EDGES: Array<[string, string]> = [
   ["a", "b"],
   ["b", "c"],
];

async function seedEmbedding(db: DuckDBConnection, table: string, key: string) {
   await db.run(
      `INSERT INTO ${table} (environment_name, package_name, node_key, facet, content_hash, embedding_model, dims, embedding, updated_at)
       VALUES (?, ?, ?, 'f', 'h', 'm', 2, [0.5, 0.5], now())`,
      [ENV, PKG, key],
   );
}

describe("catalog rows are written as a diff", () => {
   it("writes no row when nothing changed, and leaves the embeddings alone", async () => {
      const { db, close } = await openTempDb(createCatalogTables);
      try {
         const [catalog, textOf] = catalogOf(BASE_NODES, BASE_EDGES);
         await saveCatalog(db, ENV, PKG, catalog, textOf);
         await seedEmbedding(db, "catalog_embeddings", "a");
         const before = await dump(
            db,
            "SELECT * FROM catalog_nodes ORDER BY node_key",
         );
         const s = spied(db);
         await saveCatalog(s.db, ENV, PKG, catalog, textOf);
         expect(s.writes).toEqual([]);
         expect(
            await dump(db, "SELECT * FROM catalog_nodes ORDER BY node_key"),
         ).toEqual(before);
         expect(
            await dump(db, "SELECT node_key FROM catalog_embeddings"),
         ).toEqual([{ node_key: "a" }]);
      } finally {
         await close();
      }
   });

   it("touches only the node that changed, the one added and the one removed", async () => {
      const { db, close } = await openTempDb(createCatalogTables);
      try {
         await saveCatalog(db, ENV, PKG, ...catalogOf(BASE_NODES, BASE_EDGES));
         const before = new Map(
            (
               await dump(
                  db,
                  "SELECT node_key, CAST(updated_at AS VARCHAR) AS at FROM catalog_nodes",
               )
            ).map((r) => [r.node_key, r.at]),
         );
         await new Promise((r) => setTimeout(r, 5));
         const s = spied(db);
         await saveCatalog(
            s.db,
            ENV,
            PKG,
            ...catalogOf(
               [
                  { key: "a", text: "alpha" },
                  { key: "b", text: "beta, edited" },
                  { key: "d", text: "delta" },
               ],
               [
                  ["a", "b"],
                  ["b", "d"],
               ],
            ),
         );
         expect(s.writes.sort()).toEqual([
            "DELETE FROM catalog_edges",
            "DELETE FROM catalog_nodes",
            "INSERT INTO catalog_edges",
            "INSERT INTO catalog_nodes",
         ]);
         const after = await dump(
            db,
            "SELECT node_key, derived_text, CAST(updated_at AS VARCHAR) AS at FROM catalog_nodes ORDER BY node_key",
         );
         expect(after.map((r) => [r.node_key, r.derived_text])).toEqual([
            ["a", "alpha"],
            ["b", "beta, edited"],
            ["d", "delta"],
         ]);
         expect(after[0].at).toBe(before.get("a"));
         expect(after[1].at).not.toBe(before.get("b"));
         expect(
            await dump(
               db,
               "SELECT from_key, to_key FROM catalog_edges ORDER BY from_key",
            ),
         ).toEqual([
            { from_key: "a", to_key: "b" },
            { from_key: "b", to_key: "d" },
         ]);
      } finally {
         await close();
      }
   });

   it("leaves the previous rows when the write fails part-way", async () => {
      const { db, close } = await openTempDb(createCatalogTables);
      try {
         await saveCatalog(db, ENV, PKG, ...catalogOf(BASE_NODES, BASE_EDGES));
         const nodes = await dump(
            db,
            "SELECT * FROM catalog_nodes ORDER BY node_key",
         );
         const edges = await dump(
            db,
            "SELECT * FROM catalog_edges ORDER BY from_key",
         );
         const s = spied(db, /INSERT INTO catalog_edges/);
         await expect(
            saveCatalog(
               s.db,
               ENV,
               PKG,
               ...catalogOf([{ key: "z", text: "zeta" }], [["z", "z"]]),
            ),
         ).rejects.toThrow("injected failure");
         expect(
            await dump(db, "SELECT * FROM catalog_nodes ORDER BY node_key"),
         ).toEqual(nodes);
         expect(
            await dump(db, "SELECT * FROM catalog_edges ORDER BY from_key"),
         ).toEqual(edges);
      } finally {
         await close();
      }
   });
});

const val = (
   dimension: string,
   value: string,
   count: number,
   origin: "data" | "doc" = "data",
): IndexedValue => ({
   dimension,
   value,
   normalized: value.toLowerCase(),
   count,
   origin,
});

const BASE_VALUES = [
   val("d1", "Red", 5),
   val("d1", "Blue", 3),
   val("d2", "Oslo", 1),
];

describe("dimension values are written as a diff", () => {
   it("writes no row when nothing changed, and leaves the embeddings alone", async () => {
      const { db, close } = await openTempDb(createCatalogTables);
      try {
         await saveValues(db, ENV, PKG, BASE_VALUES);
         await seedEmbedding(db, "value_embeddings", "Red");
         const s = spied(db);
         await saveValues(s.db, ENV, PKG, BASE_VALUES);
         expect(s.writes).toEqual([]);
         expect(
            await dump(db, "SELECT node_key FROM value_embeddings"),
         ).toEqual([{ node_key: "Red" }]);
      } finally {
         await close();
      }
   });

   it("stores a value cut through a surrogate pair, with U+FFFD for the lone half, rather than failing the write", async () => {
      const { db, close } = await openTempDb(createCatalogTables);
      try {
         const cut = "Caf\u00e9 \ud83d"; // the first half of an emoji
         await saveValues(db, ENV, PKG, [
            val("d1", cut, 1),
            val("d1", "ok", 1),
         ]);
         expect(
            await dump(db, "SELECT value FROM dimension_values ORDER BY value"),
         ).toEqual([{ value: "Caf\u00e9 \ufffd" }, { value: "ok" }]);
      } finally {
         await close();
      }
   });

   it("touches exactly the value that changed, the one added and the one removed", async () => {
      const { db, close } = await openTempDb(createCatalogTables);
      try {
         await saveValues(db, ENV, PKG, BASE_VALUES);
         const s = spied(db);
         await saveValues(s.db, ENV, PKG, [
            val("d1", "Red", 9), // count changed
            val("d1", "Blue", 3), // unchanged
            val("d2", "Bergen", 2), // added; Oslo removed
         ]);
         expect(s.writes.sort()).toEqual([
            "DELETE FROM dimension_values",
            "INSERT INTO dimension_values",
         ]);
         expect(
            await dump(
               db,
               "SELECT dimension_key, value, CAST(count AS INTEGER) AS count FROM dimension_values ORDER BY dimension_key, value",
            ),
         ).toEqual([
            { dimension_key: "d1", value: "Blue", count: 3 },
            { dimension_key: "d1", value: "Red", count: 9 },
            { dimension_key: "d2", value: "Bergen", count: 2 },
         ]);
      } finally {
         await close();
      }
   });

   it("rewrites many changed values in a few batched statements, not one per row", async () => {
      const { db, close } = await openTempDb(createCatalogTables);
      try {
         const many = (count: number) =>
            Array.from({ length: 1000 }, (_, i) => val("d1", `v${i}`, count));
         await saveValues(db, ENV, PKG, many(1));
         const s = spied(db);
         // A re-read that changes every row's count.
         await saveValues(s.db, ENV, PKG, many(2));
         // 1,000 rows in batches of 200: five deletes and five inserts.
         expect(s.writes.filter((w) => w.startsWith("UPDATE"))).toEqual([]);
         expect(s.writes.length).toBeLessThanOrEqual(10);
         expect(
            await dump(
               db,
               "SELECT count(*)::INTEGER AS n, min(count)::INTEGER AS lo, max(count)::INTEGER AS hi FROM dimension_values",
            ),
         ).toEqual([{ n: 1000, lo: 2, hi: 2 }]);
      } finally {
         await close();
      }
   });

   it("leaves the previous rows when the write fails part-way", async () => {
      const { db, close } = await openTempDb(createCatalogTables);
      try {
         await saveValues(db, ENV, PKG, BASE_VALUES);
         const before = await dump(
            db,
            "SELECT * FROM dimension_values ORDER BY value",
         );
         const s = spied(db, /INSERT INTO dimension_values/);
         await expect(
            saveValues(s.db, ENV, PKG, [val("d9", "New", 1)]),
         ).rejects.toThrow("injected failure");
         expect(
            await dump(db, "SELECT * FROM dimension_values ORDER BY value"),
         ).toEqual(before);
      } finally {
         await close();
      }
   });
});

const read = (
   dimension: string,
   readKey: string,
   readAt: number,
): StoredRead => ({
   dimension,
   givens: "",
   readKey,
   truncated: false,
   values: [{ value: "x", count: 1 }],
   readAt,
});

describe("dimension value reads are written as a diff", () => {
   it("writes nothing for a reused read, rewrites a re-read one, drops a gone one", async () => {
      const { db, close } = await openTempDb(createCatalogTables);
      try {
         await saveReads(db, ENV, PKG, [
            read("d1", "k1", 1000),
            read("d2", "k2", 1000),
         ]);
         const same = spied(db);
         await saveReads(same.db, ENV, PKG, [
            read("d1", "k1", 1000),
            read("d2", "k2", 1000),
         ]);
         expect(same.writes).toEqual([]);

         const s = spied(db);
         await saveReads(s.db, ENV, PKG, [read("d1", "k1", 2000)]);
         expect(s.writes.sort()).toEqual([
            "DELETE FROM dimension_value_reads",
            "INSERT INTO dimension_value_reads",
         ]);
         expect(
            await dump(
               db,
               "SELECT dimension_key, CAST(epoch_ms(read_at) AS INTEGER) AS ms FROM dimension_value_reads",
            ),
         ).toEqual([{ dimension_key: "d1", ms: 2000 }]);
      } finally {
         await close();
      }
   });

   it("leaves the previous rows when the write fails part-way", async () => {
      const { db, close } = await openTempDb(createCatalogTables);
      try {
         await saveReads(db, ENV, PKG, [read("d1", "k1", 1000)]);
         const before = await dump(db, "SELECT * FROM dimension_value_reads");
         const s = spied(db, /INSERT INTO dimension_value_reads/);
         await expect(
            saveReads(s.db, ENV, PKG, [read("d9", "k9", 1000)]),
         ).rejects.toThrow("injected failure");
         expect(await dump(db, "SELECT * FROM dimension_value_reads")).toEqual(
            before,
         );
      } finally {
         await close();
      }
   });
});

describe("a diff rebuild stores what a full rewrite stores", () => {
   it("ends with the same rows in every table as a write into an empty store", async () => {
      const staleNodes = catalogOf(
         [
            { key: "a", text: "old" },
            { key: "gone", text: "gone" },
         ],
         [["a", "gone"]],
      );
      const target = catalogOf(BASE_NODES, BASE_EDGES);
      const targetValues = [
         val("d1", "Red", 5),
         val("d1", "Blue", 3),
         val("d2", "Oslo", 1),
      ];
      const targetReads = [read("d1", "k1", 5000), read("d2", "k2", 5000)];
      const rows = async (db: DuckDBConnection) => ({
         nodes: await dump(
            db,
            "SELECT node_key, entity_id, kind, source_key, name, model_paths, derived_text FROM catalog_nodes ORDER BY node_key",
         ),
         edges: await dump(
            db,
            "SELECT * FROM catalog_edges ORDER BY kind, from_key, to_key, path",
         ),
         values: await dump(
            db,
            "SELECT dimension_key, value, normalized, count, origin FROM dimension_values ORDER BY dimension_key, value",
         ),
         reads: await dump(
            db,
            "SELECT dimension_key, givens, read_key, truncated, read_values, epoch_ms(read_at) AS ms FROM dimension_value_reads ORDER BY dimension_key",
         ),
      });
      const fresh = await openTempDb(createCatalogTables);
      const stale = await openTempDb(createCatalogTables);
      try {
         for (const [d, nodes, values, reads] of [
            [fresh.db, target, targetValues, targetReads],
            [stale.db, target, targetValues, targetReads],
         ] as const) {
            if (d === stale.db) {
               await saveCatalog(d, ENV, PKG, ...staleNodes);
               await saveValues(d, ENV, PKG, [
                  val("d1", "Red", 1),
                  val("old", "Z", 1),
               ]);
               await saveReads(d, ENV, PKG, [
                  read("d1", "old", 1),
                  read("old", "o", 1),
               ]);
            }
            await saveCatalog(d, ENV, PKG, ...nodes);
            await saveValues(d, ENV, PKG, values);
            await saveReads(d, ENV, PKG, reads);
         }
         const expected = await rows(fresh.db);
         expect(expected.nodes).toHaveLength(3);
         expect(await rows(stale.db)).toEqual(expected);
      } finally {
         await fresh.close();
         await stale.close();
      }
   });
});
