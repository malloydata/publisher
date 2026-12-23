// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import type { DuckDBConnection } from "../../storage/duckdb/DuckDBConnection";
import { createCatalogTables } from "../../storage/duckdb/schema";
import { openTempDb } from "../../test_helpers/fcj_fixture";
import { type DesiredRow, type RowDiffSpec, writeRowDiff } from "./row_diff";
import { saveReads, type StoredRead } from "./values_index";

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

const dump = (db: DuckDBConnection, sql: string) =>
   db.all<Record<string, unknown>>(sql);

/**
 * Two tables of the shapes the diff serves: one keyed, with a value column
 * and a stamp, and one whose columns are all key (an edge list). Test-only,
 * so the diff is checked apart from any table a release writes.
 */
async function createTestTables(db: DuckDBConnection): Promise<void> {
   await createCatalogTables(db);
   await db.run(`CREATE TABLE t_nodes (
      environment_name VARCHAR NOT NULL,
      package_name VARCHAR NOT NULL,
      node_key VARCHAR NOT NULL,
      text VARCHAR,
      count BIGINT,
      updated_at TIMESTAMP
   )`);
   await db.run(`CREATE TABLE t_edges (
      environment_name VARCHAR NOT NULL,
      package_name VARCHAR NOT NULL,
      from_key VARCHAR NOT NULL,
      to_key VARCHAR NOT NULL
   )`);
}

const NODE_SPEC: RowDiffSpec = {
   table: "t_nodes",
   keyColumns: ["node_key"],
   valueColumns: [{ name: "text" }, { name: "count" }],
   stampColumns: ["updated_at"],
};

const EDGE_SPEC: RowDiffSpec = {
   table: "t_edges",
   keyColumns: ["from_key", "to_key"],
   valueColumns: [],
};

type Node = [key: string, text: string, count?: number];

/** Make both test tables equal `nodes` and `edges`, in one transaction. */
async function save(
   db: DuckDBConnection,
   nodes: Node[],
   edges: Array<[string, string]> = [],
): Promise<void> {
   const nodeRows: DesiredRow[] = nodes.map(([key, text, count]) => ({
      key: [key],
      params: [text, count ?? 1],
   }));
   const edgeRows: DesiredRow[] = edges.map((e) => ({ key: e, params: [] }));
   const now = new Date().toISOString();
   await db.transaction(async (tx) => {
      await writeRowDiff(
         tx,
         { ...NODE_SPEC, stampParams: [now] },
         ENV,
         PKG,
         nodeRows,
      );
      await writeRowDiff(tx, EDGE_SPEC, ENV, PKG, edgeRows);
   });
}

const BASE_NODES: Node[] = [
   ["a", "alpha"],
   ["b", "beta"],
   ["c", "gamma"],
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

describe("rows are written as a diff", () => {
   it("writes no row when nothing changed, and leaves the embeddings alone", async () => {
      const { db, close } = await openTempDb(createTestTables);
      try {
         await save(db, BASE_NODES, BASE_EDGES);
         await seedEmbedding(db, "catalog_embeddings", "a");
         const before = await dump(
            db,
            "SELECT * FROM t_nodes ORDER BY node_key",
         );
         const s = spied(db);
         await save(s.db, BASE_NODES, BASE_EDGES);
         expect(s.writes).toEqual([]);
         expect(
            await dump(db, "SELECT * FROM t_nodes ORDER BY node_key"),
         ).toEqual(before);
         expect(
            await dump(db, "SELECT node_key FROM catalog_embeddings"),
         ).toEqual([{ node_key: "a" }]);
      } finally {
         await close();
      }
   });

   it("touches only the row that changed, the one added and the one removed", async () => {
      const { db, close } = await openTempDb(createTestTables);
      try {
         await save(db, BASE_NODES, BASE_EDGES);
         const before = new Map(
            (
               await dump(
                  db,
                  "SELECT node_key, CAST(updated_at AS VARCHAR) AS at FROM t_nodes",
               )
            ).map((r) => [r.node_key, r.at]),
         );
         await new Promise((r) => setTimeout(r, 5));
         const s = spied(db);
         await save(
            s.db,
            [
               ["a", "alpha"],
               ["b", "beta, edited"],
               ["d", "delta"],
            ],
            [
               ["a", "b"],
               ["b", "d"],
            ],
         );
         expect(s.writes.sort()).toEqual([
            "DELETE FROM t_edges",
            "DELETE FROM t_nodes",
            "INSERT INTO t_edges",
            "INSERT INTO t_nodes",
         ]);
         const after = await dump(
            db,
            "SELECT node_key, text, CAST(updated_at AS VARCHAR) AS at FROM t_nodes ORDER BY node_key",
         );
         expect(after.map((r) => [r.node_key, r.text])).toEqual([
            ["a", "alpha"],
            ["b", "beta, edited"],
            ["d", "delta"],
         ]);
         expect(after[0].at).toBe(before.get("a"));
         expect(after[1].at).not.toBe(before.get("b"));
         expect(
            await dump(
               db,
               "SELECT from_key, to_key FROM t_edges ORDER BY from_key",
            ),
         ).toEqual([
            { from_key: "a", to_key: "b" },
            { from_key: "b", to_key: "d" },
         ]);
      } finally {
         await close();
      }
   });

   it("leaves the previous rows of every table when the write fails part-way", async () => {
      const { db, close } = await openTempDb(createTestTables);
      try {
         await save(db, BASE_NODES, BASE_EDGES);
         const nodes = await dump(
            db,
            "SELECT * FROM t_nodes ORDER BY node_key",
         );
         const edges = await dump(
            db,
            "SELECT * FROM t_edges ORDER BY from_key",
         );
         const s = spied(db, /INSERT INTO t_edges/);
         await expect(
            save(s.db, [["z", "zeta"]], [["z", "z"]]),
         ).rejects.toThrow("injected failure");
         expect(
            await dump(db, "SELECT * FROM t_nodes ORDER BY node_key"),
         ).toEqual(nodes);
         expect(
            await dump(db, "SELECT * FROM t_edges ORDER BY from_key"),
         ).toEqual(edges);
      } finally {
         await close();
      }
   });

   it("stores a value cut through a surrogate pair, with U+FFFD for the lone half, rather than failing the write", async () => {
      const { db, close } = await openTempDb(createTestTables);
      try {
         const cut = "Caf\u00e9 \ud83d"; // the first half of an emoji
         await save(db, [
            ["k1", cut],
            ["k2", "ok"],
         ]);
         expect(
            await dump(db, "SELECT text FROM t_nodes ORDER BY node_key"),
         ).toEqual([{ text: "Caf\u00e9 \ufffd" }, { text: "ok" }]);
      } finally {
         await close();
      }
   });

   it("rewrites many changed rows in a few batched statements, not one per row", async () => {
      const { db, close } = await openTempDb(createTestTables);
      try {
         const many = (count: number): Node[] =>
            Array.from({ length: 1000 }, (_, i) => [`v${i}`, "x", count]);
         await save(db, many(1));
         const s = spied(db);
         // A rebuild that changes every row's count.
         await save(s.db, many(2));
         expect(s.writes.filter((w) => w.startsWith("UPDATE"))).toEqual([]);
         expect(s.writes.length).toBeLessThanOrEqual(10);
         expect(
            await dump(
               db,
               "SELECT count(*)::INTEGER AS n, min(count)::INTEGER AS lo, max(count)::INTEGER AS hi FROM t_nodes",
            ),
         ).toEqual([{ n: 1000, lo: 2, hi: 2 }]);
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
      const targetReads = [read("d1", "k1", 5000), read("d2", "k2", 5000)];
      const rows = async (db: DuckDBConnection) => ({
         nodes: await dump(
            db,
            "SELECT node_key, text, count FROM t_nodes ORDER BY node_key",
         ),
         edges: await dump(
            db,
            "SELECT * FROM t_edges ORDER BY from_key, to_key",
         ),
         reads: await dump(
            db,
            "SELECT dimension_key, givens, read_key, truncated, read_values, epoch_ms(read_at) AS ms FROM dimension_value_reads ORDER BY dimension_key",
         ),
      });
      const fresh = await openTempDb(createTestTables);
      const stale = await openTempDb(createTestTables);
      try {
         for (const d of [fresh.db, stale.db]) {
            if (d === stale.db) {
               await save(
                  d,
                  [
                     ["a", "old"],
                     ["gone", "gone"],
                  ],
                  [["a", "gone"]],
               );
               await saveReads(d, ENV, PKG, [
                  read("d1", "old", 1),
                  read("old", "o", 1),
               ]);
            }
            await save(d, BASE_NODES, BASE_EDGES);
            await saveReads(d, ENV, PKG, targetReads);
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
