// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Data and answers for the duckdb and storage scenarios (docs/load-test.md).
//
// Every value is integer arithmetic on its row number. DuckDB writes the files
// from the SQL below; the expected answers are worked out here in JavaScript
// from the same arithmetic, with neither Malloy nor DuckDB, so a fault in
// either cannot hide in both sides of a comparison.

import { DuckDBInstance } from "@duckdb/node-api";
import { existsSync, mkdirSync, readFileSync, writeFileSync } from "fs";
import path from "path";

/** Rows in the dimension table, so the keys the facts join on. */
const KEYS = 1000;
const REGIONS = 12;
/** Prime and larger than any row count, so `pad` is distinct on every row. */
const PAD_MOD = 2_147_483_647;

/**
 * What a model adds to `tagged`, times its number: above any tagged package's
 * total, and small enough that number 30,000's answer is exact in JavaScript. */
const TAG = 10_000_000_000;

const keyOf = (i: number): number => (i * 7919) % KEYS;
/** `data` is the number of the files' owner, added to every row, so a total names it. */
const amountOf = (i: number, data = 0): number => ((i * 31 + 17) % 1009) + data;
/** NULL on every eleventh row. */
const qtyOf = (i: number): number | null => (i % 11 === 0 ? null : i % 5);
const padOf = (i: number): string => `p${(i * 1_000_003) % PAD_MOD}`;
const regionOf = (key: number): string =>
   `r${String(key % REGIONS).padStart(2, "0")}`;

/** Labels hold a comma and quotes, which a CSV reader must unquote. */
export const FACT_SQL = (rows: number, data = 0): string => `SELECT
   i AS id,
   (i * 7919) % ${KEYS} AS k,
   (i % 7)::INTEGER AS grp,
   ((i * 31 + 17) % 1009 + ${data})::INTEGER AS amount,
   CASE WHEN i % 11 = 0 THEN NULL ELSE (i % 5)::INTEGER END AS qty,
   'L' || (i % 97) || ', "q"' AS label,
   'p' || ((i * 1000003) % ${PAD_MOD}) AS pad
 FROM range(${rows}) t(i)`;

export type Row = Record<string, unknown>;

export interface Rows {
   parquet: number;
   csv: number;
   json: number;
}

/**
 * Write `folder`: fact.parquet, dim.parquet and, when asked for, fact.csv and
 * fact.json, all of them the files of number `data`.
 */
export async function writeData(
   dir: string,
   rows: Partial<Rows> & { parquet: number },
   { folder = "data", data: number = 0 } = {},
): Promise<void> {
   const at = path.join(dir, folder);
   const marker = path.join(at, ".rows.json");
   const wanted = JSON.stringify({ ...rows, data: number });
   if (existsSync(marker) && readFileSync(marker, "utf8") === wanted) return;
   mkdirSync(at, { recursive: true });
   const file = (name: string): string =>
      `'${path.join(at, name).replaceAll("'", "''")}'`;
   const instance = await DuckDBInstance.create(":memory:");
   const c = await instance.connect();
   try {
      await c.run(
         `COPY (${FACT_SQL(rows.parquet, number)}) TO ${file("fact.parquet")} (FORMAT parquet)`,
      );
      await c.run(
         `COPY (SELECT i AS k, 'r' || lpad((i % ${REGIONS})::VARCHAR, 2, '0') AS region, (i % 13)::INTEGER AS weight FROM range(${KEYS}) t(i)) TO ${file("dim.parquet")} (FORMAT parquet)`,
      );
      if (rows.csv) {
         await c.run(
            `COPY (${FACT_SQL(rows.csv, number)}) TO ${file("fact.csv")} (FORMAT csv, HEADER)`,
         );
      }
      if (rows.json) {
         await c.run(
            `COPY (${FACT_SQL(rows.json, number)}) TO ${file("fact.json")} (FORMAT json)`,
         );
      }
   } finally {
      c.closeSync();
      instance.closeSync();
   }
   writeFileSync(marker, wanted);
}

/** One fact source over a data file. `model` is the number its `tagged` measure carries. */
export function factSource(
   name: string,
   file: string,
   { model = 0, rollup = false, folder = "data" } = {},
): string {
   return `source: ${name} is duckdb.table('${folder}/${file}') extend {
  join_one: dim with k
  measure:
    n is count()
    total is amount.sum()
    hi is amount.max()
    q is qty.sum()
    no_qty is count() { where: qty is null }
    labels is count(label)
    weighted is source.sum(amount * dim.weight)
    tagged is amount.sum() + ${model * TAG}
${rollup ? '    #(rollup) grain=["grp"] freshness.window="24h"\n    rolled is amount.sum()\n' : ""}}
`;
}

export const dimSource = (
   folder = "data",
): string => `source: dim is duckdb.table('${folder}/dim.parquet') extend {
  primary_key: k
}
`;

/** The keys and amounts of `rows` facts, written out by DuckDB or by Postgres. */
export const rowsSource = (
   name: string,
   connection: string,
   rows: number,
   data: number,
): string => `
source: ${name} is ${connection}.sql("""
  SELECT (i * 7919) % ${KEYS} AS k, (i * 31 + 17) % 1009 + ${data} AS amount
  FROM generate_series(0, ${rows - 1}) AS t(i)
""")
`;

/** A stored table, and the rows it must hold. */
export const storedSource = (from: string): string => `
#(materialize) freshness.window="24h"
source: stored_by_k is ${from} -> {
  group_by: k
  aggregate: s is amount.sum(), c is count()
} extend {
  measure: groups is count(), grand is s.sum(), rows_in is c.sum()
}
`;

/** Whose model and whose data files gave an answer, by their numbers. */
export interface Origin {
   model: number;
   data: number;
}

/**
 * The origin a `tagged` answer over `rows` rows names, or undefined when its
 * total is no files': the model adds its number times TAG, and the files their
 * number once a row.
 */
export function readTag(answer: Row[], rows: number): Origin | undefined {
   const v = Number(answer[0]?.tagged);
   const data = ((v % TAG) - total(rows)) / rows;
   return Number.isSafeInteger(v) && Number.isInteger(data) && data >= 0
      ? { model: Math.floor(v / TAG), data }
      : undefined;
}

export interface Answer {
   name: string;
   /** Malloy, over the named source. */
   malloy: string;
   rows: Row[];
}

interface Totals {
   n: number;
   total: number;
   hi: number;
   q: number;
   no_qty: number;
   weighted: number;
}

const empty = (): Totals => ({
   n: 0,
   total: 0,
   hi: 0,
   q: 0,
   no_qty: 0,
   weighted: 0,
});

interface Expected {
   all: Totals;
   labels: number;
   byGroup: Totals[];
   byRegion: Map<string, Totals>;
   byKey: Totals[];
   top: Row[];
}

const answered = new Map<string, Expected>();
/** Every expected answer over the first `rows` rows of files `data`, in one pass. */
export function expected(rows: number, data = 0): Expected {
   const known = answered.get(`${rows}/${data}`);
   if (known) return known;
   const all = empty();
   const byGroup = Array.from({ length: Math.min(7, rows) }, empty);
   const byKey = Array.from({ length: KEYS }, empty);
   const top: { id: number; amount: number }[] = [];
   for (let i = 0; i < rows; i++) {
      const amount = amountOf(i, data);
      const qty = qtyOf(i);
      const key = keyOf(i);
      for (const t of [all, byGroup[i % 7]!, byKey[key]!]) {
         t.n++;
         t.total += amount;
         if (amount > t.hi) t.hi = amount;
         if (qty === null) t.no_qty++;
         else t.q += qty;
         t.weighted += amount * (key % 13);
      }
      // Rows come in id order, so a tie never displaces an earlier id.
      if (top.length < 10 || amount > top.at(-1)!.amount) {
         const at = top.findIndex((r) => r.amount < amount);
         top.splice(at < 0 ? top.length : at, 0, { id: i, amount });
         if (top.length > 10) top.pop();
      }
   }
   const byRegion = new Map<string, Totals>();
   byKey.forEach((t, key) => {
      if (t.n === 0) return;
      const r = byRegion.get(regionOf(key)) ?? empty();
      r.n += t.n;
      r.total += t.total;
      r.weighted += t.weighted;
      byRegion.set(regionOf(key), r);
   });
   const result = {
      all,
      labels: Math.min(97, rows),
      byGroup,
      byRegion,
      byKey,
      top,
   };
   answered.set(`${rows}/${data}`, result);
   return result;
}

/** The questions asked of one fact source, with their answers. */
export function questions(source: string, rows: number, data = 0): Answer[] {
   const e = expected(rows, data);
   const { n, total, hi, q, no_qty } = e.all;
   return [
      {
         name: "scan",
         malloy: `run: ${source} -> { aggregate: n, total, hi, q, no_qty, labels }`,
         rows: [{ n, total, hi, q, no_qty, labels: e.labels }],
      },
      {
         name: "group",
         malloy: `run: ${source} -> { group_by: grp; aggregate: n, total, q; order_by: grp }`,
         rows: e.byGroup.map((t, grp) => ({
            grp,
            n: t.n,
            total: t.total,
            q: t.q,
         })),
      },
      {
         name: "join",
         malloy: `run: ${source} -> { group_by: region is dim.region; aggregate: n, weighted; order_by: region }`,
         rows: [...e.byRegion]
            .sort(([a], [b]) => (a < b ? -1 : 1))
            .map(([region, t]) => ({ region, n: t.n, weighted: t.weighted })),
      },
      {
         name: "keys",
         malloy: `run: ${source} -> { group_by: k; aggregate: n, total, hi; order_by: k; limit: ${KEYS} }`,
         rows: e.byKey.flatMap((t, k) =>
            t.n ? [{ k, n: t.n, total: t.total, hi: t.hi }] : [],
         ),
      },
      {
         name: "top",
         malloy: `run: ${source} -> { select: id, amount; order_by: amount desc, id; limit: 10 }`,
         rows: e.top,
      },
      distinct(source, rows, data),
   ];
}

/** One group per row: the aggregate that needs the most memory, so the one that spills. */
export function distinct(source: string, rows: number, data = 0): Answer {
   return {
      name: "distinct",
      malloy: `run: ${source} -> { group_by: pad; aggregate: c is count(), s is amount.sum() } -> { aggregate: groups is count(), most is c.max(), total is s.sum() }`,
      rows: [{ groups: rows, most: 1, total: total(rows, data) }],
   };
}

const totals = new Map<number, number>();
/** The sum of `amount` over the first `rows` rows of files `data`. */
export function total(rows: number, data = 0): number {
   let sum = totals.get(rows);
   if (sum === undefined) {
      sum = 0;
      for (let i = 0; i < rows; i++) sum += amountOf(i);
      totals.set(rows, sum);
   }
   return sum + rows * data;
}

/** The rolled-up measure by its grain, which a rollup may answer. */
export function rolled(source: string, rows: number, data = 0): Answer {
   return {
      name: "rollup",
      malloy: `run: ${source} -> { group_by: grp; aggregate: rolled; order_by: grp }`,
      rows: expected(rows, data).byGroup.map((t, grp) => ({
         grp,
         rolled: t.total,
      })),
   };
}

export function stored(rows: number, data = 0): Answer {
   return {
      name: "stored",
      malloy: "run: stored_by_k -> { aggregate: groups, grand, rows_in }",
      rows: [
         {
            groups: Math.min(KEYS, rows),
            grand: total(rows, data),
            rows_in: rows,
         },
      ],
   };
}

/** `count` rows in id order, each with a constant `width` characters wide. */
export const listing = (source: string, count: number, width = 0): string =>
   // The filter: DuckDB sorts every row it is given, wide included, so without
   // it the memory a page needs grows with the table and not with the page.
   `run: ${source} -> { select: id, amount, pad${width ? `, wide is repeat('x', ${width})` : ""}; ${width ? `where: id < ${count}; ` : ""}order_by: id; limit: ${count} }`;

/** What is wrong with a listing's rows, if anything. */
export function checkListing(
   rows: Row[],
   count: number,
   width = 0,
): string | undefined {
   if (rows.length !== count) return `${rows.length} rows, not ${count}`;
   for (let i = 0; i < count; i++) {
      const r = rows[i]!;
      if (
         Number(r.id) !== i ||
         Number(r.amount) !== amountOf(i) ||
         r.pad !== padOf(i) ||
         (width > 0 && String(r.wide).length !== width)
      ) {
         return `row ${i} is ${JSON.stringify(r).slice(0, 120)}`;
      }
   }
   return undefined;
}

/** The size of a listing's rows as JSON, without wide's characters. */
export function listingBytes(count: number): number {
   let bytes = 2;
   for (let i = 0; i < count; i++) {
      bytes +=
         JSON.stringify({ id: i, amount: amountOf(i), pad: padOf(i), wide: "" })
            .length + 1;
   }
   return bytes;
}

/** What differs between an answer and its expected rows, if anything. */
export function difference(rows: Row[], want: Row[]): string | undefined {
   if (rows.length !== want.length) {
      return `${rows.length} rows, not ${want.length}`;
   }
   for (let i = 0; i < want.length; i++) {
      for (const [k, v] of Object.entries(want[i]!)) {
         const got = rows[i]![k];
         const same =
            typeof v === "number"
               ? got !== null && got !== undefined && Number(got) === v
               : got === v;
         if (!same) {
            return `row ${i}: ${k} is ${JSON.stringify(got)}, not ${JSON.stringify(v)}`;
         }
      }
   }
   return undefined;
}

/** A query that runs for minutes at any size: only a cancel or a timeout ends it. */
export const ENDLESS_SOURCE = `source: endless is duckdb.sql("""
  SELECT count(*) AS c FROM range(100000000) a(i), range(100000) b(j) WHERE hash(i + j) % 7 = 3
""")
`;
export const ENDLESS_QUERY = "run: endless -> { select: c }";
