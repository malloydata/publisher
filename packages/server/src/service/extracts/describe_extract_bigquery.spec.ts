// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * An extract query's columns described on real BigQuery, from dry runs:
 * types from the dry run's result schema (INT64, NUMERIC and BIGNUMERIC,
 * STRING with and without a collation, STRUCT and ARRAY), and each string's
 * comparison, proved byte-wise only through the canary and a `tables.get` of
 * each table the dry run lists. Nothing here runs a query job or creates a
 * resource: a dry run reads no rows and bills no bytes, and `tables.get` is a
 * metadata read. The tables read are public (`bigquery-public-data`).
 *
 * Runs with application default credentials, billing dry runs to
 * `PUBLISHER_TEST_BIGQUERY_PROJECT`.
 */

import { BigQueryConnection } from "@malloydata/db-bigquery";
import { SingleConnectionRuntime } from "@malloydata/malloy";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import {
   describeExtractColumns,
   type ExtractDescription,
} from "./describe_extract";
import { extractQueryOf } from "../../test_helpers/extract_query";

const PROJECT = process.env.PUBLISHER_TEST_BIGQUERY_PROJECT;

const SHAKESPEARE = "bigquery-public-data.samples.shakespeare";

const MODEL = `
source: plays is bq.table('${SHAKESPEARE}')
source: shaped is bq.sql("""
  SELECT word, word_count,
    CAST(word_count AS NUMERIC) AS n, CAST(word_count AS BIGNUMERIC) AS bn,
    COLLATE(word, 'und:ci') AS ci,
    STRUCT(word AS w, word_count AS c, COLLATE(corpus, 'und:ci') AS cc) AS st,
    [word, corpus] AS arr,
    [STRUCT(word AS w)] AS arr_st,
    DATETIME '2026-01-02 03:04:05' AS dt
  FROM \`${SHAKESPEARE}\`
""")
query: projection is plays -> { select: word, word_count, corpus, corpus_date }
query: totals is plays -> { group_by: corpus; aggregate: n is word_count.sum(), mx is word_count.max(), av is word_count.avg() }
query: kinds is shaped -> { select: word, word_count, n, bn, ci, st, arr, arr_st, dt }
`;

function typesOf(d: ExtractDescription): Record<string, string | undefined> {
   return Object.fromEntries(d.columns.map((c) => [c.name, c.duckdbType]));
}

describe.skipIf(!PROJECT)(
   "describeExtractColumns on BigQuery (PUBLISHER_TEST_BIGQUERY_PROJECT, dry runs only)",
   () => {
      let bq: BigQueryConnection;
      let runtime: SingleConnectionRuntime;

      beforeAll(() => {
         bq = new BigQueryConnection({
            name: "bq",
            projectId: PROJECT,
            billingProjectId: PROJECT,
            location: "US",
         } as never);
         runtime = new SingleConnectionRuntime({ connection: bq } as never);
      });

      afterAll(async () => {
         await bq.close();
      });

      async function describeQuery(query: string, exactCompare: string[] = []) {
         const prepared = await runtime
            .loadModel(MODEL)
            .loadQueryByName(query)
            .getPreparedQuery();
         return describeExtractColumns(bq, extractQueryOf(prepared), {
            file: "plays.malloy",
            target: { queryName: query },
            exactCompare,
         });
      }

      it("types a plain projection of a base table, its strings byte-wise", async () => {
         const d = await describeQuery("projection");
         expect(d.findings).toEqual([]);
         expect(typesOf(d)).toEqual({
            word: "VARCHAR",
            word_count: "BIGINT",
            corpus: "VARCHAR",
            corpus_date: "BIGINT",
         });
         expect(d.columns.map((c) => c.originType)).toEqual([
            "STRING",
            "INT64",
            "STRING",
            "INT64",
         ]);
         expect(d.columns[0].strings).toEqual([
            {
               path: "word",
               comparison: { kind: "bytewise" },
               acknowledged: false,
            },
         ]);
      });

      it("keeps INT64 aggregates as BIGINT and an avg as DOUBLE", async () => {
         const d = await describeQuery("totals");
         expect(d.findings).toEqual([]);
         expect(typesOf(d)).toEqual({
            corpus: "VARCHAR",
            n: "BIGINT",
            mx: "BIGINT",
            av: "DOUBLE",
         });
      });

      it("maps NUMERIC and DATETIME, refuses BIGNUMERIC with a cast, and reads collation through STRUCT and ARRAY", async () => {
         const d = await describeQuery("kinds");
         expect(typesOf(d)).toEqual({
            word: "VARCHAR",
            word_count: "BIGINT",
            n: "DECIMAL(38,9)",
            bn: undefined,
            ci: undefined,
            st: undefined,
            arr: "VARCHAR[]",
            arr_st: 'STRUCT("w" VARCHAR)[]',
            dt: "TIMESTAMP",
         });
         const at = (column: string) =>
            d.findings.filter((f) => f.location.column === column);
         expect(at("bn")[0].code).toBe("extract-type-unmapped");
         expect(at("bn")[0].fix[0]).toMatchObject({
            requiresConfirmation: true,
            note: "rounds to 9 decimal places at the origin",
            edits: [{ column: "bn", expression: 'bn::"NUMERIC"' }],
         });
         expect(at("dt")).toEqual([]);
         expect(at("ci")[0].message).toBe(
            `kinds.ci compares under the collation und:ci on bq, so 'Acme' = 'ACME' may hold there; the stored copy compares exactly, where 'Acme' != 'ACME'. Declare #(column) compare="exact" on ci to accept that`,
         );
         expect(at("st.cc")[0].code).toBe("extract-collation-unacknowledged");
         expect(d.columns.find((c) => c.name === "st")?.originType).toBe(
            "STRUCT<w STRING, c INT64, cc STRING>",
         );
         // The strings the dry run names no collation for are not proved
         // byte-wise: the query reads a table holding none, but through SQL.
         const strings = Object.fromEntries(
            d.columns.flatMap((c) =>
               c.strings.map((s) => [s.path, s.comparison.kind]),
            ),
         );
         expect(strings).toEqual({
            word: "bytewise",
            ci: "equality",
            "st.w": "bytewise",
            "st.cc": "equality",
            "arr[]": "bytewise",
            "arr_st[].w": "bytewise",
         });
      });

      it('takes #(column) compare="exact" on a column as covering every text value in it', async () => {
         const d = await describeQuery("kinds", ["ci", "st"]);
         expect(d.findings.map((f) => f.code).sort()).toEqual([
            "extract-type-unmapped",
         ]);
         expect(typesOf(d).st).toBe(
            'STRUCT("w" VARCHAR, "c" BIGINT, "cc" VARCHAR)',
         );
      });
   },
);
