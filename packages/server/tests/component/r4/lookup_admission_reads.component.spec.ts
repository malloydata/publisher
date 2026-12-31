// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A query makes no catalog read and compiles nothing beyond its own to judge
 * a stored answer's string comparisons: what the source compares under was
 * read at the bind, and what the stored table holds was recorded by its
 * build. It walks the IR of its own source once. It answers every caller as live does:
 * a gate over a byte-exact string column is served from the stored table,
 * one over a NOCASE column answers live.
 */

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { installSettings } from "../../../src/test_helpers/settings_env";
import {
   freshLoadPool,
   type LoadedFixture,
   loadFixture,
   type Outcome,
} from "../../../src/test_helpers/conformance/package_runner";
import {
   type MetricsHarness,
   startMetricsHarness,
} from "../../../src/test_helpers/metrics_harness";
import {
   type AdmissionIOSpy,
   spyAdmissionIO,
} from "../../../src/test_helpers/admission_io_spy";
import { resetMaterializationTelemetryForTesting } from "../../../src/materialization_metrics";
import { rowDifference } from "./harness";

const rowsOf = (collate: string) => `duckdb.sql("""
  SELECT CAST(id AS BIGINT) AS id, category, region${collate} AS region
  FROM (VALUES (1, 'A', 'east'), (2, 'A', 'East'), (3, 'B', 'EAST'),
               (4, 'B', 'west')) AS t(id, category, region)
""")`;

/** Each source in a database of its own: only `ci_eq`'s has a `COLLATE`. */
const modelOf = (
   name: string,
   collate: string,
) => `##! experimental { givens persistence access_modifiers }
given: REGION :: string

#(access_filter) region = $REGION
#(materialize) name="${name}"
source: ${name} is ${rowsOf(collate)} extend { primary_key: id }
`;
const SOURCES = { bin_eq: "", ci_eq: " COLLATE NOCASE" };

const query = (s: string) =>
   `run: ${s} -> { group_by: region; aggregate: n is count(); order_by: region }`;
const CALLERS = [{ REGION: "east" }, { REGION: "EAST" }];

describe("admission over a stored table", () => {
   let restore: () => void;
   const loaders: Awaited<ReturnType<typeof loadFixture>>[] = [];
   const fixtures: Record<string, LoadedFixture> = {};
   let metrics: MetricsHarness;
   let spy: AdmissionIOSpy;
   const live = new Map<string, unknown>();

   beforeAll(async () => {
      restore = installSettings({
         env: {},
      }).restore;
      await freshLoadPool();
      for (const [s, collate] of Object.entries(SOURCES)) {
         const loader = await loadFixture(
            { "m.malloy": modelOf(s, collate) },
            collate ? {} : { rowsInFiles: [s] },
         );
         loaders.push(loader);
         for (const [i, g] of CALLERS.entries()) {
            live.set(`${s}${i}`, await loader.run("m.malloy", query(s), g));
         }
         fixtures[s] = await loader.bind();
      }
      metrics = await startMetricsHarness();
      resetMaterializationTelemetryForTesting();
      spy = spyAdmissionIO();
   }, 900_000);

   afterAll(async () => {
      spy?.restore();
      await metrics?.shutdown();
      resetMaterializationTelemetryForTesting();
      for (const f of Object.values(fixtures)) await f.dispose();
      for (const l of loaders) await l.dispose().catch(() => {});
      restore?.();
      await freshLoadPool();
   });

   it("answers every caller as live does: the byte-exact gate from the table, the NOCASE one live", async () => {
      for (const [s, via] of [
         ["bin_eq", "served_copy"],
         ["ci_eq", undefined],
      ] as const) {
         for (const [i, g] of CALLERS.entries()) {
            const got = await fixtures[s].run("m.malloy", query(s), g);
            const was = live.get(`${s}${i}`) as Outcome;
            expect("answer" in was && "answer" in got).toBe(true);
            if ("answer" in was && "answer" in got) {
               expect(
                  rowDifference(was.answer.rows, got.answer.rows),
               ).toBeUndefined();
            }
            expect("answer" in got && got.answer.via).toBe(
               via ?? (undefined as never),
            );
         }
      }
   });

   it("runs no SQL and compiles nothing while it judges them", async () => {
      // The spy saw the queries' own SQL, and admission decided each.
      expect(spy.seen()).toBeGreaterThan(0);
      expect(spy.decisions()).toBeGreaterThan(0);
      expect(spy.calls).toEqual([]);
      // Once for each query: the access rule alone keeps the live ones live.
      expect(await metrics.collectCounter("publisher_query_walks_total")).toBe(
         (1 + 1) * CALLERS.length,
      );
   });
});
