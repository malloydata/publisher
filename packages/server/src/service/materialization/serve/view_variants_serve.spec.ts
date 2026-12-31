// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import * as sinon from "sinon";
import { logger } from "../../../logger";
import {
   persistedResultFixture,
   type PersistedResultFixture,
   pinnedOf,
} from "../../../test_helpers/persisted_result_fixture";
import { LegDecline } from "../domain/leg_decline";
import { makeLegs } from "./leg";
import { ReadAdmission } from "./read_admission";
import { compileFailureLogFields, PersistedViewServe } from "./view_variants";

/**
 * The persisted view leg against a real compile: which query texts call a
 * persisted view, which table it would read (built, stale, fresh, or altered
 * outside its build), and each way an attempt declines or answers from the
 * stored result. No query runs; an answer is checked by the SQL it compiles.
 */

const MODEL = `##! experimental { persistence }
source: orders is duckdb.sql("""
  select * from (values (1, 'east', 10.0), (2, 'west', 20.0)) as t(id, region, amount)
""") extend {
  measure: total is amount.sum()
  #(materialize)
  view: by_region is { group_by: region; aggregate: total; order_by: region }
  #(materialize)
  view: grand is { aggregate: total }
  view: plain is { group_by: region }
}

source: orders_ext is orders extend { dimension: big is amount > 15 }
`;

const STORED = "stored_by_region_t";

async function attemptOf(
   f: PersistedResultFixture,
   queryString: string,
   entries: Record<string, { tableName: string }>,
   views: PersistedViewServe = f.views,
) {
   const pinned = pinnedOf([], entries);
   return views.attempt({
      queryString,
      givens: undefined,
      authorRunnable: f.materializer.loadQuery(queryString),
      pinned,
      buildManifest: pinned.compilerManifest,
   });
}

async function declineOf(promise: Promise<unknown>): Promise<LegDecline> {
   const err = await promise.then(
      () => undefined,
      (e: unknown) => e,
   );
   expect(err).toBeInstanceOf(LegDecline);
   return err as LegDecline;
}

describe("PersistedViewServe (database)", () => {
   let f: PersistedResultFixture;
   let tableId: string;
   let built: Record<string, { tableName: string }>;
   beforeAll(async () => {
      f = await persistedResultFixture(MODEL);
      tableId = f.tableIdOf("orders__by_region__view");
      built = { [tableId]: { tableName: STORED } };
   });
   afterAll(async () => {
      await f?.cleanup();
   });

   it("plans the model's persisted views, and only those", () => {
      expect(f.views.hasPlans()).toBe(true);
      expect(
         f.views
            .plans()
            .map((p) => p.viewName)
            .sort(),
      ).toEqual(["by_region", "grand"]);
   });

   it("names the view a call reads, and nothing for a text that is not a call of one", () => {
      expect(
         f.views.calledView("run: orders -> by_region")?.plan.viewName,
      ).toBe("by_region");
      expect(
         f.views.calledView("run: orders -> by_region -> { select: region }")
            ?.call.laterStages,
      ).toBe(1);
      expect(f.views.calledView("run: orders -> plain")).toBeUndefined();
      expect(
         f.views.calledView("run: orders -> { group_by: region }"),
      ).toBeUndefined();
      // An extension is another source: its sourceID is not the view's.
      expect(
         f.views.calledView("run: orders_ext -> by_region"),
      ).toBeUndefined();
      expect(f.views.calledView("run: nowhere -> by_region")).toBeUndefined();
   });

   it("reports the table a call would read: unbuilt, stale past the pin, or fresh", () => {
      const call = "run: orders -> by_region";
      expect(f.views.reportedTable(call, pinnedOf())).toEqual({
         tableId,
         built: false,
         stale: false,
      });
      const old = new Date(Date.now() - 3_600_000).toISOString();
      expect(
         f.views.reportedTable(
            call,
            pinnedOf([], {
               [tableId]: {
                  tableName: STORED,
                  dataAsOf: old,
                  freshnessWindowSeconds: 60,
                  freshnessFallback: "live",
               },
            }),
         ),
      ).toEqual({
         tableId,
         built: true,
         stale: true,
         dataAsOf: old,
      });
      expect(f.views.reportedTable(call, pinnedOf([], built))).toEqual({
         tableId,
         built: true,
         stale: false,
      });
      expect(
         f.views.reportedTable("run: orders -> plain", pinnedOf([], built)),
      ).toBeUndefined();
   });

   it("answers an exact call from the stored table, its SQL reading it", async () => {
      const answer = await attemptOf(f, "run: orders -> by_region", built);
      expect(answer.table).toEqual({
         tableId,
         built: true,
         stale: false,
      });
      expect(answer.virtualMap).toBeUndefined();
      expect(answer.graftScope.cacheScope).toStartWith("persisted_view\u0000");
      const pinned = pinnedOf([], built);
      const { sql } = await answer.runnable.getPreparedResult({
         buildManifest: pinned.compilerManifest,
      } as never);
      expect(sql).toContain(STORED);
   });

   it("answers a query that goes on past the view from the stored table", async () => {
      const answer = await attemptOf(
         f,
         "run: orders -> by_region -> { select: region }",
         built,
      );
      expect(answer.table.built).toBe(true);
   });

   it("declines a refinement of the view", async () => {
      const decline = await declineOf(
         attemptOf(f, "run: orders -> by_region + { limit: 1 }", built),
      );
      expect(decline.code).toBe("view_shape_mismatch");
      expect(decline.reason).toBe("SHAPE_MISMATCH");
      expect(decline.callerDetail).toContain("refines `by_region`");
   });

   it("declines a text that calls no persisted view, with no detail", async () => {
      const decline = await declineOf(
         attemptOf(f, "run: orders_ext -> by_region", built),
      );
      expect(decline.code).toBe("view_shape_mismatch");
      expect(decline.callerDetail).toBeUndefined();
   });

   it("declines an unbuilt view as not built, and one bound but past its pin as stale", async () => {
      expect(
         (await declineOf(attemptOf(f, "run: orders -> by_region", {}))).code,
      ).toBe("view_not_built");
      const pinned = pinnedOf([], built);
      const stale = await declineOf(
         f.views.attempt({
            queryString: "run: orders -> by_region",
            givens: undefined,
            authorRunnable: f.materializer.loadQuery(
               "run: orders -> by_region",
            ),
            pinned,
            // The manifest the query compiles with does not hold the table.
            buildManifest: { entries: {}, strict: false },
         }),
      );
      expect(stale.code).toBe("view_stale");
   });

   it("declines a view whose stored rows cannot be regrouped into live's, saying why", async () => {
      const grandId = f.tableIdOf("orders__grand__view");
      const decline = await declineOf(
         attemptOf(f, "run: orders -> grand", {
            [grandId]: { tableName: "stored_grand_t" },
         }),
      );
      expect(decline.code).toBe("view_missing_field");
      // A column the stored result cannot give, not a query of another shape.
      expect(decline.reason).toBe("MISSING_FIELD");
      expect(decline.callerDetail).toBe(
         "the stored result cannot answer `grand` with live's columns: it groups by no dimension, so an empty result would come back as one row",
      );
   });

   it("declines, and logs, a variant compiled with no package context", async () => {
      const bare = new PersistedViewServe({
         modelPath: () => "m.malloy",
         modelDef: () => f.modelDef,
         facts: () => undefined,
         modelMaterializer: () => f.materializer,
         catalog: () => f.catalog,
         planModelPersistedViews: (m) =>
            f.views.plans().length > 0 && m
               ? { plans: f.views.plans() }
               : { plans: [] },
         planModelPersistedQueries: () => ({ plans: [] }),
      });
      const warn = sinon.stub(logger, "warn");
      try {
         const decline = await declineOf(
            attemptOf(f, "run: orders -> by_region", built, bare),
         );
         expect(decline.code).toBe("view_missing_field");
         expect(decline.callerDetail).toBe(
            "the query does not compile against the stored view",
         );
         const [message, meta] = warn.firstCall.args as unknown as [
            string,
            Record<string, unknown>,
         ];
         expect(message).toBe("A persisted-view variant did not compile");
         // Why it did not compile, as a code: no error text reaches a log.
         expect(meta).toMatchObject({ errorCode: "variant_unavailable" });
         expect(meta).not.toHaveProperty("error");
      } finally {
         warn.restore();
      }
   });

   it("marks a table stored as of its build, so read admission declines an access decision over it", async () => {
      // The other checks keep access decisions off this leg today; this
      // backstop must decline one on its own, so it has to see the flag. A
      // database view's table has no binding: its manifest entry carries it.
      const pinned = pinnedOf([], {
         [tableId]: { tableName: STORED, asOfBuild: true },
      });
      const query = {
         queryString: "run: orders -> by_region",
         givens: undefined,
         authorRunnable: f.materializer.loadQuery("run: orders -> by_region"),
      };
      const [leg] = makeLegs(pinned, { persistedViews: f.views });
      const answer = await leg.attempt(query, pinned);
      expect(answer.resultTableRead).toMatchObject({
         tier: "database",
         tablePath: STORED,
         asOfBuild: true,
      });
      // The path report does not carry it.
      expect(answer.viewTable).not.toHaveProperty("asOfBuild");
      const admission = new ReadAdmission(query);
      // Past an entry-point gate: an access decision, declined.
      expect((await admission.decide("view", answer, true)).verdict).toEqual({
         admit: false,
         reason: "as_of_build_access",
         detail: expect.any(String),
      });
      // The query reads no given and passes no gate: no access decision.
      // Its result's ordering is judged as any other: with no bind here to
      // record the source's capability, it fails closed.
      expect((await admission.decide("view", answer, false)).verdict).toEqual({
         admit: false,
         reason: "result_order_comparison",
         detail: expect.any(String),
      });
      // Without the flag the same answer is not an as-of-build read.
      const plain = await leg.attempt(query, pinnedOf([], built));
      expect(plain.resultTableRead).not.toHaveProperty("asOfBuild");
   });

   it("names the compiler key of a planned table, and none for an unplanned one", () => {
      const id = f.buildSourceIDOf("orders__by_region__view");
      // A table's address hashes its text, so it is never the compiler's key.
      const key = f.views.compilerKeyOf(id);
      expect(key).toMatch(/^[0-9a-f]{64}$/);
      expect(key).not.toBe(f.tableIdOf("orders__by_region__view"));
      expect(f.views.compilerKeyOf("nothing@file:///x")).toBeUndefined();
   });
});

/**
 * A database view's table altered outside its build: read through a typed
 * source over the columns it holds now, on its own connection.
 */
describe("PersistedViewServe (a table altered outside its build)", () => {
   let f: PersistedResultFixture;
   let tableId: string;
   let buildSourceID: string;
   const query = "run: orders -> by_region";
   const schema = [
      { name: "region", type: "VARCHAR" },
      { name: "total", type: "DOUBLE" },
   ];
   beforeAll(async () => {
      f = await persistedResultFixture(MODEL);
      tableId = f.tableIdOf("orders__by_region__view");
      buildSourceID = f.buildSourceIDOf("orders__by_region__view");
   });
   afterAll(async () => {
      await f?.cleanup();
   });

   function pinnedHeld(columns: { name: string; type: string }[]) {
      return pinnedOf([], {
         [tableId]: {
            tableName: STORED,
            dataAsOf: "2026-01-01T00:00:00.000Z",
            heldRead: { connectionName: "duckdb", columns },
         },
      } as never);
   }

   function attempt(columns: { name: string; type: string }[]) {
      const pinned = pinnedHeld(columns);
      return f.views.attempt({
         queryString: query,
         givens: undefined,
         authorRunnable: f.materializer.loadQuery(query),
         pinned,
         buildManifest: pinned.compilerManifest,
      });
   }

   it("reads the table through virtual() on its own connection", () => {
      const pinned = pinnedHeld(schema);
      const table = f.views.tableOf(
         { buildSourceID },
         pinned,
         pinned.compilerManifest,
      );
      expect([table.built, table.stale]).toEqual([true, false]);
      expect(table.dataAsOf).toBe("2026-01-01T00:00:00.000Z");
      expect(table.quotedPath).toBe(STORED);
      expect([...(table.virtualMap?.entries() ?? [])]).toEqual([
         ["duckdb", new Map([[tableId, STORED]])],
      ]);
   });

   it("answers an exact call from the stored table, its SQL reading it", async () => {
      const answer = await attempt(schema);
      expect(answer.table).toMatchObject({
         tableId,
         built: true,
         stale: false,
      });
      expect(answer.virtualMap?.get("duckdb")?.get(tableId)).toBe(STORED);
      const { sql } = await answer.runnable.getPreparedResult({
         virtualMap: answer.virtualMap,
      } as never);
      expect(sql).toContain(STORED);
   });

   // P3-06..09: a table a Snowflake session stored with its aliases folded
   // upper-case is matched by a unique case fold, as the served copy matches.
   it("P3-08: answers from a stored table whose columns a warehouse upper-cased", async () => {
      const answer = await attempt([
         { name: "REGION", type: "VARCHAR" },
         { name: "TOTAL", type: "DOUBLE" },
      ]);
      expect(answer.table.built).toBe(true);
   });

   it("declines a stored column that no cast reads as live's type", async () => {
      const decline = await declineOf(
         attempt([
            { name: "region", type: "VARCHAR" },
            { name: "total", type: "VARCHAR" },
         ]),
      );
      expect(decline.callerDetail).toBe(
         "the stored result cannot answer `by_region` with live's columns: the stored `total` (VARCHAR) cannot be read as live's number",
      );
   });
});

describe("compileFailureLogFields", () => {
   it("logs a compile failure as a code, with no compiler text", () => {
      // Malloy's own shape: a FILE line, each diagnostic, then the offending
      // line quoted with a caret under it.
      const error = [
         "Error(s) compiling model:",
         "FILE: internal://loadModel/secret_model.malloy",
         "line 3: `secret_region` is not defined",
         "  | run: orders -> { where: secret_region = 'ACME-42' group_by: carrier }",
         "  |                         ^",
         "line 4: 'ACME-42' cannot be compared with \"hidden_col\"",
      ].join("\n");
      const fields = compileFailureLogFields(error);
      expect(fields).toEqual({ errorCode: "compile_error" });
      const logged = JSON.stringify(fields);
      for (const fragment of [
         "secret_model",
         "secret_region",
         "ACME-42",
         "hidden_col",
         "orders",
         "carrier",
         "where:",
         "not defined",
         "compared",
      ]) {
         expect(logged).not.toContain(fragment);
      }
   });

   it("logs a reason of this module's own as a code too", () => {
      expect(
         compileFailureLogFields("unreadable source `m.malloy`\nmore text"),
      ).toEqual({ errorCode: "variant_unavailable" });
      expect(compileFailureLogFields(undefined)).toEqual({
         errorCode: "unknown",
      });
   });
});
