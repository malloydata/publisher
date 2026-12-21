// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import {
   BadRequestError,
   ExtractCatalogUnreadableError,
   ExtractRefinementRefusedError,
   ExtractTimezoneRefusedError,
   extractUnavailable,
} from "../../errors";
import {
   extractUnavailableFinding,
   tableExpiredFinding,
} from "../inputs/binding_check";
import { resetMaterializationTelemetryForTesting } from "../../materialization_metrics";
import {
   type MetricsHarness,
   startMetricsHarness,
} from "../../test_helpers/metrics_harness";
import { ModelServing } from "./model_serving";

const METRIC = "publisher_extract_refusals_total";
const declaredBy = { modelPath: "m.malloy", target: "duckdb.orders" };
const where = { environment: "e", package: "p" };

/** A ModelServing whose query fails with `error` as it starts. */
function failingWith(error: Error): ModelServing {
   return new ModelServing({
      servedCopy: () => {
         throw error;
      },
   } as never);
}

describe("a query an extract refuses at serve time", () => {
   let harness: MetricsHarness;
   beforeEach(async () => {
      harness = await startMetricsHarness();
      resetMaterializationTelemetryForTesting();
   });
   afterEach(async () => {
      resetMaterializationTelemetryForTesting();
      await harness.shutdown();
   });

   const ROWS: [string, Error][] = [
      [
         "awaiting_build",
         extractUnavailable(
            "EXTRACT_AWAITING_BUILD",
            "duckdb.orders",
            { modelPath: "m.malloy" },
            extractUnavailableFinding(
               "EXTRACT_AWAITING_BUILD",
               "duckdb.orders",
               undefined,
               where,
               new Date(),
            ),
         ),
      ],
      [
         "refused",
         extractUnavailable(
            "EXTRACT_REFUSED",
            "duckdb.orders",
            { modelPath: "m.malloy" },
            extractUnavailableFinding(
               "EXTRACT_REFUSED",
               "duckdb.orders",
               "extract-type-unmapped",
               where,
               new Date(),
            ),
         ),
      ],
      [
         "expired",
         extractUnavailable(
            "EXTRACT_EXPIRED",
            "duckdb.orders",
            { modelPath: "m.malloy" },
            tableExpiredFinding("duckdb.orders", where, new Date()),
         ),
      ],
      ["refinement", new ExtractRefinementRefusedError("x", declaredBy)],
      ["timezone", new ExtractTimezoneRefusedError(declaredBy, "d_month")],
      ["catalog_unreadable", new ExtractCatalogUnreadableError("x")],
   ];

   for (const [reason, error] of ROWS) {
      it(`is counted under reason ${reason}, and still thrown`, async () => {
         await expect(
            failingWith(error).run({} as never, {} as never, {} as never),
         ).rejects.toBe(error);
         expect(await harness.collectCounter(METRIC, { reason })).toBe(1);
         expect(await harness.collectCounter(METRIC)).toBe(1);
      });
   }

   it("counts no other error", async () => {
      const error = new BadRequestError("not an extract's");
      await expect(
         failingWith(error).run({} as never, {} as never, {} as never),
      ).rejects.toBe(error);
      expect(await harness.collectCounter(METRIC)).toBe(0);
   });
});
