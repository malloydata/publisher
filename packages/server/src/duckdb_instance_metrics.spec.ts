// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { observeDuckDBAbandonedInstances } from "./duckdb_instance_metrics";
import {
   DuckDBInstanceReplacingError,
   DuckDBInstanceUnrecoverableError,
   DuckLakeCatalogUnavailableError,
   internalErrorToHttpError,
   NotImplementedError,
   StoreUnrecoverableError,
} from "./errors";
import { classifyToolError } from "./mcp/handler_utils";
import { abandonedDuckDBInstanceCount } from "./service/duckdb_hard_close";
import { resetInstrumentsForTesting } from "./telemetry";
import { holdDownConnection } from "./test_helpers/held_down_connection";
import {
   type MetricsHarness,
   startMetricsHarness,
} from "./test_helpers/metrics_harness";

describe("DuckDB instance metrics", () => {
   let harness: MetricsHarness;
   beforeEach(async () => {
      harness = await startMetricsHarness();
      resetInstrumentsForTesting();
   });
   afterEach(async () => {
      await harness.shutdown();
      resetInstrumentsForTesting();
   });

   const refusals = (reason: string) =>
      harness.collectCounter("publisher_duckdb_refusals_total", { reason });

   it("counts a death, and an abandon by its cause, from a real invalidation", async () => {
      const dir = fs.realpathSync(
         fs.mkdtempSync(path.join(os.tmpdir(), "duckdb-metrics-")),
      );
      try {
         // A catalog attached when the instance dies: DuckDB never frees it.
         const held = await holdDownConnection(dir, "lake", {
            owner: "environment",
            root: dir,
            kind: "ducklake",
         });
         try {
            expect(
               await harness.collectCounter(
                  "publisher_duckdb_instance_deaths_total",
               ),
            ).toBe(1);
            expect(
               await harness.collectCounter(
                  "publisher_duckdb_instance_abandons_total",
                  { cause: "catalog" },
               ),
            ).toBe(1);
            expect(
               await harness.collectCounter(
                  "publisher_duckdb_instance_abandons_total",
                  { cause: "failed_close" },
               ),
            ).toBe(0);
         } finally {
            held.release();
         }
      } finally {
         fs.rmSync(dir, { recursive: true, force: true });
      }
   });

   it("counts each refusal answered over REST and MCP by the reason code the caller got, and nothing else", async () => {
      internalErrorToHttpError(new DuckDBInstanceUnrecoverableError());
      internalErrorToHttpError(new DuckDBInstanceReplacingError());
      internalErrorToHttpError(new DuckDBInstanceReplacingError());
      internalErrorToHttpError(new StoreUnrecoverableError());
      internalErrorToHttpError(new DuckLakeCatalogUnavailableError("lake"));
      classifyToolError(
         "executeQuery",
         "env/pkg",
         new DuckDBInstanceReplacingError(),
      );
      // Classification without an answer, and an unrelated error, count nothing.
      internalErrorToHttpError(new DuckDBInstanceUnrecoverableError(), {
         log: false,
      });
      internalErrorToHttpError(new NotImplementedError("nope"));

      expect(await refusals("CONNECTION_UNRECOVERABLE")).toBe(1);
      // A lost DuckLake catalog answers the same reason as an instance being replaced.
      expect(await refusals("CONNECTION_REPLACING")).toBe(4);
      expect(await refusals("STORE_UNRECOVERABLE")).toBe(1);
      expect(
         await harness.collectCounter("publisher_duckdb_refusals_total"),
      ).toBe(6);
   });

   it("reports the abandoned instances at each scrape", async () => {
      let abandoned = 2;
      observeDuckDBAbandonedInstances(() => abandoned);
      expect(
         await harness.collectGauge("publisher_duckdb_abandoned_instances"),
      ).toBe(2);
      abandoned = 5;
      expect(
         await harness.collectGauge("publisher_duckdb_abandoned_instances"),
      ).toBe(5);
      // The reader main_server.ts registers.
      observeDuckDBAbandonedInstances(abandonedDuckDBInstanceCount);
      expect(
         await harness.collectGauge("publisher_duckdb_abandoned_instances"),
      ).toBe(abandonedDuckDBInstanceCount());
   });
});
