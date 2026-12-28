// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import {
   observeDuckDBAbandonedInstances,
   observeDuckDBMemory,
   recordPackageSandboxOpen,
} from "./duckdb_instance_metrics";
import {
   BadRequestError,
   DuckDBInstanceReplacingError,
   DuckDBInstanceUnrecoverableError,
   DuckLakeCatalogUnavailableError,
   internalErrorToHttpError,
   StoreUnrecoverableError,
} from "./errors";
import { classifyToolError } from "./mcp/handler_utils";
import { abandonedDuckDBInstanceCount } from "./service/duckdb/duckdb_hard_close";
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
         // A handle that fails to disconnect: its dead instance is kept.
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
                  { cause: "failed_disconnect" },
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
      internalErrorToHttpError(new BadRequestError("nope"));

      expect(await refusals("CONNECTION_UNRECOVERABLE")).toBe(1);
      // A lost DuckLake catalog answers the same reason as an instance being replaced.
      expect(await refusals("CONNECTION_REPLACING")).toBe(4);
      expect(await refusals("STORE_UNRECOVERABLE")).toBe(1);
      expect(
         await harness.collectCounter("publisher_duckdb_refusals_total"),
      ).toBe(6);
   });

   it("reports DuckDB memory by owner, unread instances, and package sandboxes by last query, from one read per scrape", async () => {
      let reads = 0;
      observeDuckDBMemory(async () => {
         reads++;
         return {
            // No reading for any destination instance: absent, not 0.
            bytesByOwner: new Map([
               ["environment", 1_000],
               ["package", 7_000],
               ["session", 0],
               ["unscoped", 0],
            ]),
            unreadByOwner: new Map([
               ["environment", 0],
               ["destination", 2],
               ["package", 1],
               ["session", 0],
               ["unscoped", 0],
            ]),
            packageSandboxes: new Map([
               ["never", { count: 3, bytes: 1_000 }],
               ["under_1h", { count: 2, bytes: 6_000 }],
               // Sandboxes with no reading at all: their bytes are absent.
               ["over_1h", { count: 1 }],
            ]),
         };
      });
      const byLabel = (
         points: { attributes: Record<string, unknown>; value: number }[],
         label: string,
      ) =>
         Object.fromEntries(
            points.map((p) => [String(p.attributes[label]), p.value]),
         );

      expect(
         byLabel(
            await harness.collectGaugePoints("publisher_duckdb_memory_bytes"),
            "owner",
         ),
      ).toEqual({
         environment: 1_000,
         package: 7_000,
         session: 0,
         unscoped: 0,
      });
      expect(reads).toBe(1);
      expect(
         byLabel(
            await harness.collectGaugePoints(
               "publisher_duckdb_memory_unread_instances",
            ),
            "owner",
         ),
      ).toEqual({
         environment: 0,
         destination: 2,
         package: 1,
         session: 0,
         unscoped: 0,
      });
      expect(
         byLabel(
            await harness.collectGaugePoints(
               "publisher_duckdb_package_sandboxes",
            ),
            "last_query",
         ),
      ).toEqual({ never: 3, under_1h: 2, over_1h: 1 });
      expect(
         byLabel(
            await harness.collectGaugePoints(
               "publisher_duckdb_package_sandbox_memory_bytes",
            ),
            "last_query",
         ),
      ).toEqual({ never: 1_000, under_1h: 6_000 });
   });

   it("reports no DuckDB memory when the read has nothing, or fails, and the scrape still succeeds", async () => {
      let answer: () => Promise<undefined> = async () => undefined;
      observeDuckDBMemory(() => answer());
      expect(
         await harness.collectGaugePoints("publisher_duckdb_memory_bytes"),
      ).toEqual([]);
      answer = async () => {
         throw new Error("unreadable");
      };
      expect(
         await harness.collectGaugePoints("publisher_duckdb_memory_bytes"),
      ).toEqual([]);
      // Other instruments are still collected on the same scrape.
      observeDuckDBAbandonedInstances(() => 1);
      expect(
         await harness.collectGauge("publisher_duckdb_abandoned_instances"),
      ).toBe(1);
   });

   it("counts package sandbox opens by trigger", async () => {
      recordPackageSandboxOpen("read_databases");
      recordPackageSandboxOpen("read_databases");
      recordPackageSandboxOpen("unnamed_default");
      expect(
         await harness.collectCounter("publisher_duckdb_sandbox_opens_total", {
            trigger: "read_databases",
         }),
      ).toBe(2);
      expect(
         await harness.collectCounter("publisher_duckdb_sandbox_opens_total", {
            trigger: "unnamed_default",
         }),
      ).toBe(1);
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
