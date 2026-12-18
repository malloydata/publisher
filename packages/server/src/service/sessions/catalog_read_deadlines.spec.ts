// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A bind's, an upstream read's and a target-container read's statements
 * wait for a session until their own bound, never sessions.waitMs
 * (docs/database-sessions.md §4): each runs in a scope whose `waitUntil` is
 * its bound plus the grace that lets its own timeout answer first.
 */

import { describe, expect, it } from "bun:test";
import { readTableColumns } from "../materialization/run/database_column_read";
import { readTargetContainers } from "../materialization/run/target_container_read";
import { readUpstreamSchemas } from "../materialization/run/upstream_schema_read";
import {
   currentSessionScope,
   WAIT_DEADLINE_GRACE_MS,
   waitDeadlineOf,
} from "./scope";

/** A connection that records how long each statement's scope may wait for a session. */
function recording(dialectName = "postgres") {
   const waits: (number | undefined)[] = [];
   const connection = {
      name: "pg",
      dialectName,
      runSQL: async () => {
         const until = waitDeadlineOf(currentSessionScope());
         waits.push(
            until === undefined ? undefined : until - performance.now(),
         );
         return { rows: [] };
      },
   };
   return { waits, connection };
}

/** Every wait is the bound plus the grace, less the time the read took before its statement ran. */
function expectBound(waits: (number | undefined)[], ms: number) {
   expect(waits.length).toBeGreaterThan(0);
   for (const left of waits) {
      expect(left).toBeDefined();
      expect(left!).toBeGreaterThan(ms + WAIT_DEADLINE_GRACE_MS - 5_000);
      expect(left!).toBeLessThanOrEqual(ms + WAIT_DEADLINE_GRACE_MS);
   }
}

describe("a catalog read's wait for a session (phase 2)", () => {
   it("is a bind's column read's own bound", async () => {
      const r = recording();
      await readTableColumns({
         tables: [
            { key: "t", connectionName: "pg", tableName: "public.deals" },
         ],
         connection: async () => r.connection as never,
         timeoutMs: 20_000,
      });
      expectBound(r.waits, 20_000);
   });

   it("is an upstream schema read's own bound", async () => {
      const r = recording();
      await readUpstreamSchemas({
         tables: [{ connectionName: "pg", table: "public.deals" }],
         connection: async () => r.connection as never,
         refresh: true,
         timeoutMs: 20_000,
      });
      expectBound(r.waits, 20_000);
   });

   it("is an upstream relation describe's own bound", async () => {
      // A dialect that reads a relation's schema with DESCRIBE.
      const r = recording("duckdb");
      await readUpstreamSchemas({
         tables: [{ connectionName: "pg", table: "main.deals" }],
         connection: async () => r.connection as never,
         refresh: true,
         timeoutMs: 20_000,
      });
      expectBound(r.waits, 20_000);
   });

   it("is a target-container read's own bound", async () => {
      const r = recording();
      await readTargetContainers({
         containers: [{ connectionName: "pg", container: "analytics" }],
         connection: async () => r.connection as never,
         timeoutMs: 20_000,
      });
      expectBound(r.waits, 20_000);
   });
});
