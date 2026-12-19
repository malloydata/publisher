// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import type { DuckDBConnection } from "@malloydata/db-duckdb";
import { tagSnowflakeSession } from "./snowflake";

/**
 * A DuckDB session whose Snowflake passthrough records each statement,
 * answers the session checks with Malloy's values, and refuses the
 * statements `refuse` matches.
 */
function passthroughSession(refuse?: RegExp) {
   const sent: string[] = [];
   const session = {
      runSQL: async (sql: string) => {
         sent.push(sql);
         if (refuse?.test(sql)) throw new Error("insufficient privileges");
         const shown = sql.match(/SHOW PARAMETERS LIKE ''(\w+)''/)?.[1];
         if (shown) {
            const value = shown === "TIMEZONE" ? "UTC" : "7";
            return { rows: [{ key: shown, value }] };
         }
         return { rows: [] };
      },
   } as unknown as DuckDBConnection;
   return { sent, session };
}

describe("a Snowflake build session", () => {
   it("aborts a statement whose client goes away, set before the read", async () => {
      const { sent, session } = passthroughSession();
      await tagSnowflakeSession(session, "sf_secret", undefined);
      const abort = sent.findIndex((sql) =>
         sql.includes("ALTER SESSION SET ABORT_DETACHED_QUERY = TRUE"),
      );
      expect(abort).toBeGreaterThanOrEqual(0);
      expect(sent[abort]).toContain("'sf_secret'");
   });

   it("still builds when the role may not set it", async () => {
      const { sent, session } = passthroughSession(/ABORT_DETACHED_QUERY/);
      await tagSnowflakeSession(session, "sf_secret", undefined);
      expect(sent.some((sql) => sql.includes("ABORT_DETACHED_QUERY"))).toBe(
         true,
      );
   });
});
