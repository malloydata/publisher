// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * An extract's describe that this server's session broker turns away (no
 * free session: ConnectionPoolExhaustedError) says nothing of the origin: it
 * is sent again within its bound, or the load's deadline, and when it is
 * still turned away its finding is one the outcome rule never refuses for
 * (`describeTurnedAwayByBroker`) (0.25.5).
 */
import type { Connection } from "@malloydata/malloy";
import { describe, expect, it } from "bun:test";
import { ConnectionPoolExhaustedError } from "../../errors";
import { describeExtractColumns } from "./describe_extract";
import { describeTurnedAwayByBroker } from "./describe_turned_away";

const refusal = () =>
   ConnectionPoolExhaustedError.forSessions({
      connection: "dbx",
      lane: "metadata",
      class: "query",
      catalogConnection: true,
      cap: 3,
      inUse: 1,
      waiting: 1,
      waitedMs: 50,
      cause: "cap",
   });

/** A Databricks origin whose first `refusals` statements the broker turns away. */
function busyFor(refusals: number): {
   connection: Connection;
   sent: () => number;
} {
   let sent = 0;
   const connection = {
      name: "dbx",
      dialectName: "databricks",
      async runSQL() {
         sent++;
         if (sent <= refusals) throw refusal();
         return {
            rows: [{ col_name: "id", data_type: "bigint", comment: null }],
            totalRows: 1,
         };
      },
   } as unknown as Connection;
   return { connection, sent: () => sent };
}

const query = { sql: "SELECT 1 AS `id`", columns: [{ name: "id" }] };
const target = { queryName: "q" } as const;

describe("an extract describe the session broker turns away", () => {
   it("is sent again, and describes the origin once a session frees", async () => {
      const origin = busyFor(1);
      const d = await describeExtractColumns(origin.connection, query, {
         target,
         timeoutMs: 5_000,
      });
      expect(d.findings).toEqual([]);
      expect(d.columns.map((c) => c.name)).toEqual(["id"]);
      expect(origin.sent()).toBe(2);
   });

   it("still turned away past its bound, is a finding the outcome rule never refuses for", async () => {
      const origin = busyFor(Number.POSITIVE_INFINITY);
      const d = await describeExtractColumns(origin.connection, query, {
         target,
         timeoutMs: 200,
      });
      expect(d.findings.map((f) => f.code)).toEqual([
         "extract-origin-unreachable",
      ]);
      expect(describeTurnedAwayByBroker(d.findings[0])).toBe(true);
      // Decided by the error, never by the text: a finding that only quotes
      // the broker's words is not one, nor is a failure of the origin.
      expect(
         describeTurnedAwayByBroker({
            code: "extract-origin-unreachable",
            message: `${d.findings[0].message}`,
         }),
      ).toBe(false);
      expect(
         describeTurnedAwayByBroker({
            code: "extract-origin-unreachable",
            message: "dbx could not describe q: connect ECONNREFUSED",
         }),
      ).toBe(false);
   });
});
