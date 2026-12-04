// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { BigQueryConnection } from "@malloydata/db-bigquery";
import {
   type Connection,
   type PersistSource,
   SingleConnectionRuntime,
} from "@malloydata/malloy";
import { afterEach, describe, expect, it } from "bun:test";
import { recordConnectionType } from "../connection_type";
import type { BigQueryBuildUnread } from "./domain/collation";
import { simulatedBigQueryRead } from "./simulated_build";

const realFetch = globalThis.fetch;
afterEach(() => {
   globalThis.fetch = realFetch;
});

/**
 * A BigQuery connection recorded as a `publisher` proxy, whose SQL the host
 * refuses, counting each statement.
 */
function proxy(): { connection: Connection; sql: string[] } {
   const connection = new BigQueryConnection({
      name: "bq",
      projectId: "proj",
      billingProjectId: "proj",
      location: "US",
   });
   const sql: string[] = [];
   const stub = connection as unknown as Record<string, unknown>;
   stub.fetchTableSchema = async (tableName: string, tablePath: string) => ({
      type: "table",
      name: tableName,
      tablePath,
      connection: "bq",
      dialect: "standardsql",
      fields: [{ name: "region", type: "string" }],
   });
   stub.runSQL = async (statement: string) => {
      sql.push(statement);
      throw new Error("Access denied: raw SQL is not allowed");
   };
   recordConnectionType(connection, "publisher", {
      config: {
         name: "bq",
         type: "publisher",
         publisherConnection: {
            connectionUri:
               "https://host.example/api/v0/projects/p/connections/bq",
         },
      },
   });
   return { connection: connection as unknown as Connection, sql };
}

/** The build of `source: s is bq.table('proj.d.t')`, as a simulation reads it. */
async function build(connection: Connection) {
   const model = new SingleConnectionRuntime({ connection }).loadModel(
      "source: s is bq.table('proj.d.t')",
   );
   const { sql } = await model
      .loadQuery("run: s -> { select: * }")
      .getPreparedResult();
   const def = (
      (await model.getModel()) as unknown as {
         _modelDef: { contents: Record<string, unknown> };
      }
   )._modelDef.contents.s;
   return {
      source: {
         connectionName: "bq",
         _sourceDef: def,
      } as unknown as PersistSource,
      sql,
   };
}

/** A host answering `include=collations` for a binary table, recording each request. */
function host(): { urls: string[]; signals: (AbortSignal | undefined)[] } {
   const urls: string[] = [];
   const signals: (AbortSignal | undefined)[] = [];
   globalThis.fetch = (async (url: unknown, init?: RequestInit) => {
      urls.push(String(url));
      signals.push(init?.signal ?? undefined);
      init?.signal?.throwIfAborted();
      return new Response(
         JSON.stringify({
            resource: "d.t",
            asOf: "2026-12-03T00:00:00.000Z",
            relationKind: "table",
            collationRead: "information_schema",
            defaultCollation: "binary",
            columns: [
               { name: "region", nativeType: "STRING", collation: "binary" },
            ],
         }),
         { status: 200, headers: { "Content-Type": "application/json" } },
      );
   }) as typeof fetch;
   return { urls, signals };
}

describe("a simulated BigQuery build's strings, on a publisher proxy", () => {
   it("reads them from the host, with no SQL through the proxy", async () => {
      const { connection, sql } = proxy();
      const { source, sql: buildSQL } = await build(connection);
      const asked = host();
      const unread: BigQueryBuildUnread[] = [];
      const read = simulatedBigQueryRead(
         connection,
         source,
         buildSQL,
         (u) => unread.push(u),
         new Map(),
      );
      expect(await read(["region"])).toBe(true);
      expect(asked.urls).toHaveLength(1);
      expect(asked.urls[0]).toEndWith("?include=collations");
      expect(sql).toEqual([]);
      expect(unread).toEqual([]);
   });

   it("reads nothing for a table with no string column", async () => {
      const { connection, sql } = proxy();
      const { source, sql: buildSQL } = await build(connection);
      const asked = host();
      const read = simulatedBigQueryRead(
         connection,
         source,
         buildSQL,
         () => {},
         new Map(),
      );
      expect(await read([])).toEqual(new Map());
      expect(asked.urls).toEqual([]);
      expect(sql).toEqual([]);
   });

   it("aborts the host read when the read budget's signal does", async () => {
      const { connection } = proxy();
      const { source, sql: buildSQL } = await build(connection);
      const asked = host();
      const budget = new AbortController();
      budget.abort();
      const unread: BigQueryBuildUnread[] = [];
      const read = simulatedBigQueryRead(
         connection,
         source,
         buildSQL,
         (u) => unread.push(u),
         new Map(),
         budget.signal,
      );
      expect(await read(["region"])).toBe("unread");
      expect(asked.signals[0]?.aborted).toBe(true);
      expect(unread).toMatchObject([{ reason: "host_unreachable" }]);
   });
});
