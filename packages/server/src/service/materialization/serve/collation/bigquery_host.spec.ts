// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A BigQuery source on a `publisher` proxy: the bind reads its tables'
 * collations from the host the proxy forwards to (`include=collations`),
 * never with catalog SQL through the proxy, which a host may refuse. A table
 * the host's answer does not prove byte-wise answers live.
 */

import { BigQueryConnection } from "@malloydata/db-bigquery";
import { type Connection, SingleConnectionRuntime } from "@malloydata/malloy";
import { describe, expect, it } from "bun:test";
import { lookupSourceDecline } from "../admission_lookup";
import {
   type CapabilityUnread,
   readStringCapabilities,
   recordStringCapabilities,
} from "../source_capability";
import { hostCollated, type HostTableCollations } from "./bigquery";
import { bigqueryBuildCompareBinary } from "./bigquery_build";
import type { BigQueryBuildUnread } from "../../domain/collation";
import type { GateReads } from "../../reads/gate_reads_types";

const LIVE = "a query that reads a string under a collation";

const STRING_READS: GateReads = {
   names: new Set(["region"]),
   columns: [["region"]],
   unresolved: false,
   scoped: true,
   gated: false,
   equalityOnly: false,
   entryPaths: [["region"]],
   entryPathsComplete: true,
   comparesNoString: false,
};

/** A BigQuery connection whose SQL a proxy's host refuses, counting each statement. */
function proxyBigQuery(projectId: string): {
   connection: Connection;
   sql: string[];
} {
   const connection = new BigQueryConnection({
      name: "bq",
      projectId,
      billingProjectId: projectId,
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
      fields: [
         { name: "id", type: "number" },
         { name: "region", type: "string" },
      ],
   });
   stub.runSQL = async (statement: string) => {
      sql.push(statement);
      throw new Error("Access denied: raw SQL is not allowed");
   };
   return { connection: connection as unknown as Connection, sql };
}

const binary = (name: string, nativeType = "STRING") => ({
   name,
   nativeType,
   collation: nativeType === "STRING" ? "binary" : null,
});

/** The decline for `run: s -> { group_by: region }` over `table`, read with `answer` from the host. */
async function decline(
   table: string,
   answer: HostTableCollations | Error,
   options: { projectId?: string; proxies?: boolean } = {},
): Promise<{
   refusal: string | undefined;
   sql: string[];
   asked: string[];
   unread: CapabilityUnread[];
}> {
   const { connection, sql } = proxyBigQuery(options.projectId ?? "proj");
   const runtime = new SingleConnectionRuntime({ connection });
   const materializer = runtime.loadModel(`source: s is bq.table('${table}')`);
   const asked: string[] = [];
   const unread: CapabilityUnread[] = [];
   recordStringCapabilities(
      runtime,
      await readStringCapabilities({
         modelDef: (await materializer.getModel())._modelDef,
         load: (q) => materializer.loadQuery(q),
         connection: async () => connection,
         onUnread: (u) => unread.push(u),
         host: {
            proxies: () => options.proxies ?? true,
            tableCollations: async (_c, path) => {
               asked.push(path);
               if (answer instanceof Error) throw answer;
               return answer;
            },
         },
      }),
   );
   const refusal = (
      await lookupSourceDecline({
         authorRunnable: materializer.loadQuery(
            "run: s -> { group_by: region }",
         ),
         reads: STRING_READS,
      })
   )?.refusal;
   return { refusal, sql, asked, unread };
}

describe("a BigQuery source on a publisher proxy", () => {
   it("is judged byte-wise from the host's answer, with no SQL through the proxy", async () => {
      const read = await decline("proj.d.t", {
         relationKind: "table",
         columns: [binary("id", "INT64"), binary("region")],
      });
      expect(read).toEqual({
         refusal: undefined,
         sql: [],
         asked: ["proj.d.t"],
         unread: [],
      });
   });

   it("places a table named without its project, on a proxy that names none", async () => {
      const read = await decline(
         "d.t",
         {
            relationKind: "table",
            columns: [binary("id", "INT64"), binary("region")],
         },
         { projectId: "{{projectId}}" },
      );
      expect(read.refusal).toBeUndefined();
      expect(read.asked).toEqual(["d.t"]);
   });

   it("answers live for a column the host reports collated", async () => {
      const read = await decline("proj.d.t", {
         relationKind: "table",
         columns: [
            binary("id", "INT64"),
            {
               name: "region",
               nativeType: "STRING",
               collation: "bigquery:und:ci",
            },
         ],
      });
      expect(read.refusal).toContain(LIVE);
   });

   it("answers live, and tells why, when the host does not report collations or does not answer", async () => {
      for (const answer of [
         { collationUnsupported: "The catalog's collation read failed" },
         new Error("connection refused"),
      ]) {
         const read = await decline("proj.d.t", answer);
         expect(read.refusal).toContain(LIVE);
         expect(read.unread).toMatchObject([
            {
               connectionName: "bq",
               reason: "host_table_unread",
               dataset: "d",
               table: "t",
            },
         ]);
      }
   });

   it("answers live when the host does not say the relation is a table: a view's columns may read binary over a collated one", async () => {
      const columns = [binary("id", "INT64"), binary("region")];
      for (const answer of [{ columns }, { relationKind: "view", columns }]) {
         const read = await decline("proj.d.t", answer);
         expect(read.refusal).toContain(LIVE);
         expect(read.sql).toEqual([]);
         expect(read.unread).toMatchObject([
            { reason: "host_table_unread", dataset: "d", table: "t" },
         ]);
      }
   });

   it("reads the catalog with SQL as before when the connection is not a proxy", async () => {
      const read = await decline(
         "proj.d.t",
         { relationKind: "table", columns: [binary("region")] },
         { proxies: false },
      );
      expect(read.asked).toEqual([]);
      expect(read.sql.length).toBeGreaterThan(0);
      expect(read.refusal).toContain(LIVE);
   });
});

describe("a host's answer, judged", () => {
   it("records each collated column by its BigQuery name, and skips binary and non-string ones", () => {
      expect(
         hostCollated({
            relationKind: "table",
            columns: [
               binary("id", "INT64"),
               binary("name"),
               {
                  name: "region",
                  nativeType: "STRING",
                  collation: "bigquery:und:ci",
               },
            ],
         }),
      ).toEqual(new Map([["region", "und:ci"]]));
   });

   it("judges a STRUCT or ARRAY only through the members the answer lists", () => {
      const record = {
         name: "req",
         nativeType: "STRUCT<url STRING>",
         collation: null,
      };
      expect(
         hostCollated({ relationKind: "table", columns: [record] }),
      ).toBeUndefined();
      expect(
         hostCollated({
            relationKind: "table",
            columns: [{ ...record, nativeType: "ARRAY<STRING>" }],
         }),
      ).toBeUndefined();
      expect(
         hostCollated({
            relationKind: "table",
            columns: [record, binary("req.url")],
         }),
      ).toEqual(new Map());
      expect(
         hostCollated({
            relationKind: "table",
            columns: [
               record,
               {
                  name: "req.url",
                  nativeType: "STRING",
                  collation: "bigquery:und:ci",
               },
            ],
         }),
      ).toEqual(new Map([["req.url", "und:ci"]]));
   });

   it("proves nothing from an answer missing a column's collation, naming another engine's, or empty", () => {
      expect(
         hostCollated({
            relationKind: "table",
            columns: [{ name: "region", nativeType: "STRING" }],
         }),
      ).toBeUndefined();
      expect(
         hostCollated({
            relationKind: "table",
            columns: [
               { name: "region", nativeType: "STRING", collation: "pg:C" },
            ],
         }),
      ).toBeUndefined();
      expect(
         hostCollated({ relationKind: "table", columns: [] }),
      ).toBeUndefined();
      expect(hostCollated(undefined)).toBeUndefined();
   });

   it("treats a string column the host gives a null collation as unread", () => {
      expect(
         hostCollated({
            relationKind: "table",
            columns: [
               { name: "region", nativeType: "STRING", collation: null },
            ],
         }),
      ).toBeUndefined();
   });
});

/**
 * A build's read of the same tables, which a simulated build predicts its
 * table's column contract with: on a proxy, from the host's answers.
 */
describe("a BigQuery build's strings, on a publisher proxy", () => {
   /** A build of source `s`, over table `proj.d.t`. */
   async function buildBinary(
      answer: HostTableCollations | Error,
      sqlOf: (sql: string) => string = (sql) => sql,
   ) {
      const { connection, sql: sent } = proxyBigQuery("proj");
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
      const asked: string[] = [];
      const unread: BigQueryBuildUnread[] = [];
      const binary = await bigqueryBuildCompareBinary({
         connection,
         source: { connectionName: "bq", _sourceDef: def } as never,
         sql: sqlOf(sql),
         onUnread: (u) => unread.push(u),
         host: async (path) => {
            asked.push(path);
            if (answer instanceof Error) throw answer;
            return answer;
         },
      });
      return { binary, unread, sent, asked };
   }
   const plain = {
      relationKind: "table",
      columns: [binary("id", "INT64"), binary("region")],
   };

   it("is binary when the host reports the table it reads holding no collated column", async () => {
      expect(await buildBinary(plain)).toEqual({
         binary: true,
         unread: [],
         sent: [],
         asked: ["proj.d.t"],
      });
   });

   it("is not binary, settled, when the table holds a collated column", async () => {
      const collated = {
         relationKind: "table",
         columns: [
            binary("id", "INT64"),
            {
               name: "region",
               nativeType: "STRING",
               collation: "bigquery:und:ci",
            },
         ],
      };
      expect(await buildBinary(collated)).toMatchObject({
         binary: false,
         unread: [],
         sent: [],
      });
   });

   it("is not binary when the host does not say the table is a table", async () => {
      expect(await buildBinary({ columns: plain.columns })).toMatchObject({
         binary: false,
         unread: [{ reason: "host_table_unread", dataset: "d", table: "t" }],
      });
   });

   it("is not binary, told why, when the host does not answer, or the SQL names a COLLATE", async () => {
      expect(await buildBinary(new Error("down"))).toMatchObject({
         binary: false,
         unread: [{ reason: "host_table_unread", dataset: "d", table: "t" }],
      });
      expect(
         await buildBinary(plain, (sql) => `${sql} -- COLLATE`),
      ).toMatchObject({
         binary: false,
         unread: [{ reason: "collate_in_sql" }],
      });
   });
});
