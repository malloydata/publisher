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
import {
   bigqueryBuildCompareBinary,
   HOST_READ_CONCURRENCY,
} from "./bigquery_build";
import type { BigQueryBuildUnread } from "../../domain/collation";
import type { GateReads } from "../../reads/gate_reads_types";

const LIVE = "a query that reads a string under a collation";

/** What a host on this release says of a table it read from its catalog. */
const TABLE = {
   relationKind: "table",
   collationRead: "information_schema",
} as const;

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
         ...TABLE,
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
            ...TABLE,
            columns: [binary("id", "INT64"), binary("region")],
         },
         { projectId: "{{projectId}}" },
      );
      expect(read.refusal).toBeUndefined();
      expect(read.asked).toEqual(["d.t"]);
   });

   it("answers live for a column the host reports collated", async () => {
      const read = await decline("proj.d.t", {
         ...TABLE,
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
      for (const [answer, reason] of [
         [
            { collationUnsupported: "The catalog's collation read failed" },
            "host_table_unread",
         ],
         [new Error("connection refused"), "host_unreachable"],
      ] as const) {
         const read = await decline("proj.d.t", answer);
         expect(read.refusal).toContain(LIVE);
         expect(read.unread).toMatchObject([
            { connectionName: "bq", reason, dataset: "d", table: "t" },
         ]);
      }
   });

   it("answers live unless the host says it read a table from the catalog a build reads", async () => {
      const columns = [binary("id", "INT64"), binary("region")];
      for (const answer of [
         { columns },
         { relationKind: "view", collationRead: "information_schema", columns },
         { relationKind: "table", columns },
         { relationKind: "table", collationRead: "table_metadata", columns },
      ] as HostTableCollations[]) {
         const read = await decline("proj.d.t", answer);
         expect(read.refusal).toContain(LIVE);
         expect(read.sql).toEqual([]);
         expect(read.unread).toMatchObject([
            { reason: "host_table_unread", dataset: "d", table: "t" },
         ]);
      }
   });

   it("tells a host read that failed apart from an answer that proves nothing", async () => {
      const columns = [binary("id", "INT64"), binary("region")];
      for (const answer of [
         // Its fields did not read (a COLUMN_FIELD_PATHS query throttled).
         {
            relationKind: "table",
            collationUnsupported: "The catalog's field path read failed",
            columns,
         },
         // Its collations read, its kind did not (a tables.get that timed out).
         { collationRead: "information_schema", columns },
      ] as HostTableCollations[]) {
         const read = await decline("proj.d.t", answer);
         expect(read.refusal).toContain(LIVE);
         expect(read.unread).toMatchObject([
            { reason: "host_read_failed", dataset: "d", table: "t" },
         ]);
      }
   });

   it("reads the catalog with SQL as before when the connection is not a proxy", async () => {
      const read = await decline(
         "proj.d.t",
         { ...TABLE, columns: [binary("region")] },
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
            ...TABLE,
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

   it("judges a STRUCT by its fields, and only when one is listed for each STRING its type holds", () => {
      const judged = (
         ...columns: NonNullable<HostTableCollations["columns"]>[number][]
      ) => hostCollated({ ...TABLE, columns });
      const record = {
         name: "req",
         nativeType: "STRUCT<url STRING, q STRUCT<term STRING, n INT64>>",
         collation: null,
      };
      const q = {
         name: "req.q",
         nativeType: "STRUCT<term STRING, n INT64>",
         collation: null,
      };
      // No fields listed, or one of its two strings: unproved.
      expect(judged(record)).toBeUndefined();
      expect(judged(record, binary("req.url"), q)).toBeUndefined();
      // Both strings listed, at any depth.
      expect(
         judged(record, binary("req.url"), q, binary("req.q.term"), {
            name: "req.q.n",
            nativeType: "INT64",
            collation: null,
         }),
      ).toEqual(new Map());
      expect(
         judged(
            record,
            {
               name: "req.url",
               nativeType: "STRING",
               collation: "bigquery:und:ci",
            },
            q,
            binary("req.q.term"),
         ),
      ).toEqual(new Map([["req.url", "und:ci"]]));
      // An array of a struct is judged the same way.
      expect(
         judged(
            {
               name: "hits",
               nativeType: "ARRAY<STRUCT<page STRING>>",
               collation: null,
            },
            binary("hits.page"),
         ),
      ).toEqual(new Map());
   });

   it("judges an ARRAY<STRING> by its own collation, and a column holding no string not at all", () => {
      const tags = { name: "tags", nativeType: "ARRAY<STRING>" };
      expect(
         hostCollated({ ...TABLE, columns: [{ ...tags, collation: null }] }),
      ).toBeUndefined();
      expect(
         hostCollated({
            ...TABLE,
            columns: [{ ...tags, collation: "bigquery:und:ci" }],
         }),
      ).toEqual(new Map([["tags", "und:ci"]]));
      expect(
         hostCollated({
            ...TABLE,
            columns: [
               { name: "ids", nativeType: "ARRAY<INT64>", collation: null },
               {
                  name: "totals",
                  nativeType: "STRUCT<visits INT64, hits INT64>",
                  collation: null,
               },
            ],
         }),
      ).toEqual(new Map());
   });

   it("proves nothing from a column with no type", () => {
      expect(
         hostCollated({
            ...TABLE,
            columns: [{ name: "region", nativeType: "", collation: "binary" }],
         }),
      ).toBeUndefined();
   });

   it("proves nothing from an answer missing a column's collation, naming another engine's, or empty", () => {
      expect(
         hostCollated({
            ...TABLE,
            columns: [{ name: "region", nativeType: "STRING" }],
         }),
      ).toBeUndefined();
      expect(
         hostCollated({
            ...TABLE,
            columns: [
               { name: "region", nativeType: "STRING", collation: "pg:C" },
            ],
         }),
      ).toBeUndefined();
      expect(hostCollated({ ...TABLE, columns: [] })).toBeUndefined();
      expect(hostCollated(undefined)).toBeUndefined();
   });

   it("treats a string column the host gives a null collation as unread", () => {
      expect(
         hostCollated({
            ...TABLE,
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
      table = "proj.d.t",
   ) {
      const { connection, sql: sent } = proxyBigQuery("proj");
      const model = new SingleConnectionRuntime({ connection }).loadModel(
         `source: s is bq.table('${table}')`,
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
      ...TABLE,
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
         ...TABLE,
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

   it("is not binary, to be read again, when the host answers that its own read failed", async () => {
      expect(
         await buildBinary({
            collationRead: "information_schema",
            columns: plain.columns,
         }),
      ).toMatchObject({
         binary: false,
         unread: [{ reason: "host_read_failed", dataset: "d", table: "t" }],
      });
   });

   it("is not binary, settled, for a table the host cannot answer for, and asks it nothing", async () => {
      expect(
         await buildBinary(plain, undefined, "`proj.d.events_*`"),
      ).toMatchObject({
         binary: false,
         unread: [{ reason: "table_unplaceable" }],
         asked: [],
      });
   });

   it("is not binary, told why, when the host does not answer, or the SQL names a COLLATE", async () => {
      expect(await buildBinary(new Error("down"))).toMatchObject({
         binary: false,
         unread: [{ reason: "host_unreachable", dataset: "d", table: "t" }],
      });
      expect(
         await buildBinary(plain, (sql) => `${sql} -- COLLATE`),
      ).toMatchObject({
         binary: false,
         unread: [{ reason: "collate_in_sql" }],
      });
   });

   /** A query source reading every one of `tables`, and its SQL. */
   async function sourceOver(connection: Connection, tables: string[]) {
      const [first, ...rest] = tables;
      const joins = rest
         .map((t, i) => `join_one: j${i} is bq.table('${t}') on id = j${i}.id`)
         .join("\n");
      const picked = ["id", ...rest.map((_, i) => `j${i}_id is j${i}.id`)];
      const model = new SingleConnectionRuntime({ connection }).loadModel(
         `source: b is bq.table('${first}') extend { ${joins} }
          source: s is b -> { select: ${picked.join(", ")} }`,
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
         source: { connectionName: "bq", _sourceDef: def } as never,
         sql,
      };
   }

   it("asks the host once for a table two builds of one simulation read", async () => {
      const { connection } = proxyBigQuery("proj");
      const { source, sql } = await sourceOver(connection, ["proj.d.t"]);
      const asked: string[] = [];
      const reads = new Map<string, Promise<unknown>>();
      const build = () =>
         bigqueryBuildCompareBinary({
            connection,
            source,
            sql,
            reads,
            host: async (path) => {
               asked.push(path);
               return plain;
            },
         });
      expect([await build(), await build()]).toEqual([true, true]);
      expect(asked).toEqual(["proj.d.t"]);
   });

   it("asks the host for at most HOST_READ_CONCURRENCY tables at once", async () => {
      const { connection } = proxyBigQuery("proj");
      const tables = Array.from(
         { length: HOST_READ_CONCURRENCY * 2 + 1 },
         (_, i) => `proj.d.t${i}`,
      );
      const { source, sql } = await sourceOver(connection, tables);
      const asked: string[] = [];
      let open = 0;
      let most = 0;
      const binary = await bigqueryBuildCompareBinary({
         connection,
         source,
         sql,
         host: async (path) => {
            asked.push(path);
            most = Math.max(most, ++open);
            await new Promise((r) => setTimeout(r, 1));
            open--;
            return plain;
         },
      });
      expect(binary).toBe(true);
      expect(asked.toSorted()).toEqual(tables.toSorted());
      expect(most).toBe(HOST_READ_CONCURRENCY);
   });
});
