// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * An extract built from a real Trino into a DuckLake destination, through
 * production's staged read: the Trino describer, the extract's own session
 * streaming the rows, and Trino's exact read with its checks. Full and
 * incremental, every value read back exactly, and a value past the
 * microsecond failing the build with nothing written.
 *
 * Runs against `PUBLISHER_TEST_TRINO_URL` (its `memory` catalog) and
 * `PUBLISHER_TEST_POSTGRES_URL` (the DuckLake catalog's database).
 */

import { DuckDBInstance } from "@duckdb/node-api";
import { PostgresConnection } from "@malloydata/db-postgres";
import type { Connection } from "@malloydata/malloy";
import {
   afterAll,
   beforeAll,
   describe,
   expect,
   it,
   setDefaultTimeout,
} from "bun:test";
import type { components } from "../../../src/api";
import { recordConnectionType } from "../../../src/service/connections/connection_type";
import { describeExtractColumns } from "../../../src/service/extracts/describe_extract";
import {
   trinoQuery,
   trinoSessionOf,
} from "../../../src/service/connections/types/trino_session";
import type { PlannedExtract } from "../../../src/service/materialization/domain/extract_generation";
import { checkExtractInstructions } from "../../../src/service/materialization/domain/extract_instructions";
import type { ManifestEntry } from "../../../src/service/materialization/domain/types";
import { type ExtractBuildContext } from "../../../src/service/materialization/run/extract_build";
import { buildExtracts } from "../../../src/test_helpers/extract_builds";
import { escapeSQL } from "../../../src/service/duckdb/duckdb_session_setup";
import { pgConninfoPair } from "../../../src/service/connections/postgres_conninfo";
import { tempDir } from "../../harness/spawn_server";

setDefaultTimeout(180_000);

type ApiConnection = components["schemas"]["Connection"];

const trinoUrl = process.env.PUBLISHER_TEST_TRINO_URL;
const pgUrl = process.env.PUBLISHER_TEST_POSTGRES_URL;

describe.skipIf(!trinoUrl || !pgUrl)("extract builds from Trino", () => {
   const token = Math.random().toString(36).slice(2, 8);
   const catalogDb = `extract_trino_catalog_${token}`;
   const schema = `extract_trino_${token}`;
   let admin: PostgresConnection;
   let pg: { host: string; port: number; userName: string; password: string };
   let dataPath: string;
   let context: ExtractBuildContext;
   const cleanups: (() => void)[] = [];

   const trinoConfig: ApiConnection = {
      name: "tr",
      type: "trino",
      trinoConnection: {
         server: trinoUrl,
         catalog: "memory",
         schema: "default",
         user: "publisher-test",
      },
   };
   const trino = recordConnectionType(
      { name: "tr", dialectName: "trino" } as unknown as Connection,
      "trino",
      { config: trinoConfig },
   );
   const run = (sql: string) => trinoQuery(trinoSessionOf(trinoConfig), sql);

   const destinationConfig = (): ApiConnection => ({
      name: "credible",
      type: "ducklake",
      ducklakeConnection: {
         catalog: {
            postgresConnection: { ...pg, databaseName: catalogDb },
         },
         storage: { bucketUrl: dataPath },
         destinationSchema: "extracts",
      },
   });

   /** The last statement's rows, read by a host's own DuckLake reader. */
   async function lake(
      statements: readonly string[],
   ): Promise<Record<string, unknown>[]> {
      const instance = await DuckDBInstance.create(":memory:");
      const w = await instance.connect();
      try {
         await w.run(
            "INSTALL ducklake; LOAD ducklake; INSTALL postgres; LOAD postgres;",
         );
         await w.run(
            `ATTACH '${escapeSQL(
               `ducklake:postgres:${[
                  pgConninfoPair("host", pg.host),
                  pgConninfoPair("port", String(pg.port)),
                  pgConninfoPair("dbname", catalogDb),
                  pgConninfoPair("user", pg.userName),
                  pgConninfoPair("password", pg.password),
               ].join(" ")}`,
            )}' AS credible (DATA_PATH '${escapeSQL(dataPath)}')`,
         );
         let rows: Record<string, unknown>[] = [];
         for (const sql of statements) {
            rows = (await (await w.run(sql)).getRowObjectsJson()) as Record<
               string,
               unknown
            >[];
         }
         return rows;
      } finally {
         w.closeSync();
         instance.closeSync();
      }
   }

   const planned = (
      name: string,
      sql: string,
      over: Partial<PlannedExtract> = {},
   ): PlannedExtract => {
      const address = `${name}__x0123456789abcdef`;
      return {
         sourceEntityId: address,
         sourceID: `${name}_extract@a.malloy`,
         target: `credible.${name}`,
         connection: "credible",
         table: name,
         address,
         queryName: `${name}_extract`,
         modelPath: "a.malloy",
         line: 0,
         destination: { name: "credible", schema: "extracts" },
         originConnection: "tr",
         originDialect: "trino",
         sql,
         columns: [],
         upstreams: [],
         upstreamAddresses: {},
         exactCompare: [],
         ...over,
      };
   };

   async function build(
      p: PlannedExtract,
      generation: number,
      base?: ManifestEntry,
   ) {
      const checked = checkExtractInstructions(
         [
            {
               sourceEntityId: p.sourceEntityId,
               materializedTableId: `m-${p.address}-${generation}`,
               physicalTableName: base
                  ? base.physicalTableName
                  : `${p.address}__g${generation}`,
               destination: "credible",
               extract: {
                  generation,
                  ...(base
                     ? {
                          mode: "incremental" as const,
                          base: {
                             generation: base.generation!,
                             entry: base,
                          },
                       }
                     : {}),
               },
            },
         ],
         [p],
      );
      expect(checked.problems).toEqual([]);
      const result = await buildExtracts(checked.extracts, context);
      return {
         entry: result.entries[p.sourceEntityId],
         failure: result.failures[p.sourceEntityId],
      };
   }

   beforeAll(async () => {
      const parsed = new URL(pgUrl!);
      pg = {
         host: parsed.hostname,
         port: Number(parsed.port || 5432),
         userName: decodeURIComponent(parsed.username),
         password: decodeURIComponent(parsed.password),
      };
      admin = new PostgresConnection({
         name: "admin",
         connectionString: pgUrl!,
      });
      await admin.runSQL(`CREATE DATABASE ${catalogDb}`);
      const data = tempDir("extract-trino-data-");
      cleanups.push(data.cleanup);
      dataPath = data.dir + "/";
      await lake(["CREATE SCHEMA credible.extracts"]);
      const root = tempDir("extract-trino-env-");
      cleanups.push(root.cleanup);
      context = {
         owner: "e1/pkg",
         environment: {
            getApiConnection: (name) => {
               if (name === "tr") return trinoConfig;
               if (name === "credible") {
                  return { ...destinationConfig(), managed: true };
               }
               throw new Error(`no connection ${name}`);
            },
            getStorageDestination: (name) => {
               if (name === "credible") return destinationConfig();
               throw new Error(`no destination ${name}`);
            },
            getEnvironmentPath: () => root.dir,
         },
         managedSchemas: async () => new Set(["main"]),
         originConnection: async (name) => {
            if (name !== "tr") throw new Error(`no connection ${name}`);
            return trino;
         },
         describeOrigin: (connection, sql, options) =>
            describeExtractColumns(connection, { sql, columns: [] }, options),
      };
      await run(`CREATE SCHEMA memory.${schema}`);
      await run(
         `CREATE TABLE memory.${schema}.orders (id bigint, seq bigint, amount decimal(38,10), at timestamp(3) with time zone, ts9 timestamp(9), item row(sku varchar, qty bigint))`,
      );
      await run(
         `INSERT INTO memory.${schema}.orders VALUES
            (9223372036854775807, 1, 1234567890123456789012345678.0123456789, TIMESTAMP '2026-11-01 01:30:00.000 America/New_York', TIMESTAMP '2026-01-01 00:00:00.123456000', ROW('a', 9007199254740993)),
            (2, 2, 2.2, TIMESTAMP '2026-01-02 00:00:00.000 UTC', TIMESTAMP '2026-01-02 00:00:00', ROW('b', -1))`,
      );
   });

   afterAll(async () => {
      await run(`DROP TABLE IF EXISTS memory.${schema}.orders`).catch(
         () => undefined,
      );
      await run(`DROP SCHEMA IF EXISTS memory.${schema}`).catch(
         () => undefined,
      );
      await admin
         ?.runSQL(`DROP DATABASE IF EXISTS ${catalogDb} WITH (FORCE)`)
         .catch(() => undefined);
      await admin?.close();
      for (const cleanup of cleanups) cleanup();
   });

   it("builds a full generation and an incremental one, every value exact, and fails a value past the microsecond writing nothing", async () => {
      const p = planned(
         "orders",
         `SELECT base."id" AS "id", base."seq" AS "seq", base."amount" AS "amount", base."at" AS "at", base."ts9" AS "ts9", base."item" AS "item" FROM memory.${schema}.orders AS base`,
         {
            incremental: { watermark: "seq", mergeKey: "id" },
            columns: [
               { name: "id", type: "number", originType: "bigint" },
               { name: "seq", type: "number", originType: "bigint" },
               { name: "amount", type: "number", originType: "decimal(38,10)" },
               { name: "at", type: "timestamptz" },
               { name: "ts9", type: "timestamp" },
               { name: "item", type: "record" },
            ],
         },
      );
      const g1 = await build(p, 1);
      expect(g1.failure).toBeUndefined();
      expect(g1.entry).toMatchObject({
         physicalTableName: `${p.address}__g1`,
         rowCount: 2,
      });
      expect(g1.entry.schema).toEqual([
         { name: "id", type: "BIGINT" },
         { name: "seq", type: "BIGINT" },
         { name: "amount", type: "DECIMAL(38,10)" },
         { name: "at", type: "TIMESTAMP WITH TIME ZONE" },
         { name: "ts9", type: "TIMESTAMP" },
         { name: "item", type: "STRUCT(sku VARCHAR, qty BIGINT)" },
      ]);
      const read = (snapshot: number) =>
         lake([
            `SELECT list(id::VARCHAR ORDER BY seq) AS id, list(amount::VARCHAR ORDER BY seq) AS amount,
               list(epoch_us("at")::VARCHAR ORDER BY seq) AS at, list(ts9::VARCHAR ORDER BY seq) AS ts9,
               list(item.qty::VARCHAR ORDER BY seq) AS qty
             FROM credible.extracts.${p.address}__g1 AT (VERSION => ${snapshot})`,
         ]);
      expect((await read(g1.entry.extract!.snapshot!))[0]).toEqual({
         id: ["9223372036854775807", "2"],
         amount: ["1234567890123456789012345678.0123456789", "2.2000000000"],
         at: [
            String(Date.UTC(2026, 10, 1, 5, 30) * 1000),
            String(Date.UTC(2026, 0, 2) * 1000),
         ],
         ts9: ["2026-01-01 00:00:00.123456", "2026-01-02 00:00:00"],
         qty: ["9007199254740993", "-1"],
      });

      // A delta: a new row past the mark (the memory catalog takes inserts only).
      await run(
         `INSERT INTO memory.${schema}.orders VALUES (5, 4, 5.5, TIMESTAMP '2026-01-05 00:00:00.000 UTC', TIMESTAMP '2026-01-05 00:00:00', ROW('c', 5))`,
      );
      const g2 = await build(p, 2, g1.entry);
      expect(g2.failure).toBeUndefined();
      const after = (await read(g2.entry.extract!.snapshot!))[0];
      expect(after.id).toEqual(["9223372036854775807", "2", "5"]);
      expect(after.amount).toEqual([
         "1234567890123456789012345678.0123456789",
         "2.2000000000",
         "5.5000000000",
      ]);

      // A value past the microsecond fails a full build, writing no table.
      await run(
         `INSERT INTO memory.${schema}.orders VALUES (6, 5, 6.6, TIMESTAMP '2026-01-06 00:00:00.000 UTC', TIMESTAMP '2026-01-06 00:00:00.000000001', ROW('d', 6))`,
      );
      const g3 = await build(p, 3);
      expect(g3.entry).toBeUndefined();
      expect(g3.failure).toMatchObject({
         code: "extract_finding",
         retryable: false,
         extractFinding: {
            code: "extract-precision-lost",
            fix: [{ note: "rounds to the microsecond at the origin" }],
         },
      });
      expect(g3.failure?.reason).toContain(
         "orders_extract.ts9 holds 2026-01-06 00:00:00.000000001 on tr, a timestamp(9)",
      );
      expect(
         await lake([
            `SELECT count(*) AS n FROM duckdb_tables() WHERE table_name = '${p.address}__g3'`,
         ]),
      ).toEqual([{ n: "0" }]);
   });
});
