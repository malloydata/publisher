// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The exporter and the local sink together, on a real OpenTelemetry
// LoggerProvider and a real DuckDB file. The oracle is a read of the stored
// row; nothing here mocks the store.

import { DuckDBConnection } from "@malloydata/db-duckdb";
import {
   LoggerProvider,
   SimpleLogRecordProcessor,
} from "@opentelemetry/sdk-logs";
import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import fs from "fs";
import os from "os";
import path from "path";
import { resetInstrumentsForTesting } from "../../telemetry";
import {
   type MetricsHarness,
   startMetricsHarness,
} from "../../test_helpers/metrics_harness";
import type { AccessRecord } from "../access_record";
import { DUCKDB_STATEMENT_SEPARATOR } from "../single_select";
import { pollUntil } from "../../test_helpers/poll";
import { withSettings } from "../../test_helpers/settings_env";
import { startRetention } from "./builtin_environment";
import { jsonAttribute } from "./events";
import {
   LocalSink,
   LogStoreSchemaError,
   STORE_SCHEMA_VERSION,
} from "./local_sink";
import { LogStoreExporter } from "./log_store_exporter";
import { queryEventAttributes, redactErrorLiterals } from "./query_event";
import { EVENT_ID_ATTRIBUTE, EVENTS_LOGGER } from "./tables";

const record = (over: Partial<AccessRecord> = {}): AccessRecord => ({
   event: "access",
   environment: "env",
   package: "pkg",
   modelPath: "m.malloy",
   adHoc: true,
   source: "orders",
   outcome: "ok",
   status: 200,
   durationMs: 12.4,
   rowCount: 3,
   servedFrom: "storage",
   ...over,
});

describe("logs store", () => {
   let dir: string;
   let db: DuckDBConnection;
   let exporter: LogStoreExporter;
   let provider: LoggerProvider;
   let harness: MetricsHarness;
   let id = 0;

   beforeEach(async () => {
      dir = fs.mkdtempSync(path.join(os.tmpdir(), "logs-store-"));
      db = new DuckDBConnection("logs", path.join(dir, "logs.duckdb"));
      exporter = new LogStoreExporter();
      provider = new LoggerProvider({
         processors: [new SimpleLogRecordProcessor({ exporter })],
      });
      harness = await startMetricsHarness();
      resetInstrumentsForTesting();
   });
   afterEach(async () => {
      await provider.shutdown();
      await harness.shutdown();
      resetInstrumentsForTesting();
      await db.close();
      fs.rmSync(dir, { recursive: true, force: true });
   });

   const emit = (
      eventName: string,
      attributes: Record<string, unknown>,
      logger = EVENTS_LOGGER,
   ) =>
      provider.getLogger(logger).emit({
         eventName,
         attributes: {
            [EVENT_ID_ATTRIBUTE]: `e${++id}`,
            ...attributes,
         } as never,
      });

   const flush = async () => {
      await provider.forceFlush();
      await exporter.forceFlush();
   };

   const rows = async (sql: string) =>
      (await db.runSQL(sql)).rows as Record<string, unknown>[];

   it("writes a query event to server.query, the record without secure values and the error redacted", async () => {
      const sink = await LocalSink.open(db);
      await exporter.attach(sink);
      emit(
         "publisher.query",
         queryEventAttributes(
            record({
               outcome: "error",
               status: 500,
               caller: "ana",
               givenNames: ["ROLES"],
               secureGivens: { ROLES: ["clinician"] },
               error: `Conversion Error: invalid input "acme" for tenant = 'acme' LINE 1: WHERE x > 42`,
               shape: {
                  key: "0123456789abcdef",
                  source: "orders",
                  kind: "reduce",
                  stages: 1,
                  dimensions: ["region"],
                  measures: ["total"],
                  filteredDimensions: [],
                  filters: [],
                  complete: true,
               },
            }),
         ),
      );
      await flush();
      const [row] = await rows(
         `SELECT event_id, environment, "source", caller, outcome, status, duration_ms::INTEGER AS duration_ms,
                 row_count::INTEGER AS row_count, served_from, shape_key, given_names, error, record::VARCHAR AS record,
                 server_id, origin, trace_id
            FROM "server"."query"`,
      );
      expect(row).toMatchObject({
         event_id: `e${id}`,
         environment: "env",
         source: "orders",
         caller: "ana",
         outcome: "error",
         status: 500,
         duration_ms: 12,
         row_count: 3,
         served_from: "storage",
         shape_key: "0123456789abcdef",
         given_names: ["ROLES"],
         error: "Conversion Error: invalid input ? for tenant = ? LINE ?: WHERE x > ?",
         server_id: sink.serverId,
         origin: "local",
         trace_id: null,
      });
      const stored = JSON.parse(String(row.record));
      expect(stored).not.toHaveProperty("secureGivens");
      expect(stored.givenNames).toEqual(["ROLES"]);
      expect(stored.error).toBe(row.error);
   });

   it("tells zero, absent and null apart", async () => {
      await exporter.attach(await LocalSink.open(db));
      emit("publisher.query", queryEventAttributes(record({ rowCount: 0 })));
      emit(
         "publisher.query",
         queryEventAttributes(
            record({ rowCount: undefined, servedFrom: null }),
         ),
      );
      await flush();
      expect(
         await rows(
            `SELECT row_count::INTEGER AS row_count, served_from FROM "server"."query" ORDER BY event_id`,
         ),
      ).toEqual([
         { row_count: 0, served_from: "storage" },
         { row_count: null, served_from: null },
      ]);
   });

   it("redacts a doubled quote inside a literal", () => {
      expect(redactErrorLiterals("name = 'o''brien'")).toBe("name = ?");
   });

   it("keeps a Malloy position and redacts every other number and quoted string", () => {
      expect(
         redactErrorLiterals(
            "line 1:30 'nope' is not defined; line 2:4 tenant_id = 42",
         ),
      ).toBe("line 1:30 ? is not defined; line 2:4 tenant_id = ?");
      expect(
         redactErrorLiterals(
            "Could not cast literal \"west\" to INT64 at [3:7]; 'line 9:9'",
         ),
      ).toBe("Could not cast literal ? to INT64 at [?:?]; ?");
   });

   it("holds rows until the store opens, then writes them first", async () => {
      emit("publisher.tool_call", {
         "publisher.tool_call.tool": "get_status",
         "publisher.tool_call.outcome": "ok",
         "publisher.tool_call.duration_ms": 5,
      });
      await flush();
      const sink = await LocalSink.open(db);
      expect(await rows(`SELECT * FROM "server"."tool_call"`)).toEqual([]);
      await exporter.attach(sink);
      expect(
         await rows(
            `SELECT tool, outcome, duration_ms::INTEGER AS duration_ms FROM "server"."tool_call"`,
         ),
      ).toEqual([{ tool: "get_status", outcome: "ok", duration_ms: 5 }]);
   });

   it("stores a wrong-typed attribute as null, keeps the row, and skips other loggers and unknown events", async () => {
      await exporter.attach(await LocalSink.open(db));
      emit("publisher.tool_call", {
         "publisher.tool_call.tool": "get_status",
         "publisher.tool_call.duration_ms": "fast",
      });
      emit("publisher.tool_call", { "publisher.tool_call.tool": "x" }, "other");
      emit("publisher.nope", {});
      await flush();
      expect(
         await rows(`SELECT tool, duration_ms FROM "server"."tool_call"`),
      ).toEqual([{ tool: "get_status", duration_ms: null }]);
      expect(
         await harness.collectCounter("publisher_logs_unmapped_total", {
            event: "publisher.nope",
         }),
      ).toBe(1);
   });

   it("counts the rows of a failed write as dropped", async () => {
      const sink = await LocalSink.open(db);
      await exporter.attach({
         serverId: sink.serverId,
         write: async () => {
            throw new Error("disk full");
         },
         prune: (olderThan) => sink.prune(olderThan),
      });
      emit("publisher.build_run", { "publisher.build_run.run_id": "r1" });
      await flush();
      expect(
         await harness.collectCounter("publisher_logs_dropped_total", {
            reason: "write_failed",
         }),
      ).toBe(1);
   });

   it("keeps JSON, arrays and text holding Malloy's statement separator intact", async () => {
      await exporter.attach(await LocalSink.open(db));
      const awkward = `it's ${DUCKDB_STATEMENT_SEPARATOR} done \\ "quoted" é`;
      emit("publisher.build_run", {
         "publisher.build_run.run_id": awkward,
         "publisher.build_run.counts": jsonAttribute({
            built: 2,
            note: awkward,
         }),
      });
      await flush();
      const [row] = await rows(
         `SELECT run_id, counts::VARCHAR AS counts FROM "server"."build_run"`,
      );
      expect(row.run_id).toBe(awkward);
      expect(JSON.parse(String(row.counts))).toEqual({
         built: 2,
         note: awkward,
      });
   });

   it("prunes only its own tables, by age, and leaves another schema alone", async () => {
      const sink = await LocalSink.open(db);
      await exporter.attach(sink);
      await db.runSQL("CREATE SCHEMA opt");
      await db.runSQL(
         "CREATE TABLE opt.run AS SELECT TIMESTAMPTZ '2000-01-01 00:00:00+00' AS recorded_at",
      );
      emit("publisher.tool_call", { "publisher.tool_call.tool": "new" });
      await flush();
      await db.runSQL(
         `INSERT INTO "server"."tool_call" (event_id, recorded_at, tool)
          VALUES ('old', TIMESTAMPTZ '2000-01-01 00:00:00+00', 'old')`,
      );
      expect(await sink.prune(new Date("2020-01-01T00:00:00Z"))).toBe(1);
      expect(
         await rows(`SELECT tool FROM "server"."tool_call" ORDER BY tool`),
      ).toEqual([{ tool: "new" }]);
      expect(await rows("SELECT count(*)::INTEGER AS n FROM opt.run")).toEqual([
         { n: 1 },
      ]);
   });

   it("reopens a store, keeping its server id, and refuses one a newer server wrote", async () => {
      const first = await LocalSink.open(db);
      const again = await LocalSink.open(db);
      expect(again.serverId).toBe(first.serverId);
      await db.runSQL(
         `UPDATE "main"."logs_meta" SET value = '${STORE_SCHEMA_VERSION + 1}' WHERE key = 'schema_version'`,
      );
      await expect(LocalSink.open(db)).rejects.toBeInstanceOf(
         LogStoreSchemaError,
      );
   });

   it("adds a column a newer table has to a store an older server wrote", async () => {
      await LocalSink.open(db);
      await db.runSQL(
         `ALTER TABLE "server"."tool_call" DROP COLUMN result_chars`,
      );
      await LocalSink.open(db);
      expect(
         await rows(
            `SELECT column_name FROM information_schema.columns
             WHERE table_schema = 'server' AND table_name = 'tool_call' AND column_name = 'result_chars'`,
         ),
      ).toHaveLength(1);
   });

   it("prunes on its timer, not only at startup", async () => {
      const sink = await LocalSink.open(db);
      const oldRow = () =>
         db.runSQL(
            `INSERT INTO "server"."tool_call" (event_id, recorded_at, tool)
             VALUES ('old-${++id}', TIMESTAMPTZ '2000-01-01 00:00:00+00', 'old')`,
         );
      const count = async () =>
         Number(
            (
               await rows(
                  `SELECT count(*)::INTEGER AS n FROM "server"."tool_call"`,
               )
            )[0].n,
         );
      await withSettings(
         { env: { PUBLISHER_LOGS_RETENTION_DAYS: "1" } },
         async () => {
            const retention = startRetention(sink, 50);
            try {
               await retention.first;
               // Written after the startup prune: only the timer can delete it.
               await oldRow();
               expect(await count()).toBe(1);
               expect(
                  await pollUntil(async () => (await count()) === 0, 5_000, 20),
               ).toBe(true);
            } finally {
               retention.stop();
            }
         },
      );
   });
});
