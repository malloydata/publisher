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
import type { AccessRecord } from "../governance/access_record";
import { DUCKDB_STATEMENT_SEPARATOR } from "../duckdb/single_select";
import { pollUntil } from "../../test_helpers/poll";
import { withSettings } from "../../test_helpers/settings_env";
import { builtinDirectoryOwner, startRetention } from "./builtin_environment";
import { jsonAttribute } from "./events";
import {
   LocalSink,
   LogStoreSchemaError,
   STORE_COMPATIBLE_WITH,
   STORE_SCHEMA_VERSION,
   lookedUpEachTime,
} from "./local_sink";
import { LogStoreExporter } from "./log_store_exporter";
import { queryEventAttributes } from "./query_event";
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
   servedFrom: "database",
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

   it("writes a query event to server.query, the record without secure values and the error as its code", async () => {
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
               errorCode: "ConversionException",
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
         served_from: "database",
         shape_key: "0123456789abcdef",
         given_names: ["ROLES"],
         error: "ConversionException",
         server_id: sink.serverId,
         origin: "local",
         trace_id: null,
      });
      const stored = JSON.parse(String(row.record));
      expect(stored).not.toHaveProperty("secureGivens");
      expect(stored.givenNames).toEqual(["ROLES"]);
      expect(stored).not.toHaveProperty("error");
      expect(stored.errorCode).toBe("ConversionException");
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
         { row_count: 0, served_from: "database" },
         { row_count: null, served_from: null },
      ]);
   });

   it("keeps a failed query's error as its code, never its message", () => {
      const attributes = queryEventAttributes(
         record({
            outcome: "error",
            status: 500,
            error: 'invalid input "O\'Brien" for tenant `west`',
            errorCode: "BinderException",
         }),
      );
      expect(attributes["publisher.access.error"]).toBe("BinderException");
      expect(attributes["publisher.access.record"]).not.toContain("Brien");
      expect(attributes["publisher.access.record"]).not.toContain("west");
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

   // The separator starts with two dashes; more in front of it must not
   // leave a whole separator behind once it is cut.
   it.each(["", "-", "--", "---"])(
      "keeps JSON and text holding Malloy's statement separator intact, with %p more dashes before it",
      async (dashes) => {
         await exporter.attach(await LocalSink.open(db));
         const awkward = `it's ${dashes}${DUCKDB_STATEMENT_SEPARATOR} done \\ "quoted" é`;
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
      },
   );

   it("keeps writing after its connection is replaced, when it looks the connection up each time", async () => {
      await exporter.attach(
         await LocalSink.open(lookedUpEachTime(async () => db)),
      );
      emit("publisher.tool_call", { "publisher.tool_call.tool": "before" });
      await flush();
      const tools = async () =>
         (await rows(`SELECT tool FROM "server"."tool_call"`)).map(
            (r) => r.tool,
         );
      expect(await tools()).toEqual(["before"]);
      // As an environment does after evicting a connection: the old one is
      // closed, and the next lookup gets a new one. An environment reopens
      // the same file; this opens a second one, because Windows keeps the
      // first locked after close. The point holds either way: the write
      // after the swap lands in the new connection, not the closed one.
      await db.close();
      db = new DuckDBConnection("logs", path.join(dir, "logs2.duckdb"));
      await LocalSink.open(db); // a fresh file needs the store's tables
      emit("publisher.tool_call", { "publisher.tool_call.tool": "after" });
      await flush();
      expect(await tools()).toEqual(["after"]);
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

   it("reopens a store, keeping its server id", async () => {
      const first = await LocalSink.open(db);
      const again = await LocalSink.open(db);
      expect(again.serverId).toBe(first.serverId);
   });

   describe("a store a newer server wrote", () => {
      const newer = String(STORE_SCHEMA_VERSION + 1);
      const setMeta = (key: string, value: string) =>
         db.runSQL(
            `INSERT OR REPLACE INTO "main"."logs_meta" VALUES ('${key}', '${value}')`,
         );
      const meta = async () =>
         Object.fromEntries(
            (await rows(`SELECT key, value FROM "main"."logs_meta"`)).map(
               (r) => [r.key, r.value],
            ),
         );

      it("opens when its change was additive, and keeps its version", async () => {
         await LocalSink.open(db);
         await setMeta("schema_version", newer);
         await setMeta("compatible_with", String(STORE_COMPATIBLE_WITH));
         await LocalSink.open(db);
         expect((await meta()).schema_version).toBe(newer);
      });

      it("is refused when its change needs the newer server", async () => {
         await LocalSink.open(db);
         await setMeta("schema_version", newer);
         await setMeta("compatible_with", newer);
         await expect(LocalSink.open(db)).rejects.toBeInstanceOf(
            LogStoreSchemaError,
         );
      });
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

describe("builtinDirectoryOwner", () => {
   it("is none only when the directory is absent, and throws when it cannot be read", async () => {
      const root = fs.mkdtempSync(path.join(os.tmpdir(), "logs-owner-"));
      try {
         expect(await builtinDirectoryOwner(path.join(root, "absent"))).toBe(
            "none",
         );
         const dir = path.join(root, "logs");
         fs.mkdirSync(dir);
         expect(await builtinDirectoryOwner(dir)).toBe("other");
         // Writable and searchable but not listable: someone's directory
         // that setup could still write into, so it must not read as absent.
         if (process.platform !== "win32" && process.getuid?.() !== 0) {
            fs.chmodSync(dir, 0o300);
            await expect(builtinDirectoryOwner(dir)).rejects.toThrow();
            fs.chmodSync(dir, 0o700);
         }
      } finally {
         fs.rmSync(root, { recursive: true, force: true });
      }
   });
});
