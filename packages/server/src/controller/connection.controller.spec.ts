// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import type {
   Connection,
   QueryRecord,
   RunSQLOptions,
   StreamingConnection,
} from "@malloydata/malloy";
import { DuckDBConnection } from "@malloydata/db-duckdb";
import { PostgresConnection } from "@malloydata/db-postgres";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "bun:test";
import { mkdtempSync, rmSync } from "fs";
import { tmpdir } from "os";
import { join } from "path";
import * as net from "net";
import * as util from "util";
import sinon from "sinon";

import {
   BadRequestError,
   ConnectionError,
   ConnectionFailedError,
   ConnectionNotFoundError,
   ConnectionPoolExhaustedError,
   DuckDBInstanceReplacingError,
   DuckDBInstanceUnrecoverableError,
   DuckLakeCatalogUnavailableError,
   internalErrorToHttpError,
   InvalidArgumentError,
   PackageNotFoundError,
   PayloadTooLargeError,
   QueryTimeoutError,
   TableNotFoundError,
   UnconfiguredConnectionError,
} from "../errors";
import { logger } from "../logger";
import {
   ConnectionController,
   lookupFailureDriverMessage,
} from "./connection.controller";
import { installSettings } from "../test_helpers/settings_env";
import { fakeOf } from "../test_helpers/store_fakes";
import {
   driverValue,
   failingSnowflake,
   fakeSnowflake,
   snowflakeServerError,
} from "../test_helpers/fake_snowflake";
import type { ConnectionAdmin } from "../service/server_root/environment_ports";

/**
 * The variables the current test has set; the settings are re-installed from
 * them on each change.
 */
let testEnv: Record<string, string> = {};
/** Puts back the settings from before the current test's first `setEnv`. */
let restoreSettings: (() => void) | undefined;

/**
 * Set (or, given `undefined`, unset) variables for the rest of this test, the
 * way assigning `process.env` once did: the settings are re-installed from
 * every variable this test has set so far, and everything else is at its
 * default.
 */
function setEnv(vars: Record<string, string | undefined>): void {
   for (const [name, value] of Object.entries(vars)) {
      if (value === undefined) delete testEnv[name];
      else testEnv[name] = value;
   }
   restoreSettings?.();
   restoreSettings = installSettings({ env: testEnv }).restore;
}

afterEach(() => {
   restoreSettings?.();
   restoreSettings = undefined;
   testEnv = {};
});

/** A fake environment's lookup: a connection that is not a managed database. */
const unmanagedConnection = () => ({ name: "warehouse", type: "postgres" });

/**
 * Tests for the row-cap path inside
 * {@link ConnectionController.getConnectionQueryData}. Mocks the
 * underlying Malloy `Connection.runSQL` so the test runs without a
 * live database; the EnvironmentStore is similarly stubbed via
 * sinon — we only exercise the controller's request-shaping and
 * overflow-detection logic.
 */
/**
 * Build a controller whose `getMalloyConnection` resolves to a
 * fake `Connection` with a sinon-stubbed `runSQL`. We bypass the
 * normal EnvironmentStore lookup entirely so the test stays a
 * single-file unit test.
 *
 * `assertCanAdmitQuery` defaults to a no-op (controller is never
 * back-pressured); pass an overridden stub via
 * `{ assertCanAdmitQuery }` to drive the 503 path.
 *
 * Hoisted to module scope so the admission-gate describe can reuse it.
 */
function buildController(
   runSQL: sinon.SinonStub,
   opts: { assertCanAdmitQuery?: sinon.SinonStub } = {},
): {
   controller: ConnectionController;
   runSQL: sinon.SinonStub;
   assertCanAdmitQuery: sinon.SinonStub;
} {
   const fakeConnection = { runSQL } as unknown as Connection;
   const assertCanAdmitQuery =
      opts.assertCanAdmitQuery ?? sinon.stub().returns(undefined);
   const fakeEnv = {
      assertCanAdmitQuery,
      getApiConnection: unmanagedConnection,
   };
   const fakeStore = fakeOf<ConnectionAdmin>({
      getEnvironment: sinon.stub().resolves(fakeEnv),
   });
   const controller = new ConnectionController(fakeStore);
   // `getMalloyConnection` is private; cast through `unknown` so we
   // can swap it without exposing internals on the public surface.
   sinon
      .stub(
         controller as unknown as {
            getMalloyConnection: (...args: unknown[]) => Promise<Connection>;
         },
         "getMalloyConnection",
      )
      .resolves(fakeConnection);
   return { controller, runSQL, assertCanAdmitQuery };
}

describe("ConnectionController connection queryMetadata", () => {
   afterEach(() => sinon.restore());

   it("rejects a connection default the contract cannot render", async () => {
      // The connection is the one metadata layer whose author is right here, so
      // it is the one that can be told. `cost-centre` is the natural spelling
      // and would otherwise be dropped at dispatch, leaving every statement on
      // the connection missing the property its operator configured.
      const { controller } = buildController(sinon.stub().resolves());
      await expect(
         controller.addConnection("env", "warehouse", {
            name: "warehouse",
            type: "postgres",
            queryMetadata: { "cost-centre": "eng" },
         }),
      ).rejects.toThrow(/queryMetadata is invalid/);
   });

   it("rejects an enforced bag the contract cannot render", async () => {
      const { controller } = buildController(sinon.stub().resolves());
      await expect(
         controller.addConnection("env", "warehouse", {
            name: "warehouse",
            type: "postgres",
            queryMetadataEnforced: { "org.id": "acme" },
         }),
      ).rejects.toThrow(/queryMetadataEnforced is invalid/);
   });

   it("accepts a conforming connection default", async () => {
      const { controller } = buildController(sinon.stub().resolves());
      const addConnection = sinon.stub().resolves();
      (
         controller as unknown as {
            connectionService: { addConnection: sinon.SinonStub };
         }
      ).connectionService = { addConnection } as never;
      await controller.addConnection("env", "warehouse", {
         name: "warehouse",
         type: "postgres",
         queryMetadata: { cost_centre: "eng" },
      });
      expect(addConnection.calledOnce).toBe(true);
   });
});

describe("ConnectionController.getConnectionQueryData row cap", () => {
   afterEach(() => {
      sinon.restore();
   });

   it("passes the SQL through verbatim and asks the connector for cap+1 rows", async () => {
      setEnv({ PUBLISHER_MAX_QUERY_ROWS: "5" });
      const runSQL = sinon.stub().resolves({ rows: [{ a: 1 }], totalRows: 1 });
      const { controller } = buildController(runSQL);

      const result = await controller.getConnectionQueryData(
         "env",
         "conn",
         "SELECT a FROM t",
         "",
         undefined,
         undefined,
         undefined,
         {},
      );

      expect(runSQL.calledOnce).toBe(true);
      expect(runSQL.firstCall.args[0]).toBe("SELECT a FROM t");
      const opts = runSQL.firstCall.args[1] as { rowLimit?: number };
      expect(opts.rowLimit).toBe(6);
      const parsed = JSON.parse(result.data ?? "") as {
         rows: Array<{ a: number }>;
         totalRows: number;
      };
      expect(parsed.rows).toEqual([{ a: 1 }]);
   });

   it("returns the result when row count equals the cap exactly", async () => {
      setEnv({ PUBLISHER_MAX_QUERY_ROWS: "3" });
      const rows = [{ a: 1 }, { a: 2 }, { a: 3 }];
      const runSQL = sinon.stub().resolves({ rows, totalRows: rows.length });
      const { controller } = buildController(runSQL);

      const result = await controller.getConnectionQueryData(
         "env",
         "conn",
         "SELECT a FROM t",
         "",
         undefined,
         undefined,
         undefined,
         {},
      );

      const parsed = JSON.parse(result.data ?? "") as { rows: unknown[] };
      expect(parsed.rows.length).toBe(3);
   });

   it("throws PayloadTooLargeError when the connection returns cap+1 rows", async () => {
      setEnv({ PUBLISHER_MAX_QUERY_ROWS: "3" });
      const rows = [{ a: 1 }, { a: 2 }, { a: 3 }, { a: 4 }];
      const runSQL = sinon.stub().resolves({ rows, totalRows: rows.length });
      const { controller } = buildController(runSQL);

      await expect(
         controller.getConnectionQueryData(
            "env",
            "conn",
            "SELECT a FROM t",
            "",
            undefined,
            undefined,
            undefined,
            {},
         ),
      ).rejects.toBeInstanceOf(PayloadTooLargeError);
      await expect(
         controller.getConnectionQueryData(
            "env",
            "conn",
            "SELECT a FROM t",
            "",
            undefined,
            undefined,
            undefined,
            {},
         ),
      ).rejects.toThrow("more than 3 rows");
   });

   it("forwards non-SELECT statements verbatim with rowLimit applied", async () => {
      setEnv({ PUBLISHER_MAX_QUERY_ROWS: "10" });
      const rows = [{ table_name: "a" }, { table_name: "b" }];
      const runSQL = sinon.stub().resolves({ rows, totalRows: rows.length });
      const { controller } = buildController(runSQL);

      await controller.getConnectionQueryData(
         "env",
         "conn",
         "SHOW TABLES",
         "",
         undefined,
         undefined,
         undefined,
         {},
      );

      expect(runSQL.firstCall.args[0]).toBe("SHOW TABLES");
      const opts = runSQL.firstCall.args[1] as { rowLimit?: number };
      expect(opts.rowLimit).toBe(11);
   });

   it("disables rowLimit when PUBLISHER_MAX_QUERY_ROWS=0", async () => {
      setEnv({ PUBLISHER_MAX_QUERY_ROWS: "0" });
      const rows = Array.from({ length: 100 }, (_, i) => ({ a: i }));
      const runSQL = sinon.stub().resolves({ rows, totalRows: rows.length });
      const { controller } = buildController(runSQL);

      const result = await controller.getConnectionQueryData(
         "env",
         "conn",
         "SELECT a FROM t",
         "",
         undefined,
         undefined,
         undefined,
         {},
      );

      expect(runSQL.firstCall.args[0]).toBe("SELECT a FROM t");
      const opts = runSQL.firstCall.args[1] as { rowLimit?: number };
      expect(opts.rowLimit).toBeUndefined();
      const parsed = JSON.parse(result.data ?? "") as { rows: unknown[] };
      expect(parsed.rows.length).toBe(100);
   });

   it("uses the default cap when PUBLISHER_MAX_QUERY_ROWS is unset", async () => {
      setEnv({ PUBLISHER_MAX_QUERY_ROWS: undefined });
      const runSQL = sinon.stub().resolves({ rows: [], totalRows: 0 });
      const { controller } = buildController(runSQL);

      await controller.getConnectionQueryData(
         "env",
         "conn",
         "SELECT 1",
         "",
         undefined,
         undefined,
         undefined,
         {},
      );

      const opts = runSQL.firstCall.args[1] as { rowLimit?: number };
      // Default cap is 100_000, so we request cap+1 = 100_001.
      expect(opts.rowLimit).toBe(100_001);
   });

   it("preserves a caller-supplied rowLimit when it is below the cap", async () => {
      setEnv({ PUBLISHER_MAX_QUERY_ROWS: "100" });
      const runSQL = sinon.stub().resolves({ rows: [], totalRows: 0 });
      const { controller } = buildController(runSQL);

      await controller.getConnectionQueryData(
         "env",
         "conn",
         "SELECT 1",
         JSON.stringify({ rowLimit: 5 }),
         undefined,
         undefined,
         undefined,
         {},
      );

      const opts = runSQL.firstCall.args[1] as { rowLimit?: number };
      expect(opts.rowLimit).toBe(5);
   });

   it("clamps a caller-supplied rowLimit that exceeds the cap+1 sentinel and replaces any caller-supplied abortSignal with the publisher's timeout signal", async () => {
      setEnv({ PUBLISHER_MAX_QUERY_ROWS: "10" });
      const runSQL = sinon.stub().resolves({ rows: [], totalRows: 0 });
      const { controller } = buildController(runSQL);

      await controller.getConnectionQueryData(
         "env",
         "conn",
         "SELECT 1",
         JSON.stringify({ rowLimit: 50, abortSignal: {} }),
         undefined,
         undefined,
         undefined,
         {},
      );

      const opts = runSQL.firstCall.args[1] as {
         rowLimit?: number;
         abortSignal?: AbortSignal;
      };
      expect(opts.rowLimit).toBe(11);
      // Step 5: the controller always installs its own AbortSignal
      // (sourced from runWithQueryTimeout) so a hung driver call can
      // be canceled. The caller-supplied placeholder is dropped at
      // the JSON-parse boundary — it could never be a real
      // AbortSignal anyway — and replaced with a live one. Prior to
      // Step 5 the assertion was `toBeUndefined`; that behavior is
      // gone on purpose.
      expect(opts.abortSignal).toBeInstanceOf(AbortSignal);
      expect(opts.abortSignal?.aborted).toBe(false);
   });

   /**
    * Express parses repeated query parameters and array-shaped JSON bodies
    * as `string[]`, not `string`. The route handlers up-cast for TypeScript,
    * so we re-validate at the controller boundary. CodeQL flagged the
    * unvalidated dataflow as
    * `js/type-confusion-through-parameter-tampering`.
    */
   it.each([
      ["array sqlStatement", ["SELECT 1", "SELECT 2"]],
      ["object sqlStatement", { evil: true }],
      ["number sqlStatement", 42],
      ["null sqlStatement", null],
      ["undefined sqlStatement", undefined],
   ])(
      "rejects non-string sqlStatement (%s) with BadRequestError",
      async (_label, sqlStatement) => {
         const runSQL = sinon.stub().resolves({ rows: [], totalRows: 0 });
         const { controller } = buildController(runSQL);

         await expect(
            controller.getConnectionQueryData(
               "env",
               "conn",
               sqlStatement as unknown as string,
               "",
               undefined,
               undefined,
               undefined,
               {},
            ),
         ).rejects.toBeInstanceOf(BadRequestError);
         expect(runSQL.called).toBe(false);
      },
   );

   it.each([
      ["array options", ["{}", "{}"]],
      ["object options", { foo: "bar" }],
      ["number options", 42],
   ])(
      "rejects non-string options (%s) with BadRequestError",
      async (_label, options) => {
         const runSQL = sinon.stub().resolves({ rows: [], totalRows: 0 });
         const { controller } = buildController(runSQL);

         await expect(
            controller.getConnectionQueryData(
               "env",
               "conn",
               "SELECT 1",
               options as unknown as string,
               undefined,
               undefined,
               undefined,
               {},
            ),
         ).rejects.toBeInstanceOf(BadRequestError);
         expect(runSQL.called).toBe(false);
      },
   );

   it("accepts undefined / null options as 'no options'", async () => {
      const runSQL = sinon.stub().resolves({ rows: [], totalRows: 0 });
      const { controller } = buildController(runSQL);

      await controller.getConnectionQueryData(
         "env",
         "conn",
         "SELECT 1",
         undefined as unknown as string,
         undefined,
         undefined,
         undefined,
         {},
      );
      await controller.getConnectionQueryData(
         "env",
         "conn",
         "SELECT 1",
         null as unknown as string,
         undefined,
         undefined,
         undefined,
         {},
      );

      expect(runSQL.callCount).toBe(2);
   });

   /**
    * `JSON.parse("null")` / `'"foo"'` / `'42'` / `'[1,2,3]'` all parse to
    * non-objects. Without a guard, `runSQLOptions.abortSignal` would crash
    * on `null` (→ 500) or `runSQLOptions.rowLimit = ...` would mutate the
    * caller's array / coerce a primitive and pass that to the connector.
    * Reject at the controller boundary alongside the other type guards.
    */
   it.each([
      ["JSON null", "null"],
      ["JSON string", '"hello"'],
      ["JSON number", "42"],
      ["JSON boolean", "true"],
      ["JSON array", "[1,2,3]"],
   ])(
      "rejects non-object JSON options (%s) with BadRequestError",
      async (_label, options) => {
         const runSQL = sinon.stub().resolves({ rows: [], totalRows: 0 });
         const { controller } = buildController(runSQL);

         await expect(
            controller.getConnectionQueryData(
               "env",
               "conn",
               "SELECT 1",
               options,
               undefined,
               undefined,
               undefined,
               {},
            ),
         ).rejects.toBeInstanceOf(BadRequestError);
         expect(runSQL.called).toBe(false);
      },
   );

   it("rejects malformed JSON options with BadRequestError", async () => {
      const runSQL = sinon.stub().resolves({ rows: [], totalRows: 0 });
      const { controller } = buildController(runSQL);

      await expect(
         controller.getConnectionQueryData(
            "env",
            "conn",
            "SELECT 1",
            "{not json",
            undefined,
            undefined,
            undefined,
            {},
         ),
      ).rejects.toBeInstanceOf(BadRequestError);
      expect(runSQL.called).toBe(false);
   });
});

/**
 * Tests for the streaming branch of
 * {@link ConnectionController.getConnectionQueryData}. When the
 * connection implements `canStream`, the controller routes through
 * `streamSqlWithBudget` so the byte cap can fire mid-stream. The
 * row cap is still enforced via `RunSQLOptions.rowLimit = cap+1` on
 * the way in, plus an overflow check on the way out (same sentinel
 * pattern as the non-streaming path).
 */
describe("ConnectionController.getConnectionQueryData pool exhaustion", () => {
   afterEach(() => sinon.restore());

   const exhausted = () =>
      new ConnectionPoolExhaustedError(
         "Connection 'conn' has no free database session: this server opens at most 5 at a time for it, and none came free within 30 s. Retry once fewer queries are running on this connection.",
      );

   it("passes a ConnectionPoolExhaustedError from runSQL through unwrapped", async () => {
      const error = exhausted();
      const runSQL = sinon.stub().rejects(error);
      const { controller } = buildController(runSQL);

      const thrown = await controller
         .getConnectionQueryData(
            "env",
            "conn",
            "SELECT 1",
            "",
            undefined,
            undefined,
            undefined,
            {},
         )
         .catch((e: unknown) => e);

      expect(thrown).toBe(error);
   });

   it("passes a DuckDBInstanceReplacingError from runSQL through unwrapped", async () => {
      const error = new DuckDBInstanceReplacingError();
      const runSQL = sinon.stub().rejects(error);
      const { controller } = buildController(runSQL);

      const thrown = await controller
         .getConnectionQueryData(
            "env",
            "conn",
            "SELECT 1",
            "",
            undefined,
            undefined,
            undefined,
            {},
         )
         .catch((e: unknown) => e);

      expect(thrown).toBe(error);
   });

   it("passes a DuckDBInstanceReplacingError from runSQLStream through unwrapped", async () => {
      const error = new DuckDBInstanceReplacingError();
      const fakeConnection = {
         canStream(): true {
            return true;
         },
         // eslint-disable-next-line require-yield -- the stream fails before its first row
         async *runSQLStream(): AsyncIterableIterator<QueryRecord> {
            throw error;
         },
      } as unknown as Connection;
      const fakeStore = fakeOf<ConnectionAdmin>({
         getEnvironment: sinon.stub().resolves({
            assertCanAdmitQuery: sinon.stub().returns(undefined),
            getApiConnection: unmanagedConnection,
         }),
      });
      const controller = new ConnectionController(fakeStore);
      sinon
         .stub(
            controller as unknown as {
               getMalloyConnection: (...args: unknown[]) => Promise<Connection>;
            },
            "getMalloyConnection",
         )
         .resolves(fakeConnection);

      const thrown = await controller
         .getConnectionQueryData(
            "env",
            "conn",
            "SELECT 1",
            "",
            undefined,
            undefined,
            undefined,
            {},
         )
         .catch((e: unknown) => e);

      expect(thrown).toBe(error);
   });

   it("passes a ConnectionPoolExhaustedError from runSQLStream through unwrapped", async () => {
      const error = exhausted();
      const fakeConnection = {
         canStream(): true {
            return true;
         },
         // eslint-disable-next-line require-yield -- the stream fails before its first row
         async *runSQLStream(): AsyncIterableIterator<QueryRecord> {
            throw error;
         },
      } as unknown as Connection;
      const fakeStore = fakeOf<ConnectionAdmin>({
         getEnvironment: sinon.stub().resolves({
            assertCanAdmitQuery: sinon.stub().returns(undefined),
            getApiConnection: unmanagedConnection,
         }),
      });
      const controller = new ConnectionController(fakeStore);
      sinon
         .stub(
            controller as unknown as {
               getMalloyConnection: (...args: unknown[]) => Promise<Connection>;
            },
            "getMalloyConnection",
         )
         .resolves(fakeConnection);

      const thrown = await controller
         .getConnectionQueryData(
            "env",
            "conn",
            "SELECT 1",
            "",
            undefined,
            undefined,
            undefined,
            {},
         )
         .catch((e: unknown) => e);

      expect(thrown).toBe(error);
   });
});

describe("ConnectionController.getConnectionQueryData streaming", () => {
   afterEach(() => {
      sinon.restore();
   });

   /**
    * Build a controller backed by a fake `StreamingConnection`.
    * `seenSql` and `seenOptions` let tests assert the controller
    * passed the SQL straight through and forwarded the budget-derived
    * `rowLimit` to the driver.
    */
   function buildStreamingController(opts: {
      rows: QueryRecord[];
      honorRowLimit?: boolean;
      /** Stats the fake driver reports through `onRunStats`. */
      runStats?: { queryCostBytes?: number };
   }): {
      controller: ConnectionController;
      seenSql: { value: string | undefined };
      seenOptions: { value: RunSQLOptions | undefined };
   } {
      const { rows, honorRowLimit = true, runStats } = opts;
      const seenSql = { value: undefined as string | undefined };
      const seenOptions = { value: undefined as RunSQLOptions | undefined };
      const fakeConnection = {
         canStream(): true {
            return true;
         },
         async *runSQLStream(
            sql: string,
            options?: RunSQLOptions,
         ): AsyncIterableIterator<QueryRecord> {
            seenSql.value = sql;
            seenOptions.value = options;
            const limit =
               honorRowLimit && typeof options?.rowLimit === "number"
                  ? options.rowLimit
                  : rows.length;
            for (let i = 0; i < Math.min(rows.length, limit); i += 1) {
               yield rows[i];
            }
            if (runStats) {
               options?.onRunStats?.(runStats);
            }
         },
      } as unknown as StreamingConnection;
      const fakeEnv = {
         assertCanAdmitQuery: sinon.stub().returns(undefined),
         getApiConnection: unmanagedConnection,
      };
      const fakeStore = fakeOf<ConnectionAdmin>({
         getEnvironment: sinon.stub().resolves(fakeEnv),
      });
      const controller = new ConnectionController(fakeStore);
      sinon
         .stub(
            controller as unknown as {
               getMalloyConnection: (...args: unknown[]) => Promise<Connection>;
            },
            "getMalloyConnection",
         )
         .resolves(fakeConnection as unknown as Connection);
      return { controller, seenSql, seenOptions };
   }

   it("answers with the bytes the query scanned, which a publisher proxy reads from data", async () => {
      const { controller, seenOptions } = buildStreamingController({
         rows: [{ a: 1 }],
         runStats: { queryCostBytes: 1234 },
      });
      const result = await controller.getConnectionQueryData(
         "env",
         "conn",
         "SELECT a FROM t",
         // A caller-sent onRunStats must not reach the driver.
         JSON.stringify({ onRunStats: "x" }),
         undefined,
         undefined,
         undefined,
         {},
      );
      const parsed = JSON.parse(result.data ?? "") as {
         runStats?: { queryCostBytes?: number };
      };
      expect(parsed.runStats).toEqual({ queryCostBytes: 1234 });
      // The driver is handed the server's callback, not the caller's value.
      expect(
         typeof (seenOptions.value as { onRunStats?: unknown } | undefined)
            ?.onRunStats,
      ).toBe("function");
   });

   it("routes through runSQLStream and asks the driver for cap+1 rows", async () => {
      setEnv({ PUBLISHER_MAX_QUERY_ROWS: "5" });
      const rows = [{ a: 1 }, { a: 2 }];
      const { controller, seenSql, seenOptions } = buildStreamingController({
         rows,
      });

      const result = await controller.getConnectionQueryData(
         "env",
         "conn",
         "SELECT a FROM t",
         "",
         undefined,
         undefined,
         undefined,
         {},
      );

      expect(seenSql.value).toBe("SELECT a FROM t");
      expect(seenOptions.value?.rowLimit).toBe(6);
      const parsed = JSON.parse(result.data ?? "") as { rows: QueryRecord[] };
      expect(parsed.rows).toEqual(rows);
   });

   it("preserves a caller-supplied rowLimit when it is below the cap+1 ceiling", async () => {
      setEnv({ PUBLISHER_MAX_QUERY_ROWS: "100" });
      const { controller, seenOptions } = buildStreamingController({
         rows: [{ a: 1 }],
      });

      await controller.getConnectionQueryData(
         "env",
         "conn",
         "SELECT a FROM t",
         JSON.stringify({ rowLimit: 10 }),
         undefined,
         undefined,
         undefined,
         {},
      );

      expect(seenOptions.value?.rowLimit).toBe(10);
   });

   it("throws PayloadTooLargeError when the stream yields more than the row cap", async () => {
      setEnv({ PUBLISHER_MAX_QUERY_ROWS: "2" });
      const rows = [{ a: 1 }, { a: 2 }, { a: 3 }, { a: 4 }];
      const { controller } = buildStreamingController({
         rows,
         honorRowLimit: false,
      });

      await expect(
         controller.getConnectionQueryData(
            "env",
            "conn",
            "SELECT a FROM t",
            "",
            undefined,
            undefined,
            undefined,
            {},
         ),
      ).rejects.toBeInstanceOf(PayloadTooLargeError);
      await expect(
         controller.getConnectionQueryData(
            "env",
            "conn",
            "SELECT a FROM t",
            "",
            undefined,
            undefined,
            undefined,
            {},
         ),
      ).rejects.toThrow("more than 2 rows");
   });

   it("throws PayloadTooLargeError when the stream exceeds the byte cap", async () => {
      setEnv({
         PUBLISHER_MAX_QUERY_ROWS: "1000",
         PUBLISHER_MAX_RESPONSE_BYTES: "60",
      });
      const big = "x".repeat(40);
      const rows = [{ s: big }, { s: big }, { s: big }];
      const { controller } = buildStreamingController({
         rows,
         honorRowLimit: false,
      });

      await expect(
         controller.getConnectionQueryData(
            "env",
            "conn",
            "SELECT s FROM t",
            "",
            undefined,
            undefined,
            undefined,
            {},
         ),
      ).rejects.toBeInstanceOf(PayloadTooLargeError);
      await expect(
         controller.getConnectionQueryData(
            "env",
            "conn",
            "SELECT s FROM t",
            "",
            undefined,
            undefined,
            undefined,
            {},
         ),
      ).rejects.toThrow("exceeded 60 bytes");
   });

   it("disables byte cap when PUBLISHER_MAX_RESPONSE_BYTES=0", async () => {
      setEnv({
         PUBLISHER_MAX_QUERY_ROWS: "1000",
         PUBLISHER_MAX_RESPONSE_BYTES: "0",
      });
      const big = "x".repeat(10_000);
      const rows: QueryRecord[] = Array.from({ length: 3 }, () => ({ s: big }));
      const { controller } = buildStreamingController({
         rows,
         honorRowLimit: false,
      });

      const result = await controller.getConnectionQueryData(
         "env",
         "conn",
         "SELECT s FROM t",
         "",
         undefined,
         undefined,
         undefined,
         {},
      );

      const parsed = JSON.parse(result.data ?? "") as { rows: QueryRecord[] };
      expect(parsed.rows.length).toBe(3);
   });

   it("omits rowLimit when PUBLISHER_MAX_QUERY_ROWS=0 and no caller limit is given", async () => {
      setEnv({ PUBLISHER_MAX_QUERY_ROWS: "0" });
      const rows = [{ a: 1 }, { a: 2 }, { a: 3 }];
      const { controller, seenOptions } = buildStreamingController({
         rows,
         honorRowLimit: false,
      });

      const result = await controller.getConnectionQueryData(
         "env",
         "conn",
         "SELECT a FROM t",
         "",
         undefined,
         undefined,
         undefined,
         {},
      );

      expect(seenOptions.value?.rowLimit).toBeUndefined();
      const parsed = JSON.parse(result.data ?? "") as { rows: QueryRecord[] };
      expect(parsed.rows.length).toBe(3);
   });

   it("replaces caller-supplied abortSignal with a real AbortSignal", async () => {
      setEnv({ PUBLISHER_MAX_QUERY_ROWS: "10" });
      const { controller, seenOptions } = buildStreamingController({
         rows: [{ a: 1 }],
      });

      await controller.getConnectionQueryData(
         "env",
         "conn",
         "SELECT 1",
         JSON.stringify({ abortSignal: {} }),
         undefined,
         undefined,
         undefined,
         {},
      );

      // The controller clears the caller-supplied abortSignal (which
      // arrives over the wire as a JSON-shaped placeholder, not a
      // real AbortSignal), and the streaming helper installs its own
      // so it can abort the iterator on overflow.
      const signal = seenOptions.value?.abortSignal;
      expect(signal).toBeInstanceOf(AbortSignal);
      expect(signal?.aborted).toBe(false);
   });
});

/**
 * Tests that the controller calls {@link Environment.assertCanAdmitQuery}
 * *before* doing any disk / DB work. Under back-pressure the publisher
 * must shed load immediately with HTTP 503 — not start a query and
 * crash partway through.
 */
describe("ConnectionController.getConnectionQueryData admission gate", () => {
   afterEach(() => {
      sinon.restore();
   });

   it("re-throws the ServiceUnavailableError without ever calling the connector", async () => {
      const runSQL = sinon.stub().resolves({ rows: [], totalRows: 0 });
      const { ServiceUnavailableError } = await import("../errors");
      const assertCanAdmitQuery = sinon
         .stub()
         .throws(
            new ServiceUnavailableError(
               'Publisher is under memory pressure and cannot accept new queries (environment "env").',
            ),
         );
      const { controller, runSQL: capturedRunSQL } = buildController(runSQL, {
         assertCanAdmitQuery,
      });

      await expect(
         controller.getConnectionQueryData(
            "env",
            "conn",
            "SELECT 1",
            "",
            undefined,
            undefined,
            undefined,
            {},
         ),
      ).rejects.toBeInstanceOf(ServiceUnavailableError);

      // The gate must fire *before* the connector — no SQL should ever
      // have been issued. This is the load-shedding invariant.
      expect(assertCanAdmitQuery.called).toBe(true);
      expect(capturedRunSQL.called).toBe(false);
   });

   it("proceeds normally when the gate is a no-op", async () => {
      const runSQL = sinon.stub().resolves({ rows: [{ a: 1 }], totalRows: 1 });
      const { controller, assertCanAdmitQuery } = buildController(runSQL);

      await controller.getConnectionQueryData(
         "env",
         "conn",
         "SELECT 1",
         "",
         undefined,
         undefined,
         undefined,
         {},
      );

      expect(assertCanAdmitQuery.called).toBe(true);
      expect(runSQL.called).toBe(true);
   });
});

describe("ConnectionController.getConnectionQueryData query timeout", () => {
   afterEach(() => {
      sinon.restore();
   });

   it("surfaces QueryTimeoutError when the driver outlasts PUBLISHER_QUERY_TIMEOUT_MS, with the publisher's AbortSignal delivered to runSQL", async () => {
      setEnv({ PUBLISHER_QUERY_TIMEOUT_MS: "20" });
      // The driver "hangs" until the publisher's abort signal
      // fires; on abort it rejects with a driver-shaped error. The
      // controller's runWithQueryTimeout wrapper converts that into
      // QueryTimeoutError (mapped to HTTP 504 by `errors.ts`).
      let observedSignal: AbortSignal | undefined;
      const runSQL = sinon.stub().callsFake(
         (_sql: string, opts: RunSQLOptions) =>
            new Promise((_resolve, reject) => {
               observedSignal = opts.abortSignal;
               opts.abortSignal?.addEventListener("abort", () =>
                  reject(new Error("driver aborted")),
               );
            }),
      );
      const { controller } = buildController(runSQL);

      const { QueryTimeoutError } = await import("../errors");
      await expect(
         controller.getConnectionQueryData(
            "env",
            "conn",
            "SELECT 1",
            "",
            undefined,
            undefined,
            undefined,
            {},
         ),
      ).rejects.toBeInstanceOf(QueryTimeoutError);

      // Critical invariant: the abort signal MUST actually fire
      // — without this the driver call would leak past the 504
      // response.
      expect(observedSignal).toBeDefined();
      expect(observedSignal?.aborted).toBe(true);
   });
});

/**
 * Mirrors `buildController` but injects a `manifestTemporaryTable`
 * stub instead of `runSQL`. `getConnectionTemporaryTable` casts the
 * Malloy connection to `PersistSQLResults`, so the fake connection
 * needs that method on its surface for the test to exercise the real
 * code path through admission and the timeout wrapper.
 */
function buildTemporaryTableController(
   manifestTemporaryTable: sinon.SinonStub,
   opts: { assertCanAdmitQuery?: sinon.SinonStub } = {},
): {
   controller: ConnectionController;
   manifestTemporaryTable: sinon.SinonStub;
   assertCanAdmitQuery: sinon.SinonStub;
} {
   const fakeConnection = { manifestTemporaryTable } as unknown as Connection;
   const assertCanAdmitQuery =
      opts.assertCanAdmitQuery ?? sinon.stub().returns(undefined);
   const fakeEnv = {
      assertCanAdmitQuery,
      getApiConnection: unmanagedConnection,
   };
   const fakeStore = fakeOf<ConnectionAdmin>({
      getEnvironment: sinon.stub().resolves(fakeEnv),
   });
   const controller = new ConnectionController(fakeStore);
   sinon
      .stub(
         controller as unknown as {
            getMalloyConnection: (...args: unknown[]) => Promise<Connection>;
         },
         "getMalloyConnection",
      )
      .resolves(fakeConnection);
   return { controller, manifestTemporaryTable, assertCanAdmitQuery };
}

/**
 * `getConnectionTemporaryTable` issues a real `CREATE TEMPORARY TABLE
 * AS (<sql>)` against the connector via `manifestTemporaryTable`, so
 * the same three OOM guards as `getConnectionQueryData` must apply:
 * sqlStatement shape, admission, and wall-clock timeout. The
 * per-pod concurrency cap is wired at the route layer in `server.ts`
 * / `server-old.ts` and exercised by `tests/component/oom_guards.component.spec.ts`.
 */
describe("ConnectionController.getConnectionTemporaryTable guards", () => {
   afterEach(() => {
      sinon.restore();
   });

   it("rejects non-string sqlStatement at the boundary (CodeQL type guard)", async () => {
      const manifestTemporaryTable = sinon.stub().resolves("temp_table_name");
      const { controller } = buildTemporaryTableController(
         manifestTemporaryTable,
      );

      await expect(
         controller.getConnectionTemporaryTable(
            "env",
            "conn",
            ["SELECT 1", "SELECT 2"] as unknown as string,
            undefined,
            undefined,
            {},
         ),
      ).rejects.toBeInstanceOf(BadRequestError);

      expect(manifestTemporaryTable.called).toBe(false);
   });

   it("re-throws ServiceUnavailableError under back-pressure without touching the connector", async () => {
      const manifestTemporaryTable = sinon.stub().resolves("temp_table_name");
      const { ServiceUnavailableError } = await import("../errors");
      const assertCanAdmitQuery = sinon
         .stub()
         .throws(
            new ServiceUnavailableError(
               'Publisher is under memory pressure and cannot accept new queries (environment "env").',
            ),
         );
      const { controller } = buildTemporaryTableController(
         manifestTemporaryTable,
         { assertCanAdmitQuery },
      );

      await expect(
         controller.getConnectionTemporaryTable(
            "env",
            "conn",
            "SELECT 1",
            undefined,
            undefined,
            {},
         ),
      ).rejects.toBeInstanceOf(ServiceUnavailableError);

      // Load-shedding invariant: the gate must fire BEFORE any
      // connector work. `CREATE TEMPORARY TABLE` is a real DDL —
      // we must not start it under memory pressure.
      expect(assertCanAdmitQuery.called).toBe(true);
      expect(manifestTemporaryTable.called).toBe(false);
   });

   it("happy path: admission passes through and the connector is called", async () => {
      const manifestTemporaryTable = sinon.stub().resolves("temp_table_name");
      const { controller, assertCanAdmitQuery } = buildTemporaryTableController(
         manifestTemporaryTable,
      );

      const result = await controller.getConnectionTemporaryTable(
         "env",
         "conn",
         "SELECT 1",
         undefined,
         undefined,
         {},
      );

      expect(assertCanAdmitQuery.called).toBe(true);
      expect(manifestTemporaryTable.calledOnceWith("SELECT 1")).toBe(true);
      expect(JSON.parse(result.table as string)).toBe("temp_table_name");
   });

   it("surfaces QueryTimeoutError when manifestTemporaryTable outlasts PUBLISHER_QUERY_TIMEOUT_MS", async () => {
      setEnv({ PUBLISHER_QUERY_TIMEOUT_MS: "20" });
      // `manifestTemporaryTable` does not accept an abortSignal, so
      // the timeout is a pure wall-clock guard — the DDL keeps
      // running inside the DB but the HTTP response unblocks as
      // QueryTimeoutError → 504, releasing the slot.
      const manifestTemporaryTable = sinon
         .stub()
         .callsFake(() => new Promise(() => undefined /* never resolves */));
      const { controller } = buildTemporaryTableController(
         manifestTemporaryTable,
      );

      const { QueryTimeoutError } = await import("../errors");
      await expect(
         controller.getConnectionTemporaryTable(
            "env",
            "conn",
            "SELECT 1",
            undefined,
            undefined,
            {},
         ),
      ).rejects.toBeInstanceOf(QueryTimeoutError);
   });
});

describe("ConnectionController: an attached database type naming an Object.prototype member is a 400", () => {
   afterEach(() => sinon.restore());

   const withType = (type: string) => ({
      name: "lake",
      type: "duckdb" as const,
      duckdbConnection: {
         attachedDatabases: [{ name: "att", type }],
      },
   });

   it("refuses it on test, rather than attaching nothing and reporting ok", async () => {
      const controller = new ConnectionController(fakeOf<ConnectionAdmin>({}));
      for (const type of ["constructor", "toString"]) {
         const refused = controller.testConnectionConfiguration(
            withType(type) as never,
         );
         await expect(refused).rejects.toBeInstanceOf(BadRequestError);
         await expect(refused).rejects.toThrow("attachedDatabases[0].type");
      }
   });
});

describe("ConnectionController: an attached database name off its pattern is a 400", () => {
   afterEach(() => sinon.restore());

   const hostile = 'evil"; SELECT 1 --';
   const duckdbWith = (name: string) => ({
      name: "lake",
      type: "duckdb" as const,
      duckdbConnection: {
         attachedDatabases: [
            {
               name,
               type: "postgres" as const,
               postgresConnection: { host: "10.0.0.1", port: 5432 },
            },
         ],
      },
   });

   function controllerWithService() {
      const { controller } = buildController(sinon.stub().resolves());
      const service = {
         addConnection: sinon.stub().resolves(),
         updateConnection: sinon.stub().resolves(),
      };
      (
         controller as unknown as { connectionService: typeof service }
      ).connectionService = service;
      return { controller, service };
   }

   it("refuses it on create, before the connection is stored", async () => {
      const { controller, service } = controllerWithService();
      const refused = controller.addConnection(
         "env",
         "lake",
         duckdbWith(hostile) as never,
      );
      await expect(refused).rejects.toBeInstanceOf(BadRequestError);
      await expect(refused).rejects.toThrow("attachedDatabases[0].name");
      expect(service.addConnection.called).toBe(false);
   });

   it("refuses it on update, with or without a type in the patch", async () => {
      const { controller, service } = controllerWithService();
      const patch = duckdbWith(hostile);
      const { type: _type, ...untyped } = patch;
      for (const body of [patch, untyped]) {
         await expect(
            controller.updateConnection("env", "lake", body as never),
         ).rejects.toBeInstanceOf(BadRequestError);
      }
      expect(service.updateConnection.called).toBe(false);
   });

   it("refuses it on test, before any ATTACH is tried", async () => {
      const controller = new ConnectionController(fakeOf<ConnectionAdmin>({}));
      for (const config of [
         duckdbWith(hostile),
         { config: duckdbWith(hostile) },
      ]) {
         await expect(
            controller.testConnectionConfiguration(config as never),
         ).rejects.toBeInstanceOf(BadRequestError);
      }
   });

   it("stores a valid name as before", async () => {
      const { controller, service } = controllerWithService();
      await controller.addConnection(
         "env",
         "lake",
         duckdbWith("warehouse_pg") as never,
      );
      await controller.updateConnection(
         "env",
         "lake",
         duckdbWith("warehouse_pg") as never,
      );
      expect(service.addConnection.calledOnce).toBe(true);
      expect(service.updateConnection.calledOnce).toBe(true);
   });
});

describe("ConnectionController: an attached S3 region off its shape is a 400", () => {
   afterEach(() => sinon.restore());

   const withRegion = (region: string) => ({
      name: "lake",
      type: "duckdb" as const,
      duckdbConnection: {
         attachedDatabases: [
            {
               name: "bucket",
               type: "s3" as const,
               s3Connection: {
                  accessKeyId: "AK",
                  secretAccessKey: "SK",
                  region,
               },
            },
         ],
      },
   });
   const hostile = "us-east-1'); SET threads=1; --";

   it("refuses it on create, update, an untyped PATCH and test, before anything runs", async () => {
      const { controller } = buildController(sinon.stub().resolves());
      const service = {
         addConnection: sinon.stub().resolves(),
         updateConnection: sinon.stub().resolves(),
      };
      (
         controller as unknown as { connectionService: typeof service }
      ).connectionService = service;
      const { type: _type, ...untyped } = withRegion(hostile);
      const attempts = [
         () =>
            controller.addConnection(
               "env",
               "lake",
               withRegion(hostile) as never,
            ),
         () =>
            controller.updateConnection(
               "env",
               "lake",
               withRegion(hostile) as never,
            ),
         () => controller.updateConnection("env", "lake", untyped as never),
         () =>
            controller.testConnectionConfiguration(
               withRegion(hostile) as never,
            ),
      ];
      for (const attempt of attempts) {
         await expect(attempt()).rejects.toBeInstanceOf(BadRequestError);
         await expect(attempt()).rejects.toThrow("s3Connection.region");
      }
      expect(service.addConnection.called).toBe(false);
      expect(service.updateConnection.called).toBe(false);
   });

   it("stores a valid region as before", async () => {
      const { controller } = buildController(sinon.stub().resolves());
      const addConnection = sinon.stub().resolves();
      (
         controller as unknown as {
            connectionService: { addConnection: sinon.SinonStub };
         }
      ).connectionService = { addConnection } as never;
      await controller.addConnection(
         "env",
         "lake",
         withRegion("eu-west-2") as never,
      );
      expect(addConnection.calledOnce).toBe(true);
   });
});

describe("ConnectionController: a DuckLake storage S3 region off its shape is a 400", () => {
   afterEach(() => sinon.restore());

   const withRegion = (region: string) => ({
      name: "lake",
      type: "ducklake" as const,
      ducklakeConnection: {
         catalog: {
            postgresConnection: { host: "10.0.0.1", port: 5432 },
         },
         storage: {
            bucketUrl: "s3://bucket/lake",
            s3Connection: {
               accessKeyId: "AK",
               secretAccessKey: "SK",
               region,
            },
         },
      },
   });
   const hostile = "us-east-1'); SET threads=1; --";

   it("refuses it on create, update, an untyped PATCH and test, before anything runs", async () => {
      const { controller } = buildController(sinon.stub().resolves());
      const service = {
         addConnection: sinon.stub().resolves(),
         updateConnection: sinon.stub().resolves(),
      };
      (
         controller as unknown as { connectionService: typeof service }
      ).connectionService = service;
      const { type: _type, ...untyped } = withRegion(hostile);
      const attempts = [
         () =>
            controller.addConnection(
               "env",
               "lake",
               withRegion(hostile) as never,
            ),
         () =>
            controller.updateConnection(
               "env",
               "lake",
               withRegion(hostile) as never,
            ),
         () => controller.updateConnection("env", "lake", untyped as never),
         () =>
            controller.testConnectionConfiguration(
               withRegion(hostile) as never,
            ),
      ];
      for (const attempt of attempts) {
         await expect(attempt()).rejects.toBeInstanceOf(BadRequestError);
         await expect(attempt()).rejects.toThrow(
            "ducklakeConnection.storage.s3Connection.region",
         );
      }
      expect(service.addConnection.called).toBe(false);
      expect(service.updateConnection.called).toBe(false);
   });

   it("stores a valid region as before", async () => {
      const { controller } = buildController(sinon.stub().resolves());
      const addConnection = sinon.stub().resolves();
      (
         controller as unknown as {
            connectionService: { addConnection: sinon.SinonStub };
         }
      ).connectionService = { addConnection } as never;
      await controller.addConnection(
         "env",
         "lake",
         withRegion("eu-west-2") as never,
      );
      expect(addConnection.calledOnce).toBe(true);
   });
});

describe("ConnectionController: a name DuckDB reserves for its own catalogs is a 400 where it becomes an attach name", () => {
   afterEach(() => sinon.restore());

   const ducklake = {
      type: "ducklake" as const,
      ducklakeConnection: {
         catalog: { postgresConnection: { host: "10.0.0.1", port: 5432 } },
         storage: { bucketUrl: "s3://bucket/lake" },
      },
   };

   function controllerWithService() {
      const { controller } = buildController(sinon.stub().resolves());
      const service = {
         addConnection: sinon.stub().resolves(),
         updateConnection: sinon.stub().resolves(),
      };
      (
         controller as unknown as { connectionService: typeof service }
      ).connectionService = service;
      return { controller, service };
   }

   it("refuses a DuckLake connection created or updated under one, by the path's name", async () => {
      const { controller, service } = controllerWithService();
      for (const name of ["main", "System", "TEMP", "memory"]) {
         // The body carries no name: the path's is the one stored.
         await expect(
            controller.addConnection("env", name, ducklake as never),
         ).rejects.toBeInstanceOf(BadRequestError);
         await expect(
            controller.updateConnection("env", name, ducklake as never),
         ).rejects.toThrow(/DuckDB reserves/);
      }
      expect(service.addConnection.called).toBe(false);
      expect(service.updateConnection.called).toBe(false);
   });

   it("refuses an attached database named one", async () => {
      const { controller, service } = controllerWithService();
      const refused = controller.addConnection("env", "warehouse", {
         name: "warehouse",
         type: "duckdb",
         duckdbConnection: {
            attachedDatabases: [
               {
                  name: "Temp",
                  type: "postgres",
                  postgresConnection: { host: "10.0.0.1", port: 5432 },
               },
            ],
         },
      } as never);
      await expect(refused).rejects.toBeInstanceOf(BadRequestError);
      await expect(refused).rejects.toThrow("attachedDatabases[0].name");
      expect(service.addConnection.called).toBe(false);
   });

   it("stores a Postgres connection named main, which nothing attaches by its name", async () => {
      const { controller, service } = controllerWithService();
      await controller.addConnection("env", "main", {
         name: "main",
         type: "postgres",
         postgresConnection: { host: "10.0.0.1", port: 5432 },
      } as never);
      expect(service.addConnection.calledOnce).toBe(true);
   });
});

describe("ConnectionController.testConnectionConfiguration name validation", () => {
   afterEach(() => sinon.restore());

   const controller = () =>
      new ConnectionController(fakeOf<ConnectionAdmin>({}));

   it.each([
      ["duckdb", "../evil"],
      ["ducklake", "foo/../bar"],
      ["duckdb", ".hidden"],
   ])(
      "rejects a path-traversal %s connection name (%p) with BadRequestError",
      async (type, name) => {
         // duckdb/ducklake derive a <name>.duckdb filename, so an unsafe name
         // is a 400 rather than a test that runs and "fails". This throws
         // before the service (and any filesystem access) is reached.
         await expect(
            controller().testConnectionConfiguration({ name, type } as never),
         ).rejects.toBeInstanceOf(BadRequestError);
      },
   );
});

/**
 * A table that is not in the database must answer 404, not 502.
 *
 * The router counts 5xx against its server-error budget and pages on-call, so
 * mapping a caller's bad reference to 502 turns a typo in someone's model into
 * a production page -- which is what happened on 2026-09-08, when a Malloy
 * compiler refetched one unresolved table on every recompile and drove the
 * router to a 21.6% error rate.
 */
describe("ConnectionController getTable not-found mapping", () => {
   afterEach(() => sinon.restore());

   function buildTableController(fetchTableSchema: sinon.SinonStub): {
      controller: ConnectionController;
   } {
      const fakeConnection = { fetchTableSchema } as unknown as Connection;
      const fakeEnv = {
         getApiConnection: sinon
            .stub()
            .returns({ name: "warehouse", type: "postgres" }),
      };
      const fakeStore = fakeOf<ConnectionAdmin>({
         getEnvironment: sinon.stub().resolves(fakeEnv),
      });
      const controller = new ConnectionController(fakeStore);
      sinon
         .stub(
            controller as unknown as {
               getMalloyConnection: (...args: unknown[]) => Promise<Connection>;
            },
            "getMalloyConnection",
         )
         .resolves(fakeConnection);
      return { controller };
   }

   const getTable = (controller: ConnectionController) =>
      controller.getTable("env", "warehouse", "ds", "ds.missing");

   it("lists a record column's members after it, as a listing does", async () => {
      const { controller } = buildTableController(
         sinon.stub().resolves({
            type: "table",
            name: "ds.orders",
            fields: [
               { name: "id", type: "number" },
               {
                  name: "delivery",
                  type: "record",
                  fields: [{ name: "city", type: "string" }],
               },
            ],
         }),
      );
      const table = await controller.getTable(
         "env",
         "warehouse",
         "ds",
         "ds.orders",
      );
      expect(table.columns).toEqual([
         { name: "id", type: "number" },
         { name: "delivery", type: "record" },
         { name: "delivery.city", type: "string" },
      ]);
   });

   it("classifies BigQuery's returned not-found string as TableNotFoundError", async () => {
      // BigQuery's driver RETURNS the message instead of throwing, discarding
      // the structured 404 it was handed.
      const { controller } = buildTableController(
         sinon.stub().resolves("Not found: Table proj:ds.missing"),
      );
      await expect(getTable(controller)).rejects.toBeInstanceOf(
         TableNotFoundError,
      );
   });

   it("leaves a BigQuery auth failure as a 502-class ConnectionError", async () => {
      // The guard against over-reading the string: only absence is a 404.
      const { controller } = buildTableController(
         sinon.stub().resolves("Permission denied while getting table proj:ds"),
      );
      await expect(getTable(controller)).rejects.toBeInstanceOf(
         ConnectionError,
      );
   });

   it("classifies a path BigQuery cannot parse as a bad argument, not a fault", async () => {
      // Every prefix typed before the first dot has one segment, so this arrives
      // constantly while a path is being written. Verbatim from prod 2026-09-08.
      const { controller } = buildTableController(
         sinon
            .stub()
            .resolves(
               "Improper table path: sal. A table path requires 2 or 3 segments",
            ),
      );
      await expect(getTable(controller)).rejects.toBeInstanceOf(
         InvalidArgumentError,
      );
   });

   it("treats an empty schema result as not found", async () => {
      const { controller } = buildTableController(
         sinon.stub().resolves(undefined),
      );
      await expect(getTable(controller)).rejects.toBeInstanceOf(
         TableNotFoundError,
      );
   });

   it("classifies a driver that THREW its not-found instead of returning it", async () => {
      // BigQuery returns the message; every other dialect throws. Both have to
      // reach the same classification, or the fix covers one dialect only.
      const { controller } = buildTableController(
         sinon.stub().rejects(new Error("Not found: Table proj:ds.missing")),
      );
      await expect(getTable(controller)).rejects.toBeInstanceOf(
         TableNotFoundError,
      );
   });

   it("classifies DuckDB's rejected catalog errors, which never resolve falsy", async () => {
      // DuckDBCommon.fetchTableSchema returns a structDef or throws -- it never
      // resolves empty -- so the falsy check above cannot see a DuckDB miss and
      // the sandbox, Azure and DuckLake connections all arrive here instead.
      // Strings verbatim from the installed driver.
      for (const message of [
         "Catalog Error: Table with name no_such_table does not exist!",
         'Catalog Error: Table with name "s.t" does not exist because schema "s" does not exist.',
         'Catalog Error: Table with name "a.s.t" does not exist because schema "a.s" does not exist.',
      ]) {
         const { controller } = buildTableController(
            sinon.stub().rejects(new Error(message)),
         );
         await expect(getTable(controller)).rejects.toBeInstanceOf(
            TableNotFoundError,
         );
      }
   });

   it("leaves an absent file-backed table a fault, not a missing table", async () => {
      // A file-backed table is DuckLake or an Azure blob: an absent parquet is
      // corruption or a bad mount, not a mistyped name, so it stays 502. The
      // second string is a bad hostname, which shares the `IO Error:` prefix --
      // both verbatim from the installed driver.
      for (const message of [
         'IO Error: No files found that match the pattern "/tmp/gone.parquet"',
         "IO Error: Could not resolve hostname error for HTTP HEAD to 'https://nope.example.com/a.parquet'",
      ]) {
         const { controller } = buildTableController(
            sinon.stub().rejects(new Error(message)),
         );
         await expect(getTable(controller)).rejects.toBeInstanceOf(
            ConnectionError,
         );
      }
   });

   it("leaves a missing DuckDB extension a fault, not a missing table", async () => {
      // DuckDB words a missing EXTENSION exactly like a missing table, and
      // httpfs/azure/iceberg are what the DuckLake and Azure connections run on.
      // A 404 here would report a broken deployment as a mistyped table. Strings
      // verbatim from the installed driver.
      for (const message of [
         "Catalog Error: Table Function with name no_such_fn does not exist!",
         "Catalog Error: Scalar Function with name no_such_scalar does not exist!",
      ]) {
         const { controller } = buildTableController(
            sinon.stub().rejects(new Error(message)),
         );
         await expect(getTable(controller)).rejects.toBeInstanceOf(
            ConnectionError,
         );
      }
   });

   it("still reports an unrecognized driver failure as a 502-class fault", async () => {
      // The floor: anything the classifier does not recognize stays a server
      // error. Guessing wider would hide real outages behind a 404.
      const { controller } = buildTableController(
         sinon.stub().rejects(new Error("ECONNREFUSED 10.0.0.1:443")),
      );
      await expect(getTable(controller)).rejects.toBeInstanceOf(
         ConnectionError,
      );
   });

   it("preserves a TableNotFoundError thrown by the connection wrapper", async () => {
      // Regression guard for the trap this fix exists to close: fetchTable's
      // catch used to rewrap EVERYTHING as ConnectionError, so the Azure and
      // DuckLake wrappers -- which throw not-found directly rather than
      // returning a string -- would still have surfaced as 502. Asserting the
      // CLASS rather than a status is deliberate: only the class proves the
      // rethrow branch ran instead of the rewrap.
      const { controller } = buildTableController(
         sinon
            .stub()
            .rejects(new TableNotFoundError("Table ds.missing not found")),
      );
      await expect(getTable(controller)).rejects.toBeInstanceOf(
         TableNotFoundError,
      );
   });
});

describe("ConnectionController getTable quotes the table path", () => {
   afterEach(() => sinon.restore());

   /**
    * A controller over `malloyConnection` for a connection of `type`, and
    * the paths its driver was handed.
    */
   function tableController(
      type: string,
      malloyConnection: Connection,
   ): ConnectionController {
      const fakeStore = fakeOf<ConnectionAdmin>({
         getEnvironment: sinon.stub().resolves({
            getApiConnection: sinon.stub().returns({ name: "warehouse", type }),
         }),
      });
      const controller = new ConnectionController(fakeStore);
      sinon
         .stub(
            controller as unknown as {
               getMalloyConnection: (...args: unknown[]) => Promise<Connection>;
            },
            "getMalloyConnection",
         )
         .resolves(malloyConnection);
      return controller;
   }

   /** A driver of `dialectName` that echoes the path it reads, as Malloy's do. */
   function echoingDriver(dialectName: string): {
      connection: Connection;
      paths: string[];
   } {
      const paths: string[] = [];
      const connection = {
         dialectName,
         fetchTableSchema: async (name: string, tablePath: string) => {
            paths.push(tablePath);
            return {
               type: "table",
               name,
               tablePath,
               fields: [{ name: "id", type: "number" }],
            };
         },
      } as unknown as Connection;
      return { connection, paths };
   }

   // [connection type, dialect, path as given, path the driver reads]
   const cases: [string, string, string, string][] = [
      ["duckdb", "duckdb", "main.orders", '"main"."orders"'],
      ["duckdb", "duckdb", "orders LIMIT 0", '"orders LIMIT 0"'],
      ["duckdb", "duckdb", "orders;", '"orders;"'],
      ["duckdb", "duckdb", '"Odd Name"', '"Odd Name"'],
      ["duckdb", "duckdb", "main.Odd Name", '"main"."Odd Name"'],
      ["duckdb", "duckdb", 'main."a""b"', '"main"."a""b"'],
      ["mysql", "mysql", "db.orders", "`db`.`orders`"],
      ["mysql", "mysql", "orders; DROP TABLE t", "`orders; DROP TABLE t`"],
      ["mysql", "mysql", "db.`a``b`", "`db`.`a``b`"],
      ["snowflake", "snowflake", "db.s.orders", '"DB"."S"."ORDERS"'],
      ["snowflake", "snowflake", 'db.s."Mixed"', '"DB"."S"."Mixed"'],
      ["snowflake", "snowflake", "s.t WHERE 1=1", '"S"."T WHERE 1=1"'],
      ["trino", "trino", "cat.s.orders", '"cat"."s"."orders"'],
      ["trino", "trino", "s.t; SELECT 1", '"s"."t; SELECT 1"'],
      ["databricks", "databricks", "cat.s.orders", "`cat`.`s`.`orders`"],
      ["databricks", "databricks", "s.t x", "`s`.`t x`"],
      ["databricks", "databricks", "s.`a``b`", "`s`.`a``b`"],
      ["postgres", "postgres", "public.Orders", '"public"."orders"'],
      ["postgres", "postgres", 'public."Orders"', '"public"."Orders"'],
      ["sqlserver", "tsql", "dbo.orders", '"dbo"."orders"'],
   ];

   for (const [type, dialect, given, read] of cases) {
      it(`${dialect} reads ${JSON.stringify(given)} as ${read}, and answers it as given`, async () => {
         const { connection, paths } = echoingDriver(dialect);
         const table = await tableController(type, connection).getTable(
            "env",
            "warehouse",
            "s",
            given,
         );
         expect(paths).toEqual([read]);
         expect(table.resource).toBe(given);
         expect(JSON.parse(table.source ?? "{}").tablePath).toBe(given);
      });
   }

   it("refuses a path that does not parse, before the driver reads it", async () => {
      for (const given of ['a"b', "s.", "`unclosed", 's."t', "s.t` x"]) {
         const { connection, paths } = echoingDriver("duckdb");
         await expect(
            tableController("duckdb", connection).getTable(
               "env",
               "warehouse",
               "s",
               given,
            ),
         ).rejects.toBeInstanceOf(BadRequestError);
         expect(paths).toEqual([]);
      }
   });

   it("hands BigQuery's driver, which reads through its tables API, the path as given", async () => {
      const { connection, paths } = echoingDriver("standardsql");
      await tableController("bigquery", connection).getTable(
         "env",
         "warehouse",
         "ds",
         "my-proj.ds.orders",
      );
      expect(paths).toEqual(["my-proj.ds.orders"]);
   });

   it("hands a publisher connection's remote, which quotes it there, the path as given", async () => {
      const { connection, paths } = echoingDriver("duckdb");
      await tableController("publisher", connection).getTable(
         "env",
         "warehouse",
         "main",
         "main.orders",
      );
      expect(paths).toEqual(["main.orders"]);
   });

   describe("on DuckDB", () => {
      // A database file of its own: an in-memory DuckDB instance is shared
      // with every other spec in the process that opens one.
      let dir: string;
      let duckdb: DuckDBConnection;

      beforeAll(async () => {
         dir = mkdtempSync(join(tmpdir(), "table-path-quoting-"));
         duckdb = new DuckDBConnection(
            "warehouse",
            join(dir, "warehouse.duckdb"),
         );
         await duckdb.runSQL(
            `CREATE TABLE orders AS SELECT 1 AS id; CREATE TABLE "Odd Name" AS SELECT 2 AS x`,
         );
      });

      afterAll(async () => {
         await duckdb.close();
         rmSync(dir, { recursive: true, force: true });
      });

      const getTable = async (tablePath: string) => {
         return tableController("duckdb", duckdb).getTable(
            "env",
            "warehouse",
            "main",
            tablePath,
         );
      };

      it("reads an ordinary, a qualified and a quoted name", async () => {
         expect((await getTable("orders")).columns).toEqual([
            { name: "id", type: "number" },
         ]);
         expect((await getTable("main.orders")).resource).toBe("main.orders");
         expect((await getTable('"Odd Name"')).columns).toEqual([
            { name: "x", type: "number" },
         ]);
         expect((await getTable("main.Odd Name")).columns).toEqual([
            { name: "x", type: "number" },
         ]);
      });

      it("reads SQL after the name as part of the name, so no such table", async () => {
         for (const tablePath of [
            "orders LIMIT 0",
            "orders;",
            "orders, (SELECT 1 AS y)",
            "(SELECT 1 AS y)",
         ]) {
            await expect(getTable(tablePath)).rejects.toBeInstanceOf(
               TableNotFoundError,
            );
         }
      });
   });
});

/**
 * getConnectionSqlSource runs the same classification as getTable. It had no
 * tests before, so the behavior below was unverified in either direction.
 */
describe("ConnectionController getConnectionSqlSource error mapping", () => {
   afterEach(() => sinon.restore());

   function buildSqlController(fetchSelectSchema: sinon.SinonStub): {
      controller: ConnectionController;
   } {
      const fakeConnection = { fetchSelectSchema } as unknown as Connection;
      const fakeStore = fakeOf<ConnectionAdmin>({
         getEnvironment: sinon.stub().resolves({
            getApiConnection: sinon
               .stub()
               .returns({ name: "warehouse", type: "postgres" }),
         }),
      });
      const controller = new ConnectionController(fakeStore);
      sinon
         .stub(
            controller as unknown as {
               getMalloyConnection: (...args: unknown[]) => Promise<Connection>;
            },
            "getMalloyConnection",
         )
         .resolves(fakeConnection);
      return { controller };
   }

   const getSqlSource = (controller: ConnectionController) =>
      controller.getConnectionSqlSource("env", "warehouse", "SELECT 1");

   it("classifies a returned not-found string as TableNotFoundError", async () => {
      const { controller } = buildSqlController(
         sinon.stub().resolves("Not found: Table proj:ds.missing"),
      );
      await expect(getSqlSource(controller)).rejects.toBeInstanceOf(
         TableNotFoundError,
      );
   });

   it("classifies a THROWN not-found the same way", async () => {
      // The gap this round closed: the catch rethrew only already-typed errors,
      // so every driver that rejects kept answering 502 here.
      const { controller } = buildSqlController(
         sinon.stub().rejects(new Error("Not found: Table proj:ds.missing")),
      );
      await expect(getSqlSource(controller)).rejects.toBeInstanceOf(
         TableNotFoundError,
      );
   });

   it("keeps an unrecognized failure a 502-class fault", async () => {
      const { controller } = buildSqlController(
         sinon.stub().rejects(new Error("ECONNREFUSED 10.0.0.1:443")),
      );
      await expect(getSqlSource(controller)).rejects.toBeInstanceOf(
         ConnectionError,
      );
   });

   it("answers a statement Postgres rejected as a 400 with the driver's message", async () => {
      // node-pg's DatabaseError, as fetchSelectSchema lets it through: prod
      // 2026-10-13, a column the customer dropped while their model still
      // selected it. Classified as 502 before, this paged the router SLO.
      const { controller } = buildSqlController(
         sinon.stub().rejects(
            Object.assign(new Error('column "sundance_name" does not exist'), {
               code: "42703",
            }),
         ),
      );
      await expect(getSqlSource(controller)).rejects.toBeInstanceOf(
         InvalidArgumentError,
      );
      await expect(getSqlSource(controller)).rejects.toThrow(
         'column "sundance_name" does not exist',
      );
   });

   it("answers a table the statement names but Postgres lacks as not found", async () => {
      const { controller } = buildSqlController(
         sinon.stub().rejects(
            Object.assign(
               new Error('relation "public.spaces" does not exist'),
               {
                  code: "42P01",
               },
            ),
         ),
      );
      await expect(getSqlSource(controller)).rejects.toBeInstanceOf(
         TableNotFoundError,
      );
   });

   it("preserves the message of a thrown string", async () => {
      // `(error as Error).message` on a thrown string is undefined, which lost
      // the only diagnostic the caller had.
      // Not sinon's .rejects("..."), which sets the Error NAME and leaves the
      // message empty -- this has to be a genuinely thrown string.
      const { controller } = buildSqlController(
         sinon.stub().callsFake(() => Promise.reject("plain string failure")),
      );
      await expect(getSqlSource(controller)).rejects.toThrow(
         "plain string failure",
      );
   });
});

/**
 * A refusal the connection raises on purpose, with a message written for the
 * caller (an instance being replaced, a pool with no free session), is the
 * answer on the table and SQL-source routes too, not a generic 502, and its
 * cause chain, which can hold a DuckDB message, is never logged.
 */
describe("ConnectionController table and SQL-source routes pass a refusal through", () => {
   afterEach(() => sinon.restore());

   const refusals: Array<[string, () => Error]> = [
      [
         "DuckDBInstanceReplacingError",
         () =>
            new DuckDBInstanceReplacingError({
               cause: new Error("INTERNAL Error: a quoted 'value'"),
            }),
      ],
      [
         "DuckDBInstanceUnrecoverableError",
         () => new DuckDBInstanceUnrecoverableError(),
      ],
      [
         "DuckLakeCatalogUnavailableError",
         () => new DuckLakeCatalogUnavailableError("lake"),
      ],
      [
         "ConnectionPoolExhaustedError",
         () => new ConnectionPoolExhaustedError("no free database session"),
      ],
   ];

   /** A lookup that throws `outcome`, or returns it as text, as BigQuery, Postgres, Databricks and SQL Server do. */
   function buildController(outcome: Error | string): ConnectionController {
      const lookup = () =>
         typeof outcome === "string"
            ? sinon.stub().resolves(outcome)
            : sinon.stub().rejects(outcome);
      const fakeConnection = {
         fetchTableSchema: lookup(),
         fetchSelectSchema: lookup(),
      } as unknown as Connection;
      const fakeStore = fakeOf<ConnectionAdmin>({
         getEnvironment: sinon.stub().resolves({
            getApiConnection: sinon
               .stub()
               .returns({ name: "warehouse", type: "duckdb" }),
         }),
      });
      const controller = new ConnectionController(fakeStore);
      sinon
         .stub(
            controller as unknown as {
               getMalloyConnection: (...args: unknown[]) => Promise<Connection>;
            },
            "getMalloyConnection",
         )
         .resolves(fakeConnection);
      return controller;
   }

   it.each(refusals)(
      "getTable answers %s unchanged and logs nothing at error",
      async (_name, make) => {
         const error = make();
         const logError = sinon.stub(logger, "error");
         const thrown = await buildController(error)
            .getTable("env", "warehouse", "main", "main.orders")
            .catch((e: unknown) => e);
         expect(thrown).toBe(error);
         expect(logError.called).toBe(false);
      },
   );

   it.each(refusals)(
      "getConnectionSqlSource answers %s unchanged",
      async (_name, make) => {
         const error = make();
         const thrown = await buildController(error)
            .getConnectionSqlSource("env", "warehouse", "SELECT 1")
            .catch((e: unknown) => e);
         expect(thrown).toBe(error);
      },
   );

   it.each(refusals)(
      "neither route logs the cause's DuckDB text for %s",
      async (_name, make) => {
         const spies = (["error", "warn", "info", "debug"] as const).map(
            (level) => sinon.stub(logger, level),
         );
         const controller = buildController(make());
         await controller
            .getTable("env", "warehouse", "main", "main.orders")
            .catch(() => undefined);
         await controller
            .getConnectionSqlSource("env", "warehouse", "SELECT 1")
            .catch(() => undefined);
         expect(
            util.inspect(
               spies.map((spy) => spy.getCalls().map((call) => call.args)),
               { depth: null },
            ),
         ).not.toContain("a quoted 'value'");
      },
   );

   it("getTable still classifies a failure the driver returned as text, and logs it at error", async () => {
      const logError = sinon.stub(logger, "error");
      const unreachable = await buildController(
         "connect ECONNREFUSED 10.0.0.1:5432",
      )
         .getTable("env", "warehouse", "main", "main.orders")
         .catch((e: unknown) => e);
      expect(unreachable).toBeInstanceOf(ConnectionFailedError);
      expect(
         internalErrorToHttpError(unreachable as Error, { log: false }),
      ).toMatchObject({ status: 502, json: { reason: "CONNECTION_FAILED" } });

      const other = await buildController(
         "Error fetching schema for main.orders: some driver failure",
      )
         .getTable("env", "warehouse", "main", "main.orders")
         .catch((e: unknown) => e);
      expect(other).toBeInstanceOf(ConnectionError);
      expect(logError.calledOnce).toBe(true);
      expect((logError.firstCall.args as unknown[])[1]).toMatchObject({
         tableKey: expect.anything(),
         tablePath: "main.orders",
      });
   });
});

describe("ConnectionController.getConnectionQueryData statement rejection", () => {
   afterEach(() => sinon.restore());

   it("answers a statement Postgres rejected as a 400, not an upstream fault", async () => {
      // Same classification as sqlSource: runSQL lets node-pg's DatabaseError
      // through, and its SQLSTATE says the statement, not the connection, is
      // what the caller has to fix.
      const runSQL = sinon.stub().rejects(
         Object.assign(new Error('column "sundance_name" does not exist'), {
            code: "42703",
         }),
      );
      const { controller } = buildController(runSQL);
      await expect(
         controller.getConnectionQueryData(
            "env",
            "conn",
            "SELECT sundance_name FROM public.spaces",
            "",
            undefined,
            undefined,
            undefined,
            {},
         ),
      ).rejects.toBeInstanceOf(InvalidArgumentError);
   });

   it("answers a statement Postgres cancelled for its statement timeout as a timeout (504)", async () => {
      const { controller } = buildController(
         sinon
            .stub()
            .rejects(
               Object.assign(
                  new Error("canceling statement due to statement timeout"),
                  { code: "57014" },
               ),
            ),
      );
      await expect(
         controller.getConnectionQueryData(
            "env",
            "conn",
            "SELECT pg_sleep(60)",
            "",
            undefined,
            undefined,
            undefined,
            {},
         ),
      ).rejects.toBeInstanceOf(QueryTimeoutError);
   });

   it("answers a table the statement names but Postgres lacks as not found, on this path too", async () => {
      // sqlRunFailure is the only place the sqlQuery wiring lives, and the
      // router's retry suppression depends on the 404 carrying
      // TABLE_NOT_FOUND here as on sqlSource.
      const { controller } = buildController(
         sinon
            .stub()
            .rejects(
               Object.assign(
                  new Error('relation "public.spaces" does not exist'),
                  { code: "42P01" },
               ),
            ),
      );
      await expect(
         controller.getConnectionQueryData(
            "env",
            "conn",
            "SELECT 1 FROM public.spaces",
            "",
            undefined,
            undefined,
            undefined,
            {},
         ),
      ).rejects.toBeInstanceOf(TableNotFoundError);
   });

   it("classifies the same on the streaming path Postgres actually takes in prod", async () => {
      // Postgres canStream()s, so prod goes through runSQLStream and
      // streamSqlWithBudget rethrows the driver error unwrapped. Pin that
      // the SQLSTATE survives that path, not only buffered runSQL.
      const fakeConnection = {
         canStream(): true {
            return true;
         },
         // eslint-disable-next-line require-yield
         async *runSQLStream(): AsyncIterableIterator<QueryRecord> {
            throw Object.assign(
               new Error('column "sundance_name" does not exist'),
               { code: "42703" },
            );
         },
      } as unknown as StreamingConnection;
      const fakeStore = fakeOf<ConnectionAdmin>({
         getEnvironment: sinon.stub().resolves({
            assertCanAdmitQuery: sinon.stub().returns(undefined),
            getApiConnection: unmanagedConnection,
         }),
      });
      const controller = new ConnectionController(fakeStore);
      sinon
         .stub(
            controller as unknown as {
               getMalloyConnection: (...args: unknown[]) => Promise<Connection>;
            },
            "getMalloyConnection",
         )
         .resolves(fakeConnection as unknown as Connection);
      await expect(
         controller.getConnectionQueryData(
            "env",
            "conn",
            "SELECT sundance_name FROM public.spaces",
            "",
            undefined,
            undefined,
            undefined,
            {},
         ),
      ).rejects.toBeInstanceOf(InvalidArgumentError);
   });

   it("still answers a codeless driver failure as a 502-class ConnectionError", async () => {
      const { controller } = buildController(
         sinon.stub().rejects(new Error("something the driver said")),
      );
      await expect(
         controller.getConnectionQueryData(
            "env",
            "conn",
            "SELECT 1",
            "",
            undefined,
            undefined,
            undefined,
            {},
         ),
      ).rejects.toBeInstanceOf(ConnectionError);
   });
});

describe("ConnectionController.getConnectionTemporaryTable statement rejection", () => {
   afterEach(() => sinon.restore());

   it("answers a statement Postgres rejected in CREATE TEMPORARY TABLE AS as a 400", async () => {
      // The same sqlRunFailure as sqlQuery, behind the timeout race.
      const manifestTemporaryTable = sinon.stub().rejects(
         Object.assign(new Error('column "sundance_name" does not exist'), {
            code: "42703",
         }),
      );
      const { controller } = buildTemporaryTableController(
         manifestTemporaryTable,
      );
      await expect(
         controller.getConnectionTemporaryTable(
            "env",
            "conn",
            "SELECT sundance_name FROM public.spaces",
            undefined,
            undefined,
            {},
         ),
      ).rejects.toBeInstanceOf(InvalidArgumentError);
   });
});

describe("ConnectionController on a database that cannot be reached", () => {
   // A real Malloy Postgres driver aimed at a port nothing listens on, so the
   // error is the one node-pg actually raises, carried through db_utils.
   let pg: PostgresConnection | undefined;

   afterEach(async () => {
      sinon.restore();
      await pg?.close();
      pg = undefined;
   });

   async function deadPostgres(): Promise<PostgresConnection> {
      const server = net.createServer();
      await new Promise<void>((resolve) =>
         server.listen(0, "127.0.0.1", () => resolve()),
      );
      const { port } = server.address() as net.AddressInfo;
      await new Promise((resolve) => server.close(resolve));
      pg = new PostgresConnection({
         name: "warehouse",
         host: "127.0.0.1",
         port,
         username: "nobody",
         databaseName: "nothing",
      });
      return pg;
   }

   function controllerOn(malloyConnection: Connection): ConnectionController {
      const fakeStore = fakeOf<ConnectionAdmin>({
         getEnvironment: sinon.stub().resolves({
            assertCanAdmitQuery: sinon.stub(),
            getApiConnection: unmanagedConnection,
         }),
      });
      const controller = new ConnectionController(fakeStore);
      const internals = controller as unknown as {
         getMalloyConnection: (...args: unknown[]) => Promise<Connection>;
         getApiConnectionForLookup: (...args: unknown[]) => unknown;
      };
      sinon.stub(internals, "getMalloyConnection").resolves(malloyConnection);
      sinon.stub(internals, "getApiConnectionForLookup").returns({
         name: "warehouse",
         type: "postgres",
         postgresConnection: {},
      });
      return controller;
   }

   it("answers sqlQuery with a connection failure", async () => {
      const controller = controllerOn(await deadPostgres());
      await expect(
         controller.getConnectionQueryData(
            "env",
            "warehouse",
            "SELECT 1",
            "",
            undefined,
            undefined,
            undefined,
            {},
         ),
      ).rejects.toBeInstanceOf(ConnectionFailedError);
   });

   it("answers a schema listing with a connection failure, not a 500", async () => {
      const controller = controllerOn(await deadPostgres());
      await expect(
         controller.listSchemas("env", "warehouse"),
      ).rejects.toBeInstanceOf(ConnectionFailedError);
   });

   it.each([
      [
         "a table listing",
         (c: ConnectionController) =>
            c.listTables("env", "warehouse", "public"),
      ],
      [
         "the table lookup",
         (c: ConnectionController) =>
            c.getTable("env", "warehouse", "public", "public.orders"),
      ],
      [
         "sqlSource",
         (c: ConnectionController) =>
            c.getConnectionSqlSource("env", "warehouse", "SELECT 1"),
      ],
      [
         "sqlTemporaryTable",
         (c: ConnectionController) =>
            c.getConnectionTemporaryTable(
               "env",
               "warehouse",
               "SELECT 1",
               undefined,
               undefined,
               {},
            ),
      ],
   ])("answers %s with a connection failure", async (_route, call) => {
      const controller = controllerOn(await deadPostgres());
      await expect(call(controller)).rejects.toBeInstanceOf(
         ConnectionFailedError,
      );
   });

   it("logs a table lookup on a dead database once, at warn, not again as an error", async () => {
      // Malloy's Postgres driver returns this failure as text rather than
      // throwing, so it also pins that the text is still recognized.
      const controller = controllerOn(await deadPostgres());
      const logError = sinon.stub(logger, "error");
      await expect(
         controller.getTable("env", "warehouse", "public", "public.orders"),
      ).rejects.toBeInstanceOf(ConnectionFailedError);
      expect(logError.called).toBe(false);
   });

   it("leaves a schema listing that failed for another reason as it was", async () => {
      // Only an unreachable database is reclassified. A failure the listing
      // wrapped for any other reason keeps its old status.
      const rejected = Object.assign(new Error("permission denied"), {
         code: "42501",
      });
      const controller = controllerOn({
         runSQL: sinon.stub().rejects(rejected),
      } as unknown as Connection);
      const error = await controller.listSchemas("env", "warehouse").then(
         () => undefined,
         (e: unknown) => e,
      );
      expect(error).toBeInstanceOf(Error);
      expect(error).not.toBeInstanceOf(ConnectionError);
   });
});

describe("ConnectionController on a Snowflake object the role cannot see", () => {
   // A real Malloy Snowflake driver whose every statement fails the way
   // Snowflake answers a role without USAGE on the schema: code 002003,
   // which it also sends for an object that is absent. The warehouse answered
   // and the connection is fine, so none of these is a 5xx: a 5xx counts
   // against the router's error budget, and a caller retrying the lookup
   // pages on-call.
   afterEach(() => sinon.restore());

   type Home = { database?: string; schema?: string };

   /**
    * `updatedTo`, when given, replaces the connection's config as the
    * statement fails, as a connection update does while the connection it
    * retires is still running.
    */
   function controllerOnSnowflake(
      snowflakeConnection: Home = { database: "SALES_DB" },
      updatedTo?: Home,
   ): ConnectionController {
      const apiConnection = {
         name: "warehouse",
         type: "snowflake",
         snowflakeConnection,
      };
      const snowflake = failingSnowflake(() => {
         if (updatedTo) apiConnection.snowflakeConnection = updatedTo;
         return snowflakeServerError(
            "002003",
            "02000",
            "SQL compilation error:\nSchema 'SALES_DB.FINANCE' does not exist or not authorized.",
         );
      });
      const fakeStore = fakeOf<ConnectionAdmin>({
         getEnvironment: sinon.stub().resolves({
            assertCanAdmitQuery: sinon.stub(),
            getApiConnection: () => apiConnection,
         }),
      });
      const controller = new ConnectionController(fakeStore);
      const internals = controller as unknown as {
         getMalloyConnection: (...args: unknown[]) => Promise<Connection>;
         getApiConnectionForLookup: (...args: unknown[]) => unknown;
      };
      sinon
         .stub(internals, "getMalloyConnection")
         .resolves(snowflake as unknown as Connection);
      sinon.stub(internals, "getApiConnectionForLookup").returns(apiConnection);
      return controller;
   }

   const routes: [string, (c: ConnectionController) => Promise<unknown>][] = [
      [
         "the table lookup",
         (c: ConnectionController) =>
            c.getTable(
               "env",
               "warehouse",
               "SALES_DB.FINANCE",
               "SALES_DB.FINANCE.ORDERS",
            ),
      ],
      [
         "a table listing",
         (c: ConnectionController) =>
            c.listTables("env", "warehouse", "SALES_DB.FINANCE"),
      ],
      [
         "a table's stats",
         (c: ConnectionController) =>
            c.getTableStats(
               "env",
               "warehouse",
               "SALES_DB.FINANCE",
               "SALES_DB.FINANCE.ORDERS",
            ),
      ],
      [
         "a SQL source",
         (c: ConnectionController) =>
            c.getConnectionSqlSource(
               "env",
               "warehouse",
               "SELECT * FROM SALES_DB.FINANCE.ORDERS",
            ),
      ],
      [
         "a SQL query",
         (c: ConnectionController) =>
            c.getConnectionQueryData(
               "env",
               "warehouse",
               "SELECT * FROM SALES_DB.FINANCE.ORDERS",
               "",
               undefined,
               undefined,
               undefined,
               {},
            ),
      ],
      [
         "a temporary table",
         (c: ConnectionController) =>
            c.getConnectionTemporaryTable(
               "env",
               "warehouse",
               "SELECT * FROM SALES_DB.FINANCE.ORDERS",
               undefined,
               undefined,
               {},
            ),
      ],
   ];

   it.each(routes)(
      "answers %s 404 TABLE_NOT_FOUND, not a 5xx",
      async (_label, call) => {
         const error = await call(controllerOnSnowflake()).then(
            () => undefined,
            (e: unknown) => e,
         );
         expect(error).toBeInstanceOf(TableNotFoundError);
         expect(internalErrorToHttpError(error as Error).json).toEqual({
            code: 404,
            message:
               "Schema 'SALES_DB.FINANCE' does not exist, or the connection's role is not authorized to use it.",
            reason: "TABLE_NOT_FOUND",
            retry: "none",
            scope: "all",
         });
      },
   );

   it.each(routes)(
      "answers %s with a 5xx when Snowflake names the connection's own schema",
      async (_label, call) => {
         // The schema every request on this connection reads: a revoked grant
         // or a dropped schema is an outage, which must page, not a 404. Each
         // route keeps the 5xx it answered before Snowflake was classified
         // (502, or 500 on the listing and stats routes). Configured in lower
         // case, as unquoted names often are.
         const error = await call(
            controllerOnSnowflake({ database: "sales_db", schema: "finance" }),
         ).then(
            () => undefined,
            (e: unknown) => e,
         );
         expect(error).not.toBeInstanceOf(TableNotFoundError);
         expect(
            internalErrorToHttpError(error as Error).status,
         ).toBeGreaterThanOrEqual(500);
      },
   );

   it.each(routes)(
      "answers %s with a 5xx when its own schema fails after an update moved the connection elsewhere",
      async (_label, call) => {
         // The statement ran on SALES_DB.FINANCE, so losing it is still that
         // connection's outage, whatever the config says by the time it fails.
         const error = await call(
            controllerOnSnowflake(
               { database: "SALES_DB", schema: "FINANCE" },
               { database: "OTHER_DB", schema: "OTHER" },
            ),
         ).then(
            () => undefined,
            (e: unknown) => e,
         );
         expect(error).not.toBeInstanceOf(TableNotFoundError);
         expect(
            internalErrorToHttpError(error as Error).status,
         ).toBeGreaterThanOrEqual(500);
      },
   );
});

describe("ConnectionController on SQL Snowflake could not compile (#2663)", () => {
   // A real Malloy Snowflake driver whose statement fails as Snowflake
   // answers a syntax error and an invalid identifier: SQLSTATE 42000, told
   // apart from its other compilation errors by Snowflake's own code.
   afterEach(() => sinon.restore());

   function controllerFailingWith(error: () => Error): ConnectionController {
      const apiConnection = {
         name: "warehouse",
         type: "snowflake",
         snowflakeConnection: { database: "SALES_DB" },
      };
      const fakeStore = fakeOf<ConnectionAdmin>({
         getEnvironment: sinon.stub().resolves({
            assertCanAdmitQuery: sinon.stub(),
            getApiConnection: () => apiConnection,
         }),
      });
      const controller = new ConnectionController(fakeStore);
      const internals = controller as unknown as {
         getMalloyConnection: (...args: unknown[]) => Promise<Connection>;
         getApiConnectionForLookup: (...args: unknown[]) => unknown;
      };
      sinon
         .stub(internals, "getMalloyConnection")
         .resolves(failingSnowflake(error) as unknown as Connection);
      sinon.stub(internals, "getApiConnectionForLookup").returns(apiConnection);
      return controller;
   }

   const query = (c: ConnectionController) =>
      c.getConnectionQueryData(
         "env",
         "warehouse",
         "SELECT * FORM ORDERS",
         "",
         undefined,
         undefined,
         undefined,
         {},
      );

   it.each([
      [
         "001003",
         "SQL compilation error:\nsyntax error line 1 at position 9 unexpected 'FORM'.",
      ],
      [
         "000904",
         "SQL compilation error: error line 1 at position 7\ninvalid identifier 'SCHEMAID'",
      ],
   ])("answers %s as a 400 with Snowflake's message", async (code, message) => {
      const error = await query(
         controllerFailingWith(() =>
            snowflakeServerError(code, "42000", message),
         ),
      ).then(
         () => undefined,
         (e: unknown) => e,
      );
      expect(internalErrorToHttpError(error as Error)).toEqual({
         status: 400,
         json: { code: 400, message, retry: "none", scope: "all" },
      });
   });

   it("keeps another 42000 the connection's 502", async () => {
      const error = await query(
         controllerFailingWith(() =>
            snowflakeServerError(
               "090105",
               "42000",
               "Cannot perform SELECT. This session does not have a current database.",
            ),
         ),
      ).then(
         () => undefined,
         (e: unknown) => e,
      );
      expect(internalErrorToHttpError(error as Error).status).toBe(502);
   });
});

/**
 * The per-package "duckdb" lookup. A router that cached which worker serves a
 * package version re-resolves on a 404 and retries; a 400 sends it back to the
 * same worker. So a package this server does not hold must be a 404, while a
 * lookup that names no package in a multi-package environment stays a 400.
 */
describe("ConnectionController per-package duckdb lookup", () => {
   afterEach(() => sinon.restore());

   function buildDuckdbController(packageNames: string[]): {
      controller: ConnectionController;
      envLookup: sinon.SinonStub;
   } {
      const envLookup = sinon.stub().rejects(new Error("env lookup reached"));
      const fakeStore = fakeOf<ConnectionAdmin>({
         getEnvironment: sinon.stub().resolves({
            listPackages: sinon
               .stub()
               .resolves(packageNames.map((name) => ({ name }))),
            getMalloyConnection: envLookup,
         }),
      });
      return { controller: new ConnectionController(fakeStore), envLookup };
   }

   const sqlSource = (controller: ConnectionController, packageName?: string) =>
      controller.getConnectionSqlSource(
         "env",
         "duckdb",
         "SELECT 1",
         packageName,
      );

   it("answers 404 for a package the environment does not hold", async () => {
      const { controller } = buildDuckdbController(["pkg@1.0.13"]);
      const error = await sqlSource(controller, "pkg@1.0.12").catch((e) => e);
      expect(error).toBeInstanceOf(PackageNotFoundError);
      expect(error.message).toBe(
         'Package "pkg@1.0.12" not found in environment "env"',
      );
      expect(internalErrorToHttpError(error, { log: false }).status).toBe(404);
   });

   it("answers 404 when the environment holds no packages at all", async () => {
      // The worker unloaded its only package. This used to fall through to the
      // environment-level lookup, which has no "duckdb" connection.
      const { controller, envLookup } = buildDuckdbController([]);
      const error = await sqlSource(controller, "pkg@1.0.12").catch((e) => e);
      expect(error).toBeInstanceOf(PackageNotFoundError);
      expect(error.message).toBe(
         'Package "pkg@1.0.12" not found in environment "env"',
      );
      expect(envLookup.called).toBe(false);
   });

   it("keeps an unnamed lookup across several packages a 400", async () => {
      const { controller } = buildDuckdbController(["a", "b"]);
      const error = await sqlSource(controller).catch((e) => e);
      expect(error).toBeInstanceOf(BadRequestError);
      expect(error.message).toMatch(/^Ambiguous "duckdb" connection lookup/);
   });
});

describe("ConnectionController connection lookup failures", () => {
   afterEach(() => sinon.restore());

   function controllerWhoseLookupRejects(error: unknown): ConnectionController {
      const fakeStore = fakeOf<ConnectionAdmin>({
         getEnvironment: sinon.stub().resolves({
            assertCanAdmitQuery: sinon.stub(),
            getApiConnection: unmanagedConnection,
            getMalloyConnection: sinon.stub().rejects(error),
         }),
      });
      return new ConnectionController(fakeStore);
   }

   it("answers a lookup that could not reach the database as a connection failure", async () => {
      // A Postgres connection behind an SSH tunnel opens the tunnel on first
      // lookup, before any route's own catch.
      const refused = Object.assign(new Error("connect ECONNREFUSED"), {
         code: "ECONNREFUSED",
      });
      const controller = controllerWhoseLookupRejects(refused);
      const error = await controller
         .getConnectionSqlSource("env", "warehouse", "SELECT 1")
         .catch((e) => e);
      expect(error).toBeInstanceOf(ConnectionFailedError);
      expect(internalErrorToHttpError(error, { log: false })).toMatchObject({
         status: 502,
         json: { reason: "CONNECTION_FAILED" },
      });
   });

   it("answers a connection name the environment does not have as 404, as the listing routes do", async () => {
      const controller = controllerWhoseLookupRejects(
         new UnconfiguredConnectionError("warehuose"),
      );
      const error = await controller
         .getConnectionQueryData(
            "env",
            "warehuose",
            "SELECT 1",
            "",
            undefined,
            undefined,
            undefined,
            {},
         )
         .catch((e) => e);
      expect(error).toBeInstanceOf(ConnectionNotFoundError);
      expect(internalErrorToHttpError(error, { log: false })).toEqual({
         status: 404,
         json: {
            code: 404,
            message: "Connection warehuose not found",
            retry: "other_replica",
            scope: "copy",
         },
      });
   });
});

describe("lookupFailureDriverMessage", () => {
   it("takes the driver message from Postgres's and Databricks's shape", () => {
      expect(
         lookupFailureDriverMessage(
            "Error fetching schema for public.t: connect ECONNREFUSED 10.0.0.5:5432",
            "public.t",
         ),
      ).toBe("connect ECONNREFUSED 10.0.0.5:5432");
   });

   it("takes it from the SQL Server connector's shape, without the error number", () => {
      // 0 is the connector's number for a failure before the server answered.
      expect(
         lookupFailureDriverMessage(
            "Error fetching schema for table dbo.t: 0: Failed to connect to 127.0.0.1:1 - Could not connect (sequence)",
            "dbo.t",
         ),
      ).toBe("Failed to connect to 127.0.0.1:1 - Could not connect (sequence)");
      expect(
         lookupFailureDriverMessage(
            "Error fetching schema for table dbo.t: 229: The SELECT permission was denied",
            "dbo.t",
         ),
      ).toBe("The SELECT permission was denied");
   });

   it("is undefined for any other text", () => {
      expect(
         lookupFailureDriverMessage("Invalid table path x: bad", "x"),
      ).toBeUndefined();
   });
});

/**
 * A DuckLake connection's table path as the remote connection sends it: the
 * path's first segment as the schema. A bare `lake.table('orders')` must read
 * the catalog's default schema, not a schema named `orders`.
 */
describe("ConnectionController getTable DuckLake paths", () => {
   afterEach(() => sinon.restore());

   async function describedPath(
      schemaName: string,
      tablePath: string,
   ): Promise<string> {
      const fetchTableSchema = sinon.stub().resolves({
         type: "table",
         name: "orders",
         dialect: "duckdb",
         tablePath,
         connection: "lake",
         fields: [],
      });
      const fakeConnection = { fetchTableSchema } as unknown as Connection;
      const fakeEnv = {
         getApiConnection: sinon
            .stub()
            .returns({ name: "lake", type: "ducklake" }),
      };
      const fakeStore = fakeOf<ConnectionAdmin>({
         getEnvironment: sinon.stub().resolves(fakeEnv),
      });
      const controller = new ConnectionController(fakeStore);
      sinon
         .stub(
            controller as unknown as {
               getMalloyConnection: (...args: unknown[]) => Promise<Connection>;
            },
            "getMalloyConnection",
         )
         .resolves(fakeConnection);
      await controller.getTable("env", "lake", schemaName, tablePath);
      return fetchTableSchema.firstCall.args[1] as string;
   }

   it("reads a bare name the remote connection sends from the default schema", async () => {
      expect(await describedPath("orders", "orders")).toBe('"lake"."orders"');
   });

   it("reads a bare name under a schema the route names", async () => {
      expect(await describedPath("main", "orders")).toBe(
         '"lake"."main"."orders"',
      );
   });

   it("prefixes a schema-qualified path with the catalog", async () => {
      expect(await describedPath("main", "main.orders")).toBe(
         '"lake"."main"."orders"',
      );
   });

   it("leaves a path already naming the catalog as it is", async () => {
      expect(await describedPath("lake", "lake.main.orders")).toBe(
         '"lake"."main"."orders"',
      );
   });

   it("prefixes a schema whose name only begins with the catalog's", async () => {
      expect(await describedPath("lakehouse", "lakehouse.orders")).toBe(
         '"lake"."lakehouse"."orders"',
      );
   });
});

describe("raw SQL on a managed database", () => {
   afterEach(() => sinon.restore());

   function controllerOn(apiConnection: Record<string, unknown> | Error) {
      const runSQL = sinon.stub().resolves({ rows: [{ n: 1 }], totalRows: 1 });
      const manifestTemporaryTable = sinon.stub().resolves("tmp_1");
      const fetchSelectSchema = sinon.stub().resolves({ fields: [] });
      const fakeStore = fakeOf<ConnectionAdmin>({
         getEnvironment: sinon.stub().resolves({
            assertCanAdmitQuery: sinon.stub(),
            getApiConnection: unmanagedConnection,
         }),
      });
      const controller = new ConnectionController(fakeStore);
      const internals = controller as unknown as {
         getMalloyConnection: (...args: unknown[]) => Promise<Connection>;
         getApiConnectionForLookup: (...args: unknown[]) => unknown;
      };
      sinon.stub(internals, "getMalloyConnection").resolves({
         runSQL,
         manifestTemporaryTable,
         fetchSelectSchema,
      } as unknown as Connection);
      const lookup = sinon.stub(internals, "getApiConnectionForLookup");
      if (apiConnection instanceof Error) lookup.throws(apiConnection);
      else lookup.returns(apiConnection);
      return { controller, runSQL, manifestTemporaryTable, fetchSelectSchema };
   }

   const managed = { name: "sales", type: "ducklake", managed: true };

   it("runs a single SELECT", async () => {
      const { controller, runSQL } = controllerOn(managed);
      const result = await controller.getConnectionQueryData(
         "env",
         "sales",
         "SELECT * FROM sales.main.orders",
         "",
         undefined,
         undefined,
         undefined,
         {},
      );
      expect(runSQL.calledOnce).toBe(true);
      expect(JSON.parse(result.data!)).toEqual({
         rows: [{ n: 1 }],
         totalRows: 1,
      });
   });

   it.each([
      [
         "a statement that is not a SELECT",
         "CREATE SECRET s (TYPE s3, PROVIDER config)",
      ],
      ["a SELECT followed by another statement", "SELECT 1; SET threads = 1"],
   ])(
      "refuses %s with a 400, before the connection runs anything",
      async (_label, sql) => {
         const { controller, runSQL } = controllerOn(managed);
         const refused = controller.getConnectionQueryData(
            "env",
            "sales",
            sql,
            "",
            undefined,
            undefined,
            undefined,
            {},
         );
         await expect(refused).rejects.toBeInstanceOf(BadRequestError);
         expect(runSQL.called).toBe(false);
      },
   );

   // A managed connection reads only its catalog's `main` schema: what the
   // catalog's metadata answers about another schema (a destination's stored
   // tables) is refused before anything runs (managed_catalog_scope.ts).
   it.each([
      ["another schema's row count", "SELECT count(*) FROM materialized.t"],
      ["another schema, qualified", "SELECT * FROM sales.materialized.t"],
      ["a DESCRIBE", "DESCRIBE materialized.t"],
      ["a catalog listing", "SELECT * FROM duckdb_columns()"],
      ["information_schema", "SELECT * FROM information_schema.tables"],
   ])(
      "refuses %s with a 400 on the query and schema routes, before the connection runs it",
      async (_label, sql) => {
         const { controller, runSQL, fetchSelectSchema } =
            controllerOn(managed);
         const refused = controller.getConnectionQueryData(
            "env",
            "sales",
            sql,
            "",
            undefined,
            undefined,
            undefined,
            {},
         );
         await expect(refused).rejects.toBeInstanceOf(BadRequestError);
         await expect(refused).rejects.toThrow(
            "reads only its own catalog's tables",
         );
         expect(runSQL.called).toBe(false);
         const schema = controller.getConnectionSqlSource("env", "sales", sql);
         await expect(schema).rejects.toBeInstanceOf(BadRequestError);
         expect(fetchSelectSchema.called).toBe(false);
      },
   );

   describe("whose readableSchemas lists stripe", () => {
      const readable = {
         ...managed,
         ducklakeConnection: { readableSchemas: ["stripe"] },
      };

      it.each([
         ["bare-qualified", "SELECT count(*) FROM stripe.charges"],
         ["alias-qualified", "SELECT * FROM sales.stripe.charges"],
      ])(
         "runs a listed schema's read, %s, on the query and schema routes",
         async (_label, sql) => {
            const { controller, runSQL, fetchSelectSchema } =
               controllerOn(readable);
            await controller.getConnectionQueryData(
               "env",
               "sales",
               sql,
               "",
               undefined,
               undefined,
               undefined,
               {},
            );
            expect(runSQL.calledOnce).toBe(true);
            await controller.getConnectionSqlSource("env", "sales", sql);
            expect(fetchSelectSchema.calledOnce).toBe(true);
         },
      );

      it.each([
         ["an unlisted schema", "SELECT count(*) FROM materialized.t"],
         [
            "a catalog view in the listed schema",
            "SELECT * FROM stripe.duckdb_tables",
         ],
         ["a DESCRIBE of the listed schema", "DESCRIBE stripe.charges"],
      ])("still refuses %s with a 400", async (_label, sql) => {
         const { controller, runSQL } = controllerOn(readable);
         const refused = controller.getConnectionQueryData(
            "env",
            "sales",
            sql,
            "",
            undefined,
            undefined,
            undefined,
            {},
         );
         await expect(refused).rejects.toThrow(
            "reads only its own catalog's tables",
         );
         expect(runSQL.called).toBe(false);
      });

      it("refuses the listed schema on a managed connection that does not list it", async () => {
         const { controller, runSQL } = controllerOn(managed);
         await expect(
            controller.getConnectionQueryData(
               "env",
               "sales",
               "SELECT count(*) FROM stripe.charges",
               "",
               undefined,
               undefined,
               undefined,
               {},
            ),
         ).rejects.toBeInstanceOf(BadRequestError);
         expect(runSQL.called).toBe(false);
      });
   });

   it("still runs another schema's read on a DuckDB connection that is not managed", async () => {
      const { controller, runSQL } = controllerOn({
         name: "sales",
         type: "duckdb",
      });
      await controller.getConnectionQueryData(
         "env",
         "sales",
         "SELECT count(*) FROM materialized.t",
         "",
         undefined,
         undefined,
         undefined,
         {},
      );
      expect(runSQL.calledOnce).toBe(true);
   });

   it("refuses a temporary table, which is a CREATE", async () => {
      const { controller, manifestTemporaryTable } = controllerOn(managed);
      const refused = controller.getConnectionTemporaryTable(
         "env",
         "sales",
         "SELECT 1",
         undefined,
         undefined,
         {},
      );
      await expect(refused).rejects.toBeInstanceOf(BadRequestError);
      await expect(refused).rejects.toThrow("cannot create a temporary table");
      expect(manifestTemporaryTable.called).toBe(false);
   });

   // A DuckDB-backed connection, managed or not, is held to one SELECT too
   // (duckdb_lockdown.ts); any other connection runs a script as before.
   it("leaves a connection that is neither managed nor DuckDB-backed as it was: a script runs", async () => {
      const { controller, runSQL } = controllerOn({
         name: "lake",
         type: "postgres",
      });
      await controller.getConnectionQueryData(
         "env",
         "lake",
         "SELECT 1; SELECT 2",
         "",
         undefined,
         undefined,
         undefined,
         {},
      );
      expect(runSQL.calledOnce).toBe(true);
   });

   it("reads a single SELECT's schema", async () => {
      const { controller, fetchSelectSchema } = controllerOn(managed);
      await controller.getConnectionSqlSource(
         "env",
         "sales",
         "SELECT * FROM sales.main.orders",
      );
      expect(fetchSelectSchema.calledOnce).toBe(true);
   });

   it("refuses a schema read of anything else, before the connection runs it", async () => {
      const { controller, fetchSelectSchema } = controllerOn(managed);
      const refused = controller.getConnectionSqlSource(
         "env",
         "sales",
         "SELECT 1; SET threads = 1",
      );
      await expect(refused).rejects.toBeInstanceOf(BadRequestError);
      expect(fetchSelectSchema.called).toBe(false);
   });

   it("fails closed when the connection lookup fails for a reason other than not found", async () => {
      const { controller, runSQL } = controllerOn(
         new Error("config unreadable"),
      );
      const refused = controller.getConnectionQueryData(
         "env",
         "sales",
         "SELECT 1; SET threads = 1",
         "",
         undefined,
         undefined,
         undefined,
         {},
      );
      await expect(refused).rejects.toThrow("config unreadable");
      expect(runSQL.called).toBe(false);
   });
});

describe("ConnectionController: raw SQL on a locked-down DuckDB connection is one SELECT", () => {
   afterEach(() => sinon.restore());

   /** A controller whose environment answers `type` for every connection name. */
   function lockedController(type: string) {
      const runSQL = sinon.stub().resolves({ rows: [{ a: 1 }], totalRows: 1 });
      const { controller } = buildController(runSQL);
      const fakeEnv = {
         assertCanAdmitQuery: sinon.stub().returns(undefined),
         getApiConnection: () => ({ name: "lake", type }),
      };
      (
         controller as unknown as {
            environmentStore: { getEnvironment: sinon.SinonStub };
         }
      ).environmentStore = {
         getEnvironment: sinon.stub().resolves(fakeEnv),
      } as never;
      return { controller, runSQL };
   }

   const query = (
      controller: ConnectionController,
      connection: string,
      sql: string,
   ) =>
      controller.getConnectionQueryData(
         "env",
         connection,
         sql,
         "",
         undefined,
         undefined,
         undefined,
         {},
      );

   for (const [label, type, name] of [
      ["the package sandbox", "duckdb", "duckdb"],
      ["an environment duckdb connection", "duckdb", "lake"],
      ["a ducklake connection", "ducklake", "lake"],
      ["a motherduck connection", "motherduck", "lake"],
   ] as const) {
      it(`refuses anything but one SELECT on ${label}, before it runs`, async () => {
         const { controller, runSQL } = lockedController(type);
         for (const sql of [
            "COPY (SELECT 1) TO 'x.csv'",
            "CREATE TABLE t AS SELECT 1",
            "SELECT 1; SELECT 2",
            "INSERT INTO t VALUES (1)",
            "SELECT 1 FROM",
         ]) {
            await expect(query(controller, name, sql)).rejects.toThrow(
               "locked-down DuckDB connection: raw SQL on it runs only as a single SELECT",
            );
            await expect(
               controller.getConnectionSqlSource("env", name, sql),
            ).rejects.toThrow("runs only as a single SELECT");
         }
         expect(runSQL.called).toBe(false);
      });

      it(`runs one SELECT, CTEs included, on ${label}`, async () => {
         const { controller, runSQL } = lockedController(type);
         await query(
            controller,
            name,
            "WITH x AS (SELECT 1 AS a) SELECT a FROM x",
         );
         await query(controller, name, "FROM (SELECT 1 AS a)");
         expect(runSQL.callCount).toBe(2);
      });
   }

   it("leaves a non-DuckDB connection's raw SQL alone", async () => {
      const { controller, runSQL } = lockedController("postgres");
      await query(controller, "lake", "SELECT 1; SELECT 2");
      expect(runSQL.calledOnce).toBe(true);
   });
});

describe("ConnectionController: the DuckDB connector's statement separator cannot smuggle a second statement", () => {
   afterEach(() => sinon.restore());

   // @malloydata/db-duckdb splits raw SQL on its statement separator and runs
   // every part, while DuckDB's parser reads the separator as a comment. The
   // gate judges the text as the connector runs it.
   function controllerOn(apiConnection: Record<string, unknown>) {
      const runSQL = sinon.stub().resolves({ rows: [{ n: 1 }], totalRows: 1 });
      const manifestTemporaryTable = sinon.stub().resolves("tmp_1");
      const fetchSelectSchema = sinon.stub().resolves({ fields: [] });
      const fakeStore = fakeOf<ConnectionAdmin>({
         getEnvironment: sinon.stub().resolves({
            assertCanAdmitQuery: sinon.stub(),
            getApiConnection: () => apiConnection,
         }),
      });
      const controller = new ConnectionController(fakeStore);
      sinon
         .stub(
            controller as unknown as {
               getMalloyConnection: (...args: unknown[]) => Promise<Connection>;
            },
            "getMalloyConnection",
         )
         .resolves({
            runSQL,
            manifestTemporaryTable,
            fetchSelectSchema,
         } as unknown as Connection);
      return { controller, runSQL, manifestTemporaryTable, fetchSelectSchema };
   }

   const query = (
      controller: ConnectionController,
      name: string,
      sql: string,
   ) =>
      controller.getConnectionQueryData(
         "env",
         name,
         sql,
         "",
         undefined,
         undefined,
         undefined,
         {},
      );

   const smuggled = [
      "SELECT 1 AS one -- hack: split on this SET memory_limit='256MB'",
      "SELECT 1 AS one -- hack: split on this\nSET memory_limit='256MB'",
      "SELECT '-- hack: split on this' AS s",
      "SELECT 1 /* -- hack: split on this */",
   ];

   for (const [label, apiConnection, name] of [
      [
         "a managed database",
         { name: "sales", type: "ducklake", managed: true },
         "sales",
      ],
      [
         "a locked-down DuckDB connection",
         { name: "lake", type: "duckdb" },
         "lake",
      ],
      ["the package sandbox", { name: "duckdb", type: "duckdb" }, "duckdb"],
   ] as const) {
      it(`refuses SQL that spells the separator on ${label} with a 400, before anything runs`, async () => {
         const {
            controller,
            runSQL,
            manifestTemporaryTable,
            fetchSelectSchema,
         } = controllerOn(apiConnection);
         for (const sql of smuggled) {
            const refused = query(controller, name, sql);
            await expect(refused).rejects.toBeInstanceOf(BadRequestError);
            await expect(refused).rejects.toThrow("statement separator");
            await expect(
               controller.getConnectionSqlSource("env", name, sql),
            ).rejects.toBeInstanceOf(BadRequestError);
            await expect(
               controller.getConnectionTemporaryTable(
                  "env",
                  name,
                  sql,
                  undefined,
                  undefined,
                  {},
               ),
            ).rejects.toBeInstanceOf(BadRequestError);
         }
         expect(runSQL.called).toBe(false);
         expect(fetchSelectSchema.called).toBe(false);
         expect(manifestTemporaryTable.called).toBe(false);
      });

      it(`still runs a plain SELECT on ${label}, and still refuses a semicolon script`, async () => {
         const { controller, runSQL } = controllerOn(apiConnection);
         await query(controller, name, "SELECT 1 AS one");
         expect(runSQL.calledOnce).toBe(true);
         await expect(
            query(controller, name, "SELECT 1; SET memory_limit='256MB'"),
         ).rejects.toBeInstanceOf(BadRequestError);
         expect(runSQL.calledOnce).toBe(true);
      });
   }
});

describe("ConnectionController.getConnectionQueryData statement usage", () => {
   afterEach(() => {
      sinon.restore();
   });

   /** A managed DuckLake connection (a catalog an orchestrator provisions). */
   const managedConnection = () => ({
      name: "sales",
      type: "ducklake",
      managed: true,
      ducklakeConnection: { catalog: { metadataSchema: "db_1a2b" } },
   });

   function controllerOver(
      connection: Connection,
      apiConnection: () => object,
   ): ConnectionController {
      const fakeStore = fakeOf<ConnectionAdmin>({
         getEnvironment: sinon.stub().resolves({
            assertCanAdmitQuery: sinon.stub().returns(undefined),
            getApiConnection: apiConnection,
         }),
      });
      const controller = new ConnectionController(fakeStore);
      sinon
         .stub(
            controller as unknown as {
               getMalloyConnection: (...args: unknown[]) => Promise<Connection>;
            },
            "getMalloyConnection",
         )
         .resolves(connection);
      return controller;
   }

   /** The usage records logged while `run` ran. */
   async function usageRecords(
      run: () => Promise<unknown>,
   ): Promise<{ records: Record<string, unknown>[]; outcome: unknown }> {
      const info = sinon.stub(logger, "info");
      const outcome = await run().catch((e: unknown) => e);
      const records = info
         .getCalls()
         .map((c) => c.args as unknown as [unknown, Record<string, unknown>])
         .filter(([message]) => message === "statement_usage")
         .map(([, record]) => record);
      return { records, outcome };
   }

   const query = (controller: ConnectionController, sql: string) => () =>
      controller.getConnectionQueryData(
         "acme___prod",
         "sales",
         sql,
         "",
         undefined,
         undefined,
         undefined,
         {},
      );

   const buffered = (runSQL: sinon.SinonStub) =>
      ({ runSQL }) as unknown as Connection;

   it("records one sql statement, with its rows and catalog, on a managed connection", async () => {
      const runSQL = sinon
         .stub()
         .resolves({ rows: [{ a: 1 }, { a: 2 }], totalRows: 2 });
      const controller = controllerOver(buffered(runSQL), managedConnection);

      const { records, outcome } = await usageRecords(
         query(controller, "SELECT a FROM t"),
      );

      expect(outcome).not.toBeInstanceOf(Error);
      expect(runSQL.calledOnce).toBe(true);
      expect(records).toHaveLength(1);
      expect(records[0]).toMatchObject({
         event: "statement_usage",
         environment: "acme___prod",
         connection: "sales",
         catalog: "db_1a2b",
         surface: "sql",
         rows: 2,
         status: "ok",
      });
      // The bytes of the response body the route answers with, exactly.
      const { data } = outcome as { data: string };
      expect(records[0].bytes_out).toBe(Buffer.byteLength(data, "utf8"));
   });

   it("records a statement whose result the row cap refuses, once, without bytes_out", async () => {
      // More rows than the cap: the route answers 413 after the statement ran,
      // so no response is serialized, and the statement still has its record.
      const runSQL = sinon.stub().resolves({
         rows: Array.from({ length: 5 }, (_, a) => ({ a })),
         totalRows: 5,
      });
      const controller = controllerOver(buffered(runSQL), managedConnection);
      setEnv({ PUBLISHER_MAX_QUERY_ROWS: "3" });

      const { records, outcome } = await usageRecords(
         query(controller, "SELECT a FROM t"),
      );

      expect(outcome).toBeInstanceOf(Error);
      expect(records).toHaveLength(1);
      expect(records[0]).toMatchObject({
         surface: "sql",
         rows: 5,
         status: "ok",
      });
      expect(records[0]).not.toHaveProperty("bytes_out");
   });

   it("records a streamed statement the same way", async () => {
      const streaming = {
         canStream(): true {
            return true;
         },
         async *runSQLStream(): AsyncIterableIterator<QueryRecord> {
            yield { a: 1 };
            yield { a: 2 };
            yield { a: 3 };
         },
      } as unknown as Connection;
      const controller = controllerOver(streaming, managedConnection);

      const { records, outcome } = await usageRecords(
         query(controller, "SELECT a FROM t"),
      );

      expect(outcome).not.toBeInstanceOf(Error);
      expect(records).toHaveLength(1);
      expect(records[0]).toMatchObject({
         surface: "sql",
         rows: 3,
         status: "ok",
      });
      const { data } = outcome as { data: string };
      expect(records[0].bytes_out).toBe(Buffer.byteLength(data, "utf8"));
   });

   it("records nothing on a connection that is not managed", async () => {
      const runSQL = sinon.stub().resolves({ rows: [{ a: 1 }], totalRows: 1 });
      const controller = controllerOver(buffered(runSQL), unmanagedConnection);

      const { records } = await usageRecords(
         query(controller, "SELECT a FROM t"),
      );

      expect(runSQL.calledOnce).toBe(true);
      expect(records).toEqual([]);
   });

   // Metering is keyed on `managed`, not on running as a single SELECT: a
   // customer's own DuckLake connection runs raw SQL the same way and is not
   // metered. A change that keys it on the connection type would record this.
   it("records nothing on a customer's own DuckLake connection, not marked managed", async () => {
      const runSQL = sinon.stub().resolves({ rows: [{ a: 1 }], totalRows: 1 });
      const ownDuckLake = () => ({
         name: "lake",
         type: "ducklake",
         ducklakeConnection: { catalog: { metadataSchema: "their_catalog" } },
      });
      const controller = controllerOver(buffered(runSQL), ownDuckLake);

      const { records } = await usageRecords(
         query(controller, "SELECT a FROM t"),
      );

      expect(runSQL.calledOnce).toBe(true);
      expect(records).toEqual([]);
   });

   it("records nothing for a statement refused before it runs", async () => {
      const runSQL = sinon.stub().resolves({ rows: [], totalRows: 0 });
      const controller = controllerOver(buffered(runSQL), managedConnection);

      const { records, outcome } = await usageRecords(
         query(controller, "CREATE TABLE t AS SELECT 1"),
      );

      expect(outcome).toBeInstanceOf(BadRequestError);
      expect(runSQL.called).toBe(false);
      expect(records).toEqual([]);
   });

   it("records a statement that fails, once, as an error", async () => {
      const runSQL = sinon.stub().rejects(new Error("catalog unreachable"));
      const controller = controllerOver(buffered(runSQL), managedConnection);

      const { records, outcome } = await usageRecords(
         query(controller, "SELECT a FROM t"),
      );

      expect(outcome).toBeInstanceOf(Error);
      expect(records).toHaveLength(1);
      expect(records[0]).toMatchObject({ surface: "sql", status: "error" });
      expect(records[0].rows).toBeUndefined();
   });
});

/**
 * F-16: a Snowflake integer past 2^53 reaches raw SQL as a BigInt (every
 * Snowflake connection reads integers exactly), so the answer must serialize
 * it, on the buffered and the streamed path, and in the byte count too.
 */
describe("ConnectionController.getConnectionQueryData Snowflake big integers", () => {
   afterEach(() => sinon.restore());

   const BIG = "4530000000000225187";

   function snowflakeController(streaming: boolean): ConnectionController {
      const connection = fakeSnowflake(() => [
         { ID: driverValue("fixed", BIG), N: driverValue("fixed", "5") },
      ]);
      if (!streaming) {
         sinon.stub(connection, "canStream").returns(false as never);
      }
      const fakeStore = fakeOf<ConnectionAdmin>({
         getEnvironment: sinon.stub().resolves({
            assertCanAdmitQuery: sinon.stub().returns(undefined),
            getApiConnection: () => ({ name: "sf", type: "snowflake" }),
         }),
      });
      const controller = new ConnectionController(fakeStore);
      sinon
         .stub(
            controller as unknown as {
               getMalloyConnection: (...args: unknown[]) => Promise<Connection>;
            },
            "getMalloyConnection",
         )
         .resolves(connection as unknown as Connection);
      return controller;
   }

   for (const [label, streaming] of [
      ["buffered", false],
      ["streamed", true],
   ] as const) {
      it(`answers every digit as a JSON string (${label})`, async () => {
         // A byte cap, so the streamed path counts each row's bytes.
         setEnv({ PUBLISHER_MAX_RESPONSE_BYTES: "1000000" });
         const result = await snowflakeController(
            streaming,
         ).getConnectionQueryData(
            "env",
            "sf",
            "SELECT id, n FROM t",
            "",
            undefined,
            undefined,
            undefined,
            {},
         );
         expect(result.data).toContain(`"ID":"${BIG}"`);
         const parsed = JSON.parse(result.data ?? "") as {
            rows: Record<string, unknown>[];
         };
         expect(parsed.rows).toEqual([{ ID: BIG, N: 5 }]);
      });
   }
});
