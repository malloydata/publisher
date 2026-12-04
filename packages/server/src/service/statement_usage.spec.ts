// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { randomUUID } from "node:crypto";
import * as path from "node:path";
import { DuckDBConnection } from "@malloydata/db-duckdb";
import { Runtime } from "@malloydata/malloy";
import {
   afterAll,
   afterEach,
   beforeAll,
   describe,
   expect,
   it,
   spyOn,
} from "bun:test";
import { hostname, tmpdir } from "node:os";
import { logger } from "../logger";
import { installSettings } from "../test_helpers/settings_env";
import { prepareAndRun } from "./query_execution";
import {
   destinationOfAlias,
   servedCopyAlias,
   servedCopyConfig,
} from "./materialization/serve/served_copy_config";
import {
   registerDestinationGeneration,
   servedCopyMeteredSource,
} from "./served_copy_metering";
import { toMalloyConfig } from "./model_runtime";
import { buildQueryMetadataInput } from "./query_metadata";
import {
   emitStatementUsage,
   meterStatement,
   responseBytes,
   usageCatalog,
   withStatementUsage,
} from "./statement_usage";

/**
 * A DuckDB of its own: an in-memory instance is shared by name and options
 * across a test run, so a fixed one would meet another spec's tables.
 */
function ownDuckDB(name: string): DuckDBConnection {
   return new DuckDBConnection({
      name,
      databasePath: ":memory:",
      workingDirectory: ".",
      tempDirectory: path.join(tmpdir(), `metering-duckdb-${randomUUID()}`),
   });
}

const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/;

function captureUsage() {
   const spy = spyOn(logger, "info");
   const records = () =>
      (spy.mock.calls as unknown as [unknown, Record<string, unknown>][])
         .filter((c) => c[0] === "statement_usage")
         .map((c) => c[1]);
   return { spy, records };
}

describe("statement usage records", () => {
   let restore: (() => void) | undefined;
   afterEach(() => restore?.());

   it("emits the stable shape a collector maps", () => {
      const settings = installSettings({
         env: { PUBLISHER_DUCKDB_THREADS: "3" },
      });
      const { spy, records } = captureUsage();
      restore = () => {
         spy.mockRestore();
         settings.restore();
      };
      emitStatementUsage({
         environment: "acme___prod",
         connection: "sales",
         catalog: "sales_catalog",
         surface: "serve",
         package: "orders",
         durationMs: 12.6,
         rows: 3,
         status: "ok",
      });
      // The key names are the contract: a collector reads them by name.
      expect(records()).toEqual([
         {
            event: "statement_usage",
            statement_id: expect.stringMatching(UUID),
            environment: "acme___prod",
            connection: "sales",
            catalog: "sales_catalog",
            surface: "serve",
            package: "orders",
            duration_ms: 13,
            rows: 3,
            status: "ok",
            threads: 3,
            worker: hostname(),
         },
      ]);
   });

   it("leaves out what a statement does not have", () => {
      const settings = installSettings({
         env: { PUBLISHER_DUCKDB_THREADS: "off" },
      });
      const { spy, records } = captureUsage();
      restore = () => {
         spy.mockRestore();
         settings.restore();
      };
      emitStatementUsage({
         environment: "",
         connection: "warehouse",
         surface: "sql",
         durationMs: 1,
         status: "error",
      });
      expect(Object.keys(records()[0]).sort()).toEqual([
         "connection",
         "duration_ms",
         "environment",
         "event",
         "statement_id",
         "status",
         "surface",
         "worker",
      ]);
   });

   it("leaves threads out when the thread cap cannot be installed, whatever the setting says", () => {
      const settings = installSettings({
         env: { PUBLISHER_DUCKDB_THREADS: "3" },
      });
      // What a db-duckdb release that reshaped its internals looks like:
      // duckdb_instance_sharing.ts then skips the cap, and an instance opens
      // one thread per core.
      const proto = DuckDBConnection.prototype as unknown as Record<
         string,
         unknown
      >;
      const setupOnce = proto["setupOnce"];
      const { spy, records } = captureUsage();
      restore = () => {
         proto["setupOnce"] = setupOnce;
         spy.mockRestore();
         settings.restore();
      };
      const usage = {
         environment: "acme___prod",
         connection: "sales",
         surface: "serve" as const,
         durationMs: 1,
         status: "ok" as const,
      };

      emitStatementUsage(usage);
      proto["setupOnce"] = undefined;
      emitStatementUsage(usage);

      expect(records()[0].threads).toBe(3);
      expect(records()[1]).not.toHaveProperty("threads");
   });

   it("reports a storage destination's own thread count for a statement on it", () => {
      const settings = installSettings({
         env: { PUBLISHER_DUCKDB_THREADS: "3" },
      });
      const { spy, records } = captureUsage();
      restore = () => {
         spy.mockRestore();
         settings.restore();
      };
      const timing = { gateWaitMs: 0, execMs: 1, nativePool: 16 };
      const usage = {
         environment: "acme___prod",
         connection: "credible",
         surface: "serve" as const,
         durationMs: 1,
         status: "ok" as const,
      };

      emitStatementUsage({ ...usage, timing: { ...timing, threads: 16 } });
      emitStatementUsage({ ...usage, timing });

      expect(records()[0].threads).toBe(16);
      expect(records()[1].threads).toBe(3);
   });

   it("gives every record a statement_id of its own", () => {
      const { spy, records } = captureUsage();
      restore = () => spy.mockRestore();
      const usage = {
         environment: "e",
         connection: "c",
         surface: "serve",
         durationMs: 1,
         status: "ok",
      } as const;
      emitStatementUsage(usage);
      emitStatementUsage(usage);
      const ids = records().map((r) => r.statement_id);
      expect(ids).toHaveLength(2);
      expect(ids[0]).not.toBe(ids[1]);
   });

   it("records a failure and rethrows it unchanged", async () => {
      const { spy, records } = captureUsage();
      restore = () => spy.mockRestore();
      const boom = new Error("boom");
      await expect(
         withStatementUsage(
            { environment: "e", connection: "c", surface: "load" },
            async () => {
               throw boom;
            },
         ),
      ).rejects.toBe(boom);
      expect(records()[0].status).toBe("error");
   });

   it("returns the result when reading its row count throws, and records no rows", async () => {
      const { spy, records } = captureUsage();
      restore = () => spy.mockRestore();
      const result = await withStatementUsage(
         { environment: "e", connection: "c", surface: "serve" },
         async () => "answer",
         () => {
            throw new Error("no rowCount here");
         },
      );
      expect(result).toBe("answer");
      expect(records()).toHaveLength(1);
      expect(records()[0].status).toBe("ok");
      expect(records()[0].rows).toBeUndefined();
   });
});

describe("usageCatalog", () => {
   it("is a DuckLake connection's metadata schema, and nothing for any other", () => {
      expect(
         usageCatalog({
            ducklakeConnection: { catalog: { metadataSchema: "db_1a2b" } },
         }),
      ).toBe("db_1a2b");
      expect(usageCatalog({ ducklakeConnection: { catalog: {} } })).toBe(
         undefined,
      );
      expect(usageCatalog({ ducklakeConnection: {} })).toBe(undefined);
      expect(usageCatalog({})).toBe(undefined);
      expect(usageCatalog(undefined)).toBe(undefined);
   });
});

describe("which connections are metered", () => {
   const input = (envImpl: object) =>
      buildQueryMetadataInput({
         environmentName: "acme___prod",
         environment: envImpl as never,
         pkg: { getDeclaredQueryMetadata: () => null },
         noLayersLogMessage: "x",
      });
   const ducklake = (metadataSchema: string) => ({
      ducklakeConnection: { catalog: { metadataSchema } },
   });

   it("meters a managed connection and a storage destination, nothing else", () => {
      const source = input({
         getApiConnection: (name: string) => {
            if (name === "sales") return { managed: true };
            if (name === "warehouse") return {};
            throw new Error("not a connection");
         },
         getStorageDestination: (name: string) => {
            if (name !== "lake") throw new Error("not a destination");
            return {};
         },
      }).meteredSource!;
      expect(source("sales")).toEqual({ connection: "sales" });
      expect(source("lake")).toEqual({ connection: "lake" });
      expect(source("warehouse")).toBe(undefined);
      expect(source("unknown")).toBe(undefined);
   });

   it("names the catalog of a managed connection and of a storage destination", () => {
      const source = input({
         getApiConnection: (name: string) => {
            if (name === "sales") return { managed: true, ...ducklake("db_a") };
            // A customer's own DuckLake connection is not metered, so its
            // catalog is not the record's.
            if (name === "warehouse") return ducklake("db_w");
            throw new Error("not a connection");
         },
         getStorageDestination: (name: string) => {
            if (name !== "lake") throw new Error("not a destination");
            return ducklake("db_b");
         },
      }).meteredSource!;
      expect(source("sales")?.catalog).toBe("db_a");
      expect(source("lake")?.catalog).toBe("db_b");
      expect(source("warehouse")).toBe(undefined);
      expect(source("unknown")).toBe(undefined);
   });

   describe("a connection and a storage destination that share a name", () => {
      const readers = (connection: object) =>
         input({
            getApiConnection: (name: string) => {
               if (name === "lake") return connection;
               throw new Error("not a connection");
            },
            getStorageDestination: (name: string) => {
               if (name !== "lake") throw new Error("not a destination");
               return ducklake("operator_catalog");
            },
         }).meteredSource!;

      it("does not meter an unmanaged connection, or name the destination's catalog for it", () => {
         expect(readers(ducklake("tenant_catalog"))("lake")).toBe(undefined);
      });

      it("meters a managed connection with its own catalog, not the destination's", () => {
         expect(
            readers({ managed: true, ...ducklake("tenant_catalog") })("lake"),
         ).toEqual({ connection: "lake", catalog: "tenant_catalog" });
      });

      it("meters the managed connection a hosted environment names like its destination", () => {
         // Hosted: a destination `credible` and a managed connection view
         // `credible` share the name by design, and the connection is billed.
         const source = input({
            getApiConnection: (name: string) => {
               if (name === "credible") {
                  return { managed: true, ...ducklake("db_view") };
               }
               throw new Error("not a connection");
            },
            getStorageDestination: (name: string) => {
               if (name !== "credible") throw new Error("not a destination");
               return ducklake("db_lake");
            },
         }).meteredSource!;
         expect(source("credible")).toEqual({
            connection: "credible",
            catalog: "db_view",
         });
      });

      it("meters a managed connection with no catalog of its own without borrowing the destination's", () => {
         expect(readers({ managed: true })("lake")).toEqual({
            connection: "lake",
            catalog: undefined,
         });
      });
   });

   describe("a read served from a storage destination", () => {
      // The served copy, a stored rollup and a persisted view or query each
      // read a destination under an alias only this process knows; their
      // statement carries the alias, never the destination's name.
      const alias = servedCopyAlias("credible");
      /** The hosted shape: destination `credible`, managed connection `credible`. */
      const hosted = (destinationCatalog = "lake_catalog") =>
         input({
            getApiConnection: (name: string) => {
               if (name === "credible") {
                  return { managed: true, ...ducklake("view_catalog") };
               }
               throw new Error("not a connection");
            },
            getStorageDestination: (name: string) => {
               if (name !== "credible") throw new Error("not a destination");
               return ducklake(destinationCatalog);
            },
            storageDestinationOfServedAlias: (name: string) =>
               destinationOfAlias(name),
         }).meteredSource!;

      it("is the destination, by its configured name and its own catalog, never the alias", () => {
         expect(hosted()(alias)).toEqual({
            connection: "credible",
            catalog: "lake_catalog",
         });
      });

      it("names the catalog the destination is configured, and so attached, with: a legacy one before cutover", () => {
         // Before an environment's cutover the destination can still point at
         // a legacy catalog while the managed connection points at the new one.
         expect(hosted("legacy_catalog")(alias)?.catalog).toBe(
            "legacy_catalog",
         );
      });

      it("is never the managed connection that shares the destination's name", () => {
         // One statement, one source: the served read is the destination's,
         // and a live statement through the connection is the connection's.
         const source = hosted();
         expect(source(alias)?.catalog).toBe("lake_catalog");
         expect(source("credible")?.catalog).toBe("view_catalog");
      });

      it("meters nothing for an alias of a destination this environment does not hold", () => {
         const source = input({
            getApiConnection: () => {
               throw new Error("not a connection");
            },
            getStorageDestination: () => {
               throw new Error("not a destination");
            },
            storageDestinationOfServedAlias: (name: string) =>
               destinationOfAlias(name),
         }).meteredSource!;
         expect(source(alias)).toBe(undefined);
      });

      it("meters nothing for an alias when the route reads no destinations", () => {
         const source = input({
            getApiConnection: () => {
               throw new Error("not a connection");
            },
            storageDestinationOfServedAlias: (name: string) =>
               destinationOfAlias(name),
         }).meteredSource!;
         expect(source(alias)).toBe(undefined);
      });
   });
});

describe("bytes_out and a record that waits for its response", () => {
   let restore: (() => void) | undefined;
   afterEach(() => restore?.());
   const base = {
      environment: "acme___prod",
      connection: "sales",
      surface: "serve" as const,
   };

   it("counts a response's UTF-8 bytes, not its characters", () => {
      expect(responseBytes('{"a":"x"}')).toBe(9);
      expect(responseBytes('{"a":"é"}')).toBe(10);
   });

   it("emits bytes_out, rounded, when a response size is given, and leaves it out when none is", () => {
      const { spy, records } = captureUsage();
      restore = () => spy.mockRestore();
      emitStatementUsage({
         ...base,
         durationMs: 1,
         bytesOut: 10.4,
         status: "ok",
      });
      emitStatementUsage({ ...base, durationMs: 1, status: "ok" });
      expect(records()[0].bytes_out).toBe(10);
      expect(records()[1]).not.toHaveProperty("bytes_out");
   });

   it("a statement that answered emits one record, with the size its caller gives, once", async () => {
      const { spy, records } = captureUsage();
      restore = () => spy.mockRestore();
      const { result, usage } = await meterStatement(
         base,
         async () => ({ rows: [1, 2, 3] }),
         (r) => r.rows.length,
      );
      expect(result.rows).toHaveLength(3);
      expect(records()).toEqual([]);
      usage.emit(responseBytes(JSON.stringify(result)));
      usage.emit();
      expect(records()).toHaveLength(1);
      expect(records()[0]).toMatchObject({
         rows: 3,
         bytes_out: 16,
         status: "ok",
      });
   });

   it("the duration is the statement's, not the time until its record is emitted", async () => {
      const { spy, records } = captureUsage();
      restore = () => spy.mockRestore();
      const { usage } = await meterStatement(base, async () => ({}));
      await new Promise((resolve) => setTimeout(resolve, 60));
      usage.emit(5);
      expect(records()[0].duration_ms as number).toBeLessThan(50);
   });

   it("a statement that fails emits its record at once, with no bytes_out, and rethrows", async () => {
      const { spy, records } = captureUsage();
      restore = () => spy.mockRestore();
      await expect(
         meterStatement(base, async () => {
            throw new Error("boom");
         }),
      ).rejects.toThrow("boom");
      expect(records()).toHaveLength(1);
      expect(records()[0]).toMatchObject({ status: "error" });
      expect(records()[0]).not.toHaveProperty("bytes_out");
   });

   it("withStatementUsage emits at once, with no bytes_out: a build or load answers no rows", async () => {
      const { spy, records } = captureUsage();
      restore = () => spy.mockRestore();
      await withStatementUsage({ ...base, surface: "build" }, async () => 1);
      expect(records()).toHaveLength(1);
      expect(records()[0]).not.toHaveProperty("bytes_out");
   });
});

describe("prepareAndRun emits usage only for a metered connection", () => {
   const runnable = (connectionName: string) =>
      ({
         getPreparedResult: async () => ({
            connectionName,
            resultExplore: { limit: undefined },
         }),
         run: async () => ({ data: { rowCount: 2 } }),
      }) as never;

   for (const [name, expected] of [
      ["sales", 1],
      ["warehouse", 0],
   ] as const) {
      it(`${name}: ${expected} record`, async () => {
         const { spy, records } = captureUsage();
         try {
            const run = await prepareAndRun(
               runnable(name),
               {},
               {
                  abortSignal: undefined,
                  maxRows: 10,
                  queryMetadata: () => undefined,
                  usage: {
                     source: (n: string) =>
                        n === "sales"
                           ? { connection: n, catalog: `db_${n}` }
                           : undefined,
                     environment: "e",
                     package: "p",
                  },
               },
            );
            // The record waits for the response's size: nothing yet.
            expect(records()).toEqual([]);
            expect(run.usage !== undefined).toBe(expected === 1);
            run.usage?.emit(42);
            run.usage?.emit(7);
            expect(records().length).toBe(expected);
            if (expected) {
               expect(records()[0]).toMatchObject({
                  connection: "sales",
                  catalog: "db_sales",
                  surface: "serve",
                  rows: 2,
                  bytes_out: 42,
               });
            }
         } finally {
            spy.mockRestore();
         }
      });
   }

   it("a statement on a served-copy alias is recorded once, under the destination, and the alias appears nowhere", async () => {
      const alias = servedCopyAlias("credible");
      const { meteredSource } = buildQueryMetadataInput({
         environmentName: "e",
         environment: {
            getApiConnection: (name: string) => {
               if (name === "credible") {
                  return {
                     managed: true,
                     ducklakeConnection: {
                        catalog: { metadataSchema: "view_catalog" },
                     },
                  };
               }
               throw new Error("not a connection");
            },
            getStorageDestination: (name: string) => {
               if (name !== "credible") throw new Error("not a destination");
               return {
                  ducklakeConnection: {
                     catalog: { metadataSchema: "lake_catalog" },
                  },
               };
            },
            storageDestinationOfServedAlias: destinationOfAlias,
         },
         pkg: { getDeclaredQueryMetadata: () => null },
         noLayersLogMessage: "x",
      });
      const { spy, records } = captureUsage();
      try {
         const run = await prepareAndRun(
            runnable(alias),
            {},
            {
               abortSignal: undefined,
               maxRows: 10,
               queryMetadata: () => undefined,
               usage: { source: meteredSource!, environment: "e" },
            },
         );
         run.usage?.emit(3);
         expect(records()).toHaveLength(1);
         expect(records()[0]).toMatchObject({
            connection: "credible",
            catalog: "lake_catalog",
            surface: "serve",
            status: "ok",
         });
         expect(JSON.stringify(records())).not.toContain(
            "__publisher_storage_",
         );
      } finally {
         spy.mockRestore();
      }
   });

   it("a metering lookup that throws never fails the query, and records nothing", async () => {
      const { spy, records } = captureUsage();
      try {
         const result = await prepareAndRun(
            runnable("sales"),
            {},
            {
               abortSignal: undefined,
               maxRows: 10,
               queryMetadata: () => undefined,
               usage: {
                  source: () => {
                     throw new Error("lookup failed");
                  },
                  environment: "e",
               },
            },
         );
         expect(result.result).toEqual({ data: { rowCount: 2 } } as never);
         expect(result.usage).toBe(undefined);
         expect(records()).toEqual([]);
      } finally {
         spy.mockRestore();
      }
   });
});

describe("a read served from storage is metered with the destination generation it runs on", () => {
   // A real served copy over a real runnable: the destination generation is a
   // DuckDB connection registered as the environment registers one, read
   // through its alias, and the environment's reader is the list as it stands
   // when the record is made (moved on, or emptied, after prepare).
   const alias = servedCopyAlias("credible");
   let destination: DuckDBConnection;
   let packageDuckDB: DuckDBConnection;

   beforeAll(async () => {
      destination = ownDuckDB("credible");
      packageDuckDB = ownDuckDB("duckdb");
      await destination.runSQL(
         "CREATE TABLE stored AS SELECT * FROM (VALUES (1), (2)) AS v(x)",
      );
   });
   afterAll(async () => {
      await destination.close();
      await packageDuckDB.close();
   });

   /** The served copy's runnable over a generation on catalog `legacy`. */
   function servedRunnable() {
      const generation = toMalloyConfig(new Map([["credible", destination]]));
      registerDestinationGeneration(
         generation,
         new Map([["credible", { connection: "credible", catalog: "legacy" }]]),
      );
      const served = servedCopyConfig(
         new Map([["duckdb", packageDuckDB]]),
         generation,
         new Set(["credible"]),
         // Its tables' schemas name the alias, as a stored table's do.
         new Set(["credible"]),
      );
      return new Runtime({ config: served })
         .loadModel(`source: s is ${alias}.table('stored')`)
         .loadQuery("run: s -> { select: x }");
   }

   /**
    * Run the served copy's statement metered, with the environment's list
    * moved to `after` once the statement is prepared (a cutover, or a
    * removal when undefined).
    */
   async function runAcrossCutover(after: string | undefined) {
      const runnable = servedRunnable();
      let current: string | undefined = "legacy";
      const prepare = runnable.getPreparedResult.bind(runnable);
      runnable.getPreparedResult = async (options) => {
         const prepared = await prepare(options);
         current = after;
         return prepared;
      };
      return prepareAndRun(
         runnable as never,
         {},
         {
            abortSignal: undefined,
            maxRows: 10,
            queryMetadata: () => undefined,
            usage: {
               source: (n: string) =>
                  n === alias && current !== undefined
                     ? { connection: "credible", catalog: current }
                     : undefined,
               environment: "e",
               package: "p",
            },
         },
      );
   }

   it("a cutover between prepare and execute leaves the record on the catalog the read ran on", async () => {
      const { spy, records } = captureUsage();
      try {
         const run = await runAcrossCutover("cutover");
         expect(run.result.data.rowCount).toBe(2);
         run.usage?.emit(9);
         expect(records()).toHaveLength(1);
         expect(records()[0]).toMatchObject({
            connection: "credible",
            catalog: "legacy",
            surface: "serve",
            rows: 2,
            status: "ok",
         });
         expect(JSON.stringify(records())).not.toContain(
            "__publisher_storage_",
         );
      } finally {
         spy.mockRestore();
      }
   });

   it("a destination removed mid-read still writes its record", async () => {
      const { spy, records } = captureUsage();
      try {
         const run = await runAcrossCutover(undefined);
         expect(run.result.data.rowCount).toBe(2);
         run.usage?.emit(9);
         expect(records()).toHaveLength(1);
         expect(records()[0]).toMatchObject({
            connection: "credible",
            catalog: "legacy",
            status: "ok",
         });
      } finally {
         spy.mockRestore();
      }
   });

   it("a served copy over a destination config no environment registered binds no source", () => {
      const served = servedCopyConfig(
         new Map([["duckdb", packageDuckDB]]),
         toMalloyConfig(new Map([["credible", destination]])),
         new Set(["credible"]),
         new Set(["credible"]),
      );
      expect(servedCopyMeteredSource(served.connections, alias)).toBe(
         undefined,
      );
   });
});
