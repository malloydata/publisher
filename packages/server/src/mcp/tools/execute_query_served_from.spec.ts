// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { QueryController } from "../../controller/query.controller";
import { QuerySlots } from "../../service/query/query_concurrency";
import type { PackageLookup } from "../../service/server_root/environment_ports";
import { Environment } from "../../service/environment/environment";
import { parsePackageName } from "../../service/core/identity";
import { MaterializationService } from "../../service/materialization/run/materialization_service";
import type { ApiQueryPath } from "../../service/materialization/serve/query_path";
import type {
   Materialization,
   ResourceRepository,
} from "../../storage/DatabaseInterface";
import { DuckDBConnection } from "../../storage/duckdb/DuckDBConnection";
import { serviceOverEnvironment } from "../../test_helpers/materialization_service_harness";
import { installSettings } from "../../test_helpers/settings_env";
import { writePackageFiles } from "../../test_helpers/temp_package";
import {
   disposeTempStorage,
   openTempStorage,
} from "../../test_helpers/temp_storage";
import { QueryUseCase } from "../../usecases/query";
import { compactQueryPath } from "../query_provenance";
import { registerExecuteQueryTool } from "./execute_query_tool";

/**
 * execute_query says where an answer came from, end to end: a real package
 * whose `#(materialize)` query is built into its own DuckDB warehouse and bound,
 * queried over MCP and over the REST controller with the same request, so
 * MCP's `servedFrom` and `path` are pinned to what REST returns, never
 * derived again.
 */

const ENV = "e1";
const ENV_ID = "env-1";
const PKG = "pa";

const WAREHOUSE = {
   name: "warehouse",
   type: "duckdb",
   duckdbConnection: { setupSQL: "SELECT 1" },
} as const;

const MODEL = [
   "##! experimental.persistence",
   "##! experimental.givens",
   "#(secure)",
   "given: ROLES :: string[]",
   `source: base is warehouse.sql("SELECT 'fresh' AS who")`,
   "#(materialize)",
   "query: top is base -> { group_by: who }",
   `source: raw is warehouse.sql("SELECT 'x' AS c, TIMESTAMP '2025-12-25 05:00:00' AS ts")`,
   "#(materialize)",
   "source: nested is raw -> { timezone: 'Europe/Paris'; group_by: c; nest: k is { group_by: dy is ts.day } }",
   "#(authorize) 'admin' in $ROLES",
   "source: locked is base extend { measure: n is count() }",
   "",
].join("\n");

const slots = new QuerySlots();

/** The envelope, path included, carries no `tableSql` and none of its SQL. */
function expectNoTableSql(envelope: unknown): void {
   const text = JSON.stringify(envelope);
   expect(text).not.toContain("tableSql");
   expect(text).not.toContain("SELECT");
}

type ToolResult = {
   isError?: boolean;
   content: { text?: string; resource?: { text: string } }[];
};

/** execute_query's handler, registered over `store`. */
function executeQueryHandler(
   store: PackageLookup,
): (params: Record<string, unknown>) => Promise<ToolResult> {
   let handler!: (params: Record<string, unknown>) => Promise<ToolResult>;
   registerExecuteQueryTool(
      {
         registerTool: (_n: string, _c: unknown, h: typeof handler) => {
            handler = h;
         },
      } as never,
      store,
      new QueryUseCase(store, slots),
   );
   return handler;
}

describe("execute_query's servedFrom and path", () => {
   let root: string;
   let envPath: string;
   let db: DuckDBConnection;
   let repo: ResourceRepository;
   let env: Environment;
   let service: MaterializationService;
   let store: PackageLookup;
   let restoreSettings: () => void;

   beforeEach(async () => {
      restoreSettings = installSettings({
         env: { PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "true" },
      }).restore;
      ({ root, envPath, db, repo } = await openTempStorage("mcp-served-from-", {
         id: ENV_ID,
         name: ENV,
      }));
      writePackageFiles(
         path.join(envPath, PKG),
         { "model.malloy": MODEL },
         { manifest: { name: PKG, description: "fixture" } },
      );
      env = await Environment.create(ENV, envPath, [WAREHOUSE as never]);
      await env.addPackage(PKG);
      service = serviceOverEnvironment(
         () => repo,
         () => env,
      );
      store = { getEnvironment: async () => env };
   });

   afterEach(async () => {
      await env.closeAllConnections().catch(() => undefined);
      await disposeTempStorage({ db, root });
      restoreSettings();
   });

   async function build(): Promise<Materialization> {
      const created = await service.createMaterialization(ENV, PKG, {});
      const deadline = Date.now() + 60_000;
      const running = (
         service as unknown as { runningAbortControllers: Map<string, unknown> }
      ).runningAbortControllers;
      for (;;) {
         const m = await repo.getMaterializationById(created.id);
         if (
            m &&
            ["MANIFEST_FILE_READY", "FAILED", "CANCELLED"].includes(m.status) &&
            !running.has(created.id)
         ) {
            return m;
         }
         if (Date.now() > deadline) throw new Error("run never settled");
         await new Promise((resolve) => setTimeout(resolve, 20));
      }
   }

   /** Bind the package to what the store records, as a loading server does. */
   async function rebind(): Promise<void> {
      const committer = (
         service as unknown as {
            committer: {
               rebindLoadedVersions: (e: string, p: string) => Promise<boolean>;
            };
         }
      ).committer;
      expect(await committer.rebindLoadedVersions(ENV, PKG)).toBe(true);
   }

   async function mcp(
      query: string,
      givens?: Record<string, unknown>,
   ): Promise<ToolResult> {
      return executeQueryHandler(store)({
         environmentName: ENV,
         packageName: PKG,
         modelPath: "model.malloy",
         query,
         ...(givens ? { givens } : {}),
      });
   }

   async function rest(
      query: string,
      givens?: Record<string, never>,
      compactJson = true,
   ) {
      return new QueryController(new QueryUseCase(store, slots)).getQuery(
         {
            environmentName: ENV,
            packageName: PKG,
            modelPath: "model.malloy",
            query,
            compactJson,
            givens,
            identity: {},
         },
         { querySlotLabel: "spec" },
      );
   }

   function envelopeOf(result: ToolResult) {
      expect(result.isError).toBeFalsy();
      return JSON.parse(result.content[0].resource!.text);
   }

   it("names the database table that answered, with its tier and mode, as REST does", async () => {
      expect((await build()).status).toBe("MANIFEST_FILE_READY");
      await rebind();

      const restAnswer = await rest("run: top");
      const envelope = envelopeOf(await mcp("run: top"));

      expect(envelope.rows).toEqual([{ who: "fresh" }]);
      expect(envelope.servedFrom).toBe("database");
      expect(envelope.servedFrom).toBe(restAnswer.servedFrom);
      expect(envelope.path).toEqual({
         servedBy: {
            kind: "query",
            tier: "database",
            tableId: restAnswer.path!.servedBy.tableId,
            mode: "local",
         },
      });
      expect(envelope.path).toEqual(
         compactQueryPath(restAnswer.path as ApiQueryPath, "local"),
      );
      // Compact: no candidate list, no query shape, no SQL, no table name.
      const text = JSON.stringify(envelope.path);
      for (const absent of [
         "considered",
         "notConsidered",
         "groupedBy",
         "warnings",
         "sql",
         "pa__",
      ]) {
         expect(text).not.toContain(absent);
      }
      // REST's full path carries the SQL that read the table; MCP never does.
      const full = await rest("run: top", undefined, false);
      expect(full.path?.servedBy.tableSql).toEqual(expect.any(String));
      expectNoTableSql(envelope);
   });

   it("states no zone for a stored day that lost its timeframe", async () => {
      const day = async () => {
         const envelope = envelopeOf(await mcp("run: nested -> { select: k }"));
         return {
            servedFrom: envelope.servedFrom,
            column: envelope._columns[0].fields[0],
         };
      };
      expect(await day()).toEqual({
         servedFrom: null,
         column: { name: "dy", type: "timestamp", timeframe: "day" },
      });
      expect((await build()).status).toBe("MANIFEST_FILE_READY");
      await rebind();
      expect(await day()).toEqual({
         servedFrom: "database",
         column: { name: "dy", type: "timestamp" },
      });
   });

   it("answers live before the build, with the first skip's reason and message", async () => {
      const restAnswer = await rest("run: top");
      const envelope = envelopeOf(await mcp("run: top"));

      expect(envelope.servedFrom).toBeNull();
      expect(restAnswer.servedFrom).toBeNull();
      expect(envelope.path).toEqual({
         servedBy: { kind: "live", mode: "local" },
         firstSkip: {
            reason: "NOT_BUILT",
            message: expect.any(String),
         },
      });
      expect(restAnswer.path?.considered[0]).toMatchObject({
         outcome: "skipped",
         reason: "NOT_BUILT",
      });
      expect(envelope.path).toEqual(
         compactQueryPath(restAnswer.path as ApiQueryPath, "local"),
      );
   });

   it("refuses a query the gate denies with nothing of the path, as REST does", async () => {
      expect((await build()).status).toBe("MANIFEST_FILE_READY");
      await rebind();
      const denied = "run: locked -> { group_by: who; aggregate: n }";

      await expect(rest(denied, { ROLES: [] as never })).rejects.toThrow();
      const result = await mcp(denied, { ROLES: [] });
      expect(result.isError).toBe(true);
      const text = JSON.stringify(result);
      for (const absent of [
         "servedFrom",
         "servedBy",
         "tableId",
         "firstSkip",
         "pa__",
      ]) {
         expect(text).not.toContain(absent);
      }

      // Past the gate, the same query answers with the path REST gives it.
      const restAnswer = await rest(denied, { ROLES: ["admin"] as never });
      const envelope = envelopeOf(await mcp(denied, { ROLES: ["admin"] }));
      expect(envelope.servedFrom).toBe(restAnswer.servedFrom);
      expect(envelope.path).toEqual(
         compactQueryPath(restAnswer.path as ApiQueryPath, "local"),
      );
   });
});

describe("execute_query over a simulated table", () => {
   let rootDir: string;
   let env: Environment;
   let store: PackageLookup;
   let restoreSettings: () => void;

   beforeEach(async () => {
      rootDir = fs.mkdtempSync(path.join(os.tmpdir(), "mcp-simulated-"));
      const envPath = path.join(rootDir, "env");
      fs.mkdirSync(envPath);
      const sourceDir = path.join(rootDir, "src", PKG);
      writePackageFiles(sourceDir, {
         "model.malloy": [
            "##! experimental.persistence",
            `source: orders is duckdb.sql("SELECT 'east' AS region, 2 AS amount")`,
            "#(materialize)",
            "source: orders_m is orders extend { measure: total is amount.sum() }",
            "",
         ].join("\n"),
      });
      // Mounted in place, as watch mode mounts a package.
      fs.symlinkSync(sourceDir, path.join(envPath, PKG), "dir");
      restoreSettings = installSettings({
         env: { PUBLISHER_MATERIALIZE_SIMULATE: "true" },
      }).restore;
      env = await Environment.create(ENV, envPath, [], []);
      store = { getEnvironment: async () => env };
   });

   afterEach(async () => {
      await env.closeAllConnections().catch(() => undefined);
      restoreSettings();
      fs.rmSync(rootDir, { recursive: true, force: true });
   });

   it("never carries the simulated table's SQL, which REST's full path does", async () => {
      const query = "run: orders_m -> { group_by: region; aggregate: total }";
      const full = await new QueryController(
         new QueryUseCase(store, slots),
      ).getQuery(
         {
            environmentName: ENV,
            packageName: PKG,
            modelPath: "model.malloy",
            query,
            compactJson: false,
            identity: {},
         },
         { querySlotLabel: "spec" },
      );
      expect(full.path?.servedBy.mode).toBe("simulated");
      expect(full.path?.servedBy.tableSql).toEqual(expect.any(String));

      const result = await executeQueryHandler(store)({
         environmentName: ENV,
         packageName: PKG,
         modelPath: "model.malloy",
         query,
      });
      expect(result.isError).toBeFalsy();
      const envelope = JSON.parse(result.content[0].resource!.text);
      expect(envelope.rows).toEqual([{ region: "east", total: 2 }]);
      expect(envelope.path.servedBy.mode).toBe("simulated");
      expect(envelope.path.servedBy.kind).not.toBe("live");
      expectNoTableSql(envelope);
   });

   it("writes each simulated entry's builtAddress, the address it would be built at", async () => {
      const pkg = await env.getPackage(parsePackageName(PKG), false);
      const entries = Object.entries(
         pkg.materialization().simulatedBuild()?.entries ?? {},
      );
      expect(entries.length).toBeGreaterThan(0);
      for (const [address, entry] of entries) {
         expect(entry.mode).toBe("simulated");
         expect(entry.builtAddress).toBe(address);
      }
   });
});
