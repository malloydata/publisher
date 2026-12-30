// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A connection added to an environment after a version loaded: a build of the
 * version afterwards is still bound and read. The key of a model file's save
 * holds the connections the file names, never the environment's whole list, so
 * a connection that no file names moves no key.
 */

import {
   afterEach,
   describe,
   expect,
   it,
   setDefaultTimeout,
   spyOn,
} from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { parsePackageName, VersionRef } from "../../src/service/core/identity";
import { Environment } from "../../src/service/environment/environment";
import { unrecordedAudit } from "../../src/service/governance/access_record";
import { runStoreBindingResolverFor } from "../../src/service/materialization/run/run_history";
import { QueryPrivileges } from "../../src/service/query/model_query_request";
import { DuckDBConnection } from "../../src/storage/duckdb/DuckDBConnection";
import { createDuckDBRepository } from "../../src/storage/duckdb/DuckDBRepository";
import { initializeSchema } from "../../src/storage/duckdb/schema";
import { logger } from "../../src/logger";
import { freshLoadPool } from "../../src/test_helpers/conformance/package_runner";
import { linesMentioning } from "../../src/test_helpers/log_lines";
import { serviceOverEnvironment } from "../../src/test_helpers/materialization_service_harness";
import { heldModel } from "../../src/test_helpers/spec_environment";
import { writePackageFiles } from "../../src/test_helpers/temp_package";

setDefaultTimeout(120_000);

const MODEL = `##! experimental { persistence }
#(materialize) name="summary_t"
source: s is warehouse.table('t') -> { group_by: cat; aggregate: total is amt.sum() }
`;
/** No other spec names it, so its log lines are this spec's. */
const ENV = "connection-added-env";
const STORED = 1;
const LIVE = 100;

/** A DuckDB connection: an attached database is what makes its configuration whole. */
const duckdb = (name: string) =>
   ({
      name,
      type: "duckdb",
      duckdbConnection: {
         attachedDatabases: [
            {
               name: `${name}_attached`,
               type: "s3",
               s3Connection: {
                  accessKeyId: "x",
                  secretAccessKey: "y",
                  region: "us-east-1",
               },
            },
         ],
      },
   }) as never;

let close: (() => Promise<void>) | undefined;

afterEach(async () => {
   await close?.();
   close = undefined;
   await freshLoadPool();
});

async function loaded() {
   const root = fs.realpathSync(
      fs.mkdtempSync(path.join(os.tmpdir(), "connection-added-")),
   );
   const envPath = path.join(root, "env");
   fs.mkdirSync(envPath);
   const src = path.join(root, "source");
   writePackageFiles(
      src,
      { "m.malloy": MODEL },
      { manifest: { name: "pkg", description: "f", version: "1.0.0" } },
   );
   const db = new DuckDBConnection(":memory:");
   await db.initialize();
   await initializeSchema(db);
   await db.run(
      "INSERT INTO environments (id, name, path, created_at, updated_at) VALUES (?, ?, ?, now(), now())",
      ["env-1", ENV, envPath],
   );
   const repo = createDuckDBRepository(db);
   const env = await Environment.create(
      ENV,
      envPath,
      [duckdb("warehouse")],
      [],
   );
   close = async () => {
      await env.closeAllConnections().catch(() => undefined);
      await db.close();
      fs.rmSync(root, { recursive: true, force: true });
   };
   const warehouse = await env.getMalloyConnection("warehouse");
   await warehouse.runSQL(
      `CREATE TABLE t AS SELECT 'x' cat, ${STORED}::INTEGER amt`,
   );
   env.bindVersions(repo, "env-1", {
      downloaderFor: (_p: unknown, l: string) => async (staging: string) => {
         await fs.promises.cp(l, staging, { recursive: true });
      },
   } as never);
   env.setRunStoreBindingResolver(runStoreBindingResolverFor(repo, "env-1"));
   await env.getVersionService()!.publish(
      "pkg",
      async (staging: string) => {
         await fs.promises.cp(src, staging, { recursive: true });
      },
      { sourceLocation: src, promotion: "on-publish" },
   );
   const service = serviceOverEnvironment(
      () => repo,
      () => env,
   );
   const running = (
      service as unknown as { runningAbortControllers: Map<string, unknown> }
   ).runningAbortControllers;
   const build = async () => {
      const run = await service.createMaterialization(ENV, "pkg", {
         version: "1.0.0",
      } as never);
      let row = await repo.getMaterializationById(run.id);
      while (
         running.has(run.id) ||
         !["MANIFEST_FILE_READY", "FAILED"].includes(row?.status ?? "")
      ) {
         await new Promise((resolve) => setTimeout(resolve, 20));
         row = await repo.getMaterializationById(run.id);
      }
      return row;
   };
   const ask = async () => {
      const pkg = await env.getPackage(parsePackageName("pkg"), false, {
         versionId: VersionRef.parse("1.0.0"),
      });
      const result = await (await heldModel(pkg, "m.malloy"))!.runQuery(
         unrecordedAudit(),
         { query: "run: s -> { select: * }" } as never,
         QueryPrivileges.of({ includeHiddenFilesAndSources: true }),
      );
      const rows = result.compactResult as unknown as { total: unknown }[];
      return { total: Number(rows[0].total), from: result.servedFrom ?? null };
   };
   return { env, warehouse, build, ask };
}

describe("a connection added to an environment after a version loaded", () => {
   it("leaves a later build of the version bound and read", async () => {
      const { env, warehouse, build, ask } = await loaded();
      await env.update({
         name: ENV,
         connections: [duckdb("warehouse"), duckdb("added")],
      } as never);

      const warn = spyOn(logger, "warn");
      try {
         const built = await build();
         expect(built?.error ?? null).toBeNull();
         expect(built?.status).toBe("MANIFEST_FILE_READY");
         // The table keeps the row of its build, and the origin moves on.
         await warehouse.runSQL(`UPDATE t SET amt = ${LIVE}`);

         expect(await ask()).toEqual({ total: STORED, from: "database" });
         expect(
            linesMentioning(warn, ENV).filter(([message]) =>
               String(message).includes("could not be saved"),
            ),
         ).toEqual([]);
      } finally {
         warn.mockRestore();
      }
   });
});
