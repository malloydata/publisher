// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A configured package whose model reads a connection whose own setup crashes
 * DuckDB: the crash is that connection's configuration (a 424
 * CONNECTION_SETUP_CRASHED), so the package's load failure is in `/status`
 * `loadErrors` without `transient` (a retry or a restart reruns the crash),
 * and the connection is not in `unrecoverable`, so strict liveness stays up.
 */
import { DuckDBConnection as NativeConnection } from "@duckdb/node-api";
import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import express from "express";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import request from "supertest";
import { registerHealthEndpoints } from "./health";
import {
   INTERNAL_ERROR,
   invalidateInstanceOf,
} from "../../test_helpers/duckdb_fatal_fake";
import { resetLivenessStateForTests } from "../../test_helpers/liveness_state";
import { installSettings } from "../../test_helpers/settings_env";
import { startedStore } from "../../test_helpers/started_store";
import { writePackageFiles } from "../../test_helpers/temp_package";
import { resetDuckDBDeathForTests } from "../duckdb/duckdb_hard_close";
import { EnvironmentStore } from "./environment_store";

const attaching = {
   name: "attaching",
   type: "duckdb",
   duckdbConnection: {
      attachedDatabases: [
         {
            name: "store",
            type: "s3",
            s3Connection: {
               accessKeyId: "AKIAFAKE",
               secretAccessKey: "fake",
               region: "us-east-1",
            },
         },
      ],
   },
};

describe("a package load against a connection whose setup crashes DuckDB", () => {
   let root: string;
   let store: EnvironmentStore | undefined;
   let restoreSettings: (() => void) | undefined;

   beforeEach(() => {
      root = fs.realpathSync(
         fs.mkdtempSync(path.join(os.tmpdir(), "setup-crash-load-")),
      );
      const source = path.join(root, "source");
      writePackageFiles(
         source,
         { "m.malloy": `source: s is attaching.sql("SELECT 1 AS x")\n` },
         { manifest: { name: "orders", version: "1.0.0" } },
      );
      const serverRoot = path.join(root, "server");
      fs.mkdirSync(serverRoot);
      fs.writeFileSync(
         path.join(serverRoot, "publisher.config.json"),
         JSON.stringify({
            frozenConfig: false,
            environments: [
               {
                  name: "sales",
                  packages: [{ name: "orders", location: source }],
                  connections: [attaching],
               },
            ],
         }),
      );
      restoreSettings = installSettings({ cwd: serverRoot }).restore;
      store = startedStore(new EnvironmentStore(serverRoot));
   });

   afterEach(async () => {
      for (const environment of store?.getLoadedEnvironments() ?? []) {
         await environment.closeAllConnections();
      }
      await (
         store as unknown as { storageManager: { close(): Promise<void> } }
      ).storageManager.close();
      store = undefined;
      restoreSettings?.();
      resetDuckDBDeathForTests();
      resetLivenessStateForTests();
      fs.rmSync(root, { recursive: true, force: true });
   });

   it("is a loadErrors entry that is not transient, and lists nothing as down: strict liveness stays 200", async () => {
      const run = NativeConnection.prototype.run;
      const killing = spyOn(
         NativeConnection.prototype,
         "run",
      ).mockImplementation(function (
         this: NativeConnection,
         sql: string,
         ...rest: unknown[]
      ) {
         if (/^LOAD httpfs/.test(sql)) {
            invalidateInstanceOf(this);
            return Promise.reject(new Error(INTERNAL_ERROR));
         }
         return (run as (...args: unknown[]) => ReturnType<typeof run>).call(
            this,
            sql,
            ...rest,
         );
      } as typeof run);
      try {
         await store!.finishedInitialization;

         const status = await store!.getStatus();
         expect(status.loadErrors).toEqual([
            expect.objectContaining({
               environment: "sales",
               package: "orders",
               message: expect.stringContaining(
                  "crashed its database engine (a DuckDB INTERNAL error)",
               ),
            }),
         ]);
         expect(status.loadErrors![0].transient).toBeUndefined();
         expect(JSON.stringify(status)).not.toContain(INTERNAL_ERROR);
         expect("unrecoverable" in status).toBe(false);

         const app = express();
         registerHealthEndpoints(app, {
            unrecoverable: () => store!.getUnrecoverable(),
         });
         expect(
            (await request(app).get("/health/liveness?strict=true")).status,
         ).toBe(200);
      } finally {
         killing.mockRestore();
      }
   });

   it("carries a schema read's crash as fixed words in the load error, never DuckDB's text", async () => {
      const run = NativeConnection.prototype.run;
      const killing = spyOn(
         NativeConnection.prototype,
         "run",
      ).mockImplementation(function (
         this: NativeConnection,
         sql: string,
         ...rest: unknown[]
      ) {
         if (/^DESCRIBE/.test(sql)) {
            invalidateInstanceOf(this);
            return Promise.reject(
               new Error(`${INTERNAL_ERROR} reading 'secret-value-42'`),
            );
         }
         return (run as (...args: unknown[]) => ReturnType<typeof run>).call(
            this,
            sql,
            ...rest,
         );
      } as typeof run);
      try {
         await store!.finishedInitialization;

         const status = await store!.getStatus();
         expect(status.loadErrors).toEqual([
            expect.objectContaining({
               environment: "sales",
               package: "orders",
               message: expect.stringContaining(
                  "INTERNAL Error: this statement crashed its DuckDB instance and its text is withheld; do not resend it unchanged.",
               ),
            }),
         ]);
         expect(JSON.stringify(status)).not.toContain("secret-value-42");
         expect(JSON.stringify(status)).not.toContain(INTERNAL_ERROR);
      } finally {
         killing.mockRestore();
      }
   });
});
