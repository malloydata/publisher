// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import express from "express";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import request from "supertest";
import { DuckDBInstanceUnrecoverableError } from "../errors";
import { registerHealthEndpoints } from "../health";
import { holdDownConnection } from "../test_helpers/held_down_connection";
import { installSettings } from "../test_helpers/settings_env";
import { startedStore } from "../test_helpers/started_store";
import { writePackageFiles } from "../test_helpers/temp_package";
import { storageDestinationRoot } from "./connection_config";
import {
   heldDownConnections,
   withDuckDBIsolationScope,
} from "./duckdb_instance_sharing";
import { EnvironmentStore } from "./environment_store";
import { parseEnvironmentName } from "./identity";

/**
 * `/status` `unrecoverable` and strict liveness read one record of the
 * connections held down until a restart (duckdb_instance_sharing.ts), so the
 * list is non-empty exactly while `/health/liveness?strict=true` answers 503
 * for a connection. Each connection here is held down by a real death.
 */

let root: string;
let store: EnvironmentStore | undefined;
let restoreSettings: (() => void) | undefined;
const released: Array<() => void> = [];
const wrappers: DuckDBConnection[] = [];

/** A one-model package an environment must hold to load at all. */
function packageSource(environment: string): string {
   const dir = path.join(root, "sources", environment);
   writePackageFiles(
      dir,
      { "model.malloy": `source: numbers is duckdb.sql("SELECT 1 AS n")\n` },
      { manifest: { name: "orders", version: "1.0.0" } },
   );
   return dir;
}

beforeEach(async () => {
   root = fs.realpathSync(
      fs.mkdtempSync(path.join(os.tmpdir(), "status-unrecoverable-")),
   );
   const serverRoot = path.join(root, "server");
   fs.mkdirSync(serverRoot);
   fs.writeFileSync(
      path.join(serverRoot, "publisher.config.json"),
      JSON.stringify({
         frozenConfig: false,
         environments: ["sales", "ops"].map((name) => ({
            name,
            packages: [{ name: "orders", location: packageSource(name) }],
            connections: [],
         })),
      }),
   );
   restoreSettings = installSettings({ cwd: serverRoot }).restore;
   store = startedStore(new EnvironmentStore(serverRoot));
   await store.finishedInitialization;
});

afterEach(async () => {
   for (const wrapper of wrappers.splice(0)) await wrapper.close();
   for (const release of released.splice(0)) release();
   for (const environment of store?.getLoadedEnvironments() ?? []) {
      await environment.closeAllConnections();
   }
   await (
      store as unknown as { storageManager: { close(): Promise<void> } }
   ).storageManager.close();
   store = undefined;
   restoreSettings?.();
   fs.rmSync(root, { recursive: true, force: true });
});

const environmentPathOf = async (name: string) =>
   (
      await store!.getEnvironment(parseEnvironmentName(name), false)
   ).getEnvironmentPath();

/** What each of the two computations of `/status` reports, which must agree. */
async function listed() {
   const snapshot = (await store!.getStatus()).unrecoverable;
   const fresh = (await store!.computeStatusFromListings()).unrecoverable;
   expect(fresh).toEqual(snapshot);
   return snapshot;
}

async function holdDown(
   name: string,
   owner: "environment" | "destination" | "package",
   rootDir: string,
   kind = "duckdb",
) {
   const dir = fs.mkdtempSync(path.join(root, "files-"));
   const held = await holdDownConnection(dir, name, {
      owner,
      root: rootDir,
      kind,
   });
   released.push(held.release);
   return held;
}

/** A fresh connection `name` in the environment's scope on a file of its own: a config edit that brings it back. */
async function reopenedOnAnotherFile(environmentPath: string, name: string) {
   const dir = fs.mkdtempSync(path.join(root, "edited-"));
   const connection = withDuckDBIsolationScope(
      { owner: "environment", root: environmentPath, kind: "duckdb" },
      () =>
         new DuckDBConnection({
            name,
            databasePath: path.join(dir, "edited.duckdb"),
         }),
   );
   wrappers.push(connection);
   await connection.runSQL("SELECT 1");
}

/** The strict liveness probe's status code. */
async function strictLiveness(): Promise<number> {
   const app = express();
   registerHealthEndpoints(app);
   return (await request(app).get("/health/liveness?strict=true")).status;
}

describe("/status unrecoverable", () => {
   it("is absent while nothing is held down", async () => {
      const status = await store!.getStatus();
      expect("unrecoverable" in status).toBe(false);
      expect(
         "unrecoverable" in (await store!.computeStatusFromListings()),
      ).toBe(false);
   });

   it("lists a held-down connection by environment, kind and name, never by path", async () => {
      const salesPath = await environmentPathOf("sales");
      await holdDown("lake", "environment", salesPath, "ducklake");

      expect(await listed()).toEqual([
         { environment: "sales", kind: "connection", name: "lake" },
      ]);
      // The entry carries three names; no root, file or share key reaches the wire.
      const entries = (await store!.getStatus()).unrecoverable!;
      expect(Object.keys(entries[0]).sort()).toEqual([
         "environment",
         "kind",
         "name",
      ]);
      expect(JSON.stringify(entries)).not.toContain(root);
   });

   it("lists a held-down storage destination as a destination, in its own environment", async () => {
      const opsPath = await environmentPathOf("ops");
      await holdDown(
         "warehouse",
         "destination",
         storageDestinationRoot(opsPath),
      );

      expect(await listed()).toEqual([
         { environment: "ops", kind: "destination", name: "warehouse" },
      ]);
   });

   it("omits a package's sandbox and a root no environment owns, which the log keeps, and lists each connection once", async () => {
      const salesPath = await environmentPathOf("sales");
      await holdDown("duckdb", "package", path.join(salesPath, "orders"));
      await holdDown("gone", "environment", path.join(root, "deleted-env"));
      expect(await listed()).toBeUndefined();
      // Held down all the same: the probe reads the record, not the list.
      expect(heldDownConnections()).toHaveLength(2);

      // Two connection types under one name and root are one entry.
      await holdDown("lake", "environment", salesPath, "duckdb");
      await holdDown("lake", "environment", salesPath, "ducklake");
      expect(await listed()).toEqual([
         { environment: "sales", kind: "connection", name: "lake" },
      ]);
   });

   it("fails strict liveness exactly while a connection is held down, and a config edit that reopens it clears both", async () => {
      expect(await strictLiveness()).toBe(200);
      expect(await listed()).toBeUndefined();

      const salesPath = await environmentPathOf("sales");
      const held = await holdDown("lake", "environment", salesPath);
      expect(await strictLiveness()).toBe(503);
      expect(await listed()).toHaveLength(1);

      // The same connection on another file, as an edited config opens it.
      await reopenedOnAnotherFile(salesPath, "lake");
      expect(await strictLiveness()).toBe(200);
      expect(await listed()).toBeUndefined();

      // The old file stays refused, and the next lookup of it lists the connection again.
      const refused = held.open();
      wrappers.push(refused);
      await expect(refused.runSQL("SELECT 1")).rejects.toBeInstanceOf(
         DuckDBInstanceUnrecoverableError,
      );
      expect(await strictLiveness()).toBe(503);
      expect(await listed()).toHaveLength(1);
   });
});
