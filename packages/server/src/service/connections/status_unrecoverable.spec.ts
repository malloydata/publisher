// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import express from "express";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import request from "supertest";
import { DuckDBInstanceUnrecoverableError } from "../../errors";
import { registerHealthEndpoints } from "../server_root/health";
import { kill, strandInstance } from "../../test_helpers/duckdb_fatal_fake";
import { holdDownConnection } from "../../test_helpers/held_down_connection";
import { installSettings } from "../../test_helpers/settings_env";
import { startedStore } from "../../test_helpers/started_store";
import { writePackageFiles } from "../../test_helpers/temp_package";
import { storageDestinationRoot } from "./connection_config";
import { buildEnvironmentMalloyConfig } from "./connection";
import {
   deadInstanceClosed,
   type DuckDBActiveInstance,
} from "../duckdb/duckdb_hard_close";
import {
   heldDownConnections,
   withDuckDBIsolationScope,
} from "../duckdb/duckdb_instance_sharing";
import {
   EnvironmentStore,
   unrecoverableEntries,
} from "../server_root/environment_store";
import { parseEnvironmentName } from "../core/identity";

/**
 * `/status` `unrecoverable` and strict liveness read one list, so the probe
 * answers 503 for a connection exactly while the list is non-empty. Each
 * connection here is held down by a real death.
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
   restoreSettings = installSettings({
      cwd: serverRoot,
      env: { PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "true" },
   }).restore;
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

const environmentOf = (name: string) =>
   store!.getEnvironment(parseEnvironmentName(name), false);
const environmentPathOf = async (name: string) =>
   (await environmentOf(name)).getEnvironmentPath();

/** What each of the two computations of `/status` reports, which must agree. */
async function listed() {
   const snapshot = (await store!.getStatus()).unrecoverable;
   const fresh = (await store!.computeStatusFromListings()).unrecoverable;
   expect(fresh).toEqual(snapshot);
   return snapshot;
}

async function holdDown(
   name: string,
   scope?: {
      owner: "environment" | "destination" | "package" | "session";
      root: string;
      kind?: string;
   },
) {
   const dir = fs.mkdtempSync(path.join(root, "files-"));
   const held = await holdDownConnection(
      dir,
      name,
      scope && { kind: "duckdb", ...scope },
   );
   released.push(held.release);
   return held;
}

/** The strict liveness probe's status code, with the server's wiring: the probe is given the store's list. */
async function strictLiveness(): Promise<number> {
   const app = express();
   registerHealthEndpoints(app, {
      unrecoverable: () => store!.getUnrecoverable(),
   });
   return (await request(app).get("/health/liveness?strict=true")).status;
}

/** The probe and the list must agree: 503 exactly while the list is non-empty. */
async function expectProbeFollowsList(): Promise<unknown> {
   const list = await listed();
   expect(await strictLiveness()).toBe(list ? 503 : 200);
   return list;
}

/** Make `connections` the environment's current config, as an edit does: its generation is swapped for a new one. */
async function configure(
   name: string,
   connections: Array<{
      name: string;
      type: "duckdb";
      duckdbConnection: { setupSQL: string };
   }>,
) {
   const environment = await environmentOf(name);
   environment.updateConnections(
      buildEnvironmentMalloyConfig(
         connections,
         environment.getEnvironmentPath(),
      ),
   );
}

/** A fresh connection `name` in the environment's scope on a file of its own: a config edit that brings it back, through a generation that `current` says still serves. */
async function reopenedOnAnotherFile(
   environmentPath: string,
   name: string,
   current?: () => boolean,
) {
   const dir = fs.mkdtempSync(path.join(root, "edited-"));
   const connection = withDuckDBIsolationScope(
      { owner: "environment", root: environmentPath, kind: "duckdb", current },
      () =>
         new DuckDBConnection({
            name,
            databasePath: path.join(dir, "edited.duckdb"),
         }),
   );
   wrappers.push(connection);
   await connection.runSQL("SELECT 1");
}

describe("/status unrecoverable", () => {
   it("is absent while nothing is held down", async () => {
      const status = await store!.getStatus();
      expect("unrecoverable" in status).toBe(false);
      expect(
         "unrecoverable" in (await store!.computeStatusFromListings()),
      ).toBe(false);
      expect(await expectProbeFollowsList()).toBeUndefined();
   });

   it("lists a held-down connection by environment, kind and name, never by path", async () => {
      const salesPath = await environmentPathOf("sales");
      await configure("sales", [
         {
            name: "lake",
            type: "duckdb",
            duckdbConnection: { setupSQL: "SELECT 1" },
         },
      ]);
      await holdDown("lake", {
         owner: "environment",
         root: salesPath,
         kind: "duckdb",
      });

      expect(await expectProbeFollowsList()).toEqual([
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
      (await environmentOf("ops")).setStorageDestinations([
         {
            name: "warehouse",
            type: "ducklake",
            ducklakeConnection: {
               catalog: {
                  postgresConnection: {
                     host: "127.0.0.1",
                     port: 1,
                     databaseName: "none",
                     userName: "publisher",
                     password: "secret",
                  },
               },
               storage: { bucketUrl: "/tmp/no-such-bucket" },
            },
         },
      ]);
      await holdDown("warehouse", {
         owner: "destination",
         root: storageDestinationRoot(opsPath),
      });

      expect(await expectProbeFollowsList()).toEqual([
         { environment: "ops", kind: "destination", name: "warehouse" },
      ]);
   });

   it("lists a held-down package sandbox by its package name and loaded versionId, once, whatever the sandbox's kind", async () => {
      // A published package is held as a version, which the list reaches too.
      const packagePath = (await environmentOf("sales"))
         .peekVersion("orders", "1.0.0")!
         .getPackagePath();
      await holdDown("duckdb", {
         owner: "package",
         root: packagePath,
         kind: "sandbox",
      });
      await holdDown("duckdb", {
         owner: "package",
         root: packagePath,
         kind: "other",
      });

      expect(await expectProbeFollowsList()).toEqual([
         {
            environment: "sales",
            kind: "package",
            name: "orders",
            versionId: "1.0.0",
         },
      ]);
   });

   it("lists neither, and does not fail the probe, for a scope nothing live owns: a deleted environment, a build session, a connection built outside any scope", async () => {
      await holdDown("gone", {
         owner: "environment",
         root: path.join(root, "deleted-env"),
      });
      await holdDown("session", {
         owner: "session",
         root: path.join(root, "work"),
         kind: "session",
      });
      await holdDown("bare");
      // Held down all the same: the log and the abandoned-instances gauge keep them.
      expect(heldDownConnections()).toHaveLength(3);

      expect(await expectProbeFollowsList()).toBeUndefined();
   });

   it("drops a connection the config no longer names from the list and the probe, and lists it again when the config names it", async () => {
      const salesPath = await environmentPathOf("sales");
      await configure("sales", [
         {
            name: "lake",
            type: "duckdb",
            duckdbConnection: { setupSQL: "SELECT 1" },
         },
      ]);
      await holdDown("lake", { owner: "environment", root: salesPath });
      expect(await expectProbeFollowsList()).toHaveLength(1);

      // The edit removes it (and a rename is the same): the log keeps the down scope, nothing else does.
      await configure("sales", [
         {
            name: "other",
            type: "duckdb",
            duckdbConnection: { setupSQL: "SELECT 1" },
         },
      ]);
      expect(await expectProbeFollowsList()).toBeUndefined();
      expect(heldDownConnections()).toHaveLength(1);

      await configure("sales", [
         {
            name: "lake",
            type: "duckdb",
            duckdbConnection: { setupSQL: "SELECT 1" },
         },
      ]);
      expect(await expectProbeFollowsList()).toEqual([
         { environment: "sales", kind: "connection", name: "lake" },
      ]);
   });

   it("lists a connection built by the environment's own factory, whose scope kind is its API connection type", async () => {
      const environment = await environmentOf("sales");
      const built = buildEnvironmentMalloyConfig(
         [
            {
               name: "lake",
               type: "duckdb",
               duckdbConnection: { setupSQL: "SELECT 1" },
            },
         ],
         environment.getEnvironmentPath(),
      );
      environment.updateConnections(built);
      const connection = (await built.malloyConfig.connections.lookupConnection(
         "lake",
      )) as DuckDBConnection;
      const dead = (
         DuckDBConnection.activeDBs as Record<string, DuckDBActiveInstance>
      )[(connection as unknown as { shareKey: string }).shareKey];
      // A probe left in an unknown state: the instance is abandoned when it dies.
      await strandInstance(dead);
      const handle = (
         connection as unknown as {
            connection: {
               run(sql: string): Promise<unknown>;
               disconnectSync(): void;
            };
         }
      ).connection;
      const run = handle.run.bind(handle);
      await kill(connection);
      // The kill is faked, so the abandoned instance can be freed once the test is done.
      released.push(() => {
         handle.run = run;
         handle.disconnectSync();
         dead.instance.closeSync();
      });
      expect(await deadInstanceClosed(dead)).toBe("abandoned");

      expect(heldDownConnections().map(({ kind }) => kind)).toEqual(["duckdb"]);
      expect(await expectProbeFollowsList()).toEqual([
         { environment: "sales", kind: "connection", name: "lake" },
      ]);
   });

   it("lists a held scope only for the connection type it was held as, never for a same-named connection of another type", async () => {
      const salesPath = await environmentPathOf("sales");
      await configure("sales", [
         {
            name: "lake",
            type: "duckdb",
            duckdbConnection: { setupSQL: "SELECT 1" },
         },
      ]);
      await holdDown("lake", {
         owner: "environment",
         root: salesPath,
         kind: "ducklake",
      });
      expect(await expectProbeFollowsList()).toBeUndefined();

      await holdDown("lake", {
         owner: "environment",
         root: salesPath,
         kind: "duckdb",
      });
      expect(await expectProbeFollowsList()).toEqual([
         { environment: "sales", kind: "connection", name: "lake" },
      ]);
   });

   it("clears the list and the probe with a config edit that opens the connection on another file, and re-lists it when the edit is reverted; a retired generation draining never re-lists it", async () => {
      const salesPath = await environmentPathOf("sales");
      await configure("sales", [
         {
            name: "lake",
            type: "duckdb",
            duckdbConnection: { setupSQL: "SELECT 1" },
         },
      ]);
      const held = await holdDown("lake", {
         owner: "environment",
         root: salesPath,
      });
      expect(await expectProbeFollowsList()).toHaveLength(1);

      // A retired generation's fresh open on another file clears nothing.
      await reopenedOnAnotherFile(salesPath, "lake", () => false);
      expect(await expectProbeFollowsList()).toHaveLength(1);

      await reopenedOnAnotherFile(salesPath, "lake", () => true);
      expect(await expectProbeFollowsList()).toBeUndefined();

      // The retired generation's lookup of the old file is refused, and says nothing.
      const draining = held.open(() => false);
      wrappers.push(draining);
      await expect(draining.runSQL("SELECT 1")).rejects.toBeInstanceOf(
         DuckDBInstanceUnrecoverableError,
      );
      expect(await expectProbeFollowsList()).toBeUndefined();

      // The edit reverted: the current generation's lookup of the same file lists it again.
      const reverted = held.open(() => true);
      wrappers.push(reverted);
      await expect(reverted.runSQL("SELECT 1")).rejects.toBeInstanceOf(
         DuckDBInstanceUnrecoverableError,
      );
      expect(await expectProbeFollowsList()).toHaveLength(1);
   });

   it("names no versionId for a package held in the single unversioned slot, and one entry per loaded version", () => {
      const environment = (
         at: Record<string, { name: string; versionId?: string }>,
      ) =>
         ({
            getEnvironmentPath: () => "/env",
            hasStorageDestination: () => false,
            listApiConnections: () => [],
            loadedPackageAt: (dir: string) => at[dir],
         }) as never;
      const held = ["/p", "/p@1", "/p@2"].map((root) => ({
         owner: "package" as const,
         root,
         connection: "duckdb",
         kind: "sandbox",
      }));
      expect(
         unrecoverableEntries(held, [
            [
               "sales",
               environment({
                  "/p": { name: "orders" },
                  "/p@1": { name: "orders", versionId: "1.0.0" },
                  "/p@2": { name: "orders", versionId: "2.0.0" },
               }),
            ],
         ]),
      ).toStrictEqual([
         { environment: "sales", kind: "package", name: "orders" },
         {
            environment: "sales",
            kind: "package",
            name: "orders",
            versionId: "1.0.0",
         },
         {
            environment: "sales",
            kind: "package",
            name: "orders",
            versionId: "2.0.0",
         },
      ]);
   });
});

describe("/status connections", () => {
   it("lists a brokered connection under connections, and has no databases block", async () => {
      const config = buildEnvironmentMalloyConfig(
         [
            {
               name: "pg_status",
               type: "postgres",
               postgresConnection: {
                  host: "127.0.0.1",
                  port: 1,
                  databaseName: "status_db",
               },
            },
         ],
         root,
         false,
         { environmentName: "env_status_block" },
      );
      try {
         await new Promise((r) => setTimeout(r, 20));
         const status = await store!.getStatus();
         expect(
            status.connections?.filter(
               (c) => c.environment === "env_status_block",
            ),
         ).toEqual([
            expect.objectContaining({
               environment: "env_status_block",
               connection: "pg_status",
            }),
         ]);
         expect(status).not.toHaveProperty("databases");
      } finally {
         await config.releaseConnections();
      }
   });
});
