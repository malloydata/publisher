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
      await holdDown("lake", {
         owner: "environment",
         root: salesPath,
         kind: "ducklake",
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
      await holdDown("warehouse", {
         owner: "destination",
         root: storageDestinationRoot(opsPath),
      });

      expect(await expectProbeFollowsList()).toEqual([
         { environment: "ops", kind: "destination", name: "warehouse" },
      ]);
   });

   it("lists a held-down package sandbox by its package name, once, whatever the sandbox's kind", async () => {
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
         { environment: "sales", kind: "package", name: "orders" },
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

   it("lists two connection types under one name and root once", async () => {
      const salesPath = await environmentPathOf("sales");
      await holdDown("lake", {
         owner: "environment",
         root: salesPath,
         kind: "duckdb",
      });
      await holdDown("lake", {
         owner: "environment",
         root: salesPath,
         kind: "ducklake",
      });
      expect(await expectProbeFollowsList()).toEqual([
         { environment: "sales", kind: "connection", name: "lake" },
      ]);
   });

   it("clears the list and the probe with a config edit that opens the connection on another file, and re-lists it when the edit is reverted; a retired generation draining never re-lists it", async () => {
      const salesPath = await environmentPathOf("sales");
      const held = await holdDown("lake", {
         owner: "environment",
         root: salesPath,
      });
      expect(await expectProbeFollowsList()).toHaveLength(1);

      await reopenedOnAnotherFile(salesPath, "lake");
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
});
