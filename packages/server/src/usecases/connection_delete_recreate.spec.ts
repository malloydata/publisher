// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { DuckDBInstance } from "@duckdb/node-api";
import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { ConnectionService } from "./connections";
import type { Environment } from "../service/environment/environment";
import { EnvironmentStore } from "../service/server_root/environment_store";
import { installSettings } from "../test_helpers/settings_env";
import { parseEnvironmentName } from "../service/core/identity";
import { startedStore } from "../test_helpers/started_store";

/**
 * Deleting a DuckDB connection used to remove `<name>.duckdb` on the 30 s
 * timer that releases the deleted generation, by name. A connection recreated
 * under the same name inside that window opened the deleted database (and
 * joined its still-open instance), then lost its own file when the timer ran.
 * The delete now moves the file aside at once and retires the instance, so
 * the recreated connection starts empty and keeps what it writes.
 */

const ENV = "duck_delete_env";
let root: string;
let store: EnvironmentStore | undefined;
let restoreSettings: (() => void) | undefined;

beforeEach(() => {
   root = fs.realpathSync(
      fs.mkdtempSync(path.join(os.tmpdir(), "duck-delete-")),
   );
   fs.mkdirSync(path.join(root, "server"));
   restoreSettings = installSettings({
      cwd: path.join(root, "server"),
      env: { PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "true" },
   }).restore;
});

afterEach(async () => {
   if (store) {
      for (const env of store.getLoadedEnvironments()) {
         await env.closeAllConnections();
      }
      await (
         store as unknown as { storageManager: { close(): Promise<void> } }
      ).storageManager.close();
      store = undefined;
   }
   restoreSettings?.();
   restoreSettings = undefined;
   fs.rmSync(root, { recursive: true, force: true });
});

const duck = (name: string) =>
   ({
      name,
      type: "duckdb",
      duckdbConnection: { setupSQL: "SELECT 1" },
   }) as never;

/** Run the release the 30 s drain timer would run, now. */
function fireDrainTimer(env: Environment): Promise<void> {
   return (
      env as unknown as {
         releaseAllRetiredConnectionGenerations(): Promise<void>;
      }
   ).releaseAllRetiredConnectionGenerations();
}

async function tableCount(
   env: Environment,
   connection: string,
   table: string,
): Promise<number> {
   const c = await env.getMalloyConnection(connection);
   const result = await c.runSQL(
      `SELECT count(*) AS n FROM information_schema.tables WHERE table_name = '${table}'`,
   );
   return Number((result.rows[0] as { n: unknown }).n);
}

describe("deleting a DuckDB connection, then recreating it", () => {
   it("starts the recreated connection empty, and keeps its file when the deleted generation is released", async () => {
      store = startedStore(new EnvironmentStore(path.join(root, "server")));
      await store.finishedInitialization;
      await store.addEnvironment({
         name: ENV,
         connections: [duck("x")],
      } as never);
      const env = await store.getEnvironment(parseEnvironmentName(ENV));
      const dir = (env as unknown as { environmentPath: string })
         .environmentPath;
      const file = path.join(dir, "x.duckdb");

      const deleted = await env.getMalloyConnection("x");
      await deleted.runSQL("CREATE TABLE deleted_data AS SELECT 42 AS v");

      const service = new ConnectionService(store);
      await service.deleteConnection(ENV, "x");
      // Moved aside at once where an open file can be renamed; on Windows it
      // moves once the deleted generation's instance has closed.
      if (process.platform !== "win32") expect(fs.existsSync(file)).toBe(false);
      await service.addConnection(ENV, "x", duck("x"));

      // The recreated connection waits for the deleted generation's instance
      // to close, which its drain timer does, then opens the path afresh.
      const recreated = tableCount(env, "x", "deleted_data");
      await fireDrainTimer(env);
      expect(await recreated).toBe(0);

      const live = await env.getMalloyConnection("x");
      await live.runSQL("CREATE TABLE kept AS SELECT 7 AS v");
      await live.runSQL("CHECKPOINT");
      await fireDrainTimer(env);

      expect(fs.existsSync(file)).toBe(true);
      expect(await tableCount(env, "x", "kept")).toBe(1);
      // The deleted database was moved aside and is gone once released.
      expect(fs.readdirSync(path.join(dir, ".retired"))).toEqual([]);
   });

   it("starts the recreated connection empty where an open file cannot be renamed", async () => {
      store = startedStore(new EnvironmentStore(path.join(root, "server")));
      await store.finishedInitialization;
      await store.addEnvironment({
         name: ENV,
         connections: [duck("x")],
      } as never);
      const env = await store.getEnvironment(parseEnvironmentName(ENV));
      const dir = (env as unknown as { environmentPath: string })
         .environmentPath;
      const file = path.join(dir, "x.duckdb");
      const deleted = await env.getMalloyConnection("x");
      await deleted.runSQL("CREATE TABLE deleted_data AS SELECT 42 AS v");

      // As on Windows: the open database cannot be renamed at the delete,
      // nor (here) at the release, so the reopen must move it first.
      const rename = fs.promises.rename.bind(fs.promises);
      let refused = 0;
      const spy = spyOn(fs.promises, "rename").mockImplementation(
         async (from, to) => {
            if (from === file && refused < 2) {
               refused++;
               throw Object.assign(new Error("EBUSY: resource busy"), {
                  code: "EBUSY",
               });
            }
            return rename(from, to);
         },
      );
      try {
         const service = new ConnectionService(store);
         await service.deleteConnection(ENV, "x");
         expect(refused).toBe(1);
         expect(fs.existsSync(file)).toBe(true);
         await service.addConnection(ENV, "x", duck("x"));

         const recreated = tableCount(env, "x", "deleted_data");
         await fireDrainTimer(env);
         expect(await recreated).toBe(0);
         expect(refused).toBe(2);

         const live = await env.getMalloyConnection("x");
         await live.runSQL("CREATE TABLE kept AS SELECT 7 AS v");
         await live.runSQL("CHECKPOINT");
         expect(fs.existsSync(file)).toBe(true);
         expect(await tableCount(env, "x", "kept")).toBe(1);
         expect(fs.readdirSync(path.join(dir, ".retired"))).toEqual([]);
      } finally {
         spy.mockRestore();
      }
   });

   it("starts the recreated connection empty when the deleted one was never opened", async () => {
      store = startedStore(new EnvironmentStore(path.join(root, "server")));
      await store.finishedInitialization;
      await store.addEnvironment({
         name: ENV,
         connections: [duck("x")],
      } as never);
      const env = await store.getEnvironment(parseEnvironmentName(ENV));
      const dir = (env as unknown as { environmentPath: string })
         .environmentPath;
      // A database a previous run left, with no instance open on it.
      const seed = await DuckDBInstance.create(path.join(dir, "x.duckdb"));
      const seeding = await seed.connect();
      await seeding.run("CREATE TABLE deleted_data AS SELECT 42 AS v");
      seeding.disconnectSync();
      seed.closeSync();

      const service = new ConnectionService(store);
      await service.deleteConnection(ENV, "x");
      await service.addConnection(ENV, "x", duck("x"));
      expect(await tableCount(env, "x", "deleted_data")).toBe(0);
      await fireDrainTimer(env);
      expect(fs.existsSync(path.join(dir, "x.duckdb"))).toBe(true);
   });

   it("never lets a superseded delete's release move a database recreated after a second delete", async () => {
      store = startedStore(new EnvironmentStore(path.join(root, "server")));
      await store.finishedInitialization;
      await store.addEnvironment({
         name: ENV,
         connections: [duck("x")],
      } as never);
      const env = await store.getEnvironment(parseEnvironmentName(ENV));
      const dir = (env as unknown as { environmentPath: string })
         .environmentPath;
      const file = path.join(dir, "x.duckdb");
      const seed = await DuckDBInstance.create(file);
      const seeding = await seed.connect();
      await seeding.run("CREATE TABLE deleted_data AS SELECT 42 AS v");
      seeding.disconnectSync();
      seed.closeSync();

      // The first delete cannot move the file (as on Windows); the second,
      // of the connection recreated meanwhile, moves it.
      const rename = fs.promises.rename.bind(fs.promises);
      let refused = 0;
      const spy = spyOn(fs.promises, "rename").mockImplementation(
         async (from, to) => {
            if (from === file && refused === 0) {
               refused++;
               throw Object.assign(new Error("EBUSY: resource busy"), {
                  code: "EBUSY",
               });
            }
            return rename(from, to);
         },
      );
      try {
         const service = new ConnectionService(store);
         await service.deleteConnection(ENV, "x");
         await service.addConnection(ENV, "x", duck("x"));
         await service.deleteConnection(ENV, "x");
         await service.addConnection(ENV, "x", duck("x"));
         const live = await env.getMalloyConnection("x");
         await live.runSQL("CREATE TABLE kept AS SELECT 7 AS v");
         await live.runSQL("CHECKPOINT");

         // Both deleted generations' releases run now.
         await fireDrainTimer(env);
         expect(refused).toBe(1);
         expect(fs.existsSync(file)).toBe(true);
         expect(await tableCount(env, "x", "kept")).toBe(1);
         expect(await tableCount(env, "x", "deleted_data")).toBe(0);
      } finally {
         spy.mockRestore();
      }
   });

   it("never lets a release paused mid-move take a database deleted and recreated meanwhile", async () => {
      store = startedStore(new EnvironmentStore(path.join(root, "server")));
      await store.finishedInitialization;
      await store.addEnvironment({
         name: ENV,
         connections: [duck("x")],
      } as never);
      const env = await store.getEnvironment(parseEnvironmentName(ENV));
      const dir = (env as unknown as { environmentPath: string })
         .environmentPath;
      const file = path.join(dir, "x.duckdb");
      const seed = await DuckDBInstance.create(file);
      const seeding = await seed.connect();
      await seeding.run("CREATE TABLE deleted_data AS SELECT 42 AS v");
      seeding.disconnectSync();
      seed.closeSync();

      // The first delete cannot move the file (as on Windows), so its
      // release retries the move; that retry pauses in its mkdir.
      const rename = fs.promises.rename.bind(fs.promises);
      let refused = 0;
      const renameSpy = spyOn(fs.promises, "rename").mockImplementation(
         async (from, to) => {
            if (from === file && refused === 0) {
               refused++;
               throw Object.assign(new Error("EBUSY: resource busy"), {
                  code: "EBUSY",
               });
            }
            return rename(from, to);
         },
      );
      const mkdir = fs.promises.mkdir.bind(fs.promises);
      let firstRetiredDir: string | undefined;
      let resume!: () => void;
      const resumed = new Promise<void>((resolve) => (resume = resolve));
      let paused!: () => void;
      const pausedAtRelease = new Promise<void>(
         (resolve) => (paused = resolve),
      );
      const mkdirSpy = spyOn(fs.promises, "mkdir").mockImplementation((async (
         target: fs.PathLike,
         options?: fs.MakeDirectoryOptions,
      ) => {
         const dirPath = String(target);
         if (dirPath.includes(".retired")) {
            if (firstRetiredDir === undefined) firstRetiredDir = dirPath;
            else if (dirPath === firstRetiredDir) {
               paused();
               await resumed;
            }
         }
         return mkdir(target, options);
      }) as typeof fs.promises.mkdir);
      try {
         const service = new ConnectionService(store);
         await service.deleteConnection(ENV, "x");
         expect(refused).toBe(1);
         await service.addConnection(ENV, "x", duck("x"));

         const releasing = fireDrainTimer(env);
         await pausedAtRelease;
         // Delete and recreate the name while the release is paused.
         const recreating = (async () => {
            await service.deleteConnection(ENV, "x");
            await service.addConnection(ENV, "x", duck("x"));
            const live = await env.getMalloyConnection("x");
            await live.runSQL("CREATE TABLE kept AS SELECT 7 AS v");
            await live.runSQL("CHECKPOINT");
         })();
         // The release holds the connection lock, so the delete waits for
         // it; resume once the recreate is done or plainly waiting.
         await Promise.race([
            recreating,
            new Promise((resolve) => setTimeout(resolve, 1500)),
         ]);
         resume();
         await releasing;
         await recreating;

         expect(fs.existsSync(file)).toBe(true);
         expect(await tableCount(env, "x", "kept")).toBe(1);
         expect(await tableCount(env, "x", "deleted_data")).toBe(0);
      } finally {
         resume();
         mkdirSpy.mockRestore();
         renameSpy.mockRestore();
      }
   });
});
