// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A package delete takes every version's lock, under the package's lock,
 * before it removes anything. It used to hold only the package
 * lock, so what holds only a version's lock (a re-check loading the version
 * beside its served copy, a contract capture, a manifest bind) ran on while
 * the delete removed the version's rows, files and copies under it.
 */
import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import { Environment } from "./environment";
import { DuckDBConnection } from "../storage/duckdb/DuckDBConnection";
import type { ResourceRepository } from "../storage/DatabaseInterface";
import {
   disposeTempStorage,
   openTempStorage,
} from "../test_helpers/temp_storage";

const PKG = "sales";

let root: string;
let envPath: string;
let db: DuckDBConnection;
let repo: ResourceRepository;
let env: Environment;

async function publish(version: string) {
   const dir = path.join(root, "sources", version);
   fs.mkdirSync(dir, { recursive: true });
   fs.writeFileSync(
      path.join(dir, "publisher.json"),
      JSON.stringify({ name: PKG, version }),
   );
   fs.writeFileSync(
      path.join(dir, "model.malloy"),
      `source: numbers is duckdb.sql("SELECT 1 AS answer")\n`,
   );
   await env.getVersionService()!.publish(
      PKG,
      async (stagingPath) => {
         await fs.promises.cp(dir, stagingPath, { recursive: true });
      },
      { sourceLocation: dir, promotion: "on-publish" },
   );
}

beforeEach(async () => {
   ({ root, envPath, db, repo } = await openTempStorage(
      "delete-version-locks-",
      { id: "env-1", name: "testEnv" },
   ));
   env = await Environment.create("testEnv", envPath, []);
   env.bindVersions(repo, "env-1", {
      downloaderFor: (_packageName, location) => async (stagingPath) => {
         await fs.promises.cp(location, stagingPath, { recursive: true });
      },
   });
   await publish("1.0.0");
   await publish("2.0.0");
});

afterEach(async () => {
   await env.closeAllConnections();
   await disposeTempStorage({ db, root });
});

describe("a package delete", () => {
   it("waits for what holds one of its versions' locks", async () => {
      const versions = env.getVersionService()!;
      let release!: () => void;
      const held = versions.withVersionLock(
         PKG,
         "1.0.0",
         () => new Promise<void>((r) => (release = r)),
      );
      // The delete's attempt at that version's lock.
      let attempted!: () => void;
      const deleteAttemptedLock = new Promise<void>((r) => (attempted = r));
      const realLock = versions.withVersionLock.bind(versions);
      const lock = spyOn(versions, "withVersionLock").mockImplementation(
         ((...args: Parameters<typeof realLock>) => {
            if (args[1] === "1.0.0") attempted();
            return realLock(...args);
         }) as typeof realLock,
      );
      let deleted = false;
      const deleting = env.deletePackage(PKG).then(() => {
         deleted = true;
      });
      try {
         await Promise.race([
            deleteAttemptedLock,
            deleting.then(() => {
               throw new Error("the delete finished without the version lock");
            }),
         ]);
         // Waiting at the lock: nothing is removed yet.
         await new Promise((r) => setTimeout(r, 20));
         expect(deleted).toBe(false);
         expect(fs.existsSync(path.join(envPath, PKG))).toBe(true);
      } finally {
         release();
         lock.mockRestore();
      }

      await held;
      await deleting;
      expect(deleted).toBe(true);
      expect(fs.existsSync(path.join(envPath, PKG))).toBe(false);
   });
});
