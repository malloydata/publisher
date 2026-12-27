// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Re-checks of one version are single-flight: a second joins the one
 * running. A timed re-check scheduled for a copy that left service before it
 * reached the locks checks nothing and rejects, which is right for the timer
 * but was the answer a route that joined it got too: a 500. The joiner now
 * runs its own re-check instead.
 */
import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import { Environment } from "./environment";
import type { Package } from "../package/package";
import { DuckDBConnection } from "../../storage/duckdb/DuckDBConnection";
import type { ResourceRepository } from "../../storage/DatabaseInterface";
import {
   disposeTempStorage,
   openTempStorage,
} from "../../test_helpers/temp_storage";

const PKG = "sales";

let root: string;
let envPath: string;
let db: DuckDBConnection;
let repo: ResourceRepository;
let env: Environment;

beforeEach(async () => {
   ({ root, envPath, db, repo } = await openTempStorage("recheck-join-", {
      id: "env-1",
      name: "testEnv",
   }));
   env = await Environment.create("testEnv", envPath, []);
   env.bindVersions(repo, "env-1", {
      downloaderFor: (_packageName, location) => async (stagingPath) => {
         await fs.promises.cp(location, stagingPath, { recursive: true });
      },
   });
   const dir = path.join(root, "sources", "1.0.0");
   fs.mkdirSync(dir, { recursive: true });
   fs.writeFileSync(
      path.join(dir, "publisher.json"),
      JSON.stringify({ name: PKG, version: "1.0.0" }),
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
});

afterEach(async () => {
   await env.closeAllConnections();
   await disposeTempStorage({ db, root });
});

describe("a route's re-check that joins a timed one", () => {
   it("runs its own when the timed one finds its copy gone", async () => {
      let release!: () => void;
      const held = env.withPackageLock(
         PKG,
         () => new Promise<void>((r) => (release = r)),
      );
      await new Promise((r) => setTimeout(r, 10)); // the lock is held
      // Scheduled for a copy that is no longer the one served.
      const gone = {} as Package;
      const timed = env
         .recheckVersion(PKG, "1.0.0", "timer", gone)
         .catch((error: unknown) => error);
      const route = env
         .recheckVersion(PKG, "1.0.0", "route")
         .catch((error: unknown) => error);
      await new Promise((r) => setTimeout(r, 10)); // both wait on the lock
      release();
      await held;

      expect(await timed).toBeInstanceOf(Error);
      const answered = await route;
      expect(answered).not.toBeInstanceOf(Error);
      expect((answered as Package).getVersionId()).toBe("1.0.0");
   });
});
