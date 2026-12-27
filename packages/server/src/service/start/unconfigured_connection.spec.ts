// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A model that names a connection which its environment does not have: nothing is
 * published, and a version that is stored answers again once there is one.
 */

import { unloadVersion } from "../../test_helpers/unload_version";
import { afterEach, beforeEach, expect, it } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import { internalErrorToHttpError, ModelCompilationError } from "../../errors";
import { answerTo } from "../../test_helpers/every_query";
import { type HeldServer, heldServer } from "../../test_helpers/held_server";
import { pollUntil } from "../../test_helpers/poll";
import { writePackageFiles } from "../../test_helpers/temp_package";
import { buildEnvironmentMalloyConfig } from "../connections/connection";
import { parsePackageName } from "../core/identity";
import { withModel } from "../package/load_package";
import { packageLoadProblems } from "../server_root/environment_store";

const KEY = ["pkg", "1.0.0"] as const;
const NAME = { environmentName: "e1", packageName: "pkg", versionId: "1.0.0" };
const FILES = {
   "here.malloy": "source: here is warehouse.sql('SELECT 1 AS id')",
   "there.malloy": "source: there is other.sql('SELECT 2 AS id')",
};
const OTHER = {
   name: "other",
   type: "duckdb",
   duckdbConnection: { setupSQL: "SELECT 1" },
} as never;
const WAREHOUSE = {
   name: "warehouse",
   type: "duckdb",
   duckdbConnection: { setupSQL: "SELECT 1" },
} as never;

let stand: HeldServer;
beforeEach(async () => {
   stand = await heldServer(undefined, undefined, [OTHER]);
});
afterEach(() => stand.close());

const environment = () => stand.server.environment;
const versions = () => environment().getVersionService()!;
const configure = (...connections: never[]) =>
   environment().updateConnections(
      buildEnvironmentMalloyConfig(connections, stand.directory),
   );
const ask = async (file: "here" | "there") => {
   const { loaded } = (await versions().getLoaded(...KEY))!;
   return withModel(loaded, `${file}.malloy`, (model) =>
      answerTo(model!, `run: ${file} -> { select: id }`),
   );
};

it("is not published, accepted or not, and the answer names those that there are", async () => {
   configure(WAREHOUSE);
   const source = path.join(stand.directory, "source");
   writePackageFiles(source, FILES, {
      manifest: { name: "pkg", version: "1.0.0" },
   });
   for (const accepted of [false, true]) {
      const error = await versions()
         .publish(
            "pkg",
            (to) => fs.promises.cp(source, to, { recursive: true }),
            { sourceLocation: source, promotion: "on-publish", accepted },
         )
         .catch((e: unknown) => e);
      expect(error).toBeInstanceOf(ModelCompilationError);
      expect(String(error)).toContain('No connection named "other"');
      expect(String(error)).toContain('configured here are "warehouse"');
   }
   expect(await versions().listAllVersions()).toEqual([]);
}, 60_000);

it.each(["a query", "a reload"])(
   "answers again at %s once the connection is there",
   async (by) => {
      await stand.server.publish(FILES);
      expect(await ask("there")).toMatchObject({ rows: ['{"id":2}'] });
      // As after an upgrade: no contract, and nothing is compiled.
      await stand.server.store.deleteVersionContract("env-1", ...KEY);
      stand.held.release(NAME);
      unloadVersion(environment(), ...KEY);
      for (const file of fs.readdirSync(stand.directory)) {
         fs.rmSync(path.join(stand.directory, file), { recursive: true });
      }
      configure(WAREHOUSE);
      expect(await ask("here")).toMatchObject({ rows: ['{"id":1}'] });
      const refused = await ask("there");
      expect(refused).toMatchObject({
         refused: { message: 'No connection named "other" found in config' },
      });
      // A caller of a query is not told what else there is.
      expect(JSON.stringify(refused)).not.toContain("warehouse");

      configure(WAREHOUSE, OTHER);
      if (by === "a reload") {
         await environment().recheckVersion(...KEY, "reload");
         expect(await ask("there")).toMatchObject({ rows: ['{"id":2}'] });
         return;
      }
      // The first after the edit has it read; none waits for that.
      await pollUntil(async () => "rows" in ((await ask("there")) as object));
   },
   90_000,
);

it("is named by a start that finds the version, as one that no later try helps", async () => {
   await stand.server.publish(FILES);
   await stand.server.store.deleteVersionContract("env-1", ...KEY);
   configure(WAREHOUSE);
   await stand.restart();
   const start = { workers: 1, timeoutMs: 60_000, ended: () => {} };
   await stand.held.captureFound(start);

   const told = packageLoadProblems("e1", environment());
   expect(told).toMatchObject([{ versionId: "1.0.0" }]);
   expect(told[0]).not.toHaveProperty("transient");
   expect(told[0].message).toContain(
      'reads the connection "other", which its environment does not have',
   );
   expect(told[0].message).not.toContain("did not answer");
   expect(await ask("here")).toMatchObject({ rows: ['{"id":1}'] });
}, 60_000);

it("of a package with no version, is told to its author with its line and the connections that there are", async () => {
   configure(WAREHOUSE);
   const folder = path.join(stand.directory, "live-source");
   writePackageFiles(folder, FILES, { manifest: { name: "live" } });
   await environment().setLiveRoot("live", folder);
   const load = async (reload: boolean) =>
      environment().getPackage(parsePackageName("live"), reload);
   const askOf = async (file: "here" | "there") =>
      withModel(await load(false), `${file}.malloy`, (model) =>
         answerTo(model!, `run: ${file} -> { select: id }`),
      );
   await environment().addPackage("live");

   expect(await askOf("here")).toMatchObject({ rows: ['{"id":1}'] });
   const refused = await withModel(await load(false), "there.malloy", (model) =>
      internalErrorToHttpError(model!.getCompilationError()!),
   );
   expect(refused).toMatchObject({
      status: 424,
      json: { message: 'No connection named "other" found in config' },
   });
   expect(JSON.stringify(refused)).not.toContain("warehouse");
   const [told, ...more] = environment().getUnreadTables();
   expect(more).toEqual([]);
   expect(told).toMatchObject({ packageName: "live", serving: true });
   expect(told.message).toContain("there.malloy");
   expect(told.message).toContain("other.sql('SELECT 2 AS id')");
   expect(told.message).toContain('configured here are "warehouse"');

   configure(WAREHOUSE, OTHER);
   await load(true);
   expect(await askOf("there")).toMatchObject({ rows: ['{"id":2}'] });
   expect(environment().getUnreadTables()).toEqual([]);
}, 60_000);
