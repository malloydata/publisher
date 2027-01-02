// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A version whose index.malloy says which of its sources callers may see: while it
 * cannot be read the version shows and answers nothing, never everything, and where it
 * does not compile the version is refused.
 */

import { unloadVersion } from "../../test_helpers/unload_version";
import { afterEach, beforeEach, expect, it } from "bun:test";
import * as fs from "fs";
import { cp } from "fs/promises";
import * as path from "path";
import {
   internalErrorToHttpError,
   VersionLoadRefusedError,
} from "../../errors";
import { answerTo } from "../../test_helpers/every_query";
import { type HeldServer, heldServer } from "../../test_helpers/held_server";
import { writePackageFiles } from "../../test_helpers/temp_package";
import type { StartingEnvironment } from "../environment/environment";
import { withModel } from "../package/load_package";
import type { Package } from "../package/package";

const FILES = {
   "customers.malloy": `source: customers is warehouse.table('customers')`,
   "orders.malloy": `source: orders is warehouse.table('orders')`,
};
const INDEX = `import "customers.malloy"\nexport { customers }`;
const NAME = { environmentName: "e1", packageName: "pkg", versionId: "1.0.0" };
const KEY = ["pkg", "1.0.0"] as const;

let stand: HeldServer;
let told: Partial<StartingEnvironment>;
beforeEach(async () => {
   told = {};
   stand = await heldServer(undefined, () => told);
});
afterEach(() => stand.close());

const versions = () => stand.server.environment.getVersionService()!;
const now = async () => (await versions().getLoaded(...KEY))!.loaded;
const rename = (from: string, to: string) =>
   stand.server.warehouse.runSQL(`ALTER TABLE ${from} RENAME TO ${to}`);

const thrownBy = (run: Promise<unknown>) =>
   run.then(
      () => undefined,
      (error: unknown) => error,
   );

/** Publishes it as one that its host accepted. */
async function publish(
   index: string,
   { file = "index.malloy", version = "1.0.0", manifest = {} } = {},
): Promise<Package> {
   const source = path.join(stand.directory, "source", version);
   writePackageFiles(
      source,
      { ...FILES, [file]: index },
      { manifest: { name: KEY[0], version, ...manifest } },
   );
   const { loaded } = await versions().publish(
      KEY[0],
      (staging) => cp(source, staging, { recursive: true }),
      { sourceLocation: source, promotion: "on-publish", accepted: true },
   );
   return loaded;
}

/** The sources that the package lists to a caller, and those that a query by name gets an answer of. */
async function shown(pkg: Package, curation = "index.malloy") {
   const answered: string[] = [];
   for (const name of ["customers", "orders"]) {
      for (const file of [curation, `${name}.malloy`]) {
         const answer = await withModel(pkg, file, (model) =>
            model
               ? answerTo(model, `run: ${name} -> { aggregate: n is count() }`)
               : undefined,
         ).catch(() => undefined);
         if (answer && "rows" in (answer as object)) answered.push(name);
      }
   }
   const listed = (await pkg.getSurfaceEntities()).flatMap(
      ({ sources }) => sources?.map(({ name }) => name) ?? [],
   );
   return { listed: [...new Set(listed)], answered: [...new Set(answered)] };
}
const NOTHING = { listed: [], answered: [] };

/** What a caller hears of a version whose curation cannot be read. */
async function expectUnavailable() {
   const { status, json } = internalErrorToHttpError(
      (await thrownBy(now())) as Error,
      { log: false },
   );
   expect({ status, reason: json.reason, detail: json.detail }).toEqual({
      status: 503,
      reason: "CONTRACT_UNAVAILABLE",
      detail: { reason: "table_unreadable" },
   });
   expect(JSON.stringify(json)).not.toContain("'customers'");
   expect((await statusEntry())!).toMatchObject({
      loaded: false,
      saved: false,
      notLoadedReason: "load_failed",
   });
}
const statusEntry = async () =>
   (
      (await stand.server.environment.describeForStatus({})).packages as {
         versionId?: string;
      }[]
   ).find(({ versionId }) => versionId === KEY[1]);

it.each([
   ["index.malloy", {}],
   ["surface.malloy", { explores: ["surface.malloy"] }],
])(
   "answers 503 while its %s cannot be read, then shows what it exports",
   async (file, manifest) => {
      await rename("customers", "hidden");
      const pkg = await publish(INDEX, { file, manifest });
      expect(await shown(pkg, file)).toEqual(NOTHING);
      await expectUnavailable();

      // Loaded from its row, as one that nothing is held of, and captured again.
      stand.held.release(NAME);
      unloadVersion(stand.server.environment, ...KEY);
      await expectUnavailable();
      await stand.held.tryNow(NAME);
      await expectUnavailable();

      await rename("hidden", "customers");
      await stand.held.tryNow(NAME);
      const { listed, answered } = await shown(await now(), file);
      expect(listed).toContain("customers");
      expect(answered).toEqual(["customers"]);
      expect((await statusEntry())!).toMatchObject({
         loaded: true,
         saved: true,
      });
   },
   90_000,
);

it("goes on answering when what the index reads is gone later", async () => {
   const pkg = await publish(INDEX);
   await rename("customers", "hidden");
   await stand.held.tryNow(NAME);
   expect(await now()).toBe(pkg);
   expect((await shown(pkg)).listed).toEqual(["customers"]);
}, 90_000);

it("loads a version again when it is unarchived, before a request names it", async () => {
   await publish(INDEX);
   await publish(INDEX, { version: "2.0.0" });
   await versions().setArchived(...KEY, true);
   expect(stand.held.get(NAME)).toBeUndefined();
   expect(await statusEntry()).toMatchObject({
      loaded: false,
      notLoadedReason: "archived",
   });
   await versions().setArchived(...KEY, false);
   expect(await statusEntry()).toMatchObject({ loaded: true, saved: true });
}, 90_000);

const BROKEN = `import "customers.malloy"
export { customers }
source: broken is nothing_of_that_name`;

it.each([
   ["index.malloy", {}],
   ["surface.malloy", { explores: ["surface.malloy"] }],
])(
   "refuses a publish whose %s does not compile, though its host accepted it, and what answered stays latest",
   async (file, manifest) => {
      const pkg = await publish(INDEX);
      const refused = await thrownBy(
         publish(BROKEN, { file, version: "2.0.0", manifest }),
      );
      const { status, json } = internalErrorToHttpError(refused as Error, {
         log: false,
      });
      expect({ status, reason: json.reason }).toEqual({
         status: 422,
         reason: "VERSION_LOAD_REFUSED",
      });
      expect(json.inputFindings).toMatchObject([
         { code: "load-curation-refused", location: { sourceName: file } },
      ]);
      expect(JSON.stringify(json)).not.toContain(stand.directory);
      expect(
         (await versions().registeredVersions()).map((row) => row.versionId),
      ).toEqual(["1.0.0"]);
      expect((await versions().getLoaded(KEY[0]))!.loaded).toBe(pkg);
      expect(stand.held.all()).toHaveLength(1);
   },
   90_000,
);

it("answers 422 for a version in the store whose index does not compile, until another is published", async () => {
   await publish(INDEX);
   const folder = path.join(stand.directory, "broken");
   writePackageFiles(
      folder,
      { ...FILES, "index.malloy": BROKEN },
      { manifest: { name: KEY[0], version: KEY[1] } },
   );
   // As a new release finds it that compiles its files otherwise.
   told = { folderOf: async () => folder };
   for (const each of fs.readdirSync(stand.directory)) {
      if (!["broken", "source"].includes(each)) {
         fs.rmSync(path.join(stand.directory, each), { recursive: true });
      }
   }
   stand.held.release(NAME);
   unloadVersion(stand.server.environment, ...KEY);
   // The request that loads it, and one that finds it so.
   for (let i = 0; i < 2; i++) {
      const refused = await thrownBy(now());
      expect(refused).toBeInstanceOf(VersionLoadRefusedError);
      expect((refused as Error).message).not.toContain(stand.directory);
   }
   expect(stand.held.get(NAME)).toMatchObject({
      state: "failed",
      isRefused: true,
   });
   const said = JSON.stringify(
      await stand.server.environment.describeServingState(KEY[0]),
   );
   expect(said).toContain("load_failed");
   expect(said).toContain("load-curation-refused");
   expect(said).not.toContain("nothing_of_that_name");
}, 90_000);
