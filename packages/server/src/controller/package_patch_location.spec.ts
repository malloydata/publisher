// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A PATCH of a package installed from a location, end to end: the controller
 * over a real `Environment` and `Package.create` on temp dirs. A PATCH naming
 * a new location is refused (a location ships as a published version), and
 * leaves the installed package serving. The refusal of a change a reload would
 * discard is judged under the package lock, against the metadata the apply
 * sees, so a PATCH racing a reload is judged against what the reload left.
 */
import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import * as fs from "fs/promises";
import * as os from "os";
import * as path from "path";
import sinon from "sinon";

import type { components } from "../api";
import { InstalledFromLocationError, PackageVersionError } from "../errors";
import { Environment } from "../service/environment/environment";
import type { PackageAdmin } from "../service/server_root/environment_ports";
import { parsePackageName } from "../service/core/identity";
import { fakeOf } from "../test_helpers/store_fakes";
import { testRetrieval } from "../test_helpers/test_retrieval";
import { PackageController } from "./package.controller";

type ApiPackage = components["schemas"]["Package"];

const ROWS = `duckdb.sql("select 1 as id")`;
const V1 = "gs://bucket/pkg___1.0.0.zip";
const V2 = "gs://bucket/pkg___1.0.1.zip";

describe("PATCH of a package installed from a location", () => {
   let rootDir: string;
   let env: Environment;
   let controller: PackageController;
   /** What each location's tree says in its publisher.json. */
   const trees: Record<string, Record<string, unknown>> = {
      [V1]: {
         name: "pkg",
         description: "Sales",
         explores: ["a.malloy"],
         scope: "version",
      },
      [V2]: {
         name: "pkg",
         description: "Sales 1.0.1",
         explores: ["b.malloy"],
      },
   };
   /** Gates a download until resolved, when a test sets it. */
   let downloadGate: Promise<void> | undefined;
   let downloadStarted: () => void = () => {};

   async function writeTree(location: string, into: string): Promise<void> {
      await fs.mkdir(into, { recursive: true });
      await fs.writeFile(
         path.join(into, "publisher.json"),
         JSON.stringify(trees[location]),
      );
      await fs.writeFile(path.join(into, "a.malloy"), `source: a is ${ROWS}\n`);
      await fs.writeFile(path.join(into, "b.malloy"), `source: b is ${ROWS}\n`);
   }

   beforeEach(async () => {
      rootDir = await fs.mkdtemp(path.join(os.tmpdir(), "publisher-loc-"));
      const envPath = path.join(rootDir, "env");
      await fs.mkdir(envPath, { recursive: true });
      env = await Environment.create("testEnv", envPath, []);
      downloadGate = undefined;
      const environmentStore = fakeOf<PackageAdmin>({
         publisherConfigIsFrozen: false,
         getEnvironment: sinon.stub().resolves(env),
         downloadPackageInto: async (
            _env: string,
            _pkg: string,
            location: string,
            target: string,
         ) => {
            downloadStarted();
            await downloadGate;
            await writeTree(location, target);
         },
      });
      controller = new PackageController(
         environmentStore,
         testRetrieval(environmentStore),
      );
      // Installed from V1, as a publish records it.
      await env.installPackage("pkg", (staging) => writeTree(V1, staging), {
         update: { name: "pkg", location: V1 },
      });
   });

   afterEach(async () => {
      await fs.rm(rootDir, { recursive: true, force: true }).catch(() => {});
   });

   const metadata = async () =>
      (
         await env.getPackage(parsePackageName("pkg"), false)
      ).getPackageMetadata();

   it("refuses the whole package sent back with a new location, and keeps V1 serving", async () => {
      const before = await metadata();
      expect(before.description).toBe("Sales");

      const error = await controller
         .updatePackage("testEnv", "pkg", {
            ...before,
            location: V2,
         } as ApiPackage)
         .catch((e: Error) => e);

      expect(error).toBeInstanceOf(PackageVersionError);
      expect((error as PackageVersionError).reason).toBe(
         "PACKAGE_NOT_VERSIONED",
      );
      const after = await metadata();
      expect(after.location).toBe(V1);
      expect(after.description).toBe("Sales");
      expect(after.explores).toEqual(["a.malloy"]);
   });

   it("still accepts a PATCH that sends the installed location back", async () => {
      await controller.updatePackage("testEnv", "pkg", {
         name: "pkg",
         location: V1,
         description: "Sales",
      });
      expect((await metadata()).location).toBe(V1);
   });

   it("accepts the location recorded sent back with userinfo or a fragment, and refuses one with a query, which a signature cannot be told from", async () => {
      const stored = "https://storage.example.com/pkg___1.0.0.zip";
      await env.installPackage("pkg", (staging) => writeTree(V1, staging), {
         update: { name: "pkg", location: stored },
      });

      await controller.updatePackage("testEnv", "pkg", {
         name: "pkg",
         location: `${stored}#f`,
      });
      expect((await metadata()).location).toBe(stored);

      const queried = await controller
         .updatePackage("testEnv", "pkg", {
            name: "pkg",
            location: `${stored}?versionId=2`,
         })
         .catch((e: Error) => e);
      expect((queried as PackageVersionError).reason).toBe(
         "PACKAGE_NOT_VERSIONED",
      );

      const error = await controller
         .updatePackage("testEnv", "pkg", {
            name: "pkg",
            location: "https://storage.example.com/other.zip?sig=abc",
         })
         .catch((e: Error) => e);
      expect((error as PackageVersionError).reason).toBe(
         "PACKAGE_NOT_VERSIONED",
      );
   });

   it("after a restart, judges a PATCH by the location the package records", async () => {
      // A fresh Environment over the same directory: nothing is resident
      // until a request reads it.
      const fresh = await Environment.create(
         "testEnv",
         path.join(rootDir, "env"),
         [],
      );
      const store = fakeOf<PackageAdmin>({
         publisherConfigIsFrozen: false,
         getEnvironment: sinon.stub().resolves(fresh),
         downloadPackageInto: async () => {
            throw new Error("a PATCH must not download");
         },
      });
      const restarted = new PackageController(store, testRetrieval(store));
      expect(fresh.peekPackage("pkg")).toBeUndefined();

      await restarted.updatePackage("testEnv", "pkg", {
         name: "pkg",
         location: V1,
      });
      expect(
         (
            await fresh.getPackage(parsePackageName("pkg"), false)
         ).getPackageMetadata().location,
      ).toBe(V1);

      const other = await Environment.create(
         "testEnv",
         path.join(rootDir, "env"),
         [],
      );
      const otherStore = fakeOf<PackageAdmin>({
         publisherConfigIsFrozen: false,
         getEnvironment: sinon.stub().resolves(other),
      });
      const error = await new PackageController(
         otherStore,
         testRetrieval(otherStore),
      )
         .updatePackage("testEnv", "pkg", { name: "pkg", location: V2 })
         .catch((e: Error) => e);
      expect((error as PackageVersionError).reason).toBe(
         "PACKAGE_NOT_VERSIONED",
      );
   });

   it("after a restart, applies a PATCH that names no location", async () => {
      // A directory registered without a location, as the Console edits its
      // description: the PATCH loads it first, as one naming a location does.
      const localDir = path.join(rootDir, "env", "local");
      await writeTree(V1, localDir);
      await fs.writeFile(
         path.join(localDir, "publisher.json"),
         JSON.stringify({ name: "local", description: "Mine" }),
      );
      await env.addPackage("local");

      const fresh = await Environment.create(
         "testEnv",
         path.join(rootDir, "env"),
         [],
      );
      const store = fakeOf<PackageAdmin>({
         publisherConfigIsFrozen: false,
         getEnvironment: sinon.stub().resolves(fresh),
      });
      const restarted = new PackageController(store, testRetrieval(store));
      expect(fresh.peekPackage("local")).toBeUndefined();
      expect(fresh.peekPackage("pkg")).toBeUndefined();

      await restarted.updatePackage("testEnv", "local", {
         name: "local",
         description: "Mine, edited",
      });
      expect(
         (
            await fresh.getPackage(parsePackageName("local"), false)
         ).getPackageMetadata().description,
      ).toBe("Mine, edited");

      // The installed package, sent back unchanged: accepted, not a 404.
      await restarted.updatePackage("testEnv", "pkg", {
         name: "pkg",
         description: "Sales",
      });
      expect(fresh.peekPackage("pkg")).toBeDefined();
   });

   it("still refuses a change a reload would discard", async () => {
      await expect(
         controller.updatePackage("testEnv", "pkg", {
            name: "pkg",
            description: "Sales, renamed",
         }),
      ).rejects.toBeInstanceOf(InstalledFromLocationError);
      expect((await metadata()).description).toBe("Sales");
   });

   it("judges a PATCH that raced a reload against what the reload left", async () => {
      // V1's location now serves V2's tree (a branch that moved). B reads the
      // package while V1's tree is resident and sends its description back,
      // an echo then. Before B takes the lock, a reload re-fetches the
      // location. B is judged under the lock, against the re-fetched tree,
      // where "Sales" is a change the next reload would discard.
      trees[V1] = trees[V2];
      let releaseDownload!: () => void;
      downloadGate = new Promise((resolve) => (releaseDownload = resolve));
      const reloadDownloading = new Promise<void>(
         (resolve) => (downloadStarted = resolve),
      );
      let reload: Promise<unknown> | undefined;
      const realUpdate = env.updatePackage.bind(env);
      spyOn(env, "updatePackage").mockImplementation(async (...args) => {
         // B has decided, against V1's tree, and is about to apply: the
         // reload starts now.
         reload = controller.reloadPackage("testEnv", "pkg");
         await reloadDownloading;
         releaseDownload();
         return realUpdate(...args);
      });

      const patchB = controller.updatePackage("testEnv", "pkg", {
         name: "pkg",
         description: "Sales",
      });

      const error = await patchB.catch((e: Error) => e);
      expect(error).toBeInstanceOf(InstalledFromLocationError);
      expect((error as Error).message).toContain(`installed from ${V1}`);
      await reload;
      const after = await metadata();
      expect(after.location).toBe(V1);
      expect(after.description).toBe("Sales 1.0.1");
   });
});
