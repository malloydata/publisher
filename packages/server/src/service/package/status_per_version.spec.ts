// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import sinon from "sinon";
import {
   internalErrorToHttpError,
   PackageAdmissionRefusedError,
} from "../../errors";
import { installSettings } from "../../test_helpers/settings_env";
import { startedStore } from "../../test_helpers/started_store";
import { writePackageFiles } from "../../test_helpers/temp_package";
import { testFileURL } from "../../test_helpers/test_file_url";
import { VersionController } from "../../controller/version.controller";
import type { Environment } from "../environment/environment";
import { EnvironmentStore } from "../server_root/environment_store";
import {
   parseEnvironmentName,
   parsePackageName,
   VersionRef,
} from "../core/identity";
import { Package } from "./package";
import { setTransientRetryPolicyForTesting } from "./transient_retry";
import {
   type VersionService,
   VersionService as VersionServiceClass,
} from "../versions/version_service";

/**
 * `/status` tells a host the truth about each version: why one is not loaded
 * (`notLoadedReason`), which version a load is of (`status.loading`), which
 * version a `loadErrors` entry is about, and where the version list itself
 * may be incomplete (`versionsUnread`, `describeError`).
 */

const GOOD = `source: numbers is duckdb.sql("SELECT 1 AS answer")\n`;

let root: string;
let store: EnvironmentStore | undefined;
let restoreSettings: (() => void) | undefined;

async function closeStore(): Promise<void> {
   if (!store) return;
   for (const environment of store.getLoadedEnvironments()) {
      await environment.closeAllConnections();
   }
   await (
      store as unknown as { storageManager: { close(): Promise<void> } }
   ).storageManager.close();
   store = undefined;
}

async function restart(): Promise<void> {
   await closeStore();
   store = startedStore(new EnvironmentStore(path.join(root, "server")));
   await store.finishedInitialization;
}

afterEach(async () => {
   sinon.restore();
   setTransientRetryPolicyForTesting(undefined);
   await closeStore();
   restoreSettings?.();
   restoreSettings = undefined;
   if (root) fs.rmSync(root, { recursive: true, force: true });
});

function source(name: string, version: string, model = GOOD): string {
   const dir = path.join(root, "sources", `${name}-${version}`);
   fs.rmSync(dir, { recursive: true, force: true });
   writePackageFiles(
      dir,
      { "model.malloy": model },
      { manifest: { name, description: `${name} package`, version } },
   );
   return dir;
}

async function boot(
   /** Further configured packages, their sources written once `root` is. */
   more: () => { name: string; location: string }[] = () => [],
): Promise<Environment> {
   root = fs.realpathSync(
      fs.mkdtempSync(path.join(os.tmpdir(), "status-per-version-")),
   );
   const serverRoot = path.join(root, "server");
   fs.mkdirSync(serverRoot);
   fs.writeFileSync(
      path.join(serverRoot, "publisher.config.json"),
      JSON.stringify({
         frozenConfig: false,
         // An environment needs a package to resolve to a path.
         environments: [
            {
               name: "org",
               packages: [
                  { name: "anchor", location: source("anchor", "1.0.0") },
                  ...more(),
               ],
               connections: [],
            },
         ],
      }),
   );
   restoreSettings = installSettings({ env: {}, cwd: serverRoot }).restore;
   store = startedStore(new EnvironmentStore(serverRoot));
   await store.finishedInitialization;
   return org();
}

function org(): Promise<Environment> {
   return store!.getEnvironment(parseEnvironmentName("org"), false);
}

function versionsOf(environment: Environment): VersionService<Package> {
   return environment.getVersionService() as VersionService<Package>;
}

async function publish(
   environment: Environment,
   version: string,
   model = GOOD,
): Promise<void> {
   const dir = source("sales", version, model);
   await versionsOf(environment).publish(
      "sales",
      (staging) => fs.promises.cp(dir, staging, { recursive: true }),
      { sourceLocation: dir, promotion: "on-publish" },
   );
}

/** The `/status` entry of one version of `sales`. */
async function entryOf(
   versionId: string,
   includeLoading = false,
): Promise<Record<string, unknown> | undefined> {
   const status = await store!.getStatus({ includeLoading });
   return status.environments[0].packages?.find(
      (p) => p.name === "sales" && p.versionId === versionId,
   ) as Record<string, unknown> | undefined;
}

/** Hold every `Package.create` open until `release`. */
function holdCompile(): { entered: Promise<void>; release: () => void } {
   let entered!: () => void;
   const enteredP = new Promise<void>((r) => (entered = r));
   let release!: () => void;
   const gate = new Promise<void>((r) => (release = r));
   const original = Package.create.bind(Package);
   const stub = sinon
      .stub(Package, "create")
      .callsFake(async (...args: Parameters<typeof Package.create>) => {
         entered();
         await gate;
         return original(...args);
      });
   return {
      entered: enteredP,
      release: () => {
         stub.restore();
         release();
      },
   };
}

describe("/status: why a version is not loaded", () => {
   it("names each reason, and drops it once the version loads", async () => {
      await boot();
      await publish(await org(), "1.0.0");
      await publish(await org(), "2.0.0");
      await restart();
      const environment = await org();
      const versions = versionsOf(environment);

      // Held, never asked for since the restart.
      expect(await entryOf("1.0.0")).toMatchObject({
         loaded: false,
         notLoadedReason: "not_requested",
      });

      // Its load fails: a host must not read it as loadable.
      const create = sinon
         .stub(Package, "create")
         .rejects(
            new Error(
               "model.malloy does not compile: postgres://app:hunter2@db/sales",
            ),
         );
      await expect(versions.getLoaded("sales", "1.0.0")).rejects.toThrow(
         "does not compile",
      );
      create.restore();
      const failed = await entryOf("1.0.0");
      expect(failed).toMatchObject({
         loaded: false,
         notLoadedReason: "load_failed",
      });
      expect(failed?.notLoadedMessage).toContain("does not compile");
      // Redacted, as every response's error text is.
      expect(failed?.notLoadedMessage).not.toContain("hunter2");
      // The status read says the same.
      expect(
         await environment.describeServingState(
            "sales",
            VersionRef.parse("1.0.0"),
         ),
      ).toMatchObject({ loaded: false, notLoadedReason: "load_failed" });

      // A load that succeeds clears it.
      await versions.getLoaded("sales", "1.0.0");
      const loaded = await entryOf("1.0.0");
      expect(loaded).toMatchObject({ loaded: true });
      expect(loaded).not.toHaveProperty("notLoadedReason");
      expect(loaded).not.toHaveProperty("notLoadedMessage");

      // Memory pressure unloads it: loadable on demand.
      environment.unloadVersionForMemory("sales", "1.0.0");
      expect(await entryOf("1.0.0")).toMatchObject({
         loaded: false,
         notLoadedReason: "memory_unloaded",
      });

      // A load refused under back-pressure says nothing about the version.
      const admit = sinon
         .stub(
            environment as unknown as {
               assertCanAdmitNewPackage(...args: unknown[]): void;
            },
            "assertCanAdmitNewPackage",
         )
         .throws(new PackageAdmissionRefusedError("under memory pressure"));
      await expect(versions.getLoaded("sales", "1.0.0")).rejects.toThrow(
         "memory pressure",
      );
      admit.restore();
      expect(await entryOf("1.0.0")).toMatchObject({
         notLoadedReason: "memory_unloaded",
      });

      // A failed rebind takes it out of service.
      await versions.getLoaded("sales", "1.0.0");
      expect(
         await environment.rebindVersionFromStore("sales", "1.0.0", () =>
            Promise.reject(new Error("store unreadable")),
         ),
      ).toBe(true);
      const unbound = await entryOf("1.0.0");
      expect(unbound).toMatchObject({
         loaded: false,
         notLoadedReason: "bind_failed",
      });
      expect(unbound?.notLoadedMessage).toContain("store unreadable");

      // Archived wins over anything the cache saw.
      await versions.setArchived("sales", "1.0.0", true);
      expect(await entryOf("1.0.0")).toMatchObject({
         loaded: false,
         archived: true,
         notLoadedReason: "archived",
      });
   });
});

describe("/status: loading is per version", () => {
   it("does not mark a version loading while another version publishes", async () => {
      const environment = await boot();
      await publish(environment, "1.0.0");
      const compile = holdCompile();
      const publishing = publish(environment, "2.0.0");
      await compile.entered;
      try {
         expect(await entryOf("1.0.0", true)).toMatchObject({
            loaded: true,
            status: { serving: true, loading: false },
         });
         const v2 = await entryOf("2.0.0", true);
         expect(v2).toMatchObject({ loaded: false, status: { loading: true } });
         expect(v2).not.toHaveProperty("notLoadedReason");
      } finally {
         compile.release();
         await publishing;
      }
      // The publish's follow-up work (its bindings) settles after it answers.
      await environment.awaitPackageLoads("sales");
      expect(await entryOf("2.0.0")).toMatchObject({
         loaded: true,
         status: { loading: false },
      });
   });

   it("does not mark a version loading while another version loads", async () => {
      await boot();
      await publish(await org(), "1.0.0");
      await publish(await org(), "2.0.0");
      await restart();
      const versions = versionsOf(await org());
      const compile = holdCompile();
      const loading = versions.getLoaded("sales", "1.0.0");
      await compile.entered;
      try {
         expect(await entryOf("1.0.0")).toMatchObject({
            status: { loading: true },
         });
         expect(await entryOf("2.0.0")).toMatchObject({
            status: { loading: false },
         });
      } finally {
         compile.release();
         await loading;
      }
   });
});

describe("/status: a package whose first publish failed", () => {
   const BROKEN = `source: numbers is duckdb.sql("SELECT 1 AS answer") extend { dimension: x is zz }\n`;

   it("is under no environment, only in loadErrors when it is configured, and in the package lists with its failure", async () => {
      const environment = await boot(() => [
         {
            name: "configured",
            location: source("configured", "1.0.0", BROKEN),
         },
      ]);
      const sent = source("sent", "1.0.0", BROKEN);
      await expect(
         versionsOf(environment).publish(
            "sent",
            (staging) => fs.promises.cp(sent, staging, { recursive: true }),
            { sourceLocation: sent, promotion: "on-publish" },
         ),
      ).rejects.toThrow("'zz' is not defined");

      for (const includeLoading of [false, true]) {
         const status = await store!.getStatus({ includeLoading });
         expect(
            status.environments.flatMap((e) =>
               (e.packages ?? []).map((p) => p.name),
            ),
         ).toEqual(["anchor"]);
         // One a request sent failed in that request's answer.
         expect(status.loadErrors).toEqual([
            {
               environment: "org",
               package: "configured",
               message: expect.stringContaining("'zz' is not defined"),
            },
         ]);
      }
      expect(
         (await environment.packageEntries()).map((p) => [
            p.name,
            p.lastCompile?.result,
            p.lastCompile?.error?.message?.includes("'zz' is not defined"),
         ]),
      ).toEqual([
         ["anchor", "succeeded", undefined],
         ["configured", "failed", true],
         ["sent", "failed", true],
      ]);
   });
});

describe("/status: loadErrors per version", () => {
   it("names the version, and keeps its failed rebind until it loads again", async () => {
      const environment = await boot();
      await publish(environment, "1.0.0");
      // Every transient failure is final at once.
      setTransientRetryPolicyForTesting({ windowMs: 0 });
      (
         environment as unknown as {
            transientRetries: {
               failed(key: string, error: unknown, retry: () => void): void;
            };
         }
      ).transientRetries.failed(
         JSON.stringify(["rebind", "sales", "1.0.0"]),
         new Error("too many clients already"),
         () => {},
      );
      const errorsOf = async () =>
         ((await store!.getStatus()).loadErrors ?? []).filter(
            (e) => e.package === "sales",
         );
      expect(await errorsOf()).toEqual([
         expect.objectContaining({
            versionId: "1.0.0",
            stale: true,
            transient: true,
         }),
      ]);

      // Its copy gone, the failure is still the version's.
      environment.unloadVersionForMemory("sales", "1.0.0");
      const gone = await errorsOf();
      expect(gone).toHaveLength(1);
      expect(gone[0]).toMatchObject({ versionId: "1.0.0", transient: true });
      expect(gone[0]).not.toHaveProperty("stale");
      expect(gone[0].message).toContain("stopped serving");

      // A load of the version clears it.
      await versionsOf(environment).getLoaded("sales", "1.0.0");
      expect(await errorsOf()).toEqual([]);
   });
});

describe("/status: where the version list may be incomplete", () => {
   it("says so while the boot read of the rows fails, and stops once one lands", async () => {
      await boot();
      await publish(await org(), "1.0.0");
      // Latest, so loaded at boot; 1.0.0 is held and not loaded.
      await publish(await org(), "2.0.0");
      const listAll = sinon
         .stub(VersionServiceClass.prototype, "listAllVersions")
         .rejects(new Error("database busy"));
      await restart();
      // The held version is missing from the list: the host must read that
      // as unknown.
      expect(await entryOf("1.0.0")).toBeUndefined();
      expect((await store!.getStatus()).versionsUnread).toEqual([
         { environment: "org" },
      ]);
      listAll.restore();
      await (await org()).primeStatusVersions();
      expect(await entryOf("1.0.0")).toMatchObject({
         notLoadedReason: "not_requested",
      });
      expect((await store!.getStatus()).versionsUnread).toBeUndefined();
   });

   it("names a package whose rows' re-read failed", async () => {
      const environment = await boot();
      const versions = versionsOf(environment);
      sinon
         .stub(versions, "versionRecords")
         .rejects(new Error("database busy"));
      await publish(environment, "1.0.0");
      expect((await store!.getStatus()).versionsUnread).toEqual([
         { environment: "org", package: "sales" },
      ]);
      // Listed from its loaded copy, whose content is known without the row.
      expect(await entryOf("1.0.0")).toMatchObject({
         loaded: true,
         contentHash: (await versions.getVersion("sales", "1.0.0")).contentHash,
      });
   });

   it("lists an entry that could not be described, rather than leaving it out", async () => {
      const environment = await boot();
      await publish(environment, "1.0.0");
      sinon
         .stub(Package.prototype, "getOperationalFields")
         .throws(new Error("binding unreadable"));
      expect(await entryOf("1.0.0")).toMatchObject({
         name: "sales",
         versionId: "1.0.0",
         loaded: true,
         describeError: "binding unreadable",
      });
   });
});

describe("/status: a failure that may pass is not a failed version", () => {
   it("records nothing for a load that timed out or a transient database error", async () => {
      await boot();
      await publish(await org(), "1.0.0");
      await publish(await org(), "2.0.0");
      await restart();
      const versions = versionsOf(await org());
      for (const error of [
         new Error(
            "Package-load worker timed out after 240000ms (package=sales)",
         ),
         Object.assign(new Error("connect ECONNREFUSED 127.0.0.1:5432"), {
            code: "ECONNREFUSED",
         }),
      ]) {
         const create = sinon.stub(Package, "create").rejects(error);
         await expect(versions.getLoaded("sales", "1.0.0")).rejects.toThrow();
         create.restore();
         expect(await entryOf("1.0.0")).toMatchObject({
            loaded: false,
            notLoadedReason: "not_requested",
         });
      }
   });

   it("does not report a rebind a transient error stopped as bind_failed", async () => {
      const environment = await boot();
      await publish(environment, "1.0.0");
      await publish(environment, "2.0.0");
      expect(
         await environment.rebindVersionFromStore("sales", "1.0.0", () =>
            Promise.reject(
               Object.assign(new Error("connect ECONNREFUSED"), {
                  code: "ECONNREFUSED",
               }),
            ),
         ),
      ).toBe(true);
      expect(await entryOf("1.0.0")).toMatchObject({
         loaded: false,
         notLoadedReason: "not_requested",
      });
   });

   it("puts back why a version is not loaded when a bind that loaded it against a proposed contract rolls back", async () => {
      await boot();
      await publish(await org(), "1.0.0");
      await publish(await org(), "2.0.0");
      await restart();
      const versions = versionsOf(await org());
      const host = (
         versions as unknown as {
            host: { recordContractLocation?: (...args: unknown[]) => unknown };
         }
      ).host;
      sinon.stub(host, "recordContractLocation").resolves({
         restore: async () => {},
         sameContract: () => false,
      });
      sinon
         .stub(Package, "create")
         .rejects(new Error("compiled against the proposed contract"));
      await expect(
         versions.setManifest(
            "sales",
            "1.0.0",
            null,
            testFileURL("proposed", "contract.json"),
         ),
      ).rejects.toThrow();
      expect(await entryOf("1.0.0")).toMatchObject({
         loaded: false,
         notLoadedReason: "not_requested",
      });
   });
});

describe("/status: a version's loadErrors entry ends only with a copy served", () => {
   const failRebind = (environment: Environment) =>
      (
         environment as unknown as {
            transientRetries: {
               failed(key: string, error: unknown, retry: () => void): void;
            };
         }
      ).transientRetries.failed(
         JSON.stringify(["rebind", "sales", "1.0.0"]),
         new Error("too many clients already"),
         () => {},
      );
   const errorsOf = async () =>
      ((await store!.getStatus()).loadErrors ?? []).filter(
         (e) => e.package === "sales",
      );

   it("keeps it while a copy loaded off the cache never serves", async () => {
      const environment = await boot();
      await publish(environment, "1.0.0");
      await publish(environment, "2.0.0");
      setTransientRetryPolicyForTesting({ windowMs: 0 });
      failRebind(environment);
      environment.unloadVersionForMemory("sales", "1.0.0");
      const versions = versionsOf(environment) as unknown as {
         loadFromRegistry(p: string, v: string): Promise<Package>;
      };
      // Loaded beside the cache, as a re-check or a bind's reload does, and
      // never swapped in.
      const copy = await versions.loadFromRegistry("sales", "1.0.0");
      expect(await errorsOf()).toEqual([
         expect.objectContaining({ versionId: "1.0.0" }),
      ]);
      await copy.releaseConnections();
   });

   it("keeps it when a rebind skips the version because it is not loaded", async () => {
      const environment = await boot();
      await publish(environment, "1.0.0");
      await publish(environment, "2.0.0");
      setTransientRetryPolicyForTesting({ windowMs: 0 });
      failRebind(environment);
      environment.unloadVersionForMemory("sales", "1.0.0");
      expect(await errorsOf()).toHaveLength(1);
      // A build's rebind of its own version finds no copy to rebind.
      await (
         environment as unknown as {
            rebindVersionFromStore(
               p: string,
               v: string,
               read: () => Promise<Record<string, never>>,
            ): Promise<boolean>;
         }
      ).rebindVersionFromStore("sales", "1.0.0", async () => ({}));
      expect(await errorsOf()).toEqual([
         expect.objectContaining({ versionId: "1.0.0" }),
      ]);
   });

   it("drops it when the version is archived", async () => {
      const environment = await boot();
      await publish(environment, "1.0.0");
      await publish(environment, "2.0.0");
      setTransientRetryPolicyForTesting({ windowMs: 0 });
      failRebind(environment);
      expect(await errorsOf()).toHaveLength(1);
      await versionsOf(environment).setArchived("sales", "1.0.0", true);
      expect(await errorsOf()).toEqual([]);
   });
});

describe("/status: contentHash says which content a version is", () => {
   const OTHER = `source: numbers is duckdb.sql("SELECT 2 AS answer")\n`;
   const publishedHash = async (versionId: string) =>
      (await versionsOf(await org()).getVersion("sales", versionId))
         .contentHash;
   const servingState = async (versionId: string) =>
      (await org()).describeServingState("sales", VersionRef.parse(versionId));

   it("carries it loaded, not loaded and archived, on both status reads", async () => {
      await boot();
      await publish(await org(), "1.0.0");
      await publish(await org(), "2.0.0");
      const contentHash = await publishedHash("1.0.0");
      expect(contentHash).toMatch(/^[0-9a-f]{64}$/);
      expect(contentHash).not.toBe(await publishedHash("2.0.0"));
      const check = async (state: Record<string, unknown>) => {
         expect(await entryOf("1.0.0")).toMatchObject({
            ...state,
            contentHash,
         });
         expect(await servingState("1.0.0")).toMatchObject({
            ...state,
            contentHash,
         });
      };
      await check({ loaded: true });

      await restart();
      await check({ loaded: false, notLoadedReason: "not_requested" });

      await versionsOf(await org()).setArchived("sales", "1.0.0", true);
      await check({ loaded: false, archived: true });
   });

   it("is absent while the version is still being published", async () => {
      const environment = await boot();
      await publish(environment, "1.0.0");
      const compile = holdCompile();
      const publishing = publish(environment, "2.0.0");
      await compile.entered;
      try {
         const entry = await entryOf("2.0.0", true);
         expect(entry).toMatchObject({ status: { loading: true } });
         expect(entry).not.toHaveProperty("contentHash");
      } finally {
         compile.release();
         await publishing;
      }
      expect(await entryOf("2.0.0")).toMatchObject({
         contentHash: await publishedHash("2.0.0"),
      });
   });

   it("is absent for a package without versions", async () => {
      const environment = await boot();
      const dir = path.join(root, "server", "publisher_data", "org", "plain");
      writePackageFiles(
         dir,
         { "model.malloy": GOOD },
         { manifest: { name: "plain", description: "plain package" } },
      );
      await environment.addPackage(parsePackageName("plain"));
      const entry = (await store!.getStatus()).environments[0].packages?.find(
         (p) => p.name === "plain",
      );
      expect(entry).toMatchObject({ status: { serving: true } });
      expect(entry).not.toHaveProperty("versionId");
      expect(entry).not.toHaveProperty("contentHash");
      expect(
         await environment.describeServingState("plain"),
      ).not.toHaveProperty("contentHash");
   });

   it("moves with a version deleted and published again with other content", async () => {
      const environment = await boot();
      await publish(environment, "1.0.0");
      await publish(environment, "2.0.0");
      const versions = versionsOf(environment);
      const before = await publishedHash("1.0.0");
      await versions.deleteVersion("sales", "1.0.0");
      expect(await entryOf("1.0.0")).toBeUndefined();
      await publish(environment, "1.0.0", OTHER);
      const after = await publishedHash("1.0.0");
      expect(after).not.toBe(before);
      expect(await entryOf("1.0.0")).toMatchObject({
         loaded: true,
         contentHash: after,
      });
   });

   it("names the old content for as long as the old copy is the one loaded", async () => {
      const environment = await boot();
      await publish(environment, "1.0.0");
      await publish(environment, "2.0.0");
      const versions = versionsOf(environment);
      const before = await publishedHash("1.0.0");
      const old = (await versions.getLoaded("sales", "1.0.0"))!.loaded;
      await versions.deleteVersion("sales", "1.0.0");
      await publish(environment, "1.0.0", OTHER);
      const after = await publishedHash("1.0.0");
      const peek = versions.cache.peek.bind(versions.cache);
      const held = sinon
         .stub(versions.cache, "peek")
         .callsFake((name, version) =>
            name === "sales" && version === "1.0.0" ? old : peek(name, version),
         );
      // The row says `after`; the copy in memory was loaded from `before`.
      expect(await entryOf("1.0.0")).toMatchObject({
         loaded: true,
         contentHash: before,
      });
      expect(await servingState("1.0.0")).toMatchObject({
         loaded: true,
         contentHash: before,
      });
      held.restore();
      expect(await entryOf("1.0.0")).toMatchObject({ contentHash: after });
   });

   it("never pairs the new content's row with a load the delete overtook", async () => {
      await boot();
      await publish(await org(), "1.0.0");
      await publish(await org(), "2.0.0");
      await restart();
      const environment = await org();
      const versions = versionsOf(environment);
      const compile = holdCompile();
      const loading = versions.getLoaded("sales", "1.0.0").then(
         () => "loaded",
         () => "refused",
      );
      await compile.entered;
      await versions.deleteVersion("sales", "1.0.0");
      const publishing = publish(environment, "1.0.0", OTHER);
      compile.release();
      await publishing;
      await loading;
      expect(await entryOf("1.0.0")).toMatchObject({
         loaded: true,
         contentHash: await publishedHash("1.0.0"),
      });
   });

   it("reads no database for a poll", async () => {
      const environment = await boot();
      await publish(environment, "1.0.0");
      const versions = versionsOf(environment);
      const reads = [
         sinon.stub(versions, "listAllVersions"),
         sinon.stub(versions, "versionRecords"),
         sinon.stub(versions, "getVersion"),
      ];
      for (const read of reads) read.rejects(new Error("read for a poll"));
      expect((await entryOf("1.0.0"))?.contentHash).toMatch(/^[0-9a-f]{64}$/);
      for (const read of reads) expect(read.called).toBe(false);
   });
});

describe("DELETE of a version still being published", () => {
   const remove = (versionId: string) =>
      new VersionController(store!).deleteVersion("org", "sales", versionId);

   for (const [what, held, reason] of [
      ["the package's first version", [], "PACKAGE_NOT_FOUND"],
      ["a further version", ["1.0.0"], "VERSION_NOT_FOUND"],
   ] as const) {
      it(`answers 404 at once and leaves the publish alone: ${what}`, async () => {
         const environment = await boot();
         for (const version of held) await publish(environment, version);
         const compile = holdCompile();
         let published = false;
         const publishing = publish(environment, "2.0.0").then(() => {
            published = true;
         });
         await compile.entered;
         try {
            const refused = await remove("2.0.0").then(
               () => undefined,
               (error) => internalErrorToHttpError(error),
            );
            expect(refused).toMatchObject({ status: 404, json: { reason } });
            // Answered while the publish was held, so it did not wait for it.
            expect(published).toBe(false);
         } finally {
            compile.release();
            await publishing;
         }
         expect(await entryOf("2.0.0")).toMatchObject({
            loaded: true,
            contentHash: expect.stringMatching(/^[0-9a-f]{64}$/),
         });

         // Committed now: a delete sees it.
         if (held.length > 0) {
            await expect(remove("2.0.0")).rejects.toMatchObject({
               reason: "VERSION_IS_LATEST",
            });
            expect(await entryOf("2.0.0")).toBeDefined();
         } else {
            await remove("2.0.0");
            expect(await entryOf("2.0.0")).toBeUndefined();
         }
      });
   }
});
