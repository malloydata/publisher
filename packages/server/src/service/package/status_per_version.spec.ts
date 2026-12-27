// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { unloadVersion } from "../../test_helpers/unload_version";
import { afterEach, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import sinon from "sinon";
import { internalErrorToHttpError } from "../../errors";
import { installSettings } from "../../test_helpers/settings_env";
import { startedStore } from "../../test_helpers/started_store";
import { writePackageFiles } from "../../test_helpers/temp_package";
import { VersionController } from "../../controller/version.controller";
import type {
   Environment,
   HeldVersion,
   VersionHolder,
} from "../environment/environment";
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

/** Hold every version that is about to serve until `release`. */
function holdCompile(): { entered: Promise<void>; release: () => void } {
   let entered!: () => void;
   const enteredP = new Promise<void>((r) => (entered = r));
   let release!: () => void;
   const gate = new Promise<void>((r) => (release = r));
   const original = Package.ofVersion.bind(Package);
   const stub = sinon
      .stub(Package, "ofVersion")
      .callsFake(async (...args: Parameters<typeof Package.ofVersion>) => {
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

      // Whether or not anything asked for it since the restart.
      expect(await entryOf("1.0.0")).toMatchObject({ loaded: true });

      // A server that holds the version says it of what it holds.
      const held: HeldVersion = {
         environmentName: "env",
         row: await versions.getVersion("sales", "1.0.0"),
         loadedAt: new Date(),
         missing: [],
         contract: async () => undefined,
      };
      let now = held;
      environment.setVersionHolder({
         versionsOf: () => [now],
         versionOf: () => now,
      } as unknown as VersionHolder);
      const waits = await entryOf("1.0.0");
      expect(waits).toMatchObject({
         loaded: false,
         notLoadedReason: "load_failed",
      });
      expect(waits?.notLoadedMessage).toContain("GET …/contract lists it");
      now = { ...held, record: {}, error: new Error("its index.malloy waits") };
      const refused = await entryOf("1.0.0");
      expect(refused).toMatchObject({ loaded: false });
      expect(refused?.notLoadedMessage).toContain("its index.malloy waits");
      now = { ...held, record: {} };
      const answers = await entryOf("1.0.0");
      expect(answers).toMatchObject({ loaded: true });
      expect(answers).not.toHaveProperty("notLoadedReason");
      expect(answers).not.toHaveProperty("notLoadedMessage");

      // Redacted, as every response's error text is.
      now = {
         ...held,
         isUnbound: true,
         error: new Error("not bound: postgres://app:hunter2@db/sales"),
      };
      const unbound = await entryOf("1.0.0");
      expect(unbound).toMatchObject({
         loaded: false,
         notLoadedReason: "bind_failed",
      });
      expect(unbound?.notLoadedMessage).toContain("not bound");
      expect(unbound?.notLoadedMessage).not.toContain("hunter2");
      // The status read says the same.
      expect(
         await environment.describeServingState(
            "sales",
            VersionRef.parse("1.0.0"),
         ),
      ).toMatchObject({ loaded: false, notLoadedReason: "bind_failed" });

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
      versions.cache.evict("sales", "1.0.0");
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
      unloadVersion(environment, "sales", "1.0.0");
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
      await publish(await org(), "2.0.0");
      const listAll = sinon
         .stub(VersionServiceClass.prototype, "listAllVersions")
         .rejects(new Error("database busy"));
      await restart();
      // What serves is listed; which version is the latest is not known.
      expect(await entryOf("1.0.0")).toMatchObject({
         loaded: true,
         latestVersion: null,
      });
      expect((await store!.getStatus()).versionsUnread).toEqual([
         { environment: "org" },
      ]);
      listAll.restore();
      await (await org()).primeStatusVersions();
      expect(await entryOf("1.0.0")).toMatchObject({
         loaded: true,
         latestVersion: "2.0.0",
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
      unloadVersion(environment, "sales", "1.0.0");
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
      unloadVersion(environment, "sales", "1.0.0");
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
      await check({ loaded: true });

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
      versions.cache.evict("sales", "1.0.0");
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
