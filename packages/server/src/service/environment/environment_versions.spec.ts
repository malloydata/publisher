// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { unrecordedAudit } from "../governance/access_record";
import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import {
   internalErrorToHttpError,
   PackageVersionError,
   VersionFilesMissingError,
} from "../../errors";
import { DuckDBConnection } from "../../storage/duckdb/DuckDBConnection";
import type { ResourceRepository } from "../../storage/DatabaseInterface";
import { withSettings } from "../../test_helpers/settings_env";
import { Environment } from "./environment";
import { Package } from "../package/package";
import { writePackageFiles } from "../../test_helpers/temp_package";
import { parsePackageName, VersionRef } from "../core/identity";
import {
   openTempStorage,
   disposeTempStorage,
} from "../../test_helpers/temp_storage";
import { heldModel } from "../../test_helpers/spec_environment";

// Loading published versions through a real Environment: real packages
// compiled from real folders, a real registry, and real queries, so what each
// read answers proves which version's files it came from.

const ENV_ID = "env-1";
const PKG = "sales";

let root: string;
let envPath: string;
let sourcesPath: string;
let db: DuckDBConnection;
let repo: ResourceRepository;
/** How many times a version's files were fetched again from their location. */
let restoreDownloads = 0;

/** A package tree whose one view answers `answer`, so a query names its version. */
function writePackage(
   dir: string,
   manifest: Record<string, unknown>,
   answer: number,
): string {
   writePackageFiles(
      dir,
      {
         "model.malloy": `source: numbers is duckdb.sql("SELECT ${answer} AS answer") extend {\n  view: which_version is { select: answer }\n}\n`,
      },
      { manifest: { name: PKG, ...manifest } },
   );
   return dir;
}

function source(version: string, answer: number): string {
   return writePackage(
      path.join(sourcesPath, version),
      { version, description: `release ${version}` },
      answer,
   );
}

async function answerOf(pkg: Package): Promise<number> {
   const model = await heldModel(pkg, "model.malloy");
   expect(model).toBeDefined();
   const result = await model!.runQuery(unrecordedAudit(), {
      query: "run: numbers -> which_version",
   });
   const rows = (result as unknown as { compactResult?: { answer: number }[] })
      .compactResult;
   return Number(rows![0].answer);
}

async function newEnvironment(): Promise<Environment> {
   const env = await Environment.create("testEnv", envPath, []);
   env.bindVersions(repo, ENV_ID, {
      downloaderFor: (_packageName, location) => async (stagingPath) => {
         restoreDownloads += 1;
         await fs.promises.cp(location, stagingPath, { recursive: true });
      },
   });
   return env;
}

async function publish(
   env: Environment,
   location: string,
   promotion: "on-publish" | "explicit" = "on-publish",
) {
   return env.getVersionService()!.publish(
      PKG,
      async (stagingPath) => {
         await fs.promises.cp(location, stagingPath, { recursive: true });
      },
      { sourceLocation: location, promotion },
   );
}

async function refusal(promise: Promise<unknown>) {
   const error = await promise.then(
      () => undefined,
      (err: unknown) => err,
   );
   expect(error).toBeInstanceOf(PackageVersionError);
   const { status, json } = internalErrorToHttpError(error as Error, {
      log: false,
   });
   return { status, reason: (json as { reason?: string }).reason };
}

beforeEach(async () => {
   ({ root, envPath, db, repo } = await openTempStorage(
      "environment-versions-",
      {
         id: ENV_ID,
         name: "testEnv",
      },
   ));
   sourcesPath = path.join(root, "sources");
});

afterEach(async () => {
   await disposeTempStorage({ db, root });
});

describe("Environment loading of published versions", () => {
   it("records a GitHub location with its ref but no userinfo or query, and any other location without its fragment", async () => {
      const env = await newEnvironment();
      const from = (sourceLocation: string, version: string) =>
         env.getVersionService()!.publish(
            PKG,
            async (stagingPath) => {
               await fs.promises.cp(source(version, 1), stagingPath, {
                  recursive: true,
               });
            },
            { sourceLocation, promotion: "on-publish" },
         );
      await from("https://u:p@github.com/o/r/tree/feat?x=1#1", "1.0.0");
      await from("https://h.test/pkg.zip?sig=1#frag", "2.0.0");
      expect(
         (await repo.listVersions(ENV_ID, PKG)).map((v) => v.sourceLocation),
      ).toEqual(
         expect.arrayContaining([
            "https://github.com/o/r/tree/feat#1",
            "https://h.test/pkg.zip",
         ]),
      );
   });

   it("serves each version from its own folder, and latest when none is named", async () => {
      const env = await newEnvironment();
      await publish(env, source("1.0.0", 1));
      await publish(env, source("2.0.0", 2));

      const latest = await env.getPackage(parsePackageName(PKG));
      expect(await answerOf(latest)).toBe(2);
      expect(latest.getPackagePath()).toBe(path.join(envPath, PKG, "2.0.0"));
      expect(latest.getPackageMetadata().versionId).toBe("2.0.0");

      const first = await env.getPackage(parsePackageName(PKG), false, {
         versionId: VersionRef.parse("1.0.0"),
      });
      expect(await answerOf(first)).toBe(1);
      expect(first.getPackagePath()).toBe(path.join(envPath, PKG, "1.0.0"));
      expect(first.getPackageMetadata().versionId).toBe("1.0.0");
      expect(first.getPackageMetadata().location).toBe(
         path.join(sourcesPath, "1.0.0"),
      );

      // An empty versionId is no version: latest.
      expect(
         await env.getPackage(parsePackageName(PKG), false, {
            versionId: VersionRef.parse(""),
         }),
      ).toBe(latest);
   });

   it("keeps a version loaded once it stops being latest, and never reloads one", async () => {
      const env = await newEnvironment();
      const v1 = (await publish(env, source("1.0.0", 1))).loaded;
      await publish(env, source("2.0.0", 2));
      const create = spyOn(Package, "ofVersion");
      try {
         expect(
            await env.getPackage(parsePackageName(PKG), false, {
               versionId: VersionRef.parse("1.0.0"),
            }),
         ).toBe(v1);
         // reload=true on a published version returns it as it is.
         expect(
            await env.getPackage(parsePackageName(PKG), true, {
               versionId: VersionRef.parse("1.0.0"),
            }),
         ).toBe(v1);
         expect(create).not.toHaveBeenCalled();
      } finally {
         create.mockRestore();
      }
   });

   it("after a restart, loads a version on first use, once, however many reads race", async () => {
      await publish(await newEnvironment(), source("1.0.0", 1));
      await publish(await newEnvironment(), source("2.0.0", 2));

      const restarted = await newEnvironment();
      const create = spyOn(Package, "ofVersion");
      try {
         const reads = await Promise.all([
            restarted.getPackage(parsePackageName(PKG)),
            restarted.getPackage(parsePackageName(PKG)),
            restarted.getPackage(parsePackageName(PKG), false, {
               versionId: VersionRef.parse("2.0.0"),
            }),
            restarted.getPackage(parsePackageName(PKG), false, {
               versionId: VersionRef.parse("1.0.0"),
            }),
            restarted.getPackage(parsePackageName(PKG), false, {
               versionId: VersionRef.parse("1.0.0"),
            }),
         ]);
         expect(reads[0]).toBe(reads[1]);
         expect(reads[0]).toBe(reads[2]);
         expect(reads[3]).toBe(reads[4]);
         expect(reads[0]).not.toBe(reads[3]);
         expect(await answerOf(reads[0])).toBe(2);
         expect(await answerOf(reads[3])).toBe(1);
         // One load per version, in parallel.
         expect(create).toHaveBeenCalledTimes(2);
      } finally {
         create.mockRestore();
      }
   });

   it("after a restart, refuses a published version whose model misspells an access rule", async () => {
      await publish(await newEnvironment(), source("1.0.0", 1));
      const [model] = fs
         .readdirSync(envPath, { recursive: true, encoding: "utf8" })
         .filter((file) => path.basename(file) === "model.malloy");
      const placed = path.join(envPath, model);
      // As an earlier release, which only warned about it, left it.
      fs.writeFileSync(
         placed,
         `#(private)\n${fs.readFileSync(placed, "utf8")}`,
      );
      const restarted = await newEnvironment();
      await expect(restarted.getPackage(parsePackageName(PKG))).rejects.toThrow(
         /model\.malloy line 1: `#\(private\)`.*\[annotation-access-near-miss\]/,
      );
   });

   it("fetches a missing version folder again from where it was published", async () => {
      await publish(await newEnvironment(), source("1.0.0", 1));
      fs.rmSync(path.join(envPath, PKG, "1.0.0"), { recursive: true });

      const restarted = await newEnvironment();
      expect(
         await answerOf(await restarted.getPackage(parsePackageName(PKG))),
      ).toBe(1);
      expect(
         fs.existsSync(path.join(envPath, PKG, "1.0.0", "model.malloy")),
      ).toBe(true);
   });

   it("does not serve a missing folder whose location now holds other content", async () => {
      const location = source("1.0.0", 1);
      await publish(await newEnvironment(), location);
      fs.rmSync(path.join(envPath, PKG, "1.0.0"), { recursive: true });
      writePackage(location, { version: "1.0.0" }, 99);

      const restarted = await newEnvironment();
      await expect(restarted.getPackage(parsePackageName(PKG))).rejects.toThrow(
         /no longer holds what was published/,
      );
      expect(fs.existsSync(path.join(envPath, PKG, "1.0.0"))).toBe(false);
   });

   it("leaves a versioned package whose latest failed to load out of the listing, which reports it by its error", async () => {
      const location = source("1.0.0", 1);
      await publish(await newEnvironment(), location);
      fs.rmSync(path.join(envPath, PKG, "1.0.0"), { recursive: true });
      writePackage(location, { version: "1.0.0" }, 99);

      const restarted = await newEnvironment();
      restarted.registerConfiguredPackage(PKG);
      await restarted.loadRegisteredPackages();
      expect(restarted.getFailedPackages().has(PKG)).toBe(true);

      const listed = (await restarted.listPackages()).map((p) => p.name);
      expect(listed).not.toContain(PKG);
   });

   it("refuses an unknown, an archived and a malformed version", async () => {
      const env = await newEnvironment();
      await publish(env, source("1.0.0", 1));
      await publish(env, source("2.0.0", 2));
      await repo.setVersionArchived(ENV_ID, PKG, "1.0.0", true);

      expect(
         await refusal(
            env.getPackage(parsePackageName(PKG), false, {
               versionId: VersionRef.parse("3.0.0"),
            }),
         ),
      ).toEqual({ status: 404, reason: "VERSION_NOT_FOUND" });
      expect(
         await refusal(
            env.getPackage(parsePackageName(PKG), false, {
               versionId: VersionRef.parse("1.0.0"),
            }),
         ),
      ).toEqual({ status: 410, reason: "VERSION_ARCHIVED" });
      expect(
         await refusal(
            env.getPackage(parsePackageName(PKG), false, {
               versionId: VersionRef.parse("two"),
            }),
         ),
      ).toEqual({ status: 400, reason: "VERSION_ID_INVALID" });
      expect(
         await refusal(
            env.getPackage(parsePackageName(PKG), false, {
               versionId: VersionRef.parse(["1.0.0", "2.0.0"]),
            }),
         ),
      ).toEqual({ status: 400, reason: "VERSION_ID_INVALID" });
   });

   it("turns a served unversioned package into a versioned one at its first version", async () => {
      writePackage(path.join(envPath, PKG), {}, 0);
      const env = await newEnvironment();
      await env.addPackage(PKG);
      expect(await answerOf(await env.getPackage(parsePackageName(PKG)))).toBe(
         0,
      );
      // An unversioned package has no version to name.
      expect(
         await refusal(
            env.getPackage(parsePackageName(PKG), false, {
               versionId: VersionRef.parse("1.0.0"),
            }),
         ),
      ).toEqual({ status: 404, reason: "VERSION_NOT_FOUND" });

      await publish(env, source("1.0.0", 1));

      // No unversioned copy is left; by name, the package is now its latest.
      expect(env.peekPackage(PKG)?.getPackageMetadata().versionId).toBe(
         "1.0.0",
      );
      expect(await answerOf(await env.getPackage(parsePackageName(PKG)))).toBe(
         1,
      );
      expect(fs.readdirSync(path.join(envPath, PKG))).toEqual(["1.0.0"]);
      expect(fs.readdirSync(path.join(envPath, ".legacy"))).toEqual([]);
   });

   it("serves an unversioned package with no registry lookups once it is loaded", async () => {
      writePackage(path.join(envPath, "plain"), {}, 7);
      const env = await newEnvironment();
      await env.addPackage("plain");
      const lookups = spyOn(repo, "getVersion");
      const probes = spyOn(repo, "hasVersions");
      try {
         expect(
            await answerOf(await env.getPackage(parsePackageName("plain"))),
         ).toBe(7);
         expect(lookups).not.toHaveBeenCalled();
         expect(probes).not.toHaveBeenCalled();
      } finally {
         lookups.mockRestore();
         probes.mockRestore();
      }
   });

   it("deletes every version of a package, loaded or not, with its folder", async () => {
      const env = await newEnvironment();
      await publish(env, source("1.0.0", 1));
      await publish(env, source("2.0.0", 2));
      await env.getPackage(parsePackageName(PKG), false, {
         versionId: VersionRef.parse("1.0.0"),
      });

      // As the controller does it: the rows first, so nothing can resolve a
      // version while its files go, then the environment's own state.
      const row = await repo.getPackageByName(ENV_ID, PKG);
      await repo.deletePackage(row!.id);
      await env.deletePackage(PKG, { versioned: true });

      expect(env.getVersionService()!.cache.entries()).toEqual([]);
      expect(fs.existsSync(path.join(envPath, PKG))).toBe(false);
      expect(await repo.listVersions(ENV_ID, PKG)).toEqual([]);
      // Nothing brings it back: no version resolves, and there is no package
      // folder to load as one.
      await expect(env.getPackage(parsePackageName(PKG))).rejects.toThrow();
      expect(fs.existsSync(path.join(envPath, PKG))).toBe(false);
      expect(await env.listPackages()).toEqual([]);
   });

   it("reclaims every version a package delete removed, one that committed while it ran included", async () => {
      const env = await newEnvironment();
      await publish(env, source("1.0.0", 1));
      const reclaimed: string[] = [];
      env.setVersionDeletedHook(
         (_pkg, versionId) => void reclaimed.push(versionId),
      );
      await env.deletePackage(PKG, {
         removeRecords: async () => {
            // A further version committing between the delete's read of the
            // versions and the transaction that removes the rows: it does not
            // take the package lock the delete holds.
            await repo.commitPublish(
               {
                  versionId: "2.0.0",
                  environmentId: ENV_ID,
                  packageName: PKG,
                  dirName: "2.0.0",
                  contentHash: "hash-2",
                  sourceLocation: "/src/2.0.0",
                  manifestPath: null,
                  description: null,
               },
               () => false,
            );
            const row = await repo.getPackageByName(ENV_ID, PKG);
            return repo.deletePackage(row!.id);
         },
      });
      expect(reclaimed.sort()).toEqual(["1.0.0", "2.0.0"]);
      expect(await repo.listVersions(ENV_ID, PKG)).toEqual([]);
   });

   it("reads as being deleted for the whole delete, rows first, and not after", async () => {
      const env = await newEnvironment();
      await publish(env, source("1.0.0", 1));
      expect(env.isDeletingPackage(PKG)).toBe(false);
      let whileRemoving: boolean | undefined;
      const deleting = env.deletePackage(PKG, {
         removeRecords: async () => {
            whileRemoving = env.isDeletingPackage(PKG);
            const row = await repo.getPackageByName(ENV_ID, PKG);
            return repo.deletePackage(row!.id);
         },
      });
      expect(env.isDeletingPackage(PKG)).toBe(true);
      await deleting;
      expect(whileRemoving).toBe(true);
      expect(env.isDeletingPackage(PKG)).toBe(false);
      expect(env.isDeletingPackage("other")).toBe(false);
   });

   it("keeps the folder of a package that is not versioned and failed to load", async () => {
      fs.mkdirSync(path.join(envPath, "broken"));
      fs.writeFileSync(path.join(envPath, "broken", "notes.txt"), "keep me");
      const env = await newEnvironment();
      await env.deletePackage("broken");
      expect(fs.existsSync(path.join(envPath, "broken", "notes.txt"))).toBe(
         true,
      );
   });
});

describe("Environment loading: races, listings and bookkeeping", () => {
   it("a delete that waits behind a first publish deletes the version that publish committed", async () => {
      const env = await newEnvironment();
      // Hold the publish's compile, with the package lock held.
      let release!: () => void;
      const gate = new Promise<void>((resolve) => (release = resolve));
      // Resolved once the publish is inside its compile, so holding the lock.
      // A fixed sleep was not enough: on a slow runner the publish was still
      // staging its tree, the delete went first, and found nothing.
      let entered!: () => void;
      const compiling = new Promise<void>((resolve) => (entered = resolve));
      const create = Package.ofVersion.bind(Package);
      const spy = spyOn(Package, "ofVersion").mockImplementationOnce(
         async (...args: Parameters<typeof Package.ofVersion>) => {
            entered();
            await gate;
            return create(...args);
         },
      );
      let removedRecords = 0;
      try {
         const publishing = publish(env, source("1.0.0", 1));
         await compiling;
         // Nothing is published yet when the delete is asked for.
         expect(await repo.listVersions(ENV_ID, PKG)).toEqual([]);
         const deleting = env.deletePackage(PKG, {
            removeRecords: async () => {
               removedRecords += 1;
               const row = await repo.getPackageByName(ENV_ID, PKG);
               if (row) await repo.deletePackage(row.id);
            },
         });
         await new Promise((resolve) => setTimeout(resolve, 20));
         release();
         await publishing;
         await deleting;
      } finally {
         release();
         spy.mockRestore();
      }
      // Decided under the lock, after the publish committed: all of it went.
      expect(removedRecords).toBe(1);
      expect(await repo.listVersions(ENV_ID, PKG)).toEqual([]);
      expect(env.getVersionService()!.cache.entries()).toEqual([]);
      expect(fs.existsSync(path.join(envPath, PKG))).toBe(false);
      expect(await env.listPackages()).toEqual([]);
      expect(env.getFailedPackages().size).toBe(0);
   });

   it("a read racing a package's first publish waits for it, then serves the version", async () => {
      const env = await newEnvironment();
      // Hold the publish's compile, with the package lock held.
      let release!: () => void;
      const gate = new Promise<void>((resolve) => (release = resolve));
      // Resolved once the publish is inside its compile: waiting for it,
      // rather than a fixed sleep, keeps a slow machine from starting the read
      // before the publish has taken the package lock.
      let reachedGate!: () => void;
      const atGate = new Promise<void>((resolve) => (reachedGate = resolve));
      const create = Package.ofVersion.bind(Package);
      const spy = spyOn(Package, "ofVersion").mockImplementationOnce(
         async (...args: Parameters<typeof Package.ofVersion>) => {
            reachedGate();
            await gate;
            return create(...args);
         },
      );
      try {
         const publishing = publish(env, source("1.0.0", 1));
         await atGate;
         // The package has no version yet, and no folder of its own to load.
         const reading = env.getPackage(parsePackageName(PKG));
         await new Promise((resolve) => setTimeout(resolve, 20));
         release();
         await publishing;
         const read = await reading;
         expect(await answerOf(read)).toBe(1);
      } finally {
         spy.mockRestore();
      }
      // Still listed and serving: the read did not drop its status.
      expect((await env.listPackages()).map((p) => p.name)).toEqual([PKG]);
      expect(env.describePackageStatus(PKG).serving).toBe(true);
      expect(env.hasLoadedPackage(PKG)).toBe(true);
      expect(env.getFailedPackages().size).toBe(0);
   });

   /** An unversioned package whose query reads a file of its own. */
   function unversionedOverAFile(answer: number): void {
      const dir = path.join(envPath, PKG);
      writePackageFiles(
         dir,
         {
            "data.csv": `answer\n${answer}\n`,
            "model.malloy":
               "source: numbers is duckdb.table('data.csv') extend {\n  view: which_version is { select: answer }\n}\n",
         },
         { name: PKG },
      );
   }

   /**
    * Hold the next compile until the returned release is called. `reached`
    * settles once the compile has started, which a first versioned publish
    * does only after it has moved the unversioned files aside.
    */
   function holdCompile(fail = false) {
      let release!: () => void;
      const gate = new Promise<void>((resolve) => (release = resolve));
      let reachedCompile!: () => void;
      const reached = new Promise<void>(
         (resolve) => (reachedCompile = resolve),
      );
      const create = Package.ofVersion.bind(Package);
      const spy = spyOn(Package, "ofVersion").mockImplementationOnce(
         async (...args: Parameters<typeof Package.ofVersion>) => {
            reachedCompile();
            await gate;
            if (fail) throw new Error("compile failed");
            return create(...args);
         },
      );
      return { release, reached, restore: () => spy.mockRestore() };
   }

   it("a crash during a new package's first publish leaves no package row for the restart to load", async () => {
      const env = await newEnvironment();
      const held = holdCompile(true);
      try {
         const publishing = publish(env, source("1.0.0", 1)).then(
            () => "published",
            () => "failed",
         );
         // Inside the compile, before the commit: what a crash here leaves
         // is what the store holds now.
         await held.reached;
         expect(await repo.listPackages(ENV_ID)).toEqual([]);
         expect(await repo.listVersions(ENV_ID, PKG)).toEqual([]);

         // A restart registers a package for each row, as the store does.
         const restarted = await newEnvironment();
         for (const row of await repo.listPackages(ENV_ID)) {
            restarted.registerConfiguredPackage(row.name);
         }
         expect(await restarted.listPackages()).toEqual([]);
         expect(restarted.getFailedPackages().size).toBe(0);

         held.release();
         expect(await publishing).toBe("failed");
      } finally {
         held.release();
         held.restore();
      }
      expect(await repo.listPackages(ENV_ID)).toEqual([]);
   });

   it("a package an earlier release left with a row and no version is cleared by publishing it again", async () => {
      // What an earlier release left after a crash during a first publish.
      await repo.createPackage({
         environmentId: ENV_ID,
         name: PKG,
         description: "",
      });
      const restarted = await newEnvironment();
      for (const row of await repo.listPackages(ENV_ID)) {
         restarted.registerConfiguredPackage(row.name);
      }
      await restarted.listPackages();

      await publish(restarted, source("1.0.0", 7));
      expect(
         await answerOf(await restarted.getPackage(parsePackageName(PKG))),
      ).toBe(7);
      expect(restarted.getFailedPackages().has(PKG)).toBe(false);
      expect(await repo.getPackageByName(ENV_ID, PKG)).toMatchObject({
         latestVersion: "1.0.0",
      });
      expect((await repo.listPackages(ENV_ID)).length).toBe(1);
   });

   it("writes a new package's row with its first version", async () => {
      const env = await newEnvironment();
      await publish(env, source("1.0.0", 1));
      const row = await repo.getPackageByName(ENV_ID, PKG);
      expect(row).toMatchObject({ name: PKG, latestVersion: "1.0.0" });
      expect(
         (await repo.listVersions(ENV_ID, PKG)).map((v) => v.versionId),
      ).toEqual(["1.0.0"]);
   });

   it("a read of an unversioned package during its first publish waits, then serves the version", async () => {
      unversionedOverAFile(0);
      const env = await newEnvironment();
      await env.addPackage(PKG);
      expect(await answerOf(await env.getPackage(parsePackageName(PKG)))).toBe(
         0,
      );

      const held = holdCompile();
      try {
         const publishing = publish(env, source("1.0.0", 1));
         await held.reached;
         // The publish has moved the unversioned files aside to compile.
         expect(fs.existsSync(path.join(envPath, PKG, "data.csv"))).toBe(false);
         // Served from memory, this read would query a file that is not
         // there; it waits for the publish instead.
         const reading = env.getPackage(parsePackageName(PKG)).then(answerOf);
         await new Promise((resolve) => setTimeout(resolve, 20));
         held.release();
         await publishing;
         expect(await reading).toBe(1);
      } finally {
         held.release();
         held.restore();
      }
   });

   it("a read during a first publish that fails serves the unversioned copy put back", async () => {
      unversionedOverAFile(0);
      const env = await newEnvironment();
      await env.addPackage(PKG);
      expect(await answerOf(await env.getPackage(parsePackageName(PKG)))).toBe(
         0,
      );

      const held = holdCompile(true);
      try {
         const publishing = publish(env, source("1.0.0", 1)).then(
            () => "published",
            () => "failed",
         );
         await held.reached;
         const reading = env.getPackage(parsePackageName(PKG)).then(answerOf);
         await new Promise((resolve) => setTimeout(resolve, 20));
         held.release();
         expect(await publishing).toBe("failed");
         expect(await reading).toBe(0);
      } finally {
         held.release();
         held.restore();
      }
      expect(fs.existsSync(path.join(envPath, PKG, "data.csv"))).toBe(true);
   });

   it("lists an unversioned package that serves during its first publish by its package entry, not a version", async () => {
      unversionedOverAFile(0);
      const env = await newEnvironment();
      await env.addPackage(PKG);
      expect(await answerOf(await env.getPackage(parsePackageName(PKG)))).toBe(
         0,
      );

      const held = holdCompile();
      try {
         const publishing = publish(env, source("1.0.0", 1));
         await held.reached;
         // A version entry would replace the package entry in /status, and
         // the copy still serving would vanish from it.
         expect(
            (await env.listVersionEntries({ includeLoading: true })).size,
         ).toBe(0);
         const [listed] = await env.listPackages({
            includeLoading: true,
            operational: true,
         });
         expect(listed.status).toMatchObject({ serving: true, loading: true });
         held.release();
         await publishing;
      } finally {
         held.release();
         held.restore();
      }
      const entries = await env.listVersionEntries({ includeLoading: true });
      expect(entries.get(PKG)?.map((entry) => entry.versionId)).toEqual([
         "1.0.0",
      ]);
   });

   it("lists a package with no latest yet without reporting a failure", async () => {
      const env = await newEnvironment();
      await publish(env, source("1.0.0", 1), "explicit");
      const listed = await env.listPackages();
      expect(listed).toHaveLength(1);
      expect(listed[0]).toMatchObject({
         name: PKG,
         versionId: null,
         latestVersion: null,
      });
      expect(env.getFailedPackages().size).toBe(0);
   });

   it("does not fetch an unrestorable version's location again on every read", async () => {
      const location = source("1.0.0", 1);
      await publish(await newEnvironment(), location);
      fs.rmSync(path.join(envPath, PKG, "1.0.0"), { recursive: true });
      writePackage(location, { version: "1.0.0" }, 99);
      const restarted = await newEnvironment();
      restoreDownloads = 0;
      for (let i = 0; i < 3; i++) {
         await expect(
            restarted.getPackage(parsePackageName(PKG)),
         ).rejects.toThrow(/no longer holds what was published/);
      }
      expect(restoreDownloads).toBe(1);
   });

   it("a version whose location no longer hashes to it is not fetched again, past the retry window or a restart, until it is published again", async () => {
      const location = source("1.0.0", 1);
      await publish(await newEnvironment(), location);
      fs.rmSync(path.join(envPath, PKG, "1.0.0"), { recursive: true });
      // The location now holds other content under the same version.
      const original = fs.mkdtempSync(path.join(root, "original-"));
      fs.cpSync(location, original, { recursive: true });
      writePackage(location, { version: "1.0.0" }, 99);
      const restarted = await newEnvironment();
      restoreDownloads = 0;
      await expect(restarted.getPackage(parsePackageName(PKG))).rejects.toThrow(
         /no longer holds what was published/,
      );
      expect(restoreDownloads).toBe(1);
      // Recorded on the version: not fetched again an hour later, nor after
      // another restart.
      const now = Date.now();
      const later = spyOn(Date, "now").mockReturnValue(now + 60 * 60_000);
      try {
         await expect(
            restarted.getPackage(parsePackageName(PKG)),
         ).rejects.toThrow(/no longer holds what was published/);
         await expect(
            (await newEnvironment()).getPackage(parsePackageName(PKG)),
         ).rejects.toThrow(/no longer holds what was published/);
      } finally {
         later.mockRestore();
      }
      expect(restoreDownloads).toBe(1);
      // Publishing the same content again puts the folder back, and serves.
      fs.rmSync(location, { recursive: true });
      fs.cpSync(original, location, { recursive: true });
      const env = await newEnvironment();
      await publish(env, location);
      expect(await answerOf(await env.getPackage(parsePackageName(PKG)))).toBe(
         1,
      );
      expect(
         (await repo.getVersion(ENV_ID, PKG, "1.0.0"))!.restoreStatus ?? null,
      ).toBeNull();
   });

   it("a mismatch whose status write fails is still not fetched again on every read", async () => {
      const location = source("1.0.0", 1);
      await publish(await newEnvironment(), location);
      fs.rmSync(path.join(envPath, PKG, "1.0.0"), { recursive: true });
      writePackage(location, { version: "1.0.0" }, 99);
      const restarted = await newEnvironment();
      const write = spyOn(repo, "setVersionRestoreStatus").mockImplementation(
         async () => {
            throw new Error("store write failed");
         },
      );
      restoreDownloads = 0;
      try {
         for (let i = 0; i < 3; i++) {
            const error = await restarted
               .getPackage(parsePackageName(PKG))
               .then(
                  () => undefined,
                  (err: unknown) => err,
               );
            expect(error).toBeInstanceOf(VersionFilesMissingError);
         }
      } finally {
         write.mockRestore();
      }
      // The in-memory backoff covers it while the status cannot be written.
      expect(restoreDownloads).toBe(1);
   });

   it("closing the environment releases every loaded version's connections", async () => {
      const env = await newEnvironment();
      const v1 = (await publish(env, source("1.0.0", 1))).loaded;
      const v2 = (await publish(env, source("2.0.0", 2))).loaded;
      const shutdowns = [v1, v2].map((pkg) =>
         spyOn(pkg.getMalloyConfig(), "shutdown"),
      );
      await env.closeAllConnections();
      expect(env.getVersionService()!.cache.entries()).toEqual([]);
      for (const shutdown of shutdowns) {
         expect(shutdown).toHaveBeenCalled();
      }
   });

   it("refuses to add or install a versioned package as a single slot, keeping its versions", async () => {
      const env = await newEnvironment();
      await publish(env, source("1.0.0", 1));
      expect(await refusal(env.addPackage(PKG))).toEqual({
         status: 409,
         reason: "PACKAGE_IS_VERSIONED",
      });
      const other = writePackage(path.join(root, "unversioned"), {}, 7);
      expect(
         await refusal(
            env.installPackage(PKG, async (stagingPath) => {
               await fs.promises.cp(other, stagingPath, { recursive: true });
            }),
         ),
      ).toEqual({ status: 409, reason: "PACKAGE_IS_VERSIONED" });
      expect(fs.readdirSync(path.join(envPath, PKG))).toEqual(["1.0.0"]);
      expect(await answerOf(await env.getPackage(parsePackageName(PKG)))).toBe(
         1,
      );
   });

   it("publishes only one of two versions that differ only by case, even at once", async () => {
      const env = await newEnvironment();
      const upper = writePackage(
         path.join(root, "upper"),
         { version: "1.0.0-RC1" },
         1,
      );
      const lower = writePackage(
         path.join(root, "lower"),
         { version: "1.0.0-rc1" },
         2,
      );
      const outcomes = await Promise.allSettled([
         publish(env, upper),
         publish(env, lower),
      ]);
      expect(outcomes.filter((o) => o.status === "fulfilled")).toHaveLength(1);
      const refused = outcomes.find(
         (o) => o.status === "rejected",
      ) as PromiseRejectedResult;
      expect((refused.reason as PackageVersionError).reason).toBe(
         "VERSION_CONFLICT",
      );
      const [only] = await repo.listVersions(ENV_ID, PKG);
      const served = await env.getPackage(parsePackageName(PKG));
      // The version recorded is the one whose files are served.
      expect(await answerOf(served)).toBe(
         only.versionId === "1.0.0-RC1" ? 1 : 2,
      );
   });
});

describe("a version's serving state", () => {
   it("describes the latest by default and a named version, archived ones included, without loading", async () => {
      const env = await newEnvironment();
      await publish(env, source("1.0.0", 1));
      await publish(env, source("2.0.0", 2));
      await repo.setVersionArchived(ENV_ID, PKG, "1.0.0", true);

      const latest = await env.describeServingState(PKG);
      expect(latest).toMatchObject({
         name: PKG,
         versionId: "2.0.0",
         loaded: true,
         archived: false,
         status: { serving: true, loading: false },
      });
      expect(latest.servedRevision).toBeString();
      expect(latest.sourceContentSha).toBeString();

      // Read, not refused: the state of an archived version is still a fact.
      const archived = await env.describeServingState(
         PKG,
         VersionRef.parse("1.0.0"),
      );
      expect(archived).toMatchObject({
         versionId: "1.0.0",
         archived: true,
      });

      expect(
         await refusal(
            env.describeServingState(PKG, VersionRef.parse("3.0.0")),
         ),
      ).toEqual({
         status: 404,
         reason: "VERSION_NOT_FOUND",
      });
      expect(
         await refusal(env.describeServingState(PKG, VersionRef.parse("two"))),
      ).toEqual({
         status: 400,
         reason: "VERSION_ID_INVALID",
      });
   });

   it("lists each version's /status entry slim, even with the retired inline setting on", async () => {
      const env = await newEnvironment();
      await publish(env, source("1.0.0", 1));
      await withSettings(
         { env: { PUBLISHER_PACKAGE_INLINE_FIELDS: "on" } },
         async () => {
            const [entry] = (await env.listVersionEntries()).get(PKG)!;
            expect(Object.keys(entry).sort()).toEqual(
               [
                  "archived",
                  "boundManifestDigest",
                  "boundManifestUri",
                  "contentHash",
                  "latestVersion",
                  "loaded",
                  "manifestBindingStatus",
                  "name",
                  "resource",
                  "saved",
                  "status",
                  "versionId",
               ].sort(),
            );
         },
      );
   });
});
