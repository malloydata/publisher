// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import {
   existsSync,
   promises as fsPromises,
   mkdirSync,
   rmSync,
   writeFileSync,
} from "fs";
import { randomUUID } from "crypto";
import * as path from "path";
import { TEMP_DIR_PATH } from "../../constants";
import {
   emptyRepository,
   stubStorageManager,
} from "../../test_helpers/storage_manager_stub";
import { inMemoryVersionRegistry } from "../../test_helpers/in_memory_version_registry";
import { PackageFetchFailedError } from "../../errors";
import { logger } from "../../logger";
import { EnvironmentStore } from "./environment_store";
import { MANIFEST_HTTPS_FOR_TESTS } from "../materialization/run/manifest_loader";
import { GIT_CLONE_OPTIONS } from "../package_sources";
import type { simpleGit } from "simple-git";
import { startedStore } from "../../test_helpers/started_store";
import { parseEnvironmentName, parsePackageName } from "../core/identity";
import { LOCATION_REF_NOT_FOUND } from "../package/package";
import { restoredSpies } from "../../test_helpers/restored_spies";

const spied = restoredSpies();

/**
 * Wiring coverage for the package git clone: the shallow-clone options must
 * actually reach `simple-git`'s clone call, the factory must carry a progress
 * handler whose output lands on stderr with the right label, and the readiness
 * line must not print when boot fails. The pure helpers (options content,
 * throttling, label text) are covered in environment_store.spec.ts; this file
 * proves the plumbing.
 *
 * A fake simple-git and storage manager are injected into each store.
 */

// Unique per run: a fixed name in the shared temp directory let two runs at
// once (two worktrees, or the suite beside a single spec) delete each other's
// tree mid-test.
const serverRootPath = path.join(
   TEMP_DIR_PATH,
   `clone-spec-server-root-${randomUUID()}`,
);

const ENV_NAME = "clone-env";
const PKG_NAME = "pkg-a";

interface RecordedClone {
   repoUrl: string;
   dir: string;
   opts: Record<string, unknown>;
}

let recordedClones: RecordedClone[] = [];
let lastFactoryOpts: {
   progress?: (event: {
      method: string;
      stage: string;
      progress: number;
      processed: number;
      total: number;
   }) => void;
} | null = null;
let storageInitFails = false;
let storageInitMessage = "storage init failed (test)";
let cloneFailure: Error | null = null;
/** A `manifestLocation` the fake clone writes into each package's publisher.json. */
let clonedManifestLocation: string | undefined;
const originalManifestFetch = MANIFEST_HTTPS_FOR_TESTS.fetch;
/** A `--branch` the fake repository has no branch or tag for. */
let missingRef: string | null = null;

const fakeSimpleGit = ((factoryOpts?: typeof lastFactoryOpts) => {
   lastFactoryOpts = factoryOpts ?? null;
   return {
      env() {
         return this;
      },
      clone: (
         repoUrl: string,
         dir: string,
         opts: Record<string, unknown>,
         cb: (err: Error | null) => void,
      ) => {
         recordedClones.push({ repoUrl, dir, opts });
         if (cloneFailure) {
            cb(cloneFailure);
            return;
         }
         if (missingRef !== null && opts["--branch"] === missingRef) {
            cb(
               new Error(
                  `fatal: Remote branch ${missingRef} not found in upstream origin`,
               ),
            );
            return;
         }
         // A clone with no --branch checks out the default branch, `trunk`.
         mkdirSync(path.join(dir, ".git"), { recursive: true });
         writeFileSync(
            path.join(dir, ".git", "HEAD"),
            `ref: refs/heads/${(opts["--branch"] as string | undefined) ?? "trunk"}\n`,
         );
         // Materialize the fixture the extraction step expects: the repo
         // contains a subdirectory per package (pkg-a plus a sibling used
         // by the shared-clone counter test). Extraction only copies the
         // named subdir, so an unused one is harmless to single-package
         // tests.
         for (const name of [PKG_NAME, "pkg-b"]) {
            const pkgDir = path.join(dir, name);
            mkdirSync(pkgDir, { recursive: true });
            writeFileSync(
               path.join(pkgDir, "publisher.json"),
               JSON.stringify({
                  name,
                  version: "1.0.0",
                  manifestLocation: clonedManifestLocation,
               }),
            );
         }
         // Drive the progress handler the way the real plugin would.
         lastFactoryOpts?.progress?.({
            method: "clone",
            stage: "receiving",
            progress: 50,
            processed: 1,
            total: 2,
         });
         cb(null);
      },
   };
}) as unknown as typeof simpleGit;

const storageManager = stubStorageManager({
   initialize: async () => {
      if (storageInitFails) throw new Error(storageInitMessage);
   },
   // A configured package is published as a version at boot, so the store
   // records it in a registry: fresh for each test (beforeEach).
   getRepository: () => emptyRepository(versionRegistry),
});

let versionRegistry = inMemoryVersionRegistry();

const newStore = () =>
   startedStore(
      new EnvironmentStore(serverRootPath, {
         storageManager,
         simpleGit: fakeSimpleGit,
      }),
   );

describe("git clone wiring", () => {
   let stderrWrites: string[];
   let stderrSpy: ReturnType<typeof spyOn>;

   beforeEach(() => {
      rmSync(serverRootPath, { recursive: true, force: true });
      mkdirSync(serverRootPath, { recursive: true });
      recordedClones = [];
      versionRegistry = inMemoryVersionRegistry();
      lastFactoryOpts = null;
      storageInitFails = false;
      storageInitMessage = "storage init failed (test)";
      cloneFailure = null;
      clonedManifestLocation = undefined;
      missingRef = null;
      stderrWrites = [];
      stderrSpy = spyOn(process.stderr, "write").mockImplementation(
         (chunk: string | Uint8Array) => {
            stderrWrites.push(String(chunk));
            return true;
         },
      );
   });

   afterEach(() => {
      MANIFEST_HTTPS_FOR_TESTS.fetch = originalManifestFetch;
      stderrSpy.mockRestore();
      rmSync(serverRootPath, { recursive: true, force: true });
   });

   it("boot clones shallow, streams labeled progress, and mounts the package", async () => {
      writeFileSync(
         path.join(serverRootPath, "publisher.config.json"),
         JSON.stringify({
            frozenConfig: false,
            environments: [
               {
                  name: ENV_NAME,
                  packages: [
                     {
                        name: PKG_NAME,
                        location: `https://github.com/example/repo/tree/main/${PKG_NAME}`,
                     },
                  ],
                  connections: [],
               },
            ],
         }),
      );

      const infoSpy = spyOn(logger, "info");
      const store = newStore();
      await store.finishedInitialization;

      // The options reach .clone, with the location's ref as the branch.
      expect(recordedClones).toHaveLength(1);
      expect(recordedClones[0].repoUrl).toBe("https://github.com/example/repo");
      expect(recordedClones[0].opts).toEqual({
         ...GIT_CLONE_OPTIONS,
         "--branch": "main",
      });

      // The extraction log carries the mounted-of-total counter.
      const infoMessages = infoSpy.mock.calls.map((c) => String(c[0]));
      infoSpy.mockRestore();
      expect(
         infoMessages.some(
            (m) =>
               m.includes('Extracted package "pkg-a"') && m.includes("(1/1)"),
         ),
      ).toBe(true);

      // The progress event surfaced on stderr, labeled with env and package.
      const output = stderrWrites.join("");
      expect(output).toContain(
         `[${ENV_NAME}] cloning example/repo (${PKG_NAME}): receiving 50% (1/2)`,
      );

      // The package extracted from the (fake) clone and was published as
      // the version its publisher.json declares.
      expect(
         existsSync(
            path.join(
               serverRootPath,
               "publisher_data",
               ENV_NAME,
               PKG_NAME,
               "1.0.0",
               "publisher.json",
            ),
         ),
      ).toBe(true);

      // And the boot announced itself exactly once.
      const readyLines = output
         .split("\n")
         .filter((line) => line.startsWith("PUBLISHER_READY"));
      expect(readyLines).toHaveLength(1);
      expect(readyLines[0]).toContain("environments=1");
      expect(readyLines[0]).toContain("packages=1");
      expect(readyLines[0]).toContain("load_errors=0");
   });

   it("loads a cloned package whose publisher.json names an https manifest, never requesting it: a version binds only what a request names", async () => {
      clonedManifestLocation = "https://10.0.0.5/x.json";
      const requested: string[] = [];
      MANIFEST_HTTPS_FOR_TESTS.fetch = (async (input: unknown) => {
         requested.push(String(input));
         throw new Error("no host is asked");
      }) as never;
      writeFileSync(
         path.join(serverRootPath, "publisher.config.json"),
         JSON.stringify({
            frozenConfig: false,
            environments: [
               {
                  name: ENV_NAME,
                  packages: [
                     {
                        name: PKG_NAME,
                        location: `https://github.com/example/repo/tree/main/${PKG_NAME}`,
                     },
                  ],
                  connections: [],
               },
            ],
         }),
      );

      const store = newStore();
      await store.finishedInitialization;

      expect(
         existsSync(
            path.join(
               serverRootPath,
               "publisher_data",
               ENV_NAME,
               PKG_NAME,
               "1.0.0",
               "publisher.json",
            ),
         ),
      ).toBe(true);
      expect(stderrWrites.join("")).toContain("load_errors=0");
      expect(requested).toEqual([]);
   });

   it("clones each ref a location names, once per repository and ref", async () => {
      writeFileSync(
         path.join(serverRootPath, "publisher.config.json"),
         JSON.stringify({
            frozenConfig: false,
            environments: [
               {
                  name: ENV_NAME,
                  packages: [
                     {
                        name: PKG_NAME,
                        location: `https://github.com/example/repo/tree/v0.18.9/${PKG_NAME}`,
                     },
                     {
                        name: "pkg-b",
                        location: `https://github.com/example/repo/tree/main/pkg-b`,
                     },
                  ],
                  connections: [],
               },
            ],
         }),
      );

      const store = newStore();
      await store.finishedInitialization;

      // A tag and a branch of one repository are two clones, each at its ref,
      // and both packages mount from the clone of their own ref.
      expect(recordedClones.map((c) => c.opts["--branch"]).sort()).toEqual([
         "main",
         "v0.18.9",
      ]);
      expect(
         recordedClones.every(
            (c) => c.repoUrl === "https://github.com/example/repo",
         ),
      ).toBe(true);
      for (const name of [PKG_NAME, "pkg-b"]) {
         expect(
            existsSync(
               path.join(
                  serverRootPath,
                  "publisher_data",
                  ENV_NAME,
                  name,
                  "1.0.0",
                  "publisher.json",
               ),
            ),
         ).toBe(true);
      }
   });

   it("refuses a GitHub location with a query for that package alone, and the rest of the environment loads", async () => {
      const localSource = path.join(serverRootPath, "local-src");
      mkdirSync(localSource, { recursive: true });
      writeFileSync(
         path.join(localSource, "publisher.json"),
         JSON.stringify({ name: "pkg-local", version: "1.0.0" }),
      );
      writeFileSync(
         path.join(serverRootPath, "publisher.config.json"),
         JSON.stringify({
            frozenConfig: false,
            environments: [
               {
                  name: ENV_NAME,
                  packages: [
                     { name: "pkg-local", location: localSource },
                     {
                        name: "pkg-bad-ref",
                        location: `https://github.com/example/other?ref=v1.2`,
                     },
                     // The same repository and ref as the valid one: it must not join its clone.
                     {
                        name: "pkg-b",
                        location: `https://github.com/example/repo/tree/main/pkg-b?x=1`,
                     },
                     {
                        name: PKG_NAME,
                        location: `https://github.com/example/repo/tree/main/${PKG_NAME}`,
                     },
                  ],
                  connections: [],
               },
            ],
         }),
      );

      const infoSpy = spyOn(logger, "info");
      const store = newStore();
      await store.finishedInitialization;
      const infoMessages = infoSpy.mock.calls.map((c) => String(c[0]));
      infoSpy.mockRestore();

      // The counter counts only the packages that were grouped (not the refused ones), so it completes.
      expect(
         infoMessages
            .filter((m) => /^(Copied|Extracted) package/.test(m))
            .map((m) => m.slice(m.lastIndexOf("("))),
      ).toEqual(["(1/1)"]);

      const envPath = path.join(serverRootPath, "publisher_data", ENV_NAME);
      for (const name of ["pkg-local", PKG_NAME]) {
         expect(
            existsSync(path.join(envPath, name, "1.0.0", "publisher.json")),
         ).toBe(true);
      }
      expect(recordedClones).toHaveLength(1);
      expect(recordedClones[0].repoUrl).toBe("https://github.com/example/repo");

      const errors = (await store.getStatus()).loadErrors ?? [];
      expect(errors.map((e) => e.package).sort()).toEqual([
         "pkg-b",
         "pkg-bad-ref",
      ]);
      const messageOf = (name: string) =>
         errors.find((e) => e.package === name)?.message ?? "";
      expect(messageOf("pkg-bad-ref")).toContain("takes no query");
      expect(messageOf("pkg-bad-ref")).toContain("tree/<ref>");
      expect(messageOf("pkg-bad-ref")).toContain(
         "https://github.com/example/other",
      );
      expect(messageOf("pkg-bad-ref")).not.toContain("ref=v1.2");
      expect(messageOf("pkg-b")).toContain(
         "https://github.com/example/repo/tree/main/pkg-b",
      );
      expect(messageOf("pkg-b")).not.toContain("x=1");
   });

   it("reports a configured package whose clone failed in an unplaced way by a fixed message in /status, the git text staying in the log", async () => {
      writeFileSync(
         path.join(serverRootPath, "publisher.config.json"),
         JSON.stringify({
            frozenConfig: false,
            environments: [
               {
                  name: ENV_NAME,
                  packages: [
                     {
                        name: PKG_NAME,
                        location: `https://github.com/example/repo/tree/main/${PKG_NAME}`,
                     },
                  ],
                  connections: [],
               },
            ],
         }),
      );
      cloneFailure = new Error(
         "fatal: could not create work tree dir '/srv/publisher/secret-place/pkg': Permission denied",
      );
      const errorSpy = spyOn(logger, "error");
      const store = newStore();
      await store.finishedInitialization;
      const logged = JSON.stringify(errorSpy.mock.calls);
      errorSpy.mockRestore();

      const reported = ((await store.getStatus()).loadErrors ?? []).find(
         (e) => e.package === PKG_NAME,
      );
      expect(reported?.message).toBe("Internal server error.");
      expect(logged).toContain("secret-place");
   });

   it("the mounted-of-total counter accumulates across packages in a shared clone", async () => {
      // Two packages share one repo clone; the counter is one variable across
      // every mount branch, so a single (1/2)->(2/2) run pins that it advances
      // rather than reporting a constant.
      writeFileSync(
         path.join(serverRootPath, "publisher.config.json"),
         JSON.stringify({
            frozenConfig: false,
            environments: [
               {
                  name: ENV_NAME,
                  packages: [
                     {
                        name: PKG_NAME,
                        location: `https://github.com/example/repo/tree/main/${PKG_NAME}`,
                     },
                     {
                        name: "pkg-b",
                        location: `https://github.com/example/repo/tree/main/pkg-b`,
                     },
                  ],
                  connections: [],
               },
            ],
         }),
      );

      const infoSpy = spyOn(logger, "info");
      const store = newStore();
      await store.finishedInitialization;
      const infoMessages = infoSpy.mock.calls.map((c) => String(c[0]));
      infoSpy.mockRestore();

      // One clone serves both, and the counter runs 1/2 then 2/2.
      expect(recordedClones).toHaveLength(1);
      const counters = infoMessages
         .filter((m) => m.startsWith("Extracted package"))
         .map((m) => m.slice(m.lastIndexOf("(")));
      expect(counters).toEqual(["(1/2)", "(2/2)"]);
      expect(stderrWrites.join("")).toContain("packages=2");
   });

   it("publishes a local package from where it is and mounts only the remote one", async () => {
      // A local location is copied once, into its version's own staging, as
      // a publish from that location copies it. Only a remote location goes
      // through the shared mount, under the environment's `.staging`.
      const localSource = path.join(serverRootPath, "local-src");
      mkdirSync(localSource, { recursive: true });
      writeFileSync(
         path.join(localSource, "publisher.json"),
         JSON.stringify({ name: "pkg-local", version: "1.0.0" }),
      );
      writeFileSync(
         path.join(serverRootPath, "publisher.config.json"),
         JSON.stringify({
            frozenConfig: false,
            environments: [
               {
                  name: ENV_NAME,
                  packages: [
                     { name: "pkg-local", location: localSource },
                     {
                        name: PKG_NAME,
                        location: `https://github.com/example/repo/tree/main/${PKG_NAME}`,
                     },
                  ],
                  connections: [],
               },
            ],
         }),
      );

      const fetchSpy = spyOn(EnvironmentStore.prototype, "downloadPackageInto");
      const store = newStore();
      await store.finishedInitialization;
      const fetchedFrom = new Map(
         fetchSpy.mock.calls.map((call) => [call[1], call[2]]),
      );
      fetchSpy.mockRestore();

      const envPath = path.join(serverRootPath, "publisher_data", ENV_NAME);
      expect(fetchedFrom.get("pkg-local")).toBe(localSource);
      const remoteMount = fetchedFrom.get(PKG_NAME)!;
      expect(
         remoteMount.startsWith(path.join(envPath, ".staging") + path.sep),
      ).toBe(true);
      expect(recordedClones).toHaveLength(1);
      for (const name of ["pkg-local", PKG_NAME]) {
         expect(
            existsSync(path.join(envPath, name, "1.0.0", "publisher.json")),
         ).toBe(true);
      }
      expect(existsSync(remoteMount)).toBe(false);
   });

   it("the next boot removes a mount a server stopped mid-boot left behind", async () => {
      writeFileSync(
         path.join(serverRootPath, "publisher.config.json"),
         JSON.stringify({
            frozenConfig: false,
            environments: [
               {
                  name: ENV_NAME,
                  packages: [
                     {
                        name: PKG_NAME,
                        location: `https://github.com/example/repo/tree/main/${PKG_NAME}`,
                     },
                  ],
                  connections: [],
               },
            ],
         }),
      );

      // The first boot never removes its mount, as a server killed mid-clone
      // would not.
      const realRm = fsPromises.rm;
      const rmSpy = spied(fsPromises, "rm").mockImplementation(
         async (target, options) => {
            const holdsClone = recordedClones.some((clone) =>
               clone.dir.startsWith(String(target) + path.sep),
            );
            if (!holdsClone) await realRm(target, options);
         },
      );
      try {
         await newStore().finishedInitialization;
      } finally {
         rmSpy.mockRestore();
      }
      expect(recordedClones).toHaveLength(1);
      const leftover = path.dirname(recordedClones[0].dir);
      expect(existsSync(leftover)).toBe(true);

      await newStore().finishedInitialization;
      expect(existsSync(leftover)).toBe(false);
   });

   it("a /tree/ ref that is no branch or tag warns on the package, on every boot (#2225)", async () => {
      writeFileSync(
         path.join(serverRootPath, "publisher.config.json"),
         JSON.stringify({
            frozenConfig: false,
            environments: [
               {
                  name: ENV_NAME,
                  packages: [
                     {
                        name: PKG_NAME,
                        location: `https://github.com/example/repo/tree/0a1b2c3/${PKG_NAME}`,
                     },
                     {
                        name: "pkg-b",
                        location: `https://github.com/example/repo/tree/v1/pkg-b`,
                     },
                  ],
                  connections: [],
               },
            ],
         }),
      );
      missingRef = "0a1b2c3";
      const warningsOf = async (
         store: EnvironmentStore,
         packageName: string,
      ) => {
         const environment = await store.getEnvironment(
            parseEnvironmentName(ENV_NAME),
         );
         const pkg = await environment.getPackage(
            parsePackageName(packageName),
         );
         return (pkg.getPackageMetadata().warnings ?? []).filter(
            (w) => w.code === LOCATION_REF_NOT_FOUND,
         );
      };

      const first = newStore();
      await first.finishedInitialization;
      // The ref that is no branch or tag fell back to the default branch;
      // the version records the branch its files came from.
      const versionService = (
         await first.getEnvironment(parseEnvironmentName(ENV_NAME))
      ).getVersionService();
      if (!versionService) throw new Error("no version service");
      const { versions: rows } = await versionService.listVersions(PKG_NAME);
      expect(rows.map((r) => r.gitRef)).toEqual(["trunk"]);
      const warned = await warningsOf(first, PKG_NAME);
      expect(warned).toHaveLength(1);
      expect(warned[0].message).toContain('"0a1b2c3"');
      expect(warned[0].message).toContain("(trunk)");
      // A ref the repository has is served as named, with no warning.
      expect(await warningsOf(first, "pkg-b")).toEqual([]);

      // The next boot serves the version the store records, whose files
      // came from `trunk`: it still warns, even when this boot's own clone
      // found the ref (the same files, so the version is not published
      // again). The warning is read from the version, not from a clone.
      missingRef = null;
      const second = newStore();
      await second.finishedInitialization;
      expect(await warningsOf(second, PKG_NAME)).toHaveLength(1);
   });

   it("direct download extracts the subdirectory and labels by repo alone", async () => {
      // The controller add-package path: downloadPackageInto clones
      // with the raw /tree/... location and no progress context.
      const store = newStore();
      await store.finishedInitialization;

      const target = path.join(serverRootPath, "publisher_data", "direct");
      await store.downloadPackageInto(
         ENV_NAME,
         PKG_NAME,
         `https://github.com/example/repo/tree/main/${PKG_NAME}`,
         target,
      );

      expect(recordedClones).toHaveLength(1);
      expect(recordedClones[0].opts).toEqual({
         ...GIT_CLONE_OPTIONS,
         "--branch": "main",
      });
      // Subdirectory contents were hoisted to the target root.
      expect(existsSync(path.join(target, "publisher.json"))).toBe(true);
      expect(existsSync(path.join(target, PKG_NAME))).toBe(false);
      // No environment context on this path, so the label is the repo alone.
      expect(stderrWrites.join("")).toContain(
         "cloning example/repo: receiving 50% (1/2)",
      );
   });

   it("a failed clone rejects with the progress noise stripped", async () => {
      const store = newStore();
      await store.finishedInitialization;
      cloneFailure = new Error(
         "Cloning into '/x'...\nReceiving objects: 50% (5/10)\nfatal: early EOF",
      );

      const target = path.join(serverRootPath, "publisher_data", "direct");
      let caught: Error | undefined;
      try {
         await store.downloadPackageInto(
            ENV_NAME,
            PKG_NAME,
            "https://github.com/example/repo",
            target,
         );
      } catch (e) {
         caught = e as Error;
      }
      expect(caught).toBeInstanceOf(PackageFetchFailedError);
      // The log's copy of the failure (the cause chain's last link) keeps what
      // went wrong and drops the --progress spew; the stack (which V8 seeds
      // with the message, prefixed "Error: ") is stripped too, including the
      // prefixed "Cloning into" first line.
      let logged: Error = caught!;
      while (logged.cause instanceof Error) logged = logged.cause;
      expect(logged.message).toBe("fatal: early EOF");
      expect(logged.stack ?? "").not.toContain("Receiving objects");
      expect(logged.stack ?? "").not.toContain("Cloning into");
   });

   it("prints the failure token instead of the readiness line when boot fails", async () => {
      storageInitFails = true;
      const store = newStore();
      // initialize() swallows the failure by design; the promise resolves.
      await store.finishedInitialization;
      const output = stderrWrites.join("");
      expect(output.includes("PUBLISHER_READY")).toBe(false);
      // A script waiting on the ready token fails fast instead of hanging.
      const failLines = output
         .split("\n")
         .filter((line) => line.startsWith("PUBLISHER_INIT_FAILED"));
      expect(failLines).toHaveLength(1);
      expect(failLines[0]).toContain("storage init failed (test)");
   });

   it("redacts a pg password in the failure token", async () => {
      // The init error can carry a connection string; the INIT_FAILED token
      // must redact the keyword-form password before it reaches stderr.
      // (The adjacent winston init-error log shares the raw-message gap with
      // every other extractErrorDataFromError site; redacting those centrally
      // is a separate security follow-up, tracked in npx-fast-first-boot.md.)
      storageInitFails = true;
      storageInitMessage =
         "attach failed: host=db port=5432 password=supersecret dbname=x";
      const store = newStore();
      await store.finishedInitialization;

      const failLine = stderrWrites
         .join("")
         .split("\n")
         .find((line) => line.startsWith("PUBLISHER_INIT_FAILED"));
      expect(failLine).toBeDefined();
      expect(failLine).toContain("password=***");
      expect(failLine).not.toContain("supersecret");
   });
});
