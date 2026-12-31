// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import {
   chmodSync,
   existsSync,
   mkdirSync,
   readdirSync,
   readFileSync,
   rmSync,
   writeFileSync,
} from "fs";
import { promises as fsPromises } from "fs";
import * as path from "path";
import * as sinon from "sinon";
import { components } from "../../api";
import { logger } from "../../logger";
import { TEMP_DIR_PATH } from "../../constants";
import { BadRequestError, EnvironmentNotFoundError } from "../../errors";
import {
   withSettings,
   type SettingsInput,
} from "../../test_helpers/settings_env";
import {
   emptyRepository,
   stubStorageManager,
} from "../../test_helpers/storage_manager_stub";
import { inMemoryVersionRegistry } from "../../test_helpers/in_memory_version_registry";
import { RetrievalService } from "../../retrieval/service";
import { Environment } from "../environment/environment";
import { EnvironmentStore, formatReadinessLine } from "./environment_store";
import {
   CloneProgressReporter,
   cloneProgressLabel,
   GIT_CLONE_OPTIONS,
   parseGitHubUrl,
   resolvePackageLocation,
   stripGitProgressNoise,
} from "../package_sources";
import {
   parseEnvironmentName,
   parsePackageName,
   type EnvironmentName,
} from "../core/identity";
import { startedStore } from "../../test_helpers/started_store";
import type { simpleGit } from "simple-git";

type MockData = Record<string, unknown>;

// Environments the mock database reports at boot. Empty by default, which makes
// initialize() fall back to the config file — the path every other test here
// exercises. Set it to reach the database-restore branch instead, which is the
// one a real restart against an existing publisher.db takes. Read at call time,
// so a test can assign it before constructing the store.
let mockDbEnvironments: unknown[] = [];

// Storage destination rows the mock database holds, keyed by
// environment id. Reset between tests like `mockDbEnvironments`, and written by
// the store's own sync, so a test can assert what a restart would read back.
type MockDestinationRow = {
   id: string;
   environmentId: string;
   name: string;
   type: string;
   config: Record<string, unknown>;
};
let mockDbDestinations: MockDestinationRow[] = [];

// Number of destination READS the mock database should fail before answering
// normally. Drives the "the load could not read them" case, which is the only way
// the in-memory list can be empty without the operator having emptied it.
let failNextDestinationReads = 0;

/** A well-formed DuckLake destination, as publisher.config.json declares one. */
function managedDestination(name = "managed"): Connection {
   return {
      name,
      type: "ducklake",
      ducklakeConnection: {
         catalog: {
            postgresConnection: {
               host: "catalog.internal",
               databaseName: "ducklake",
               userName: "publisher",
               password: "catalog-secret",
            },
         },
         storage: { bucketUrl: "gs://managed-tier/org_a" },
      },
   };
}

// Recorder for the embeddings-cleanup wiring tests: every SQL statement
// the store's cleanup path issues lands here.
const embeddingCleanupRuns: Array<{ sql: string; params: unknown[] }> = [];

// The package rows and version registry the mock database holds. A configured
// package is published as a version at boot, so the store records it here.
// Fresh for every test (the file-level beforeEach below); two stores in one
// test share it, as a restart shares publisher.db.
let versionRegistry = inMemoryVersionRegistry();
beforeEach(() => {
   versionRegistry = inMemoryVersionRegistry();
});

const storageManager = stubStorageManager({
   getDuckDbConnection: () => {
      const queries = {
         run: async (sql: string, params?: unknown[]) => {
            embeddingCleanupRuns.push({ sql, params: params ?? [] });
         },
         all: async () => [],
         get: async () => null,
      };
      return {
         ...queries,
         transaction: <T>(fn: (tx: typeof queries) => Promise<T>) =>
            fn(queries),
      };
   },

   getRepository: () => ({
      // ===== PROJECT METHODS =====
      listEnvironments: async (): Promise<unknown[]> => mockDbEnvironments,

      getEnvironmentById: async (id: string): Promise<MockData | null> => ({
         id,
         name: "test-project",
         path: "/test/path",
         description: "Test description",
         metadata: {},
         createdAt: new Date(),
         updatedAt: new Date(),
      }),

      getEnvironmentByName: async (_name: string): Promise<MockData | null> => {
         // Return null to simulate "project doesn't exist yet"
         return null;
      },

      createEnvironment: async (data: MockData): Promise<MockData> => ({
         id: "test-project-id",
         name: data.name,
         path: data.path,
         description: data.description,
         metadata: data.metadata,
         createdAt: new Date(),
         updatedAt: new Date(),
      }),

      updateEnvironment: async (
         id: string,
         data: MockData,
      ): Promise<MockData> => ({
         id,
         name: "test-project",
         path: "/test/path",
         description: data.description,
         metadata: {
            ...(data.metadata || {}),
            readme: data.readme,
         },
         createdAt: new Date(),
         updatedAt: new Date(),
      }),

      deleteEnvironment: async (_id: string): Promise<void> => {},

      // ===== PACKAGE METHODS =====
      listPackages: async (_environmentId: string): Promise<unknown[]> => [],

      getPackageById: async (id: string): Promise<MockData | null> => ({
         id,
         environmentId: "test-project-id",
         name: "test-package",
         description: "Test package",
         manifestPath: "/test/manifest.json",
         metadata: {},
         createdAt: new Date(),
         updatedAt: new Date(),
      }),

      // ===== PACKAGE ROWS AND VERSIONS: an in-memory registry =====
      ...versionRegistry,
      listInputObservations: async () => [],
      putInputObservations: async () => {},

      // ===== CONNECTION METHODS =====
      listConnections: async (_environmentId: string): Promise<unknown[]> => [],

      getConnectionById: async (id: string): Promise<MockData | null> => ({
         id,
         environmentId: "test-project-id",
         name: "test-connection",
         type: "postgres",
         config: {},
         createdAt: new Date(),
         updatedAt: new Date(),
      }),

      getConnectionByName: async (
         _environmentId: string,
         _name: string,
      ): Promise<MockData | null> => null,

      createConnection: async (data: MockData): Promise<MockData> => ({
         id: "test-connection-id",
         environmentId: data.environmentId,
         name: data.name,
         type: data.type,
         config: data.config,
         createdAt: new Date(),
         updatedAt: new Date(),
      }),

      updateConnection: async (
         id: string,
         data: MockData,
      ): Promise<MockData> => ({
         id,
         environmentId: "test-project-id",
         name: "test-connection",
         type: "postgres",
         config: data.config || {},
         createdAt: new Date(),
         updatedAt: new Date(),
      }),

      deleteConnection: async (_id: string): Promise<void> => {},
      deleteConnections: async (_ids: string[]): Promise<void> => {},

      // ===== STORAGE DESTINATION METHODS =====
      // Backed by `mockDbDestinations` rather than stubbed out, so a
      // test can drive both directions the store uses: what a restart
      // reads back, and what the sync writes and prunes.
      listStorageDestinations: async (
         environmentId: string,
      ): Promise<unknown[]> => {
         if (failNextDestinationReads > 0) {
            failNextDestinationReads -= 1;
            throw new Error("destination read failed (simulated)");
         }
         return mockDbDestinations.filter(
            (row) => row.environmentId === environmentId,
         );
      },

      getStorageDestinationByName: async (
         environmentId: string,
         name: string,
      ): Promise<MockData | null> =>
         mockDbDestinations.find(
            (row) => row.environmentId === environmentId && row.name === name,
         ) ?? null,

      upsertStorageDestination: async (data: MockData): Promise<MockData> => {
         const row = {
            id: `${data.environmentId}-${data.name}`,
            environmentId: data.environmentId as string,
            name: data.name as string,
            type: data.type as string,
            config: data.config as Record<string, unknown>,
         };
         const index = mockDbDestinations.findIndex(
            (existing) => existing.id === row.id,
         );
         if (index === -1) {
            mockDbDestinations.push(row);
         } else {
            mockDbDestinations[index] = row;
         }
         return row;
      },

      deleteStorageDestination: async (id: string): Promise<void> => {
         mockDbDestinations = mockDbDestinations.filter((row) => row.id !== id);
      },

      deleteStorageDestinations: async (ids: string[]): Promise<void> => {
         mockDbDestinations = mockDbDestinations.filter(
            (row) => !ids.includes(row.id),
         );
      },

      deleteStorageDestinationsByEnvironmentId: async (
         environmentId: string,
      ): Promise<void> => {
         mockDbDestinations = mockDbDestinations.filter(
            (row) => row.environmentId !== environmentId,
         );
      },

      // A request's change: a destination list carried is its desired state
      // (or, unpruned, entries to write), as the repository's transaction
      // applies it.
      applyEnvironmentChange: async (
         environmentId: string,
         change: {
            storageDestinations?: {
               name: string;
               type: string;
               config: Record<string, unknown>;
            }[];
            prune?: { storageDestinations?: boolean };
         },
      ): Promise<void> => {
         if (!change.storageDestinations) return;
         // Unpruned, a list writes its entries over rows of the same name
         // and deletes none.
         const prune = change.prune?.storageDestinations ?? true;
         const listed = new Set(change.storageDestinations.map((e) => e.name));
         mockDbDestinations = [
            ...mockDbDestinations.filter(
               (row) =>
                  row.environmentId !== environmentId ||
                  (!prune && !listed.has(row.name)),
            ),
            ...change.storageDestinations.map((entry) => ({
               id: `${environmentId}-${entry.name}`,
               environmentId,
               name: entry.name,
               type: entry.type,
               config: entry.config,
            })),
         ];
      },
   }),
});

type Connection = components["schemas"]["Connection"];

const serverRootPath = path.join(
   TEMP_DIR_PATH,
   "pathways-worker-publisher-project-store-test",
);
const projectName = "organizationName-projectName";

let sandbox: sinon.SinonSandbox;

/** A store that watches `environmentName`, as `--watch-env` makes one. */
function watchedStore(
   serverRootPath: string,
   environmentName: string,
): EnvironmentStore {
   return withSettings(
      {
         cwd: serverRootPath,
         env: { PUBLISHER_WATCH_ENVIRONMENTS: environmentName },
      },
      () => new EnvironmentStore(serverRootPath, { storageManager }),
   );
}

describe("EnvironmentStore Service", () => {
   let environmentStore: EnvironmentStore;

   beforeEach(async () => {
      // Clean up any existing test directory
      if (existsSync(serverRootPath)) {
         rmSync(serverRootPath, { recursive: true, force: true });
      }
      mkdirSync(serverRootPath);
      // Default every test back to the config-file boot path. bun runs all specs
      // in one process, so a leaked value would silently switch later tests onto
      // the database-restore branch.
      mockDbEnvironments = [];
      mockDbDestinations = [];
      failNextDestinationReads = 0;
      sandbox = sinon.createSandbox();

      environmentStore = startedStore(
         new EnvironmentStore(serverRootPath, {
            storageManager,
         }),
      );
   });

   afterEach(async () => {
      // A test that boots its own store never awaits this one, whose
      // initialization recreates serverRootPath. Left running, it can land
      // between the rm and the mkdir below, which then fails with EEXIST.
      await environmentStore.finishedInitialization;
      // Clean up the test directory after each test
      if (existsSync(serverRootPath)) {
         rmSync(serverRootPath, { recursive: true, force: true });
      }
      mkdirSync(serverRootPath);
      mockDbEnvironments = [];
      mockDbDestinations = [];
      failNextDestinationReads = 0;
      sandbox.restore();
   });

   it("should not load a package if the project does not exist", async () => {
      await expect(
         environmentStore.getEnvironment(
            parseEnvironmentName("non-existent-project"),
         ),
      ).rejects.toThrow();
   });

   it(
      "should create and manage projects with connections",
      async () => {
         // Create a project directory
         const projectPath = path.join(serverRootPath, projectName);
         mkdirSync(projectPath, { recursive: true });
         // Create publisher.json manifest file
         writeFileSync(
            path.join(projectPath, "publisher.json"),
            JSON.stringify({
               version: "1.0.0",
               name: projectName,
               description: "Test package",
            }),
         );

         // Create publisher config
         const publisherConfigPath = path.join(
            serverRootPath,
            "publisher.config.json",
         );
         writeFileSync(
            publisherConfigPath,
            JSON.stringify({
               frozenConfig: false,
               environments: [
                  {
                     name: projectName,
                     packages: [
                        {
                           name: projectName,
                           location: projectPath,
                        },
                     ],
                     connections: [
                        {
                           name: "testConnection",
                           type: "postgres",
                        },
                     ],
                  },
               ],
            }),
         );

         // Test that the project can be retrieved
         const project = await environmentStore.getEnvironment(
            parseEnvironmentName(projectName),
         );
         expect(project).toBeInstanceOf(Environment);
         expect(project.metadata.name).toBe(projectName);
      },
      { timeout: 30000 },
   );

   it("should handle multiple projects", async () => {
      const projectName1 = "project1";
      const projectName2 = "project2";
      const projectPath1 = path.join(serverRootPath, projectName1);
      const projectPath2 = path.join(serverRootPath, projectName2);

      // Create project directories
      mkdirSync(projectPath1, { recursive: true });
      mkdirSync(projectPath2, { recursive: true });

      // Create publisher config
      const publisherConfigPath = path.join(
         serverRootPath,
         "publisher.config.json",
      );
      writeFileSync(
         publisherConfigPath,
         JSON.stringify({
            frozenConfig: false,
            environments: [
               {
                  name: projectName1,
                  packages: [
                     {
                        name: projectName1,
                        location: projectPath1,
                     },
                  ],
                  connections: [
                     {
                        name: "testConnection",
                        type: "postgres",
                     },
                  ],
               },
               {
                  name: projectName2,
                  packages: [
                     {
                        name: projectName2,
                        location: projectPath2,
                     },
                  ],
                  connections: [
                     {
                        name: "testConnection2",
                        type: "bigquery",
                        bigqueryConnection: {},
                     },
                  ],
               },
            ],
         }),
      );

      // Create a new project store that will read the configuration
      const newEnvironmentStore = startedStore(
         new EnvironmentStore(serverRootPath, {
            storageManager,
         }),
      );
      await newEnvironmentStore.finishedInitialization;

      // Test that both projects can be listed
      const projects = await newEnvironmentStore.listEnvironments();
      expect(projects).toBeInstanceOf(Array);
      expect(projects.length).toBe(2);
      expect(projects.map((p) => p.name)).toContain(projectName1);
      expect(projects.map((p) => p.name)).toContain(projectName2);
   });

   it("should skip a project with invalid startup connection config", async () => {
      const validProjectName = "valid-project";
      const invalidProjectName = "invalid-motherduck-project";
      const validProjectPath = path.join(serverRootPath, validProjectName);
      const invalidProjectPath = path.join(serverRootPath, invalidProjectName);

      mkdirSync(validProjectPath, { recursive: true });
      mkdirSync(invalidProjectPath, { recursive: true });
      writeFileSync(
         path.join(validProjectPath, "publisher.json"),
         JSON.stringify({
            version: "1.0.0",
            name: validProjectName,
            description: "Valid project",
         }),
      );
      writeFileSync(
         path.join(invalidProjectPath, "publisher.json"),
         JSON.stringify({
            version: "1.0.0",
            name: invalidProjectName,
            description: "Invalid project",
         }),
      );

      const publisherConfigPath = path.join(
         serverRootPath,
         "publisher.config.json",
      );
      writeFileSync(
         publisherConfigPath,
         JSON.stringify({
            frozenConfig: false,
            environments: [
               {
                  name: invalidProjectName,
                  packages: [
                     {
                        name: invalidProjectName,
                        location: invalidProjectPath,
                     },
                  ],
                  connections: [
                     {
                        name: "motherduck",
                        type: "motherduck",
                        motherduckConnection: {},
                     },
                  ],
               },
               {
                  name: validProjectName,
                  packages: [
                     {
                        name: validProjectName,
                        location: validProjectPath,
                     },
                  ],
                  connections: [],
               },
            ],
         }),
      );

      const newEnvironmentStore = startedStore(
         new EnvironmentStore(serverRootPath, {
            storageManager,
         }),
      );
      await newEnvironmentStore.finishedInitialization;

      const projects = await newEnvironmentStore.listEnvironments();
      expect(projects.map((p) => p.name)).toEqual([validProjectName]);
      await expect(
         newEnvironmentStore.getEnvironment(
            parseEnvironmentName(invalidProjectName),
         ),
      ).rejects.toThrow();

      // The skip is not fatal, so the server still serves. getStatus is the
      // only place that says the environment is missing rather than never
      // configured: without loadErrors the two are indistinguishable.
      const status = await newEnvironmentStore.getStatus();
      expect(status.operationalState).toBe("serving");
      expect(status.environments.map((e) => e.name)).toEqual([
         validProjectName,
      ]);
      expect(status.loadErrors).toHaveLength(1);
      expect(status.loadErrors?.[0]?.environment).toBe(invalidProjectName);
      expect(status.loadErrors?.[0]?.package).toBeUndefined();
      expect(status.loadErrors?.[0]?.message).toBeTruthy();
   });

   it("should omit loadErrors when every environment loads", async () => {
      const projectPath = path.join(serverRootPath, projectName);
      mkdirSync(projectPath, { recursive: true });
      writeFileSync(
         path.join(projectPath, "publisher.json"),
         JSON.stringify({
            version: "1.0.0",
            name: projectName,
            description: "Test package",
         }),
      );
      writeFileSync(
         path.join(serverRootPath, "publisher.config.json"),
         JSON.stringify({
            frozenConfig: false,
            environments: [
               {
                  name: projectName,
                  packages: [{ name: projectName, location: projectPath }],
                  connections: [],
               },
            ],
         }),
      );

      const newEnvironmentStore = startedStore(
         new EnvironmentStore(serverRootPath, {
            storageManager,
         }),
      );
      await newEnvironmentStore.finishedInitialization;

      // Absent, not an empty array: a healthy status is unchanged by this
      // field's existence.
      const status = await newEnvironmentStore.getStatus();
      expect(status.operationalState).toBe("serving");
      expect(status.loadErrors).toBeUndefined();
      expect("loadErrors" in status).toBe(false);
   });

   it("keeps good packages serving when a sibling's location is bad", async () => {
      // The headline case: one bad location in an environment must not take
      // down its healthy siblings. Two good packages plus one whose location
      // does not exist -> both good ones serve, the bad one is a per-package
      // loadError, and the environment is intact.
      const goodA = path.join(serverRootPath, "good-a");
      const goodB = path.join(serverRootPath, "good-b");
      for (const dir of [goodA, goodB]) {
         mkdirSync(dir, { recursive: true });
         writeFileSync(
            path.join(dir, "publisher.json"),
            JSON.stringify({ version: "1.0.0", name: path.basename(dir) }),
         );
      }
      writeFileSync(
         path.join(serverRootPath, "publisher.config.json"),
         JSON.stringify({
            environments: [
               {
                  name: projectName,
                  packages: [
                     { name: "good-a", location: goodA },
                     { name: "bad", location: "/non/existent/path" },
                     { name: "good-b", location: goodB },
                  ],
                  connections: [],
               },
            ],
         }),
      );

      const newEnvironmentStore = startedStore(
         new EnvironmentStore(serverRootPath, {
            storageManager,
         }),
      );
      await newEnvironmentStore.finishedInitialization;

      const status = await newEnvironmentStore.getStatus();
      expect(status.operationalState).toBe("serving");
      expect(status.environments.map((e) => e.name)).toEqual([projectName]);

      const environment = await newEnvironmentStore.getEnvironment(
         parseEnvironmentName(projectName),
      );
      const packages = await environment.listPackages();
      expect(packages.map((p) => p.name).sort()).toEqual(["good-a", "good-b"]);

      expect(status.loadErrors).toHaveLength(1);
      expect(status.loadErrors?.[0]?.environment).toBe(projectName);
      expect(status.loadErrors?.[0]?.package).toBe("bad");
      // The message has to say the configured location is what is wrong. The
      // un-mounted package also fails its lazy load on the manifest that was
      // never copied, and reporting that instead points the reader at
      // publisher_data/ for what is really a typo in the config. It names the
      // package, not the server path, which a caller must not learn.
      expect(status.loadErrors?.[0]?.message).toContain(
         "Package bad for environment",
      );
      expect(status.loadErrors?.[0]?.message).toContain(
         "not found at its configured location",
      );
      expect(status.loadErrors?.[0]?.message).not.toContain("/non/existent");
      expect(status.loadErrors?.[0]?.message).not.toContain("publisher_data");
   });

   it.skipIf(
      process.platform === "win32" ||
         Bun.spawnSync(["which", "zip"]).exitCode !== 0,
   )("serves a package whose configured location is a local zip", async () => {
      // The package is the archive's contents, extracted at mount time, not
      // the .zip file itself.
      const source = path.join(serverRootPath, "zip-src");
      mkdirSync(source, { recursive: true });
      writeFileSync(
         path.join(source, "publisher.json"),
         JSON.stringify({ version: "1.0.0", name: "zipped" }),
      );
      const mount = path.join(serverRootPath, "mount");
      mkdirSync(mount, { recursive: true });
      const zipped = Bun.spawnSync(
         ["zip", "-q", "-r", path.join(mount, "zipped.zip"), "."],
         { cwd: source },
      );
      expect(zipped.exitCode).toBe(0);
      writeFileSync(
         path.join(serverRootPath, "publisher.config.json"),
         JSON.stringify({
            environments: [
               {
                  name: projectName,
                  packages: [
                     {
                        name: "zipped",
                        location: path.join(mount, "zipped.zip"),
                     },
                  ],
                  connections: [],
               },
            ],
         }),
      );

      const newEnvironmentStore = startedStore(
         new EnvironmentStore(serverRootPath, {
            storageManager,
         }),
      );
      await newEnvironmentStore.finishedInitialization;

      const status = await newEnvironmentStore.getStatus();
      expect(status.loadErrors).toBeUndefined();
      const environment = await newEnvironmentStore.getEnvironment(
         parseEnvironmentName(projectName),
      );
      const packages = await environment.listPackages();
      expect(packages.map((p) => p.name)).toEqual(["zipped"]);
      // Nothing was written beside the archive.
      expect(readdirSync(mount)).toEqual(["zipped.zip"]);
   });

   it("reports a stale loadErrors entry when a reload fails, and clears it on recovery", async () => {
      // A failed RELOAD keeps the last good compiled model serving (the
      // package must not vanish), but the served model is now older than the
      // files on disk. That staleness must be visible in /status: it is the
      // only off-box signal that a watch-mode save or reload failed.
      const projectPath = path.join(serverRootPath, projectName);
      mkdirSync(projectPath, { recursive: true });
      writeFileSync(
         path.join(projectPath, "publisher.json"),
         JSON.stringify({ version: "1.0.0", name: projectName }),
      );
      writeFileSync(
         path.join(projectPath, "model.malloy"),
         'source: s1 is duckdb.sql("SELECT 1 as n")\n',
      );
      writeFileSync(
         path.join(serverRootPath, "publisher.config.json"),
         JSON.stringify({
            frozenConfig: false,
            environments: [
               {
                  name: projectName,
                  packages: [{ name: projectName, location: projectPath }],
                  connections: [],
               },
            ],
         }),
      );

      // A reload recompiles a package mounted in place (a watched
      // environment's); a published version is immutable and answers a
      // reload unchanged. So the environment is mounted in place, and the
      // break lands in the package's own source.
      const store = watchedStore(serverRootPath, projectName);
      startedStore(store);
      await store.finishedInitialization;
      expect((await store.getStatus()).loadErrors).toBeUndefined();

      const servedModel = path.join(projectPath, "model.malloy");
      writeFileSync(servedModel, "source: s1 is duckdb.sql(\n"); // parse error

      const environment = await store.getEnvironment(
         parseEnvironmentName(projectName),
      );
      await expect(
         environment.getPackage(parsePackageName(projectName), true),
      ).rejects.toThrow();

      const status = await store.getStatus();
      // Still serving: the package remains listed under its environment...
      const envEntry = status.environments.find((e) => e.name === projectName);
      expect(
         (envEntry?.packages ?? []).some((p) => p.name === projectName),
      ).toBe(true);
      // ...and the failure is reported as stale, with when and why.
      expect(status.loadErrors).toHaveLength(1);
      const entry = status.loadErrors?.[0];
      expect(entry?.environment).toBe(projectName);
      expect(entry?.package).toBe(projectName);
      expect(entry?.stale).toBe(true);
      expect(entry?.failedAt).toBeTruthy();
      expect(entry?.message).toBeTruthy();

      // Fixing the file and reloading clears the entry: a healthy status
      // omits loadErrors entirely (the byte-for-byte-healthy contract).
      writeFileSync(servedModel, 'source: s1 is duckdb.sql("SELECT 2 as n")\n');
      await environment.getPackage(parsePackageName(projectName), true);
      const healthy = await store.getStatus();
      expect(healthy.loadErrors).toBeUndefined();
   });

   it("calls the package-loaded hook for each package loaded at boot, and again on reload", async () => {
      // The hook is how the semantic index starts building before anyone asks
      // a question. It is set in the same synchronous turn as the store is
      // constructed, exactly as server.ts does, so it is in place before
      // initialization creates the first Environment.
      const projectPath = path.join(serverRootPath, projectName);
      mkdirSync(projectPath, { recursive: true });
      writeFileSync(
         path.join(projectPath, "publisher.json"),
         JSON.stringify({ version: "1.0.0", name: projectName }),
      );
      writeFileSync(
         path.join(projectPath, "model.malloy"),
         'source: s1 is duckdb.sql("SELECT 1 as n")\n',
      );
      writeFileSync(
         path.join(serverRootPath, "publisher.config.json"),
         JSON.stringify({
            frozenConfig: false,
            environments: [
               {
                  name: projectName,
                  packages: [{ name: projectName, location: projectPath }],
                  connections: [],
               },
            ],
         }),
      );

      const loaded: Array<{ environmentName: string; packageName: string }> =
         [];
      const instances: unknown[] = [];
      // Mounted in place, as a watched environment is: only such a package
      // recompiles on a reload (a published version answers it unchanged).
      const store = watchedStore(serverRootPath, projectName);
      startedStore(store);
      store.setPackageLoadedHook((environmentName, pkg) => {
         loaded.push({ environmentName, packageName: pkg.getPackageName() });
         instances.push(pkg);
      });
      await store.finishedInitialization;

      expect(loaded).toEqual([
         { environmentName: projectName, packageName: projectName },
      ]);

      // Looking the package up again is not a load.
      const environment = await store.getEnvironment(
         parseEnvironmentName(projectName),
      );
      await environment.getPackage(parsePackageName(projectName), false);
      expect(loaded.length).toBe(1);

      // A reload is a new Package instance, and so a new notification.
      const reloaded = await environment.getPackage(
         parsePackageName(projectName),
         true,
      );
      expect(loaded.length).toBe(2);
      expect(instances[1]).toBe(reloaded);
      expect(instances[1]).not.toBe(instances[0]);
   });

   it("forwards the version and package-retiring hooks to every environment, naming it, and detaches them with null", async () => {
      const projectPath = path.join(serverRootPath, projectName);
      mkdirSync(projectPath, { recursive: true });
      writeFileSync(
         path.join(projectPath, "publisher.json"),
         JSON.stringify({ version: "1.0.0", name: projectName }),
      );
      writeFileSync(
         path.join(serverRootPath, "publisher.config.json"),
         JSON.stringify({
            environments: [
               {
                  name: projectName,
                  packages: [{ name: projectName, location: projectPath }],
                  connections: [],
               },
            ],
         }),
      );
      const store = startedStore(
         new EnvironmentStore(serverRootPath, { storageManager }),
      );
      await store.finishedInitialization;
      const environment = await store.getEnvironment(
         parseEnvironmentName(projectName),
      );
      type Forwarded = (packageName: string, versionId: string) => unknown;
      const forwarded = (name: string) =>
         (environment as unknown as Record<string, Forwarded | null>)[name];

      const calls: unknown[][] = [];
      store.setVersionArchivedHook((...args) => void calls.push(args));
      store.setVersionDeletedHook((...args) => void calls.push(args));
      store.setOwedReclaimHook(async (...args) => void calls.push(args));
      store.setVersionUnarchivedHook(async (...args) => void calls.push(args));
      store.setPackageRetiringHook(async (...args) => void calls.push(args));
      forwarded("versionArchivedHook")?.("pkg", "1.0.0");
      forwarded("versionDeletedHook")?.("pkg", "1.0.1");
      await forwarded("owedReclaimHook")?.("pkg", "1.0.2");
      await forwarded("versionUnarchivedHook")?.("pkg", "1.0.3");
      await (
         forwarded("packageRetiringHook") as
            | ((packageName: string) => Promise<void>)
            | null
      )?.("pkg");
      expect(calls).toEqual([
         [projectName, "pkg", "1.0.0"],
         [projectName, "pkg", "1.0.1"],
         [environment, "pkg", "1.0.2"],
         [environment, "pkg", "1.0.3"],
         [projectName, "pkg"],
      ]);

      store.setVersionArchivedHook(null);
      store.setVersionDeletedHook(null);
      store.setOwedReclaimHook(null);
      store.setVersionUnarchivedHook(null);
      store.setPackageRetiringHook(null);
      expect(forwarded("versionArchivedHook")).toBeNull();
      expect(forwarded("versionDeletedHook")).toBeNull();
      expect(forwarded("owedReclaimHook")).toBeNull();
      expect(forwarded("versionUnarchivedHook")).toBeNull();
      expect(forwarded("packageRetiringHook")).toBeNull();
   });

   it("keeps sibling packages serving when one sharing their location fails to extract", async () => {
      // Packages grouped under ONE location share a single download, then each
      // is extracted separately. A failure in one extract must not strand the
      // siblings queued behind it: the group-level catch used to wrap the whole
      // loop, so with three packages from one repo a throw on the second meant
      // the third was never copied even though nothing was wrong with it.
      // A repository, because a local location is published without the
      // shared download (publishConfiguredPackages).
      const packageNames = ["first", "middle", "last"];
      const fakeGit = (() => ({
         env() {
            return this;
         },
         clone: (
            _repoUrl: string,
            dir: string,
            _opts: unknown,
            cb: (err: Error | null) => void,
         ) => {
            for (const name of packageNames) {
               mkdirSync(path.join(dir, name), { recursive: true });
               writeFileSync(
                  path.join(dir, name, "publisher.json"),
                  JSON.stringify({ version: "1.0.0", name }),
               );
            }
            cb(null);
         },
      })) as unknown as typeof simpleGit;

      writeFileSync(
         path.join(serverRootPath, "publisher.config.json"),
         JSON.stringify({
            environments: [
               {
                  name: projectName,
                  packages: packageNames.map((name) => ({
                     name,
                     location: `https://github.com/example/repo/tree/main/${name}`,
                  })),
                  connections: [],
               },
            ],
         }),
      );

      // Fail exactly one package's copy. Everything before it is shared across
      // the group (one clone), so the copy is the only per-package step that
      // can realistically fail on its own — the same shape as a GitHub
      // subdirectory that isn't there.
      const realCp = fsPromises.cp;
      const cpStub = sinon.stub(fsPromises, "cp").callsFake((async (
         src: Parameters<typeof realCp>[0],
         dest: Parameters<typeof realCp>[1],
         opts?: Parameters<typeof realCp>[2],
      ) => {
         if (String(dest).endsWith(`${path.sep}middle`)) {
            throw new Error("simulated extract failure for middle");
         }
         return realCp(src, dest, opts);
      }) as typeof realCp);

      const errorSpy = spyOn(logger, "error");
      try {
         const newEnvironmentStore = startedStore(
            new EnvironmentStore(serverRootPath, {
               storageManager,
               simpleGit: fakeGit,
            }),
         );
         await newEnvironmentStore.finishedInitialization;

         const environment = await newEnvironmentStore.getEnvironment(
            parseEnvironmentName(projectName),
         );
         const packages = await environment.listPackages();
         // "last" is the one that regressed: it is queued behind the failure.
         expect(packages.map((p) => p.name).sort()).toEqual(["first", "last"]);

         const status = await newEnvironmentStore.getStatus();
         expect(status.operationalState).toBe("serving");
         expect(status.loadErrors).toHaveLength(1);
         expect(status.loadErrors?.[0]?.package).toBe("middle");
         // A failure it cannot place is reported by a fixed message, its detail is in the log.
         expect(status.loadErrors?.[0]?.message).toBe("Internal server error.");
         expect(JSON.stringify(errorSpy.mock.calls)).toContain(
            "simulated extract failure",
         );
      } finally {
         cpStub.restore();
         errorSpy.mockRestore();
      }
   });

   it("does not delete the environment directory when a package name is rejected", async () => {
      // A package name that fails the allowlist throws as the FIRST statement of
      // the extract, so the per-package catch runs before any path for it
      // exists. safeJoinUnderRoot deliberately allows a name that resolves to
      // the root, so re-deriving the cleanup target from the name would hand it
      // the whole environment directory and take the healthy siblings with it.
      const good = path.join(serverRootPath, "good-src");
      mkdirSync(good, { recursive: true });
      writeFileSync(
         path.join(good, "publisher.json"),
         JSON.stringify({ version: "1.0.0", name: "good" }),
      );

      writeFileSync(
         path.join(serverRootPath, "publisher.config.json"),
         JSON.stringify({
            environments: [
               {
                  name: projectName,
                  packages: [
                     { name: "good", location: good },
                     { name: ".", location: good },
                  ],
                  connections: [],
               },
            ],
         }),
      );

      // Watched: its local packages are served from their sources, where
      // they are, so nothing is placed for them and nothing is cleaned up.
      const newEnvironmentStore = watchedStore(serverRootPath, projectName);
      startedStore(newEnvironmentStore);
      await newEnvironmentStore.finishedInitialization;

      // Boot pre-validates the names and skips the environment, so reach the
      // lazy path, which passes the config's package names through unchecked.
      await newEnvironmentStore
         .getEnvironment(parseEnvironmentName(projectName))
         .catch(() => {});

      const envDir = path.join(serverRootPath, "publisher_data", projectName);
      // The environment directory and the healthy sibling's source must both
      // survive.
      expect(existsSync(envDir)).toBe(true);
      expect(existsSync(path.join(good, "publisher.json"))).toBe(true);
   });

   it("should not report an environment that is serving even if its database sync fails", async () => {
      // An environment reaches this.environments before addEnvironmentToDatabase
      // runs, so a throw from that tail is caught by the same handler that
      // records load failures. The environment is live and listed, so reporting
      // it as a load failure would make the status contradict itself.
      const projectPath = path.join(serverRootPath, projectName);
      mkdirSync(projectPath, { recursive: true });
      writeFileSync(
         path.join(projectPath, "publisher.json"),
         JSON.stringify({ version: "1.0.0", name: projectName }),
      );
      writeFileSync(
         path.join(serverRootPath, "publisher.config.json"),
         JSON.stringify({
            frozenConfig: false,
            environments: [
               {
                  name: projectName,
                  packages: [{ name: projectName, location: projectPath }],
                  connections: [],
               },
            ],
         }),
      );

      // Stub the prototype before constructing: the constructor starts
      // initialize() immediately, so stubbing the instance would race it.
      sandbox
         .stub(EnvironmentStore.prototype, "writeEnvironmentRows")
         .rejects(new Error("database write failed"));

      const newEnvironmentStore = startedStore(
         new EnvironmentStore(serverRootPath, {
            storageManager,
         }),
      );
      await newEnvironmentStore.finishedInitialization;

      const status = await newEnvironmentStore.getStatus();
      expect(status.operationalState).toBe("serving");
      // Still serving it, so it must not also be reported as not loaded.
      expect(status.environments.map((e) => e.name)).toEqual([projectName]);
      expect(status.loadErrors).toBeUndefined();
   });

   it("should report an environment that failed to restore from the database", async () => {
      // The database-restore branch, not the config branch: initialize() takes
      // this one whenever INITIALIZE_STORAGE is not "true" and the database
      // already holds environments, which is every restart of a server with a
      // persisted publisher.db. It has its own catch, so a failure recorded only
      // on the config path would be dropped on the path production actually
      // takes.
      const envName = "restored-env";
      const envPath = path.join(serverRootPath, envName);

      // Exists, so the "files missing" branch is skipped, but is a file rather
      // than a directory, so Environment.create throws. Stands in for any stored
      // path that goes bad between restarts.
      writeFileSync(envPath, "not a directory");

      writeFileSync(
         path.join(serverRootPath, "publisher.config.json"),
         JSON.stringify({
            frozenConfig: false,
            environments: [
               {
                  name: envName,
                  packages: [{ name: envName, location: envPath }],
                  connections: [],
               },
            ],
         }),
      );

      mockDbEnvironments = [
         {
            id: "restored-env-id",
            name: envName,
            path: envPath,
            metadata: {},
         },
      ];

      const newEnvironmentStore = startedStore(
         new EnvironmentStore(serverRootPath, {
            storageManager,
         }),
      );
      await newEnvironmentStore.finishedInitialization;

      const status = await newEnvironmentStore.getStatus();
      expect(status.operationalState).toBe("serving");
      expect(status.environments.map((e) => e.name)).toEqual([]);
      expect(status.loadErrors).toHaveLength(1);
      expect(status.loadErrors?.[0]?.environment).toBe(envName);
      expect(status.loadErrors?.[0]?.message).toBeTruthy();
   });

   it("serves an environment created over the API after the server root moves (#2222)", async () => {
      // The row holds the absolute path the environment was created at, under
      // a root that has since moved; the moved root holds its directory.
      const envName = "moved-env";
      const movedFrom = path.join(TEMP_DIR_PATH, "a-root-that-moved-away");
      rmSync(movedFrom, { recursive: true, force: true });
      mkdirSync(path.join(serverRootPath, "publisher_data", envName), {
         recursive: true,
      });
      writeFileSync(
         path.join(serverRootPath, "publisher.config.json"),
         JSON.stringify({ frozenConfig: false, environments: [] }),
      );
      mockDbEnvironments = [
         {
            id: "moved-env-id",
            name: envName,
            path: path.join(movedFrom, "publisher_data", envName),
            metadata: {},
         },
      ];
      const repository = storageManager.getRepository();
      const update = sandbox.spy(repository, "updateEnvironment");
      sandbox.stub(storageManager, "getRepository").returns(repository);

      const newEnvironmentStore = startedStore(
         new EnvironmentStore(serverRootPath, {
            storageManager,
         }),
      );
      await newEnvironmentStore.finishedInitialization;

      const status = await newEnvironmentStore.getStatus();
      expect(status.environments.map((e) => e.name)).toEqual([envName]);
      expect(status.loadErrors).toBeUndefined();
      expect(
         (
            await newEnvironmentStore.getEnvironment(
               parseEnvironmentName(envName),
               false,
            )
         ).getEnvironmentPath(),
      ).toBe(path.join(serverRootPath, "publisher_data", envName));
      // Written back, so the row names the path it is served from.
      expect(
         update.calledWith("moved-env-id", {
            path: path.join(serverRootPath, "publisher_data", envName),
         }),
      ).toBe(true);
   });

   it("logs a failed path write-back after a root move by its code, and still serves (#2222)", async () => {
      const envName = "moved-env-unwritable";
      mkdirSync(path.join(serverRootPath, "publisher_data", envName), {
         recursive: true,
      });
      writeFileSync(
         path.join(serverRootPath, "publisher.config.json"),
         JSON.stringify({ frozenConfig: false, environments: [] }),
      );
      mockDbEnvironments = [
         {
            id: "moved-env-unwritable-id",
            name: envName,
            path: path.join(
               TEMP_DIR_PATH,
               "a-root-that-moved-away",
               "publisher_data",
               envName,
            ),
            metadata: {},
         },
      ];
      const repository = storageManager.getRepository();
      sandbox
         .stub(repository, "updateEnvironment")
         .rejects(new Error("disk full at /secret/publisher.db"));
      sandbox.stub(storageManager, "getRepository").returns(repository);
      const warn = sandbox.spy(logger, "warn");

      const newEnvironmentStore = startedStore(
         new EnvironmentStore(serverRootPath, {
            storageManager,
         }),
      );
      await newEnvironmentStore.finishedInitialization;

      const status = await newEnvironmentStore.getStatus();
      expect(status.environments.map((e) => e.name)).toEqual([envName]);
      const call = warn
         .getCalls()
         .find((each) => String(each.args[0]).includes("Could not record"));
      // The error's code, never its message, which can name a path.
      expect((call?.args as unknown[] | undefined)?.[1]).toEqual({
         code: "Error",
      });
   });

   it("should report configured storage destinations on the status endpoint", async () => {
      // The status endpoint is how an operator or orchestrator confirms a worker
      // picked up the destination it was configured with. It reports the name and
      // type; the catalog credentials behind them must not leave the server.
      const envPath = path.join(serverRootPath, projectName);
      mkdirSync(envPath, { recursive: true });
      writeFileSync(
         path.join(envPath, "publisher.json"),
         JSON.stringify({ version: "1.0.0", name: projectName }),
      );

      writeFileSync(
         path.join(serverRootPath, "publisher.config.json"),
         JSON.stringify({
            frozenConfig: false,
            environments: [
               {
                  name: projectName,
                  packages: [{ name: projectName, location: envPath }],
                  connections: [],
                  storageDestinations: [
                     {
                        name: "managed",
                        type: "ducklake",
                        ducklakeConnection: {
                           catalog: {
                              postgresConnection: {
                                 host: "catalog.internal",
                                 databaseName: "ducklake",
                                 userName: "publisher",
                                 password: "catalog-secret",
                              },
                           },
                           storage: { bucketUrl: "gs://managed-tier/org_a" },
                        },
                     },
                  ],
               },
            ],
         }),
      );

      const newEnvironmentStore = startedStore(
         new EnvironmentStore(serverRootPath, {
            storageManager,
         }),
      );
      await newEnvironmentStore.finishedInitialization;

      const status = await newEnvironmentStore.getStatus();
      const environment = status.environments.find(
         (e) => e.name === projectName,
      );
      expect(environment?.storageDestinations).toEqual([
         { name: "managed", type: "ducklake" },
      ]);
      expect(JSON.stringify(status)).not.toContain("catalog-secret");
      // Absent from the connection list in the same payload: that disjointness is
      // the whole point of the second list.
      expect(environment?.connections?.map((c) => c.name)).toEqual([]);
   });

   it("should persist a destination so a restart restores it from the database", async () => {
      // A destination is not a connection row, but it has to outlive a restart
      // the same way a connection does: without this, every materialized query
      // naming it falls back to running live until something re-registers it.
      const envPath = path.join(serverRootPath, projectName);
      mkdirSync(envPath, { recursive: true });
      writeFileSync(
         path.join(envPath, "publisher.json"),
         JSON.stringify({ version: "1.0.0", name: projectName }),
      );
      writeFileSync(
         path.join(serverRootPath, "publisher.config.json"),
         JSON.stringify({
            frozenConfig: false,
            environments: [
               {
                  name: projectName,
                  packages: [{ name: projectName, location: envPath }],
                  connections: [],
                  storageDestinations: [managedDestination()],
               },
            ],
         }),
      );

      const firstBoot = startedStore(
         new EnvironmentStore(serverRootPath, {
            storageManager,
         }),
      );
      await firstBoot.finishedInitialization;

      expect(mockDbDestinations.map((row) => row.name)).toEqual(["managed"]);
      expect(mockDbDestinations[0].type).toBe("ducklake");

      // Restart: the database now holds the environment, so initialize() takes
      // the restore branch, and the config file no longer declares anything.
      mockDbEnvironments = [
         {
            id: mockDbDestinations[0].environmentId,
            name: projectName,
            path: envPath,
            metadata: {},
         },
      ];
      writeFileSync(
         path.join(serverRootPath, "publisher.config.json"),
         JSON.stringify({
            frozenConfig: false,
            environments: [
               {
                  name: projectName,
                  packages: [{ name: projectName, location: envPath }],
                  connections: [],
               },
            ],
         }),
      );

      const afterRestart = startedStore(
         new EnvironmentStore(serverRootPath, {
            storageManager,
         }),
      );
      await afterRestart.finishedInitialization;

      const environment = await afterRestart.getEnvironment(
         parseEnvironmentName(projectName),
      );
      expect(
         environment.getStorageDestination("managed").ducklakeConnection
            ?.storage?.bucketUrl,
      ).toBe("gs://managed-tier/org_a");
   });

   it("should prune a stored destination the environment no longer holds", async () => {
      // The list has replace semantics, so a row left behind for a removed
      // destination would resurrect it at the next restart.
      const envPath = path.join(serverRootPath, projectName);
      mkdirSync(envPath, { recursive: true });
      writeFileSync(
         path.join(envPath, "publisher.json"),
         JSON.stringify({ version: "1.0.0", name: projectName }),
      );
      writeFileSync(
         path.join(serverRootPath, "publisher.config.json"),
         JSON.stringify({
            frozenConfig: false,
            environments: [
               {
                  name: projectName,
                  packages: [{ name: projectName, location: envPath }],
                  connections: [],
                  storageDestinations: [managedDestination()],
               },
            ],
         }),
      );

      const newEnvironmentStore = startedStore(
         new EnvironmentStore(serverRootPath, {
            storageManager,
         }),
      );
      await newEnvironmentStore.finishedInitialization;
      expect(mockDbDestinations.map((row) => row.name)).toEqual(["managed"]);

      await newEnvironmentStore.updateEnvironment(projectName, {
         name: projectName,
         storageDestinations: [managedDestination("replacement")],
      });

      expect(mockDbDestinations.map((row) => row.name)).toEqual([
         "replacement",
      ]);
   });

   it("should not delete stored destinations when the environment directory is missing", async () => {
      // The other way an empty list reaches the sync as though it were desired.
      // A boot that cannot find an environment's directory reloads it from
      // config, and a config declaring no destinations normalizes to `[]` — which
      // is an instruction to clear, so the rows are pruned and a destination
      // registered over the API is gone for good. The directory being absent is
      // transient; the deletion is not.
      const envPath = path.join(serverRootPath, projectName);
      mkdirSync(envPath, { recursive: true });
      writeFileSync(
         path.join(envPath, "publisher.json"),
         JSON.stringify({ version: "1.0.0", name: projectName }),
      );
      writeFileSync(
         path.join(serverRootPath, "publisher.config.json"),
         JSON.stringify({
            frozenConfig: false,
            environments: [
               {
                  name: projectName,
                  packages: [{ name: projectName, location: envPath }],
                  connections: [],
                  storageDestinations: [managedDestination()],
               },
            ],
         }),
      );

      const firstBoot = startedStore(
         new EnvironmentStore(serverRootPath, {
            storageManager,
         }),
      );
      await firstBoot.finishedInitialization;
      expect(mockDbDestinations.map((row) => row.name)).toEqual(["managed"]);

      // Restart with the row present, the config no longer declaring the
      // destination, and the recorded directory gone.
      const missingPath = path.join(serverRootPath, "gone-missing");
      mockDbEnvironments = [
         {
            id: mockDbDestinations[0].environmentId,
            name: projectName,
            path: missingPath,
            metadata: {},
         },
      ];
      writeFileSync(
         path.join(serverRootPath, "publisher.config.json"),
         JSON.stringify({
            frozenConfig: false,
            environments: [
               {
                  name: projectName,
                  packages: [{ name: projectName, location: envPath }],
                  connections: [],
               },
            ],
         }),
      );

      const afterRestart = startedStore(
         new EnvironmentStore(serverRootPath, {
            storageManager,
         }),
      );
      await afterRestart.finishedInitialization;

      expect(mockDbDestinations.map((row) => row.name)).toEqual(["managed"]);
   });

   it("should not delete stored destinations when the load could not read them", async () => {
      // The pair that bites: a read failure leaves the in-memory list EMPTY, and
      // the sync deletes rows the list does not hold. Reconciling to it would turn
      // a transient error into permanent deletion — the next restart has nothing
      // to restore, and every materialized query serves live for good.
      const envPath = path.join(serverRootPath, projectName);
      mkdirSync(envPath, { recursive: true });
      writeFileSync(
         path.join(envPath, "publisher.json"),
         JSON.stringify({ version: "1.0.0", name: projectName }),
      );
      // Config declares nothing, so the fallback on a failed read is an empty list.
      writeFileSync(
         path.join(serverRootPath, "publisher.config.json"),
         JSON.stringify({
            frozenConfig: false,
            environments: [
               {
                  name: projectName,
                  packages: [{ name: projectName, location: envPath }],
                  connections: [],
               },
            ],
         }),
      );
      // The id the sync will resolve for this environment: the mock's
      // getEnvironmentByName answers null, so addEnvironmentMetadata creates one
      // and gets "test-project-id" back. The seeded row has to hang off the SAME
      // id or the prune has nothing in scope and the test proves nothing.
      mockDbEnvironments = [
         {
            id: "test-project-id",
            name: projectName,
            path: envPath,
            metadata: {},
         },
      ];
      mockDbDestinations = [
         {
            id: "test-project-id-managed",
            environmentId: "test-project-id",
            name: "managed",
            type: "ducklake",
            config: managedDestination(),
         },
      ];
      // The read at restore fails; every later read (the sync's own) succeeds.
      failNextDestinationReads = 1;

      const newEnvironmentStore = startedStore(
         new EnvironmentStore(serverRootPath, {
            storageManager,
         }),
      );
      await newEnvironmentStore.finishedInitialization;

      // An ordinary environment write — a readme edit is enough to reach the sync.
      await newEnvironmentStore.updateEnvironment(projectName, {
         name: projectName,
         readme: "touched",
      });

      expect(mockDbDestinations.map((row) => row.name)).toEqual(["managed"]);
   });

   it("should still delete a stored destination the environment deliberately cleared", async () => {
      // The converse, so the guard above cannot be satisfied by never pruning: an
      // explicit empty list IS the desired state and must reconcile.
      const envPath = path.join(serverRootPath, projectName);
      mkdirSync(envPath, { recursive: true });
      writeFileSync(
         path.join(envPath, "publisher.json"),
         JSON.stringify({ version: "1.0.0", name: projectName }),
      );
      writeFileSync(
         path.join(serverRootPath, "publisher.config.json"),
         JSON.stringify({
            frozenConfig: false,
            environments: [
               {
                  name: projectName,
                  packages: [{ name: projectName, location: envPath }],
                  connections: [],
                  storageDestinations: [managedDestination()],
               },
            ],
         }),
      );

      const newEnvironmentStore = startedStore(
         new EnvironmentStore(serverRootPath, {
            storageManager,
         }),
      );
      await newEnvironmentStore.finishedInitialization;
      expect(mockDbDestinations.map((row) => row.name)).toEqual(["managed"]);

      await newEnvironmentStore.updateEnvironment(projectName, {
         name: projectName,
         storageDestinations: [],
      });

      expect(mockDbDestinations).toEqual([]);
   });

   it("should seed destinations from the config file when the database holds none", async () => {
      // The restore branch reads the database first, but an operator adding a
      // destination to publisher.config.json on an existing server has no rows to
      // read; the file has to still take effect.
      const envPath = path.join(serverRootPath, projectName);
      mkdirSync(envPath, { recursive: true });
      writeFileSync(
         path.join(envPath, "publisher.json"),
         JSON.stringify({ version: "1.0.0", name: projectName }),
      );
      writeFileSync(
         path.join(serverRootPath, "publisher.config.json"),
         JSON.stringify({
            frozenConfig: false,
            environments: [
               {
                  name: projectName,
                  packages: [{ name: projectName, location: envPath }],
                  connections: [],
                  storageDestinations: [managedDestination()],
               },
            ],
         }),
      );
      mockDbEnvironments = [
         {
            id: "restored-env-id",
            name: projectName,
            path: envPath,
            metadata: {},
         },
      ];

      const newEnvironmentStore = startedStore(
         new EnvironmentStore(serverRootPath, {
            storageManager,
         }),
      );
      await newEnvironmentStore.finishedInitialization;

      const environment = await newEnvironmentStore.getEnvironment(
         parseEnvironmentName(projectName),
      );
      expect(environment.listStorageDestinations().map((d) => d.name)).toEqual([
         "managed",
      ]);
   });

   it("should report a package that failed to load while its siblings serve", async () => {
      const goodPackageName = "good-package";
      const badPackageName = "bad-package";
      const goodPackagePath = path.join(serverRootPath, goodPackageName);
      const badPackagePath = path.join(serverRootPath, badPackageName);

      mkdirSync(goodPackagePath, { recursive: true });
      writeFileSync(
         path.join(goodPackagePath, "publisher.json"),
         JSON.stringify({ version: "1.0.0", name: goodPackageName }),
      );
      // The directory exists, so the environment mounts; the package inside it
      // has no manifest, so only that package fails. This is the second, and
      // quieter, failure mode: the environment is present and serving, with a
      // package missing from it.
      mkdirSync(badPackagePath, { recursive: true });

      writeFileSync(
         path.join(serverRootPath, "publisher.config.json"),
         JSON.stringify({
            frozenConfig: false,
            environments: [
               {
                  name: projectName,
                  packages: [
                     { name: goodPackageName, location: goodPackagePath },
                     { name: badPackageName, location: badPackagePath },
                  ],
                  connections: [],
               },
            ],
         }),
      );

      const newEnvironmentStore = startedStore(
         new EnvironmentStore(serverRootPath, {
            storageManager,
         }),
      );
      await newEnvironmentStore.finishedInitialization;

      const environment = await newEnvironmentStore.getEnvironment(
         parseEnvironmentName(projectName),
      );
      const packages = await environment.listPackages();
      expect(packages.map((p) => p.name)).toEqual([goodPackageName]);

      const status = await newEnvironmentStore.getStatus();
      expect(status.operationalState).toBe("serving");
      expect(status.loadErrors).toHaveLength(1);
      expect(status.loadErrors?.[0]?.environment).toBe(projectName);
      expect(status.loadErrors?.[0]?.package).toBe(badPackageName);
      expect(status.loadErrors?.[0]?.message).toBeTruthy();
   });

   it("should stop reporting a failed package once it is deleted", async () => {
      const goodPackageName = "good-package";
      const badPackageName = "bad-package";
      const goodPackagePath = path.join(serverRootPath, goodPackageName);
      const badPackagePath = path.join(serverRootPath, badPackageName);

      mkdirSync(goodPackagePath, { recursive: true });
      writeFileSync(
         path.join(goodPackagePath, "publisher.json"),
         JSON.stringify({ version: "1.0.0", name: goodPackageName }),
      );
      mkdirSync(badPackagePath, { recursive: true });

      writeFileSync(
         path.join(serverRootPath, "publisher.config.json"),
         JSON.stringify({
            frozenConfig: false,
            environments: [
               {
                  name: projectName,
                  packages: [
                     { name: goodPackageName, location: goodPackagePath },
                     { name: badPackageName, location: badPackagePath },
                  ],
                  connections: [],
               },
            ],
         }),
      );

      const newEnvironmentStore = startedStore(
         new EnvironmentStore(serverRootPath, {
            storageManager,
         }),
      );
      await newEnvironmentStore.finishedInitialization;

      const environment = await newEnvironmentStore.getEnvironment(
         parseEnvironmentName(projectName),
      );
      expect((await newEnvironmentStore.getStatus()).loadErrors).toHaveLength(
         1,
      );

      // A package that failed to load was evicted from `packages`, so the
      // delete takes deletePackage's early return. The failure entry has to be
      // cleared anyway: the caller goes on to drop the package's config row,
      // and a loadError naming a package that is no longer configured sends
      // whoever reads /status hunting for something that isn't there.
      await environment.deletePackage(badPackageName);

      const status = await newEnvironmentStore.getStatus();
      expect(status.operationalState).toBe("serving");
      expect(status.loadErrors).toBeUndefined();
      expect((await environment.listPackages()).map((p) => p.name)).toEqual([
         goodPackageName,
      ]);
   });

   it("should stop reporting a failed package once it loads", async () => {
      const badPackageName = "bad-package";
      const badPackagePath = path.join(serverRootPath, badPackageName);

      // No manifest, so it fails to load and lands in loadErrors.
      mkdirSync(badPackagePath, { recursive: true });

      writeFileSync(
         path.join(serverRootPath, "publisher.config.json"),
         JSON.stringify({
            frozenConfig: false,
            environments: [
               {
                  name: projectName,
                  packages: [
                     { name: badPackageName, location: badPackagePath },
                  ],
                  connections: [],
               },
            ],
         }),
      );

      // Mounted in place, as a watched environment is: only such a package
      // is fixed where it is served and re-added (a published version is
      // immutable; it is fixed by publishing another).
      const newEnvironmentStore = watchedStore(serverRootPath, projectName);
      startedStore(newEnvironmentStore);
      await newEnvironmentStore.finishedInitialization;

      const environment = await newEnvironmentStore.getEnvironment(
         parseEnvironmentName(projectName),
      );
      expect((await newEnvironmentStore.getStatus()).loadErrors).toHaveLength(
         1,
      );

      // Fix the package where the environment actually reads it, then re-add
      // it. A package that is serving must not still be reported as failed.
      writeFileSync(
         path.join(environment.packageRoot(badPackageName), "publisher.json"),
         JSON.stringify({ name: badPackageName }),
      );
      await environment.addPackage(badPackageName);

      const status = await newEnvironmentStore.getStatus();
      expect(status.operationalState).toBe("serving");
      expect(status.loadErrors).toBeUndefined();
      expect((await environment.listPackages()).map((p) => p.name)).toEqual([
         badPackageName,
      ]);
   });

   it("should handle project updates", async () => {
      // Create a project directory
      const projectPath = path.join(serverRootPath, projectName);
      mkdirSync(projectPath, { recursive: true });
      // Create publisher.json manifest file
      writeFileSync(
         path.join(projectPath, "publisher.json"),
         JSON.stringify({
            version: "1.0.0",
            name: projectName,
            description: "Test package",
         }),
      );
      // Create publisher config
      const publisherConfigPath = path.join(
         serverRootPath,
         "publisher.config.json",
      );
      writeFileSync(
         publisherConfigPath,
         JSON.stringify({
            frozenConfig: false,
            environments: [
               {
                  name: projectName,
                  packages: [
                     {
                        name: projectName,
                        location: projectPath,
                     },
                  ],
               },
            ],
         }),
      );

      await environmentStore.finishedInitialization;

      // Get the project
      const project = await environmentStore.getEnvironment(
         parseEnvironmentName(projectName),
      );

      // Update the project
      await project.update({
         name: projectName,
         readme: "Updated README content",
      });

      const readmePath = path.join(
         serverRootPath,
         "publisher_data",
         projectName,
         "README.md",
      );

      expect(existsSync(readmePath)).toBe(true);
      const readmeContent = readFileSync(readmePath, "utf-8");
      expect(readmeContent).toBe("Updated README content");
   });

   it(
      "should handle project reload",
      async () => {
         // Create a project directory
         const projectPath = path.join(serverRootPath, projectName);
         mkdirSync(projectPath, { recursive: true });
         // Create publisher.json manifest file
         writeFileSync(
            path.join(projectPath, "publisher.json"),
            JSON.stringify({
               version: "1.0.0",
               name: projectName,
               description: "Test package",
            }),
         );

         // Create publisher config
         const publisherConfigPath = path.join(
            serverRootPath,
            "publisher.config.json",
         );
         writeFileSync(
            publisherConfigPath,
            JSON.stringify({
               environments: [
                  {
                     name: projectName,
                     packages: [
                        {
                           name: projectName,
                           location: projectPath,
                        },
                     ],
                  },
               ],
            }),
         );

         // Get the project
         const project1 = await environmentStore.getEnvironment(
            parseEnvironmentName(projectName),
         );

         // Get the project again with reload=true
         const project2 = await environmentStore.getEnvironment(
            parseEnvironmentName(projectName),
            true,
         );

         expect(project1).toBeInstanceOf(Environment);
         expect(project2).toBeInstanceOf(Environment);
         expect(project1.metadata.name).toBe(project2.metadata.name as string);
      },
      { timeout: 30000 },
   );

   it("isolates a bad package location to that package, keeping the environment", async () => {
      // A package whose location does not exist used to abort the whole
      // environment. It now behaves like a bad manifest: the package is
      // dropped and reported per-package, and the environment still loads.
      const publisherConfigPath = path.join(
         serverRootPath,
         "publisher.config.json",
      );
      writeFileSync(
         publisherConfigPath,
         JSON.stringify({
            environments: [
               {
                  name: projectName,
                  packages: [
                     {
                        name: projectName,
                        location: "/non/existent/path",
                     },
                  ],
               },
            ],
         }),
      );

      const newEnvironmentStore = startedStore(
         new EnvironmentStore(serverRootPath, {
            storageManager,
         }),
      );
      await newEnvironmentStore.finishedInitialization;

      // The environment loaded rather than being skipped.
      const environment = await newEnvironmentStore.getEnvironment(
         parseEnvironmentName(projectName),
      );
      expect(environment.metadata.name).toBe(projectName);

      // And the failure is reported at the package level, not the env level.
      const status = await newEnvironmentStore.getStatus();
      expect(status.operationalState).toBe("serving");
      expect(status.loadErrors).toHaveLength(1);
      expect(status.loadErrors?.[0]?.environment).toBe(projectName);
      expect(status.loadErrors?.[0]?.package).toBe(projectName);
      expect(status.loadErrors?.[0]?.message).toBeTruthy();
   });

   it("should handle invalid publisher config", async () => {
      // Create invalid publisher config
      const publisherConfigPath = path.join(
         serverRootPath,
         "publisher.config.json",
      );
      writeFileSync(publisherConfigPath, "invalid json");

      // Create a new project store that will read the invalid config
      const newEnvironmentStore = startedStore(
         new EnvironmentStore(serverRootPath, {
            storageManager,
         }),
      );

      // Test that the project store handles invalid JSON gracefully by falling back to empty config
      await newEnvironmentStore.finishedInitialization;
      const projects = await newEnvironmentStore.listEnvironments();
      expect(projects).toEqual([]);
      // Init failed, so the server never becomes ready, and /status says why
      // rather than reading as a server still starting.
      const status = await newEnvironmentStore.getStatus();
      expect(status.initError).toContain("publisher.config.json");
   });

   it.skipIf(process.platform === "win32" || process.getuid?.() === 0)(
      "names the errno in /status when the config cannot be read",
      async () => {
         const publisherConfigPath = path.join(
            serverRootPath,
            "publisher.config.json",
         );
         writeFileSync(publisherConfigPath, '{"environments":[]}');
         chmodSync(publisherConfigPath, 0o000);
         try {
            const newEnvironmentStore = startedStore(
               new EnvironmentStore(serverRootPath, {
                  storageManager,
               }),
            );
            await newEnvironmentStore.finishedInitialization;
            const status = await newEnvironmentStore.getStatus();
            expect(status.initError).toContain("EACCES");
         } finally {
            chmodSync(publisherConfigPath, 0o644);
         }
      },
   );

   it("omits initError when initialization succeeds", async () => {
      await environmentStore.finishedInitialization;
      const status = await environmentStore.getStatus();
      expect(status.initError).toBeUndefined();
   });

   // A value outside the set stops startup in the settings loader, before any
   // store exists; the contract table and the first-boot specs cover that.
   it("reports the model page the Console shows, the Explorer by default", async () => {
      await environmentStore.finishedInitialization;
      await withSettings({ cwd: serverRootPath }, async () =>
         expect((await environmentStore.getStatus()).modelPage).toBe(
            "explorer",
         ),
      );
      await withSettings(
         { cwd: serverRootPath, env: { PUBLISHER_MODEL_PAGE: "viewer" } },
         async () =>
            expect((await environmentStore.getStatus()).modelPage).toBe(
               "viewer",
            ),
      );
   });

   it("reports whether REST accepts includeHiddenFilesAndSources, off by default", async () => {
      await environmentStore.finishedInitialization;
      await withSettings({ cwd: serverRootPath }, async () =>
         expect(
            (await environmentStore.getStatus()).includeHiddenFilesAndSources,
         ).toBe(false),
      );
      await withSettings(
         {
            cwd: serverRootPath,
            env: { PUBLISHER_REST_INCLUDE_HIDDEN_FILES_AND_SOURCES: "true" },
         },
         async () =>
            expect(
               (await environmentStore.getStatus())
                  .includeHiddenFilesAndSources,
            ).toBe(true),
      );
   });

   it("should handle invalid field names in publisher config without crashing", async () => {
      // Create publisher config with invalid field names (ramen instead of name, papa instead of packages)
      const publisherConfigPath = path.join(
         serverRootPath,
         "publisher.config.json",
      );
      writeFileSync(
         publisherConfigPath,
         JSON.stringify({
            frozenConfig: false,
            environments: [
               {
                  invalidKey1: "malloy-samples", // Invalid: should be "name"
                  invalidKey2: [
                     // Invalid: should be "packages"
                     {
                        name: "ecommerce",
                        location:
                           "https://github.com/credibledata/malloy-samples/tree/main/ecommerce",
                     },
                  ],
                  connections: [
                     {
                        name: "bigquery",
                        type: "bigquery",
                     },
                  ],
               },
            ],
         }),
      );

      // Create a new project store that will read the invalid config
      const newEnvironmentStore = startedStore(
         new EnvironmentStore(serverRootPath, {
            storageManager,
         }),
      );

      // Test that the project store handles invalid fields gracefully without crashing
      await newEnvironmentStore.finishedInitialization;
      const projects = await newEnvironmentStore.listEnvironments();

      // Should not crash and should return empty array since invalid projects are filtered out
      expect(projects).toEqual([]);
   });

   it("should filter out invalid projects from publisher config", async () => {
      // Create publisher config with mix of valid and invalid projects
      const publisherConfigPath = path.join(
         serverRootPath,
         "publisher.config.json",
      );
      const validProjectPath = path.join(serverRootPath, "valid-project");
      mkdirSync(validProjectPath, { recursive: true });
      writeFileSync(
         path.join(validProjectPath, "publisher.json"),
         JSON.stringify({
            version: "1.0.0",
            name: "valid-project",
            description: "Valid project",
         }),
      );

      writeFileSync(
         publisherConfigPath,
         JSON.stringify({
            frozenConfig: false,
            environments: [
               {
                  // Invalid project: missing "name" field
                  packages: [
                     {
                        name: "package1",
                        location: "./invalid-project",
                     },
                  ],
               },
               {
                  // Invalid project: "invalidKey1" instead of "name"
                  invalidKey1: "invalid-project-2",
                  packages: [
                     {
                        name: "package2",
                        location: "./invalid-project-2",
                     },
                  ],
               },
               {
                  // Invalid project: "invalidKey2" instead of "packages"
                  name: "invalid-project-3",
                  invalidKey2: [
                     {
                        name: "package3",
                        location: "./invalid-project-3",
                     },
                  ],
               },
               {
                  // Valid project
                  name: "valid-project",
                  packages: [
                     {
                        name: "valid-project",
                        location: "./valid-project",
                     },
                  ],
               },
            ],
         }),
      );

      // Create a new project store that will read the config
      const newEnvironmentStore = startedStore(
         new EnvironmentStore(serverRootPath, {
            storageManager,
         }),
      );

      // Test that invalid projects are filtered out
      await newEnvironmentStore.finishedInitialization;
      const projects = await newEnvironmentStore.listEnvironments();

      // Should only have the valid project
      expect(projects.length).toBe(1);
      expect(projects[0].name).toBe("valid-project");
   });

   it(
      "should handle concurrent project access",
      async () => {
         // Create a project directory
         const projectPath = path.join(serverRootPath, projectName);
         mkdirSync(projectPath, { recursive: true });
         // Create publisher.json manifest file
         writeFileSync(
            path.join(projectPath, "publisher.json"),
            JSON.stringify({
               version: "1.0.0",
               name: projectName,
               description: "Test package",
            }),
         );

         const publisherConfigPath = path.join(
            serverRootPath,
            "publisher.config.json",
         );
         writeFileSync(
            publisherConfigPath,
            JSON.stringify({
               frozenConfig: false,
               environments: [
                  {
                     name: projectName,
                     packages: [
                        {
                           name: projectName,
                           location: projectPath,
                        },
                     ],
                     connections: [
                        {
                           name: "testConnection",
                           type: "postgres",
                        },
                     ],
                  },
               ],
            }),
         );

         await environmentStore.finishedInitialization;

         // Test concurrent access to the same project
         const promises = Array.from({ length: 5 }, () =>
            environmentStore.getEnvironment(parseEnvironmentName(projectName)),
         );

         const projects = await Promise.all(promises);

         expect(projects).toHaveLength(5);
         projects.forEach((project) => {
            expect(project).toBeInstanceOf(Environment);
            expect(project.metadata.name).toBe(projectName);
         });
      },
      { timeout: 30000 },
   );
});

describe("Project Service Error Recovery", () => {
   let sandbox: sinon.SinonSandbox;
   let environmentStore: EnvironmentStore;
   const serverRootPath = path.join(
      TEMP_DIR_PATH,
      "pathways-worker-publisher-error-recovery-test",
   );
   const projectName = "organizationName-projectName-error-recovery";
   const testConnections: Connection[] = [
      {
         name: "testConnection",
         type: "postgres",
         postgresConnection: {
            host: "host",
            port: 1234,
            databaseName: "databaseName",
            userName: "userName",
            password: "password",
         },
      },
   ];

   beforeEach(async () => {
      sandbox = sinon.createSandbox();
      mkdirSync(serverRootPath, { recursive: true });

      environmentStore = startedStore(
         new EnvironmentStore(serverRootPath, {
            storageManager,
         }),
      );
   });

   afterEach(async () => {
      sandbox.restore();
      if (existsSync(serverRootPath)) {
         rmSync(serverRootPath, { recursive: true, force: true });
      }
   });

   describe("Project Loading Error Recovery", () => {
      it("keeps the environment when a package directory is missing, reporting per-package", async () => {
         // Same isolation as above, for a relative-to-serverRoot missing dir:
         // the environment loads and the missing package is a per-package
         // loadError rather than an environment-level skip.
         const publisherConfigPath = path.join(
            serverRootPath,
            "publisher.config.json",
         );
         writeFileSync(
            publisherConfigPath,
            JSON.stringify({
               environments: [
                  {
                     name: projectName,
                     packages: [
                        {
                           name: projectName,
                           location: path.join(
                              serverRootPath,
                              "missing-project",
                           ),
                        },
                     ],
                  },
               ],
            }),
         );

         const newEnvironmentStore = startedStore(
            new EnvironmentStore(serverRootPath, {
               storageManager,
            }),
         );
         await newEnvironmentStore.finishedInitialization;

         const environment = await newEnvironmentStore.getEnvironment(
            parseEnvironmentName(projectName),
         );
         expect(environment.metadata.name).toBe(projectName);

         const status = await newEnvironmentStore.getStatus();
         expect(status.operationalState).toBe("serving");
         expect(status.loadErrors).toHaveLength(1);
         expect(status.loadErrors?.[0]?.package).toBe(projectName);
      });

      it(
         "should handle corrupted connection files",
         async () => {
            // Create a project directory
            const projectPath = path.join(serverRootPath, projectName);
            mkdirSync(projectPath, { recursive: true });
            // Create publisher.json manifest file
            writeFileSync(
               path.join(projectPath, "publisher.json"),
               JSON.stringify({
                  version: "1.0.0",
                  name: projectName,
                  description: "Test package",
               }),
            );

            // Create corrupted connections file
            const connectionsPath = path.join(
               projectPath,
               "publisher.connections.json",
            );
            writeFileSync(connectionsPath, "invalid json");

            // Create publisher config
            const publisherConfigPath = path.join(
               serverRootPath,
               "publisher.config.json",
            );
            writeFileSync(
               publisherConfigPath,
               JSON.stringify({
                  environments: [
                     {
                        name: projectName,
                        packages: [
                           {
                              name: projectName,
                              location: projectPath,
                           },
                        ],
                     },
                  ],
               }),
            );

            // Test that the project store handles corrupted connection files gracefully
            // (The current implementation loads the project even with corrupted connection files)
            const project = await environmentStore.getEnvironment(
               parseEnvironmentName(projectName),
            );
            expect(project).toBeInstanceOf(Environment);
            expect(project.metadata.name).toBe(projectName);
         },
         { timeout: 30000 },
      );
   });

   describe("Project Store State Management", () => {
      it(
         "should maintain consistent state after errors",
         async () => {
            // Create a valid project first
            const projectPath = path.join(serverRootPath, projectName);
            mkdirSync(projectPath, { recursive: true });
            // Create publisher.json manifest file
            writeFileSync(
               path.join(projectPath, "publisher.json"),
               JSON.stringify({
                  version: "1.0.0",
                  name: projectName,
                  description: "Test package",
               }),
            );
            writeFileSync(
               path.join(projectPath, "publisher.connections.json"),
               JSON.stringify(testConnections),
            );

            const publisherConfigPath = path.join(
               serverRootPath,
               "publisher.config.json",
            );
            writeFileSync(
               publisherConfigPath,
               JSON.stringify({
                  environments: [
                     {
                        name: projectName,
                        packages: [
                           {
                              name: projectName,
                              location: projectPath,
                           },
                        ],
                     },
                  ],
               }),
            );

            // Get the project successfully
            const project = await environmentStore.getEnvironment(
               parseEnvironmentName(projectName),
            );
            expect(project).toBeInstanceOf(Environment);

            // Try to get a non-existent project. The error carries the loaded
            // names, which is what the MCP tools show an agent that guessed.
            const missing = await environmentStore
               .getEnvironment(parseEnvironmentName("non-existent"))
               .catch((e: unknown) => e);
            expect(missing).toBeInstanceOf(EnvironmentNotFoundError);
            expect((missing as EnvironmentNotFoundError).lookup).toEqual({
               environmentName: "non-existent",
               availableEnvironments: [projectName],
            });

            // Verify the original project is still accessible
            const projectAgain = await environmentStore.getEnvironment(
               parseEnvironmentName(projectName),
            );
            expect(projectAgain).toBeInstanceOf(Environment);
            expect(projectAgain.metadata.name).toBe(projectName);
         },
         { timeout: 30000 },
      );
   });
});

const TRAVERSAL_NAMES: ReadonlyArray<readonly [string, string]> = [
   ["leading traversal", "../etc"],
   ["embedded traversal", "foo/../../bar"],
   ["slash in name", "foo/bar"],
   ["backslash in name", "foo\\bar"],
   ["leading dot", ".staging"],
   ["bare dot-dot", ".."],
   ["bare dot", "."],
   ["empty", ""],
   ["NUL byte", "foo\0bar"],
   ["oversized", "a".repeat(256)],
   ["absolute", "/etc/passwd"],
] as const;

describe("EnvironmentStore path-injection guards", () => {
   let environmentStore: EnvironmentStore;

   beforeEach(async () => {
      if (existsSync(serverRootPath)) {
         rmSync(serverRootPath, { recursive: true, force: true });
      }
      mkdirSync(serverRootPath);
      environmentStore = startedStore(
         new EnvironmentStore(serverRootPath, {
            storageManager,
         }),
      );
      await environmentStore.finishedInitialization;
   });

   afterEach(() => {
      if (existsSync(serverRootPath)) {
         rmSync(serverRootPath, { recursive: true, force: true });
      }
      mkdirSync(serverRootPath);
   });

   describe("addEnvironment", () => {
      it.each(TRAVERSAL_NAMES)(
         "rejects %s as environment.name (%p)",
         async (_label, name) => {
            await expect(
               environmentStore.addEnvironment({ name } as never, true),
            ).rejects.toBeInstanceOf(BadRequestError);
         },
      );

      it.each(TRAVERSAL_NAMES)(
         "rejects %s as packages[].name (%p)",
         async (_label, packageName) => {
            await expect(
               environmentStore.addEnvironment(
                  {
                     name: "ok-env",
                     packages: [
                        {
                           name: packageName,
                           location: "https://github.com/example/repo",
                        },
                     ],
                  } as never,
                  true,
               ),
            ).rejects.toBeInstanceOf(BadRequestError);
         },
      );
   });

   describe("attachedDatabases[].name", () => {
      const environment = {
         name: "ok-env",
         connections: [
            {
               name: "lake",
               type: "duckdb",
               duckdbConnection: {
                  attachedDatabases: [
                     { name: 'evil"; SELECT 1 --', type: "postgres" },
                  ],
               },
            },
         ],
      };

      it("is a 400 when an environment is created", async () => {
         const refused = environmentStore.addEnvironment(
            environment as never,
            true,
         );
         await expect(refused).rejects.toBeInstanceOf(BadRequestError);
         await expect(refused).rejects.toThrow("attachedDatabases[0].name");
      });

      it("is a 400 for a catalog name DuckDB reserves when a request creates an environment", async () => {
         const refused = environmentStore.addEnvironment(
            {
               name: "ok-env",
               connections: [
                  {
                     name: "lake",
                     type: "duckdb",
                     duckdbConnection: {
                        attachedDatabases: [{ name: "Temp", type: "postgres" }],
                     },
                  },
               ],
            } as never,
            true,
            { syncPath: "request" },
         );
         await expect(refused).rejects.toBeInstanceOf(BadRequestError);
         await expect(refused).rejects.toThrow(/DuckDB reserves/);
      });

      it("is a 400 for an S3 region off its shape when an environment is created", async () => {
         await expect(
            environmentStore.addEnvironment(
               {
                  name: "ok-env",
                  connections: [
                     {
                        name: "lake",
                        type: "duckdb",
                        duckdbConnection: {
                           attachedDatabases: [
                              {
                                 name: "bucket",
                                 type: "s3",
                                 s3Connection: { region: "x'y" },
                              },
                           ],
                        },
                     },
                  ],
               } as never,
               true,
            ),
         ).rejects.toBeInstanceOf(BadRequestError);
      });

      it("is a 400 for a DuckLake storage region off its shape when an environment is created", async () => {
         await expect(
            environmentStore.addEnvironment(
               {
                  name: "ok-env",
                  connections: [
                     {
                        name: "lake",
                        type: "ducklake",
                        ducklakeConnection: {
                           storage: { s3Connection: { region: "x'y" } },
                        },
                     },
                  ],
               } as never,
               true,
            ),
         ).rejects.toThrow("ducklakeConnection.storage.s3Connection.region");
      });

      it("is a 400 when an environment is updated", async () => {
         await expect(
            environmentStore.updateEnvironment("ok-env", environment as never),
         ).rejects.toBeInstanceOf(BadRequestError);
      });
   });

   describe("updateEnvironment", () => {
      it.each(TRAVERSAL_NAMES)(
         "rejects %s as environment.name (%p)",
         async (_label, name) => {
            await expect(
               environmentStore.updateEnvironment(name as never, {} as never),
            ).rejects.toBeInstanceOf(BadRequestError);
         },
      );
   });

   describe("deleteEnvironment", () => {
      it.each(TRAVERSAL_NAMES)(
         "rejects %s as environmentName (%p)",
         async (_label, name) => {
            await expect(
               environmentStore.deleteEnvironment(name),
            ).rejects.toBeInstanceOf(BadRequestError);
         },
      );
   });

   describe("getEnvironment", () => {
      it.each(TRAVERSAL_NAMES)(
         "rejects %s as environmentName (%p)",
         async (_label, name) => {
            expect(() => parseEnvironmentName(name)).toThrow(BadRequestError);
            // The sink-side check holds even for a name cast past the parse.
            await expect(
               environmentStore.getEnvironment(name as EnvironmentName),
            ).rejects.toBeInstanceOf(BadRequestError);
         },
      );
   });
});

describe("resolvePackageLocation", () => {
   // Built with `path`, not literals: the helper joins with the platform
   // separator and these specs run on windows-latest too (cross-platform-tests).
   const HOME = path.join(path.sep, "home", "tester");
   const CONFIG_DIR = path.join(path.sep, "etc", "publisher");

   it("expands ~/ against the home directory", () => {
      expect(
         resolvePackageLocation("~/my-packages/sales", CONFIG_DIR, HOME),
      ).toBe(path.join(HOME, "my-packages", "sales"));
   });

   it("does not anchor an expanded ~/ path at the config dir", () => {
      // Regression: `~/` satisfies isLocalPath but not path.isAbsolute, so an
      // unexpanded tilde used to be joined onto the anchor, yielding
      // `<anchor>/~/my-packages/sales`.
      const resolved = resolvePackageLocation("~/x", CONFIG_DIR, HOME);
      expect(resolved).not.toContain("~");
      expect(resolved.startsWith(CONFIG_DIR)).toBe(false);
   });

   it("returns an absolute location untouched", () => {
      const absolute = path.join(path.sep, "srv", "packages", "sales");
      expect(resolvePackageLocation(absolute, CONFIG_DIR, HOME)).toBe(absolute);
   });

   it("anchors a relative location at the config dir, not the cwd", () => {
      expect(resolvePackageLocation("./sales", CONFIG_DIR, HOME)).toBe(
         path.join(CONFIG_DIR, "sales"),
      );
   });

   it("anchors a ../ location at the config dir", () => {
      expect(
         resolvePackageLocation("../examples/storefront", CONFIG_DIR, HOME),
      ).toBe(path.join(CONFIG_DIR, "..", "examples", "storefront"));
   });

   it("throws when ~/ cannot be expanded because no home directory is set", () => {
      // An empty home must fail loudly: `path.join("", "x")` would otherwise
      // yield a relative "x" that silently anchors under the config dir.
      expect(() => resolvePackageLocation("~/x", CONFIG_DIR, "")).toThrow(
         /home directory is not set/,
      );
   });

   it("never consults the home directory for non-tilde locations", () => {
      // The same empty home that makes a ~/ location throw must be irrelevant
      // to ./ and absolute locations; home is resolved lazily, tilde-only.
      expect(resolvePackageLocation("./sales", CONFIG_DIR, "")).toBe(
         path.join(CONFIG_DIR, "sales"),
      );
      const absolute = path.join(path.sep, "srv", "packages", "sales");
      expect(resolvePackageLocation(absolute, CONFIG_DIR, "")).toBe(absolute);
   });

   it("expands only the POSIX ~/ prefix; bare ~ and ~user are not home paths", () => {
      // Neither form satisfies isLocalPath, so in practice they are rejected
      // upstream as non-local locations; pin here that the resolver itself
      // never treats them as home-relative either.
      expect(resolvePackageLocation("~", CONFIG_DIR, HOME)).toBe(
         path.join(CONFIG_DIR, "~"),
      );
      expect(resolvePackageLocation("~user/foo", CONFIG_DIR, HOME)).toBe(
         path.join(CONFIG_DIR, "~user", "foo"),
      );
   });
});

describe("Environment.getServingPackageCount", () => {
   const envRoot = path.join(TEMP_DIR_PATH, "serving-count-env");

   beforeEach(() => {
      rmSync(envRoot, { recursive: true, force: true });
      mkdirSync(envRoot, { recursive: true });
   });

   afterEach(() => {
      rmSync(envRoot, { recursive: true, force: true });
   });

   it("excludes a package that is registered SERVING but recorded as failed", async () => {
      // A mount-failed package is seeded SERVING at boot and only pruned by a
      // later side-effect load; if that prune is skipped (a transient DB or
      // memory-pressure error), packages= must still not count it, and it
      // must not overlap load_errors=. The serving count is registered-minus-
      // failed, so it holds regardless of whether the prune ran.
      //
      // Two good and one bad, not one-and-one: this catches both size-only
      // (would say 3) and a full inversion (would say 1), so the count really
      // is "registered minus failed".
      const env = await Environment.create("e", envRoot, []);
      env.registerConfiguredPackage("good-1");
      env.registerConfiguredPackage("good-2");
      env.registerConfiguredPackage("bad");
      env.setPackageMountError("bad", "location does not exist");

      expect(env.getServingPackageCount()).toBe(2);
      // Disjoint from the failure set, so packages= + load_errors= never
      // double-counts "bad".
      expect(env.getFailedPackages().has("bad")).toBe(true);
   });
});

describe("GIT_CLONE_OPTIONS", () => {
   it("clones shallow and single-branch", () => {
      // The load-bearing content: packages serve the default branch's working
      // tree only, so history is pure download cost. simple-git serializes
      // this to `git clone --depth=1 --single-branch`.
      expect(GIT_CLONE_OPTIONS["--depth"]).toBe(1);
      expect(GIT_CLONE_OPTIONS).toHaveProperty("--single-branch", null);
   });
});

describe("stripGitProgressNoise", () => {
   it("drops progress lines and keeps the error", () => {
      const message = [
         "Cloning into '/tmp/x'...",
         "remote: Counting objects: 45% (9/20)",
         "Receiving objects: 99% (990/1000)",
         "fatal: early EOF",
         "fatal: fetch-pack: invalid index-pack output",
      ].join("\n");
      expect(stripGitProgressNoise(message)).toBe(
         "fatal: early EOF\nfatal: fetch-pack: invalid index-pack output",
      );
   });

   it("handles carriage-return separated progress spew", () => {
      // git rewrites progress in place with \r, so the captured stderr is one
      // long line unless split on \r too.
      const message =
         "Receiving objects: 10% (1/10)\rReceiving objects: 50% (5/10)\rfatal: the remote end hung up unexpectedly";
      expect(stripGitProgressNoise(message)).toBe(
         "fatal: the remote end hung up unexpectedly",
      );
   });

   it("returns the input when every line is progress noise", () => {
      const message = "Receiving objects: 10% (1/10)";
      expect(stripGitProgressNoise(message)).toBe(message);
   });
});

describe("cloneProgressLabel", () => {
   it("names the environment, repo, and packages", () => {
      expect(
         cloneProgressLabel("malloydata/publisher", {
            environmentName: "examples",
            packageNames: ["storefront", "governed-analytics"],
         }),
      ).toBe(
         "[examples] cloning malloydata/publisher (storefront, governed-analytics)",
      );
   });

   it("truncates long package lists", () => {
      expect(
         cloneProgressLabel("o/r", {
            environmentName: "e",
            packageNames: ["a", "b", "c", "d", "e", "f"],
         }),
      ).toBe("[e] cloning o/r (a, b, c, +3 more)");
   });

   it("labels by repo alone without context", () => {
      // The controller add-package path passes no context.
      expect(cloneProgressLabel("o/r")).toBe("cloning o/r");
   });
});

describe("CloneProgressReporter", () => {
   const event = (stage: string, progress: number, processed = 0, total = 0) =>
      ({ method: "clone", stage, progress, processed, total }) as Parameters<
         CloneProgressReporter["onProgress"]
      >[0];

   const fakeOut = (isTTY: boolean) => {
      const writes: string[] = [];
      const out = {
         isTTY,
         write: (chunk: string) => {
            writes.push(chunk);
            return true;
         },
      } as unknown as NodeJS.WriteStream;
      return { writes, out };
   };

   it("prints a line per stage and per 25-point step off a TTY", () => {
      const { writes, out } = fakeOut(false);
      const reporter = new CloneProgressReporter("cloning o/r", out);
      reporter.onProgress(event("receiving", 0));
      reporter.onProgress(event("receiving", 10)); // same milestone, suppressed
      reporter.onProgress(event("receiving", 24)); // same milestone, suppressed
      reporter.onProgress(event("receiving", 25, 25, 100));
      reporter.onProgress(event("receiving", 90));
      reporter.onProgress(event("resolving", 5)); // stage change, printed
      reporter.done(); // no in-place line to finish
      expect(writes).toEqual([
         "cloning o/r: receiving 0%\n",
         "cloning o/r: receiving 25% (25/100)\n",
         "cloning o/r: receiving 90%\n",
         "cloning o/r: resolving 5%\n",
      ]);
   });

   it("tolerates arbitrary stage strings", () => {
      // Server-side progress lines parse with stage "remote:".
      const { writes, out } = fakeOut(false);
      const reporter = new CloneProgressReporter("cloning o/r", out);
      reporter.onProgress(event("remote:", 50));
      expect(writes).toEqual(["cloning o/r: remote: 50%\n"]);
   });

   it("rewrites one line in place on a TTY and finishes it on done", () => {
      const { writes, out } = fakeOut(true);
      const reporter = new CloneProgressReporter("cloning o/r", out);
      reporter.onProgress(event("receiving", 10, 1, 10));
      reporter.onProgress(event("receiving", 11, 2, 10));
      reporter.done();
      expect(writes).toEqual([
         "\rcloning o/r: receiving 10% (1/10)\x1b[K",
         "\rcloning o/r: receiving 11% (2/10)\x1b[K",
         "\n",
      ]);
   });

   it("clamps the in-place line to the terminal width", () => {
      // An auto-wrapped line breaks the \r rewrite: the cursor lands on the
      // continuation row and every event scrolls a stale fragment. Too
      // narrow for even the suffix, so a plain head slice applies.
      const { writes, out } = fakeOut(true);
      (out as unknown as { columns: number }).columns = 20;
      const reporter = new CloneProgressReporter("cloning owner/repo", out);
      reporter.onProgress(event("receiving", 45, 100, 220));
      reporter.done();
      expect(writes[0]).toBe(
         "\r" + "cloning owner/repo:".slice(0, 19) + "\x1b[K",
      );
      expect(writes[0].length).toBe(1 + 19 + 3);
   });

   it("keeps the moving percentage visible when clamping a long label", () => {
      // The default npx label is longer than an 80-column terminal; the
      // label shortens, the stage and percentage stay on screen.
      const { writes, out } = fakeOut(true);
      (out as unknown as { columns: number }).columns = 60;
      const reporter = new CloneProgressReporter(
         "[examples] cloning malloydata/publisher (storefront, governed-analytics)",
         out,
      );
      reporter.onProgress(event("receiving", 45, 100, 220));
      reporter.done();
      const visible = writes[0].slice(1, -3); // strip \r and \x1b[K
      expect(visible.length).toBe(59);
      expect(visible.endsWith(": receiving 45% (100/220)")).toBe(true);
      expect(visible).toContain("...");
   });

   it("resets the milestone when the percentage restarts within a stage", () => {
      // git's server-side counting and compressing phases both parse as
      // stage "remote:"; the second starts back at 0%.
      const { writes, out } = fakeOut(false);
      const reporter = new CloneProgressReporter("cloning o/r", out);
      reporter.onProgress(event("remote:", 100));
      reporter.onProgress(event("remote:", 10));
      reporter.onProgress(event("remote:", 60));
      reporter.done();
      expect(writes).toEqual([
         "cloning o/r: remote: 100%\n",
         "cloning o/r: remote: 10%\n",
         "cloning o/r: remote: 60%\n",
      ]);
   });

   it("ignores a progress event that arrives after done()", () => {
      // simple-git can deliver a trailing event after the completion
      // callback ran done(); it must not re-write the row the finishing
      // newline scrolled past, nor re-claim TTY ownership.
      const { writes, out } = fakeOut(true);
      const reporter = new CloneProgressReporter("cloning o/r", out);
      reporter.onProgress(event("receiving", 50));
      reporter.done();
      const writesAfterDone = writes.length;
      reporter.onProgress(event("receiving", 90));
      expect(writes.length).toBe(writesAfterDone);
   });

   it("only one reporter owns a TTY's in-place line at a time", () => {
      // Environments load concurrently at boot; a second clone must not
      // rewrite the first one's line. It falls back to milestone lines.
      const { writes, out } = fakeOut(true);
      const first = new CloneProgressReporter("cloning a/a", out);
      const second = new CloneProgressReporter("cloning b/b", out);
      first.onProgress(event("receiving", 10));
      second.onProgress(event("receiving", 20));
      first.onProgress(event("receiving", 30));
      first.done();
      // After the owner finishes, the line is free to claim again.
      second.onProgress(event("receiving", 90));
      second.done();
      expect(writes).toEqual([
         "\rcloning a/a: receiving 10%\x1b[K",
         // The non-owner takes over the row cleanly before scrolling it, so
         // its milestone never concatenates onto the owner's in-place text.
         "\rcloning b/b: receiving 20%\x1b[K\n",
         "\rcloning a/a: receiving 30%\x1b[K",
         "\n",
         "\rcloning b/b: receiving 90%\x1b[K",
         "\n",
      ]);
   });
});

describe("formatReadinessLine", () => {
   const readinessLine = (
      input: SettingsInput,
      counts: { environments: number; packages: number; loadErrors: number },
   ) => withSettings(input, () => formatReadinessLine(counts));

   it("uses the server defaults and displays the wildcard bind as localhost", () => {
      expect(
         readinessLine({}, { environments: 1, packages: 3, loadErrors: 0 }),
      ).toBe(
         "PUBLISHER_READY url=http://localhost:4000 mcp=http://localhost:4040 " +
            "environments=1 packages=3 load_errors=0",
      );
   });

   it("names no MCP address on a build process, which binds no MCP server", () => {
      expect(
         readinessLine(
            { env: { PUBLISHER_ROLE: "build" } },
            { environments: 1, packages: 1, loadErrors: 0 },
         ),
      ).toBe(
         "PUBLISHER_READY url=http://localhost:4000 " +
            "environments=1 packages=1 load_errors=0",
      );
   });

   it("brackets an IPv6 literal host so the URL is dialable", () => {
      expect(
         readinessLine(
            { env: { PUBLISHER_HOST: "::1" } },
            { environments: 1, packages: 1, loadErrors: 0 },
         ),
      ).toBe(
         "PUBLISHER_READY url=http://[::1]:4000 mcp=http://[::1]:4040 " +
            "environments=1 packages=1 load_errors=0",
      );
   });

   it("displays the :: wildcard bind as localhost", () => {
      expect(
         readinessLine(
            { env: { PUBLISHER_HOST: "::" } },
            { environments: 1, packages: 1, loadErrors: 0 },
         ),
      ).toBe(
         "PUBLISHER_READY url=http://localhost:4000 mcp=http://localhost:4040 " +
            "environments=1 packages=1 load_errors=0",
      );
   });

   it("respects the host and ports given by flag or by variable", () => {
      const expected =
         "PUBLISHER_READY url=http://127.0.0.1:4321 mcp=http://127.0.0.1:4361 " +
         "environments=2 packages=5 load_errors=1";
      const counts = { environments: 2, packages: 5, loadErrors: 1 };
      expect(
         readinessLine(
            {
               argv: [
                  "--host",
                  "127.0.0.1",
                  "--port",
                  "4321",
                  "--mcp_port",
                  "4361",
               ],
            },
            counts,
         ),
      ).toBe(expected);
      expect(
         readinessLine(
            {
               env: {
                  PUBLISHER_HOST: "127.0.0.1",
                  PUBLISHER_PORT: "4321",
                  MCP_PORT: "4361",
               },
            },
            counts,
         ),
      ).toBe(expected);
   });
});

describe("readiness line emission", () => {
   const readinessRoot = path.join(TEMP_DIR_PATH, "readiness-line-test");
   let stderrWrites: string[];
   let stderrSpy: ReturnType<typeof spyOn>;

   const readyLines = () =>
      stderrWrites
         .join("")
         .split("\n")
         .filter((line) => line.startsWith("PUBLISHER_READY"));

   const writePackage = (name: string) => {
      const dir = path.join(readinessRoot, "src-packages", name);
      mkdirSync(dir, { recursive: true });
      writeFileSync(
         path.join(dir, "publisher.json"),
         JSON.stringify({ version: "1.0.0", name }),
      );
      return dir;
   };

   beforeEach(() => {
      if (existsSync(readinessRoot)) {
         rmSync(readinessRoot, { recursive: true, force: true });
      }
      mkdirSync(readinessRoot, { recursive: true });
      stderrWrites = [];
      stderrSpy = spyOn(process.stderr, "write").mockImplementation(
         (chunk: string | Uint8Array) => {
            stderrWrites.push(String(chunk));
            return true;
         },
      );
   });

   afterEach(() => {
      stderrSpy.mockRestore();
      rmSync(readinessRoot, { recursive: true, force: true });
   });

   it("emits exactly one line with counts after a successful boot", async () => {
      const pkgA = writePackage("pkg-a");
      const pkgB = writePackage("pkg-b");
      writeFileSync(
         path.join(readinessRoot, "publisher.config.json"),
         JSON.stringify({
            frozenConfig: false,
            environments: [
               {
                  name: "readiness-env",
                  packages: [
                     { name: "pkg-a", location: pkgA },
                     { name: "pkg-b", location: pkgB },
                  ],
                  connections: [],
               },
            ],
         }),
      );

      const store = startedStore(
         new EnvironmentStore(readinessRoot, { storageManager }),
      );
      await store.finishedInitialization;

      const lines = readyLines();
      expect(lines).toHaveLength(1);
      expect(lines[0]).toContain("environments=1");
      expect(lines[0]).toContain("packages=2");
      expect(lines[0]).toContain("load_errors=0");
      expect(lines[0]).toMatch(
         /^PUBLISHER_READY url=http:\/\/\S+ mcp=http:\/\/\S+ environments=\d+ packages=\d+ load_errors=\d+$/,
      );
   });

   it("counts a mount failure in load_errors and still emits", async () => {
      // Post-#903 a bad location drops the package, not the boot; the line
      // must report the failure rather than stay silent or claim a clean load.
      const pkgA = writePackage("pkg-a");
      writeFileSync(
         path.join(readinessRoot, "publisher.config.json"),
         JSON.stringify({
            frozenConfig: false,
            environments: [
               {
                  name: "readiness-env",
                  packages: [
                     { name: "pkg-a", location: pkgA },
                     {
                        name: "pkg-missing",
                        location: path.join(readinessRoot, "does-not-exist"),
                     },
                  ],
                  connections: [],
               },
            ],
         }),
      );

      const store = startedStore(
         new EnvironmentStore(readinessRoot, { storageManager }),
      );
      await store.finishedInitialization;

      const lines = readyLines();
      expect(lines).toHaveLength(1);
      expect(lines[0]).toContain("environments=1");
      // packages= is what the server actually serves: the boot-time database
      // sync prunes a package whose load failed (environment.ts getPackage
      // catch), so the failed one appears in load_errors, not in packages.
      expect(lines[0]).toContain("packages=1");
      expect(lines[0]).toContain("load_errors=1");
   });

   it("counts a failed environment in load_errors", async () => {
      // An environment that fails initialization outright lands in
      // failedEnvironments, not in environments; the line must count it
      // alongside per-package failures. Failure lever: a FILE squatting the
      // environment's publisher_data directory path makes the initial mkdir
      // throw before any package mounts.
      const pkgA = writePackage("pkg-a");
      mkdirSync(path.join(readinessRoot, "publisher_data"), {
         recursive: true,
      });
      writeFileSync(path.join(readinessRoot, "publisher_data", "bad-env"), "");
      writeFileSync(
         path.join(readinessRoot, "publisher.config.json"),
         JSON.stringify({
            frozenConfig: false,
            environments: [
               {
                  name: "good-env",
                  packages: [{ name: "pkg-a", location: pkgA }],
                  connections: [],
               },
               {
                  name: "bad-env",
                  packages: [{ name: "pkg-a", location: pkgA }],
                  connections: [],
               },
            ],
         }),
      );

      const store = startedStore(
         new EnvironmentStore(readinessRoot, { storageManager }),
      );
      await store.finishedInitialization;

      const lines = readyLines();
      expect(lines).toHaveLength(1);
      expect(lines[0]).toContain("environments=1");
      expect(lines[0]).toContain("packages=1");
      expect(lines[0]).toContain("load_errors=1");
   });
});

describe("parseGitHubUrl", () => {
   // The exact regexes parseGitHubUrl replaced, kept here ONLY as a
   // behavioral oracle. The product code no longer runs them (they were
   // flagged as polynomial-ReDoS); the fuzz below proves the linear
   // string parser returns identical results. Never feed these long input.
   const oldParseGitHubUrl = (
      githubUrl: string,
   ): { owner: string; repoName: string; packagePath?: string } | null => {
      const httpsRegex =
         /github\.com\/(?<owner>[^/]+)\/(?<repoName>[^/]+)(?<packagePath>\/[^/]+)*/;
      const httpsMatch = githubUrl.match(httpsRegex);
      if (httpsMatch) {
         const { owner, repoName, packagePath } = httpsMatch.groups!;
         return { owner, repoName, packagePath };
      }
      const sshRegex =
         /git@github\.com:(?<owner>[^/]+)\/(?<repoName>[^/\s]+?)(?:\.git)?(?<packagePath>\/[^/]+)*$/;
      const sshMatch = githubUrl.match(sshRegex);
      if (sshMatch) {
         const { owner, repoName, packagePath } = sshMatch.groups!;
         return { owner, repoName, packagePath };
      }
      return null;
   };

   // Absent and undefined packagePath are the same result; normalize so the
   // comparison ignores that representational difference.
   const norm = (r: ReturnType<typeof parseGitHubUrl>) =>
      r === null
         ? null
         : {
              owner: r.owner,
              repoName: r.repoName,
              packagePath: r.packagePath ?? null,
           };

   it("matches the documented cases", () => {
      expect(
         parseGitHubUrl(
            "https://github.com/malloydata/publisher/tree/main/examples/storefront",
         ),
      ).toEqual({
         owner: "malloydata",
         repoName: "publisher",
         // Preserved quirk: only the LAST path segment.
         packagePath: "/storefront",
      });
      expect(parseGitHubUrl("https://github.com/owner/repo")).toEqual({
         owner: "owner",
         repoName: "repo",
      });
      expect(parseGitHubUrl("git@github.com:owner/repo.git")).toEqual({
         owner: "owner",
         repoName: "repo",
      });
      expect(parseGitHubUrl("https://gitlab.com/owner/repo")).toBeNull();
   });

   it("is identical to the old regexes across a fuzzed input space of GitHub locations, and refuses the rest", () => {
      const prefixes = [
         "https://github.com/",
         "http://github.com/",
         "github.com/",
         "git@github.com:",
         "ssh://git@github.com:",
         "before github.com/",
         "",
         "https://gitlab.com/",
      ];
      const owners = ["owner", "o", "", "own er", "a.b"];
      const repos = [
         "repo",
         "r",
         "repo.git",
         ".git",
         "a.git",
         "re po",
         "",
         "repo.gitx",
      ];
      const tails = [
         "",
         "/tree/main/sub",
         "/tree/main",
         "/a/b/c",
         "/",
         "//",
         "/a//b",
         "/sub dir",
         "/tree/branch/a/b",
      ];
      let cases = 0;
      for (const prefix of prefixes) {
         for (const owner of owners) {
            for (const repo of repos) {
               for (const tail of tails) {
                  const input = `${prefix}${owner}/${repo}${tail}`;
                  // The old regexes matched a GitHub host anywhere in the text; only a location that starts on one is GitHub's now.
                  const onGitHub =
                     /^(?:https:\/\/github\.com\/|git@github\.com:)/.test(
                        input,
                     );
                  expect(norm(parseGitHubUrl(input))).toEqual(
                     onGitHub ? norm(oldParseGitHubUrl(input)) : null,
                  );
                  cases++;
               }
            }
         }
      }
      expect(cases).toBeGreaterThan(2000);
   });

   it("runs in linear time on adversarial input (no ReDoS)", () => {
      // The payloads CodeQL flagged: a long run that made the old
      // `(\/[^/]+)*` regexes backtrack polynomially. The string parser is
      // linear, so this returns effectively instantly.
      const start = performance.now();
      parseGitHubUrl("git@github.com:" + ".".repeat(200000));
      parseGitHubUrl("git@github.com:" + "a/".repeat(200000));
      parseGitHubUrl(
         "git@github.com:./!/" + "git@github.com:./!/".repeat(5000),
      );
      parseGitHubUrl("https://github.com/" + "a/".repeat(200000));
      expect(performance.now() - start).toBeLessThan(500);
   });
});

describe("EnvironmentStore embeddings cleanup wiring", () => {
   const serverRootPath = path.join(TEMP_DIR_PATH, "cleanup-wiring-tests");

   /** A store with the deletion hooks main_server installs. */
   function storeWithCleanupHooks(): EnvironmentStore {
      const store = startedStore(
         new EnvironmentStore(serverRootPath, { storageManager }),
      );
      const retrieval = new RetrievalService(store, store.storageManager);
      store.setPackageDeletedHook((environmentName, packageName) =>
         retrieval.purge(environmentName, packageName),
      );
      store.setEnvironmentDeletedHook((environmentName) =>
         retrieval.purge(environmentName),
      );
      return store;
   }

   beforeEach(() => {
      if (existsSync(serverRootPath)) {
         rmSync(serverRootPath, { recursive: true, force: true });
      }
      mkdirSync(serverRootPath, { recursive: true });
      mockDbEnvironments = [];
      mockDbDestinations = [];
      failNextDestinationReads = 0;
      embeddingCleanupRuns.length = 0;
   });

   afterEach(() => {
      if (existsSync(serverRootPath)) {
         rmSync(serverRootPath, { recursive: true, force: true });
      }
   });

   it("deletePackageFromDatabase runs the cleanup, even with no metadata row", async () => {
      const store = storeWithCleanupHooks();
      await store.finishedInitialization;

      // The mock repository reports no environment row, so there is no row to
      // delete: the cleanup still runs, and has run when the call returns.
      // Start-up cleans up rows nothing names; only the delete counts here.
      embeddingCleanupRuns.length = 0;
      await store.deletePackageFromDatabase("wiring-env", "wiring-pkg");

      const deletes = embeddingCleanupRuns.filter((r) =>
         r.sql.includes("DELETE FROM doc_parts"),
      );
      expect(deletes.length).toBe(1);
      expect(deletes[0].params).toEqual(["wiring-env", "wiring-pkg"]);
   });

   it("deleteEnvironmentFromDatabase runs the env-wide cleanup, even with no metadata row", async () => {
      const store = storeWithCleanupHooks();
      await store.finishedInitialization;

      // Start-up cleans up rows nothing names; only the delete counts here.
      embeddingCleanupRuns.length = 0;
      await store.deleteEnvironmentFromDatabase("wiring-env");

      const deletes = embeddingCleanupRuns.filter((r) =>
         r.sql.includes("DELETE FROM doc_parts"),
      );
      expect(deletes.length).toBe(1);
      expect(deletes[0].params).toEqual(["wiring-env"]);
   });
});

// A package with no row may still have a failed first publish recorded, which
// its delete removes the same way.
describe.each([
   { what: "a package's row", hasRow: true },
   { what: "a failed first publish's row", hasRow: false },
])(
   "EnvironmentStore deletes $what and retrieval's rows together",
   ({ hasRow }) => {
      const serverRootPath = path.join(TEMP_DIR_PATH, "purge-order-tests");
      const FAKE_TX = {
         run: async () => {},
         all: async () => [],
         get: async () => null,
      };

      // The version ids a delete answers: a package with no row has none.
      const deletedVersions = hasRow ? ["v1"] : [];

      /** A store whose repository holds the one row, and records what runs in what order. */
      function storeWithPackage(
         events: string[],
         deletePackage: (
            id: string,
            within?: (tx: never) => Promise<void>,
         ) => Promise<string[]>,
         purge: (tx?: unknown) => Promise<void>,
         catalogIsEmbedded = true,
      ): EnvironmentStore {
         const repository = emptyRepository({
            getEnvironmentByName: async () => ({ id: "env-id", name: "e" }),
            getPackageByName: async () =>
               hasRow ? { id: "pkg-id", name: "p" } : null,
            ...(hasRow
               ? { deletePackage }
               : {
                    deleteFailedFirstPublish: async (
                       _environmentId: string,
                       packageName: string,
                       within?: (tx: never) => Promise<void>,
                    ) => {
                       await deletePackage(packageName, within);
                    },
                 }),
         });
         const store = startedStore(
            new EnvironmentStore(serverRootPath, {
               storageManager: stubStorageManager({
                  getRepository: () => repository,
                  getDuckDbConnection: () => ({}),
                  catalogIsEmbedded: () => catalogIsEmbedded,
               }),
            }),
         );
         store.setPackageDeletedHook(async (_env, _pkg, tx) => {
            events.push(tx ? "purge in the row's transaction" : "purge alone");
            await purge(tx);
         });
         return store;
      }

      beforeEach(() => {
         mkdirSync(serverRootPath, { recursive: true });
      });
      afterEach(() => {
         rmSync(serverRootPath, { recursive: true, force: true });
      });

      it("does not run the purge when the package row's delete fails", async () => {
         const events: string[] = [];
         const store = storeWithPackage(
            events,
            async () => {
               events.push("row delete fails");
               throw new Error("row delete failed");
            },
            async () => {},
         );
         await store.finishedInitialization;
         await expect(
            store.deletePackageFromDatabase("e", "p"),
         ).rejects.toThrow("row delete failed");
         // The purge was never started, alone or on a transaction that held the row.
         expect(events).toEqual(["row delete fails"]);
      });

      it("hands the purge to the transaction that deletes the row, and awaits both", async () => {
         const events: string[] = [];
         const store = storeWithPackage(
            events,
            async (_id, within) => {
               await within?.(FAKE_TX as never);
               events.push("row deleted");
               return ["v1"];
            },
            async () => {},
         );
         await store.finishedInitialization;
         expect(await store.deletePackageFromDatabase("e", "p")).toEqual(
            deletedVersions,
         );
         expect(events).toEqual([
            "purge in the row's transaction",
            "row deleted",
         ]);
      });

      it("on a Postgres catalog, purges publisher.db apart and then deletes the row on its own", async () => {
         const events: string[] = [];
         const store = storeWithPackage(
            events,
            async (_id, within) => {
               // No transaction of the catalog's can hold retrieval's rows.
               expect(within).toBeUndefined();
               events.push("row deleted");
               return ["v1"];
            },
            async () => {},
            false,
         );
         await store.finishedInitialization;
         expect(await store.deletePackageFromDatabase("e", "p")).toEqual(
            deletedVersions,
         );
         expect(events).toEqual(["purge alone", "row deleted"]);
      });

      it("a purge that fails is counted and logged, and the delete still goes through", async () => {
         const events: string[] = [];
         let attempts = 0;
         const store = storeWithPackage(
            events,
            async (_id, within) => {
               attempts++;
               await within?.(FAKE_TX as never);
               return ["v1"];
            },
            async () => {
               throw new Error("purge failed");
            },
         );
         await store.finishedInitialization;
         expect(await store.deletePackageFromDatabase("e", "p")).toEqual(
            deletedVersions,
         );
         // Once with the purge (it threw, rolling the delete back), once without.
         expect(attempts).toBe(2);
         expect(events).toEqual(["purge in the row's transaction"]);
      });
   },
);
