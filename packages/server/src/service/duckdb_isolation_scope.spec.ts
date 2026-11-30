// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Two environments, packages or destination roots never share a DuckDB
// instance, with its tables, attached catalogs, secrets and lockdown state.
// db-duckdb's share key leaves the connection name out, and isolates owners
// only because each sets its own working directory; these specs hold the
// isolation to Publisher's own scope (duckdb_instance_sharing.ts), including
// with the working directory taken out of the key.
import { DuckDBConnection } from "@malloydata/db-duckdb";
import { MalloyConfig } from "@malloydata/malloy";
import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import * as fs from "fs";
import { createRequire } from "module";
import * as os from "os";
import * as path from "path";
import sinon from "sinon";
import { installSettings } from "../test_helpers/settings_env";
import {
   DESTINATION,
   rawSQL,
   stubDuckLake,
} from "../test_helpers/ducklake_fake";
import {
   buildEnvironmentMalloyConfig,
   type EnvironmentMalloyConfig,
} from "./connection";
import {
   attachmentOwnerCountForTesting,
   DuckDBFileScopeConflictError,
   duckDBIsolationScopeKeyForTesting,
   installDuckDBInstanceSharing,
   recordedAttachments,
   withDuckDBIsolationScope,
} from "./duckdb_instance_sharing";
import { Package } from "./package";

installDuckDBInstanceSharing();

type Internals = { shareKey: string };
const instanceOf = (connection: unknown) =>
   DuckDBConnection.activeDBs[(connection as Internals).shareKey]?.instance;

const rows = (result: { rows: unknown[] }) => result.rows;

let dir: string;
let restoreSettings: () => void;
const releases: Array<() => Promise<unknown>> = [];

beforeEach(() => {
   dir = fs.realpathSync(fs.mkdtempSync(path.join(os.tmpdir(), "duck-scope-")));
   restoreSettings = installSettings({
      env: { PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "true" },
   }).restore;
});

afterEach(async () => {
   for (const release of releases.splice(0).reverse()) {
      await release().catch(() => {});
   }
   sinon.restore();
   restoreSettings();
   fs.rmSync(dir, { recursive: true, force: true });
});

/** A directory under this test's own. */
function mkdir(...parts: string[]): string {
   const made = path.join(dir, ...parts);
   fs.mkdirSync(made, { recursive: true });
   return made;
}

/** An environment's connections, built as Environment builds them. */
function environment(
   root: string,
   connections: unknown[],
   origin?: "storage-destination",
): EnvironmentMalloyConfig {
   const built = buildEnvironmentMalloyConfig(
      connections as never,
      root,
      false,
      origin ? { origin } : {},
   );
   releases.push(() => built.releaseConnections());
   return built;
}

async function lookup(
   config: EnvironmentMalloyConfig | MalloyConfig,
   name: string,
   open = true,
): Promise<DuckDBConnection> {
   const malloyConfig =
      config instanceof MalloyConfig ? config : config.malloyConfig;
   const connection = (await malloyConfig.connections.lookupConnection(
      name,
   )) as DuckDBConnection;
   // Opened, so its instance is known.
   if (open) await connection.runSQL("SELECT 1");
   return connection;
}

/** A package's own config, sandbox included, as Package builds it. */
function packageConfig(packagePath: string): MalloyConfig {
   const config = (
      Package as unknown as {
         buildPackageMalloyConfig(
            packagePath: string,
            env: () => MalloyConfig,
         ): MalloyConfig;
      }
   ).buildPackageMalloyConfig(
      packagePath,
      () => new MalloyConfig({ connections: {} }),
   );
   releases.push(() => config.shutdown("close"));
   return config;
}

const withSetup = {
   name: "duck",
   type: "duckdb",
   duckdbConnection: { setupSQL: "SELECT 1" },
};

const withBucket = {
   name: "duck",
   type: "duckdb",
   duckdbConnection: {
      attachedDatabases: [
         {
            name: "bucket",
            type: "s3",
            s3Connection: { accessKeyId: "k", secretAccessKey: "s" },
         },
      ],
   },
};

describe("two environments with identical connections", () => {
   it("open a duckdb connection on two instances, neither seeing the other's tables", async () => {
      const a = await lookup(environment(mkdir("a"), [withSetup]), "duck");
      const b = await lookup(environment(mkdir("b"), [withSetup]), "duck");

      expect(instanceOf(a)).toBeDefined();
      expect(instanceOf(a)).not.toBe(instanceOf(b));
      await a.runSQL("CREATE TABLE secret_rows AS SELECT 7 AS v");
      await expect(b.runSQL("SELECT v FROM secret_rows")).rejects.toThrow(
         /secret_rows/,
      );
   });

   it("keep each one's attached databases on its own instance", async () => {
      const envA = environment(mkdir("a"), [withBucket]);
      const envB = environment(mkdir("b"), [withBucket]);
      const a = await lookup(envA, "duck");
      const b = await lookup(envB, "duck");

      expect(instanceOf(a)).not.toBe(instanceOf(b));
      const recordA = recordedAttachments(a, "duck");
      const recordB = recordedAttachments(b, "duck");
      expect([...(recordA?.databases.keys() ?? [])]).toEqual(["bucket"]);
      expect([...(recordB?.databases.keys() ?? [])]).toEqual(["bucket"]);
      // Two builds, two records: neither generation's ATTACH is the other's.
      expect(recordA?.generation).not.toBe(recordB?.generation);
   });

   it("forget each one's attachment owners once its instance closes", async () => {
      const before = attachmentOwnerCountForTesting();
      const envA = buildEnvironmentMalloyConfig(
         [withBucket] as never,
         mkdir("a"),
      );
      const envB = buildEnvironmentMalloyConfig(
         [withBucket] as never,
         mkdir("b"),
      );
      await lookup(envA, "duck");
      await lookup(envB, "duck");
      expect(attachmentOwnerCountForTesting()).toBe(before + 2);
      await envA.releaseConnections();
      await envB.releaseConnections();
      expect(attachmentOwnerCountForTesting()).toBe(before);
   });

   it("attach an identical DuckLake catalog on two instances", async () => {
      stubDuckLake({});
      const a = await lookup(
         environment(mkdir("a"), [DESTINATION], "storage-destination"),
         "credible",
      );
      const b = await lookup(
         environment(mkdir("b"), [DESTINATION], "storage-destination"),
         "credible",
      );

      expect(instanceOf(a)).toBeDefined();
      expect(instanceOf(a)).not.toBe(instanceOf(b));
      // The stand-in catalog is a real attach on each instance.
      await rawSQL(a, `INSERT INTO "credible".main.t VALUES (1)`);
      const seen = (await rawSQL(
         b,
         `SELECT count(*)::INTEGER AS n FROM "credible".main.t`,
      )) as { rows: unknown[] };
      expect(rows(seen)).toEqual([{ n: 0 }]);
   });

   it("still share one instance across one environment's generations", async () => {
      const root = mkdir("a");
      const before = await lookup(environment(root, [withSetup]), "duck");
      const after = await lookup(environment(root, [withSetup]), "duck");
      expect(after).not.toBe(before);
      expect(instanceOf(after)).toBe(instanceOf(before));
   });
});

describe("two package sandboxes", () => {
   it("open on two instances, neither seeing the other's tables", async () => {
      const a = await lookup(packageConfig(mkdir("pkg-a")), "duckdb");
      const b = await lookup(packageConfig(mkdir("pkg-b")), "duckdb");

      expect(instanceOf(a)).toBeDefined();
      expect(instanceOf(a)).not.toBe(instanceOf(b));
      await a.runSQL("CREATE TABLE secret_rows AS SELECT 7 AS v");
      await expect(b.runSQL("SELECT v FROM secret_rows")).rejects.toThrow(
         /secret_rows/,
      );
   });

   it("stay two when their directories resolve to one (a symlinked package)", async () => {
      const real = mkdir("pkg-real");
      fs.writeFileSync(path.join(real, "x.csv"), "v\n1\n");
      const linked = path.join(dir, "pkg-linked");
      fs.symlinkSync(real, linked, "dir");

      const a = await lookup(packageConfig(real), "duckdb");
      const b = await lookup(packageConfig(linked), "duckdb");

      // By logical identity: each package is its own sandbox, though both
      // read the same files.
      expect(duckDBIsolationScopeKeyForTesting(a)).not.toBe(
         duckDBIsolationScopeKeyForTesting(b),
      );
      expect(instanceOf(a)).not.toBe(instanceOf(b));
      await a.runSQL("CREATE TABLE secret_rows AS SELECT 7 AS v");
      await expect(b.runSQL("SELECT v FROM secret_rows")).rejects.toThrow(
         /secret_rows/,
      );
      expect(rows(await b.runSQL("SELECT v FROM 'x.csv'"))).toHaveLength(1);
   });
});

describe("a DuckDB file two environments reach", () => {
   it("is refused to the second, never aliased onto the first's instance", async () => {
      const real = mkdir("env-real");
      const linked = path.join(dir, "env-linked");
      fs.symlinkSync(real, linked, "dir");

      const a = await lookup(environment(real, [withSetup]), "duck");
      await a.runSQL("CREATE TABLE secret_rows AS SELECT 7 AS v");
      const b = await lookup(environment(linked, [withSetup]), "duck", false);
      await expect(b.runSQL("SELECT v FROM secret_rows")).rejects.toThrow(
         DuckDBFileScopeConflictError,
      );
   });
});

describe("with the working directory taken out of db-duckdb's share key", () => {
   // db-duckdb calls its share-key builder through the module's exports, so
   // replacing the export simulates a release whose key no longer digests
   // `workingDirectory`: every in-memory connection below gets one key.
   const load = createRequire(import.meta.url);
   const configModule = load(
      path.join(
         path.dirname(load.resolve("@malloydata/db-duckdb")),
         "duckdb_config.js",
      ),
   ) as { buildDuckDBShareKey: (config: unknown) => string };
   let original: (config: unknown) => string;

   beforeEach(() => {
      original = configModule.buildDuckDBShareKey;
      configModule.buildDuckDBShareKey = () => "one-key-for-everything";
   });

   afterEach(() => {
      configModule.buildDuckDBShareKey = original;
   });

   function open(
      scope: Parameters<typeof withDuckDBIsolationScope>[0] | undefined,
      workingDirectory: string,
   ): DuckDBConnection {
      const build = () =>
         new DuckDBConnection({
            name: "duck",
            databasePath: ":memory:",
            workingDirectory,
         });
      const connection = scope
         ? withDuckDBIsolationScope(scope, build)
         : build();
      releases.push(() => connection.close());
      return connection;
   }

   it("collides unscoped connections, as the simulated key would", async () => {
      const a = open(undefined, mkdir("a"));
      await a.runSQL("SELECT 1");
      const b = open(undefined, mkdir("b"));
      await b.runSQL("SELECT 1");
      expect(instanceOf(a)).toBe(instanceOf(b));
   });

   it("still isolates two environments' connections by their scope", async () => {
      const rootA = mkdir("a");
      const rootB = mkdir("b");
      const a = open(
         { owner: "environment", root: rootA, kind: "duckdb" },
         rootA,
      );
      await a.runSQL("CREATE TABLE secret_rows AS SELECT 7 AS v");
      const b = open(
         { owner: "environment", root: rootB, kind: "duckdb" },
         rootB,
      );
      await b.runSQL("SELECT 1");

      expect(instanceOf(b)).toBeDefined();
      expect(instanceOf(a)).not.toBe(instanceOf(b));
      await expect(b.runSQL("SELECT v FROM secret_rows")).rejects.toThrow(
         /secret_rows/,
      );
   });

   it("isolates two package sandboxes, the in-memory instances a collision would share", async () => {
      // An environment's duckdb connection opens a file of its own; the
      // in-memory instances (the sandbox, MotherDuck's) are the ones only
      // the share key kept apart.
      const a = await lookup(packageConfig(mkdir("pkg-a")), "duckdb");
      const b = await lookup(packageConfig(mkdir("pkg-b")), "duckdb");
      expect(instanceOf(a)).not.toBe(instanceOf(b));
      await a.runSQL("CREATE TABLE secret_rows AS SELECT 7 AS v");
      await expect(b.runSQL("SELECT v FROM secret_rows")).rejects.toThrow(
         /secret_rows/,
      );
   });

   it("keeps one scope's connections on one instance", async () => {
      const root = mkdir("a");
      const scope = { owner: "environment", root, kind: "duckdb" } as const;
      const a = open(scope, root);
      await a.runSQL("CREATE TABLE kept AS SELECT 7 AS v");
      const b = open(scope, root);
      expect(rows(await b.runSQL("SELECT v FROM kept"))).toEqual([{ v: 7 }]);
      expect(instanceOf(a)).toBe(instanceOf(b));
   });

   it("never joins a scoped connection to an unscoped instance", async () => {
      const root = mkdir("a");
      const a = open(undefined, root);
      await a.runSQL("SELECT 1");
      const b = open({ owner: "environment", root, kind: "duckdb" }, root);
      await b.runSQL("SELECT 1");
      expect(instanceOf(a)).not.toBe(instanceOf(b));
   });
});
