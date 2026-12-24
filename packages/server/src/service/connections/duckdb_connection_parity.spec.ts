// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Publisher builds its own `duckdb` and `motherduck` wrappers instead of taking
// them from Malloy's managed lookup, so a healthy connection must be the one
// Malloy would have built: same normalized options, share key and digest.

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { contextOverlay, MalloyConfig } from "@malloydata/malloy";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { components } from "../../api";
import { buildDuckDBConnection } from "./connection";
import { assembleEnvironmentConnections } from "./connection_config";
import { buildPackageSandbox } from "../package/package";
import { sandboxedDuckDBOptions } from "../duckdb/duckdb_lockdown";
import { installSettings } from "../../test_helpers/settings_env";

type ApiConnection = components["schemas"]["Connection"];
type Internals = { normalized: unknown; shareKey: string };

const prototype = DuckDBConnection.prototype as unknown as {
   init: () => Promise<void>;
};
const realInit = prototype.init;
const opened: DuckDBConnection[] = [];
const environmentPath = fs.realpathSync(
   fs.mkdtempSync(path.join(os.tmpdir(), "parity-")),
);
let restoreSettings: () => void;

// A motherduck wrapper would dial the network when it is constructed.
beforeAll(() => {
   prototype.init = async () => {};
   restoreSettings = installSettings({
      env: { PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "true" },
   }).restore;
});

afterAll(async () => {
   await Promise.all(opened.map((connection) => connection.close()));
   prototype.init = realInit;
   restoreSettings();
});

const local: ApiConnection = {
   name: "local",
   type: "duckdb",
   duckdbConnection: { setupSQL: "SET threads = 1" },
};
const attached: ApiConnection = {
   name: "attached",
   type: "duckdb",
   duckdbConnection: {
      attachedDatabases: [
         {
            name: "pg",
            type: "postgres",
            postgresConnection: {
               host: "db.internal",
               port: 5432,
               databaseName: "d",
               userName: "u",
               password: "p",
            },
         },
      ],
   },
};
const motherduck: ApiConnection = {
   name: "md",
   type: "motherduck",
   motherduckConnection: { accessToken: "md-token", database: "sales" },
};
const motherduckDefault: ApiConnection = {
   name: "mddefault",
   type: "motherduck",
   motherduckConnection: { accessToken: "md-token" },
};

/** What Malloy's managed lookup builds for `pojo`, with Publisher's overlay. */
async function managed(
   pojo: ConstructorParameters<typeof MalloyConfig>[0],
   name: string,
   rootDirectory: string,
): Promise<DuckDBConnection> {
   const config = new MalloyConfig(pojo, {
      config: contextOverlay({ rootDirectory }),
   });
   const connection = await config.connections.lookupConnection(name);
   opened.push(connection as DuckDBConnection);
   return connection as DuckDBConnection;
}

async function observed(connection: DuckDBConnection) {
   const { normalized, shareKey } = connection as unknown as Internals;
   return {
      name: connection.name,
      normalized,
      shareKey,
      digest: await connection.getDigest(),
   };
}

describe("a DuckDB wrapper Publisher builds, against Malloy's managed one", () => {
   for (const connection of [local, attached, motherduck, motherduckDefault]) {
      it(`matches for ${connection.name}`, async () => {
         const assembled = assembleEnvironmentConnections(
            [connection],
            environmentPath,
         );
         const built = buildDuckDBConnection(
            assembled.metadata.get(connection.name!)!,
            assembled.pojo.connections[connection.name!],
         );
         opened.push(built);
         const expected = await managed(
            assembled.pojo,
            connection.name!,
            environmentPath,
         );
         expect(await observed(built)).toEqual(await observed(expected));
      });
   }

   it("matches for a package sandbox", async () => {
      const packagePath = fs.realpathSync(
         fs.mkdtempSync(path.join(os.tmpdir(), "parity-pkg-")),
      );
      const built = buildPackageSandbox(packagePath);
      opened.push(built);
      const expected = await managed(
         {
            connections: {
               duckdb: {
                  is: "duckdb",
                  databasePath: ":memory:",
                  ...sandboxedDuckDBOptions(packagePath),
               },
            },
         },
         "duckdb",
         packagePath,
      );
      expect(await observed(built)).toEqual(await observed(expected));
   });

   // Malloy's lookup type-checks each property and resolves overlay
   // references; the builder passes an entry through as Publisher assembled
   // it, and Publisher's own entries are typed literals, so these differences
   // are unreachable from a configured connection. They are pinned here so a
   // change to either side is seen.
   describe("where Malloy drops or resolves an entry the builder passes through", () => {
      const assembleLocal = () => {
         const assembled = assembleEnvironmentConnections(
            [local],
            environmentPath,
         );
         return {
            assembled,
            metadata: assembled.metadata.get("local")!,
            entry: assembled.pojo.connections["local"],
         };
      };

      it("drops a mistyped property with a warning; the builder throws", async () => {
         const { metadata, entry } = assembleLocal();
         const mistyped = { ...entry, threads: "four" };
         const expected = await managed(
            { connections: { local: mistyped } },
            "local",
            environmentPath,
         );
         expect(
            ((await observed(expected)).normalized as { threads?: unknown })
               .threads,
         ).toBeUndefined();
         expect(() => buildDuckDBConnection(metadata, mistyped)).toThrow(
            /threads must be an integer/,
         );
      });

      it("resolves an {env} reference to its variable; the builder throws", async () => {
         const { metadata, entry } = assembleLocal();
         process.env.PARITY_THREADS_FIXTURE = "3";
         try {
            const withReference = {
               ...entry,
               threads: { env: "PARITY_THREADS_FIXTURE" },
            };
            const expected = await managed(
               { connections: { local: withReference } },
               "local",
               environmentPath,
            );
            expect(
               ((await observed(expected)).normalized as { threads?: unknown })
                  .threads,
            ).toBe(3);
            expect(() =>
               buildDuckDBConnection(metadata, withReference),
            ).toThrow(/threads must be an integer/);
         } finally {
            delete process.env.PARITY_THREADS_FIXTURE;
         }
      });

      it("refuses a mistyped securityPolicy in both", async () => {
         const { metadata, entry } = assembleLocal();
         const bad = { ...entry, securityPolicy: 5 };
         await expect(
            managed({ connections: { local: bad } }, "local", environmentPath),
         ).rejects.toThrow(/securityPolicy/);
         expect(() => buildDuckDBConnection(metadata, bad)).toThrow(
            /securityPolicy/,
         );
      });
   });
});
