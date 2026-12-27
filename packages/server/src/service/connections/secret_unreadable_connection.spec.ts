// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// A connection whose stored secret could not be decrypted (no key, the wrong
// key, a value sealed for another row) fails alone: the files that read it are refused,
// with an error naming the connection, the field and the setting, never the
// value, and the rest of the environment loads and serves.

import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import { randomBytes } from "node:crypto";
import * as fs from "fs/promises";
import * as os from "os";
import * as path from "path";

import { ConnectionSecretUnreadableError } from "../../errors";
import { logger } from "../../logger";
import { makeKeyring, seal } from "../../storage/secret_cipher";
import {
   UNREADABLE_UNNAMED,
   withoutSealedValues,
} from "../../storage/sealed_values";
import type { components } from "../../api";
import { installSettings } from "../../test_helpers/settings_env";
import { heldModel } from "../../test_helpers/spec_environment";
import { writePackageFiles } from "../../test_helpers/temp_package";
import { Environment } from "../environment/environment";
import { unrecordedAudit } from "../governance/access_record";
import { packageLoadProblems } from "../server_root/environment_store";
import { buildEnvironmentMalloyConfig } from "./connection";
import { processStorageDestinations } from "./connection_config";
import { connectionAsConfigured } from "./connection_type";
import { digestSharedConnections } from "./connection_digest_peers";

type ApiConnection = components["schemas"]["Connection"];

const PASSWORD = "hunter2-very-secret";

/** A password sealed under a key this server does not hold. */
const sealedElsewhere = () =>
   seal(
      JSON.stringify(PASSWORD),
      makeKeyring(randomBytes(32).toString("hex"), undefined).current!,
      {
         table: "connections",
         rowId: "some-row",
         field: ["postgresConnection", "password"],
      },
   );

describe("a connection whose secret cannot be decrypted", () => {
   let rootDir: string;

   beforeEach(async () => {
      rootDir = await fs.mkdtemp(path.join(os.tmpdir(), "publisher-unsealed-"));
   });

   afterEach(async () => {
      await fs.rm(rootDir, { recursive: true, force: true }).catch(() => {});
   });

   it(
      "refuses only the files that read it, the log naming the connection, field and setting, while the rest loads",
      async () => {
         const envPath = path.join(rootDir, "env");
         writePackageFiles(
            path.join(envPath, "good"),
            {
               "m.malloy": `source: nums is duckdb.sql("SELECT 1 as one") extend {
  measure: n is count()
}
`,
            },
            { manifest: { name: "good", description: "fixture" } },
         );
         writePackageFiles(
            path.join(envPath, "bad"),
            {
               "m.malloy": `source: orders is warehouse.table('public.orders')
`,
            },
            { manifest: { name: "bad", description: "fixture" } },
         );
         const sealed = sealedElsewhere();
         const env = await Environment.create("env", envPath, [
            {
               name: "warehouse",
               type: "postgres",
               postgresConnection: {
                  host: "db.invalid",
                  userName: "u",
                  password: sealed,
               },
            },
         ]);
         try {
            await env.addPackage("good");

            const warn = spyOn(logger, "warn");
            const bad = await env.addPackage("bad");
            const said = JSON.stringify(warn.mock.calls);
            warn.mockRestore();
            const error = await (await heldModel(bad!, "m.malloy"))!
               .runQuery(unrecordedAudit(), {
                  query: "run: orders -> { aggregate: n is count() }",
                  filterParams: {},
                  responseShape: "compact",
               })
               .then(() => undefined)
               .catch((e: unknown) => e);
            const message = String((error as Error).message);
            expect(error).toBeInstanceOf(ConnectionSecretUnreadableError);
            const [problem] = packageLoadProblems("env", env);
            expect(problem).toMatchObject({ package: "bad" });
            for (const text of [message, problem.message]) {
               expect(text).toContain('Connection "warehouse"');
               expect(text).toContain("postgresConnection.password");
               expect(text).toContain("store.secretsKey");
            }
            expect(said).toContain('Connection \\"warehouse\\"');
            expect(said).toContain("postgresConnection.password");
            expect(said).toContain("store.secretsKey");
            for (const text of [message, said, problem.message]) {
               expect(text).not.toContain(PASSWORD);
               expect(text).not.toContain(sealed);
            }

            // The connection itself refuses, typed, before any login.
            const lookup = await env
               .getMalloyConnection("warehouse")
               .then(() => undefined)
               .catch((e: unknown) => e);
            expect(lookup).toBeInstanceOf(ConnectionSecretUnreadableError);
         } finally {
            await env.closeAllConnections().catch(() => undefined);
         }
      },
      { timeout: 60000 },
   );
});

/** One entry per place a connection keeps a secret, sealed under a key not held. */
const POSTGRES_CATALOG = {
   host: "db.invalid",
   port: 5432,
   databaseName: "lake",
   userName: "u",
};
const UNNAMED = ", its secret fields not known";
const UNREADABLE: Record<string, () => ApiConnection> = {
   "postgresConnection.password": () => ({
      type: "postgres",
      postgresConnection: { ...POSTGRES_CATALOG, password: sealedElsewhere() },
   }),
   "postgresConnection.connectionString": () => ({
      type: "postgres",
      postgresConnection: { connectionString: sealedElsewhere() },
   }),
   "proxy.ssh.privateKey": () => ({
      type: "postgres",
      proxy: {
         type: "ssh",
         ssh: {
            host: "bastion.invalid",
            username: "u",
            privateKey: sealedElsewhere(),
         },
      },
      postgresConnection: POSTGRES_CATALOG,
   }),
   "bigqueryConnection.serviceAccountKeyJson": () => ({
      type: "bigquery",
      bigqueryConnection: { serviceAccountKeyJson: sealedElsewhere() },
   }),
   "snowflakeConnection.password": () => ({
      type: "snowflake",
      snowflakeConnection: {
         account: "a",
         username: "u",
         warehouse: "w",
         password: sealedElsewhere(),
      },
   }),
   "snowflakeConnection.privateKey": () => ({
      type: "snowflake",
      snowflakeConnection: {
         account: "a",
         username: "u",
         warehouse: "w",
         privateKey: sealedElsewhere(),
      },
   }),
   "mysqlConnection.password": () => ({
      type: "mysql",
      mysqlConnection: {
         host: "db.invalid",
         port: 3306,
         database: "d",
         user: "u",
         password: sealedElsewhere(),
      },
   }),
   "sqlserverConnection.password": () => ({
      type: "sqlserver",
      sqlserverConnection: {
         server: "db.invalid",
         database: "d",
         user: "u",
         password: sealedElsewhere(),
      },
   }),
   "trinoConnection.password": () => ({
      type: "trino",
      trinoConnection: {
         server: "https://db.invalid",
         user: "u",
         password: sealedElsewhere(),
      },
   }),
   "databricksConnection.token": () => ({
      type: "databricks",
      databricksConnection: {
         host: "db.invalid",
         path: "/sql",
         token: sealedElsewhere(),
      },
   }),
   "motherduckConnection.accessToken": () => ({
      type: "motherduck",
      motherduckConnection: { database: "d", accessToken: sealedElsewhere() },
   }),
   "publisherConnection.accessToken": () => ({
      type: "publisher",
      publisherConnection: {
         connectionUri: "https://publisher.invalid/api/v0/x",
         accessToken: sealedElsewhere(),
      },
   }),
   "ducklakeConnection.catalog.postgresConnection.password": () => ({
      type: "ducklake",
      ducklakeConnection: {
         catalog: {
            postgresConnection: {
               ...POSTGRES_CATALOG,
               password: sealedElsewhere(),
            },
         },
         storage: {
            bucketUrl: "s3://bucket/data",
            s3Connection: { accessKeyId: "id", secretAccessKey: "s" },
         },
      },
   }),
   "ducklakeConnection.catalog.postgresConnection.connectionString": () => ({
      type: "ducklake",
      ducklakeConnection: {
         catalog: {
            postgresConnection: { connectionString: sealedElsewhere() },
         },
         storage: {
            bucketUrl: "s3://bucket/data",
            s3Connection: { accessKeyId: "id", secretAccessKey: "s" },
         },
      },
   }),
   "ducklakeConnection.storage.s3Connection.secretAccessKey": () => ({
      type: "ducklake",
      ducklakeConnection: {
         catalog: { postgresConnection: POSTGRES_CATALOG },
         storage: {
            bucketUrl: "s3://bucket/data",
            s3Connection: {
               accessKeyId: "id",
               secretAccessKey: sealedElsewhere(),
            },
         },
      },
   }),
   "duckdbConnection.attachedDatabases[0].bigqueryConnection.serviceAccountKeyJson":
      () => ({
         type: "duckdb",
         duckdbConnection: {
            attachedDatabases: [
               {
                  name: "bq",
                  type: "bigquery",
                  bigqueryConnection: {
                     serviceAccountKeyJson: sealedElsewhere(),
                  },
               },
            ],
         },
      }),
   "duckdbConnection.attachedDatabases[0].azureConnection.sasUrl": () => ({
      type: "duckdb",
      duckdbConnection: {
         attachedDatabases: [
            {
               name: "az",
               type: "azure",
               azureConnection: {
                  authType: "sas_token",
                  sasUrl: sealedElsewhere(),
               },
            },
         ],
      },
   }),
};

/**
 * Each entry with its sealed value in place (the store puts a mark at the same
 * field), and as the store reads one whose secret fields it does not know: no
 * secret at all, and a mark in the part that connects.
 */
const CASES: [string, () => ApiConnection][] = Object.entries(
   UNREADABLE,
).flatMap(([field, entry]): [string, () => ApiConnection][] => [
   [field, entry],
   [
      `${field}${UNNAMED}`,
      () => {
         const kept = withoutSealedValues(entry());
         const part = connectionPart(entry());
         return {
            ...kept,
            [part]: {
               ...(kept as Record<string, object>)[part],
               secrets: UNREADABLE_UNNAMED,
            },
         } as ApiConnection;
      },
   ],
]);
const connectionPart = (entry: ApiConnection) => `${entry.type}Connection`;
/** The field a case's refusal names. */
const namedIn = (field: string, entry: ApiConnection) =>
   field.endsWith(UNNAMED) ? `${connectionPart(entry)}.secrets` : field;

const refusalOf = (promise: Promise<unknown>) =>
   promise.then(
      () => undefined,
      (e: unknown) => e,
   );

describe("every kind of connection with an unreadable secret", () => {
   let rootDir: string;
   let restoreSettings: () => void;

   beforeEach(async () => {
      rootDir = await fs.mkdtemp(path.join(os.tmpdir(), "publisher-unsealed-"));
      // The connection beside it is a DuckDB one with setupSQL.
      restoreSettings = installSettings({
         env: { PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "true" },
      }).restore;
   });

   afterEach(async () => {
      restoreSettings();
      await fs.rm(rootDir, { recursive: true, force: true }).catch(() => {});
   });

   for (const [field, entry] of CASES) {
      it(`refuses only itself: ${field}`, async () => {
         const built = buildEnvironmentMalloyConfig(
            [
               { name: "sealed", ...entry() },
               {
                  name: "other",
                  type: "duckdb",
                  duckdbConnection: { setupSQL: "SELECT 1" },
               },
            ],
            rootDir,
         );
         try {
            const config = built.malloyConfig;
            // Looked up, and read as configured (what a version's compile
            // from its input contract does, opening nothing).
            for (const refusal of [
               await refusalOf(config.connections.lookupConnection("sealed")),
               // The first configured one, which a lookup naming none opens.
               await refusalOf(
                  config.connections.lookupConnection(
                     undefined as unknown as string,
                  ),
               ),
               await refusalOf(connectionAsConfigured(config, "sealed")),
            ]) {
               expect(refusal).toBeInstanceOf(ConnectionSecretUnreadableError);
               const { message } = refusal as Error;
               expect(message).toContain(`(${namedIn(field, entry())})`);
               expect(message).not.toContain("$pubsec$");
            }
            // Its digest is not known, so nothing is bound to it by one.
            const peers = await digestSharedConnections(config);
            expect(peers.has("sealed")).toBe(true);
            expect(peers.unread?.("sealed")).toBe(true);
            // The rest of the environment is untouched.
            expect(await connectionAsConfigured(config, "other")).toBeDefined();
         } finally {
            await built.releaseConnections();
         }
      });
   }

   it("keeps a destination whose secret is unreadable, for its own lookup to refuse", async () => {
      for (const [field, entry] of CASES) {
         if (entry().type !== "ducklake") continue;
         const kept = processStorageDestinations([
            { name: "lake", ...entry() },
         ]);
         expect(kept.map((d) => d.name)).toEqual(["lake"]);
         const built = buildEnvironmentMalloyConfig(kept, rootDir, false, {
            origin: "storage-destination",
         });
         try {
            const refusal = await refusalOf(
               built.malloyConfig.connections.lookupConnection("lake"),
            );
            expect(refusal).toBeInstanceOf(ConnectionSecretUnreadableError);
            expect((refusal as Error).message).toContain(
               `(${namedIn(field, entry())})`,
            );
         } finally {
            await built.releaseConnections();
         }
      }
   });
});
