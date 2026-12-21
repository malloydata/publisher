// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import { generateKeyPairSync } from "crypto";
import fs from "fs";
import os from "os";
import path from "path";
import { components } from "../../api";
import { getProcessedPublisherConfig } from "../../config";
import { PUBLISHER_CONFIG_NAME } from "../../constants";
import { logger } from "../../logger";
import {
   assembleEnvironmentConnections,
   validateConnectionSqlFields,
   validateDuckdbApiSurface,
   validateReservedAttachNames,
   storageDestinationFile,
   destinationFileNameRefusal,
   storageDestinationRoot,
   validateStorageDestinations,
} from "./connection_config";
import { BadRequestError } from "../../errors";
import { normalizeSnowflakePrivateKey } from "./types/snowflake";
import { normalizeReadableSchemas } from "./connection_type";
import { installSettings } from "../../test_helpers/settings_env";
import { toPublicConnection } from "./connection_public_view";

type ApiConnection = components["schemas"]["Connection"];

let restoreSettings: (() => void) | undefined;

/** Make `env` the only variables the settings were loaded from. */
function installEnv(env: Record<string, string>): void {
   restoreSettings?.();
   restoreSettings = installSettings({ env }).restore;
}

afterEach(() => {
   restoreSettings?.();
   restoreSettings = undefined;
});

describe("assembleEnvironmentConnections — sqlserver", () => {
   it("passes the connector's own field names through and reports it read-only", () => {
      const { pojo, apiConnections } = assembleEnvironmentConnections([
         {
            name: "ms",
            type: "sqlserver",
            sqlserverConnection: {
               server: "db.example",
               port: 1434,
               database: "analytics",
               user: "publisher",
               password: "pw",
               encrypt: true,
               trustServerCertificate: false,
               hostNameInCertificate: "db.internal",
               instanceName: "SQLEXPRESS",
            },
         },
      ]);
      expect(pojo.connections["ms"]).toEqual({
         is: "sqlserver",
         server: "db.example",
         port: 1434,
         database: "analytics",
         user: "publisher",
         password: "pw",
         encrypt: true,
         trustServerCertificate: false,
         hostNameInCertificate: "db.internal",
         instanceName: "SQLEXPRESS",
      });
      expect(apiConnections[0].attributes).toEqual({
         dialectName: "sqlserver",
         isPool: true,
         canPersist: false,
         canStream: true,
      });
   });

   it("reads a blank instance name and certificate name as unset", () => {
      // The Console's edit form sends "" for an optional field left empty, and
      // the connector drops the port whenever instanceName is defined at all.
      // Left as "", an edit that never touched the instance field would move
      // a connection on port 1434 to a SQL Browser lookup for an instance
      // called nothing.
      const { pojo } = assembleEnvironmentConnections([
         {
            name: "ms",
            type: "sqlserver",
            sqlserverConnection: {
               server: "db.example",
               port: 1434,
               hostNameInCertificate: "",
               instanceName: "",
            },
         },
      ]);
      expect(pojo.connections["ms"].port).toBe(1434);
      expect("instanceName" in pojo.connections["ms"]).toBe(true);
      expect(pojo.connections["ms"].instanceName).toBeUndefined();
      expect(pojo.connections["ms"].hostNameInCertificate).toBeUndefined();
   });

   it("rejects a port that is not an integer port number, naming it", () => {
      for (const port of ["14x33", "1433", 0, 70000, 14.5]) {
         expect(() =>
            assembleEnvironmentConnections([
               {
                  name: "ms",
                  type: "sqlserver",
                  sqlserverConnection: {
                     server: "h",
                     port: port as unknown as number,
                  },
               },
            ]),
         ).toThrow(`invalid sqlserverConnection.port ${JSON.stringify(port)}`);
      }
   });

   it("passes a Microsoft Entra service principal through to the connector", () => {
      const { pojo } = assembleEnvironmentConnections([
         {
            name: "fabric",
            type: "sqlserver",
            sqlserverConnection: {
               server: "abc.datawarehouse.fabric.microsoft.com",
               database: "lakehouse",
               authentication: "azure-service-principal",
               tenantId: "tenant",
               clientId: "client",
               clientSecret: "secret",
            },
         },
      ]);
      expect(pojo.connections["fabric"]).toMatchObject({
         is: "sqlserver",
         server: "abc.datawarehouse.fabric.microsoft.com",
         authentication: "azure-service-principal",
         tenantId: "tenant",
         clientId: "client",
         clientSecret: "secret",
      });
   });

   it("rejects a service principal connection missing a credential, naming it", () => {
      expect(() =>
         assembleEnvironmentConnections([
            {
               name: "fabric",
               type: "sqlserver",
               sqlserverConnection: {
                  server: "h",
                  authentication: "azure-service-principal",
                  tenantId: "tenant",
                  clientId: "",
               },
            },
         ]),
      ).toThrow(/missing clientId, clientSecret/);
   });

   it.each(["azure-default", "azure-msi", "azure-access-token", "ntlm"])(
      "refuses %s authentication, which would sign in as the host or pass a raw token",
      (authentication) => {
         expect(() =>
            assembleEnvironmentConnections([
               {
                  name: "ms",
                  type: "sqlserver",
                  sqlserverConnection: {
                     server: "h",
                     authentication,
                  } as never,
               },
            ]),
         ).toThrow(/unsupported sqlserverConnection.authentication/);
      },
   );

   it("reads a blank authentication as a SQL login", () => {
      const { pojo } = assembleEnvironmentConnections([
         {
            name: "ms",
            type: "sqlserver",
            sqlserverConnection: {
               server: "h",
               user: "u",
               password: "p",
               authentication: "" as never,
            },
         },
      ]);
      expect(
         (pojo.connections["ms"] as { authentication?: string }).authentication,
      ).toBeUndefined();
   });

   it("rejects a sqlserver connection without its config block", () => {
      expect(() =>
         assembleEnvironmentConnections([{ name: "ms", type: "sqlserver" }]),
      ).toThrow(/SQL Server connection configuration is missing/);
   });
});

describe("assembleEnvironmentConnections — databricks", () => {
   const validBase: ApiConnection = {
      name: "dbx",
      type: "databricks",
      databricksConnection: {
         host: "dbc.cloud.databricks.com",
         path: "/sql/1.0/warehouses/abc",
         token: "dapiXXXX",
         defaultCatalog: "main",
         defaultSchema: "default",
      },
   };

   it("emits a databricks core entry with all known fields preserved", () => {
      const { pojo, apiConnections } = assembleEnvironmentConnections([
         validBase,
      ]);

      const entry = pojo.connections["dbx"];
      expect(entry.is).toBe("databricks");
      expect(entry.host).toBe("dbc.cloud.databricks.com");
      expect(entry.path).toBe("/sql/1.0/warehouses/abc");
      expect(entry.token).toBe("dapiXXXX");
      expect(entry.defaultCatalog).toBe("main");
      expect(entry.defaultSchema).toBe("default");

      expect(apiConnections).toHaveLength(1);
      expect(apiConnections[0].attributes?.dialectName).toBe("databricks");
   });

   it("accepts OAuth M2M auth (clientId + secret) without a token", () => {
      const conn: ApiConnection = {
         name: "dbx-oauth",
         type: "databricks",
         databricksConnection: {
            host: "dbc.cloud.databricks.com",
            path: "/sql/1.0/warehouses/abc",
            oauthClientId: "client-id",
            oauthClientSecret: "client-secret",
            defaultCatalog: "main",
         },
      };
      const { pojo } = assembleEnvironmentConnections([conn]);
      const entry = pojo.connections["dbx-oauth"];
      expect(entry.is).toBe("databricks");
      expect(entry.oauthClientId).toBe("client-id");
      expect(entry.oauthClientSecret).toBe("client-secret");
      expect(entry.token).toBeUndefined();
   });

   it("rejects connections missing the databricksConnection block", () => {
      const conn: ApiConnection = {
         name: "dbx",
         type: "databricks",
      };
      expect(() => assembleEnvironmentConnections([conn])).toThrow(
         "Databricks connection configuration is missing.",
      );
   });

   it("rejects connections with a missing host", () => {
      const conn: ApiConnection = {
         ...validBase,
         databricksConnection: {
            ...validBase.databricksConnection!,
            host: undefined,
         },
      };
      expect(() => assembleEnvironmentConnections([conn])).toThrow(
         "Databricks host is required",
      );
   });

   it("rejects connections with a missing path", () => {
      const conn: ApiConnection = {
         ...validBase,
         databricksConnection: {
            ...validBase.databricksConnection!,
            path: undefined,
         },
      };
      expect(() => assembleEnvironmentConnections([conn])).toThrow(
         "Databricks SQL warehouse HTTP path is required",
      );
   });

   it("rejects when defaultCatalog is missing", () => {
      const conn: ApiConnection = {
         name: "dbx",
         type: "databricks",
         databricksConnection: {
            host: "dbc.cloud.databricks.com",
            path: "/sql/1.0/warehouses/abc",
            token: "dapiXXXX",
            // defaultCatalog deliberately omitted
         },
      };
      expect(() => assembleEnvironmentConnections([conn])).toThrow(
         "Databricks default catalog is required",
      );
   });

   it("rejects when neither token nor full OAuth credentials are provided", () => {
      const conn: ApiConnection = {
         name: "dbx",
         type: "databricks",
         databricksConnection: {
            host: "dbc.cloud.databricks.com",
            path: "/sql/1.0/warehouses/abc",
            // Only oauthClientId, missing secret → rejected.
            oauthClientId: "client-id",
            defaultCatalog: "main",
         },
      };
      expect(() => assembleEnvironmentConnections([conn])).toThrow(
         "Databricks requires",
      );
   });
});

describe("assembleEnvironmentConnections — snowflake", () => {
   // An EXPLICIT null in config (or a client serializing an unset optional as
   // null) survives to the connector; an omitted field arrives as `undefined`
   // and was always fine. Malloy's makeDigest reads `.length` off every part and
   // special-cases `undefined` alone, so a surviving `null` throws when a digest
   // is taken -- which happens on the package-load worker's connection-metadata
   // RPC, surfacing as the whole package failing to load with "import reference
   // failure" rather than as a connection error.
   //
   // These assertions cover the pojo path, which Malloy's own lookup also
   // guards. The key-pair path that actually reproduced the bug is pinned in
   // connection.spec.ts.
   const nullableFields = ["database", "schema", "role"] as const;

   function snowflakeConnection(
      overrides: Record<string, unknown>,
   ): ApiConnection {
      return {
         name: "sf",
         type: "snowflake",
         snowflakeConnection: {
            account: "acct",
            username: "user",
            password: "pw",
            warehouse: "wh",
            ...overrides,
         },
      } as ApiConnection;
   }

   for (const field of nullableFields) {
      it(`omits a null ${field} from the core entry`, () => {
         const { pojo } = assembleEnvironmentConnections([
            snowflakeConnection({ [field]: null }),
         ]);

         const entry = pojo.connections["sf"] as Record<string, unknown>;
         // Explicitly not null: `undefined` is what the digest tolerates.
         expect(entry[field]).toBeUndefined();
         expect(entry[field]).not.toBeNull();
      });
   }

   it("preserves a configured database", () => {
      const { pojo } = assembleEnvironmentConnections([
         snowflakeConnection({ database: "MYDB", schema: "MYSCHEMA" }),
      ]);

      const entry = pojo.connections["sf"] as Record<string, unknown>;
      expect(entry.database).toBe("MYDB");
      expect(entry.schema).toBe("MYSCHEMA");
   });

   it("carries no null through to any core-entry value", () => {
      const { pojo } = assembleEnvironmentConnections([
         snowflakeConnection({ database: null, schema: null, role: null }),
      ]);

      const entry = pojo.connections["sf"] as Record<string, unknown>;
      const nulls = Object.entries(entry)
         .filter(([, value]) => value === null)
         .map(([key]) => key);
      expect(nulls).toEqual([]);
   });
});

describe("normalizeSnowflakePrivateKey", () => {
   const { privateKey: pkcs8Pem } = generateKeyPairSync("rsa", {
      modulusLength: 2048,
      privateKeyEncoding: { type: "pkcs8", format: "pem" },
      publicKeyEncoding: { type: "spki", format: "pem" },
   });
   const { privateKey: pkcs1Pem } = generateKeyPairSync("rsa", {
      modulusLength: 2048,
      privateKeyEncoding: { type: "pkcs1", format: "pem" },
      publicKeyEncoding: { type: "pkcs1", format: "pem" },
   });

   it("passes a multi-line PKCS#8 key through and adds a trailing newline", () => {
      const trimmed = (pkcs8Pem as string).trimEnd();
      const result = normalizeSnowflakePrivateKey(trimmed);
      expect(result).toContain("-----BEGIN PRIVATE KEY-----");
      expect(result.endsWith("\n")).toBe(true);
   });

   it("converts a multi-line PKCS#1 RSA key to PKCS#8", () => {
      const result = normalizeSnowflakePrivateKey(pkcs1Pem as string);
      expect(result).toContain("-----BEGIN PRIVATE KEY-----");
      expect(result).not.toContain("BEGIN RSA PRIVATE KEY");
      expect(result.endsWith("\n")).toBe(true);
   });

   it("converts a single-line PKCS#1 RSA key to PKCS#8", () => {
      const singleLine = (pkcs1Pem as string).replace(/\n/g, "");
      const result = normalizeSnowflakePrivateKey(singleLine);
      expect(result).toContain("-----BEGIN PRIVATE KEY-----");
      expect(result).not.toContain("BEGIN RSA PRIVATE KEY");
   });

   it("reconstructs a single-line PKCS#8 key without conversion", () => {
      const singleLine = (pkcs8Pem as string).replace(/\n/g, "");
      const result = normalizeSnowflakePrivateKey(singleLine);
      expect(result.startsWith("-----BEGIN PRIVATE KEY-----\n")).toBe(true);
      expect(result.endsWith("-----END PRIVATE KEY-----\n")).toBe(true);
   });
});

describe("assembleEnvironmentConnections — publisher", () => {
   const validBase: ApiConnection = {
      name: "analytics",
      type: "publisher",
      publisherConnection: {
         connectionUri:
            "https://org.data.example.com/api/v0/environments/proj/connections/analytics",
         accessToken: "jwt-token",
      },
   };

   // publisher connections are default-deny (SSRF gate); these assembly tests
   // exercise the enabled path, so opt in for the block and restore after.
   beforeEach(() => {
      installEnv({ PUBLISHER_ALLOW_PROXY_CONNECTIONS: "true" });
   });

   it("emits a publisher core entry proxying to the remote dataplane", () => {
      const { pojo } = assembleEnvironmentConnections([validBase]);

      const entry = pojo.connections["analytics"];
      expect(entry.is).toBe("publisher");
      expect(entry.connectionUri).toBe(
         "https://org.data.example.com/api/v0/environments/proj/connections/analytics",
      );
      expect(entry.accessToken).toBe("jwt-token");
   });

   it("does not populate static connection attributes (dialect is resolved at runtime)", () => {
      const { apiConnections } = assembleEnvironmentConnections([validBase]);
      expect(apiConnections).toHaveLength(1);
      expect(apiConnections[0].attributes).toBeUndefined();
   });

   it("assembles without an accessToken (optional)", () => {
      const conn: ApiConnection = {
         name: "analytics",
         type: "publisher",
         publisherConnection: {
            connectionUri:
               "https://org.data.example.com/api/v0/environments/proj/connections/analytics",
         },
      };
      const { pojo } = assembleEnvironmentConnections([conn]);
      const entry = pojo.connections["analytics"];
      expect(entry.is).toBe("publisher");
      expect(entry.accessToken).toBeUndefined();
   });

   it("rejects a publisher connection missing connectionUri with an actionable error", () => {
      const conn: ApiConnection = {
         name: "analytics",
         type: "publisher",
         publisherConnection:
            {} as components["schemas"]["PublisherConnection"],
      };
      expect(() => assembleEnvironmentConnections([conn])).toThrow(
         "Invalid publisher connection 'analytics': missing connectionUri.",
      );
   });

   it("rejects a publisher connection missing the publisherConnection block", () => {
      const conn: ApiConnection = {
         name: "analytics",
         type: "publisher",
      };
      expect(() => assembleEnvironmentConnections([conn])).toThrow(
         "Invalid publisher connection 'analytics': missing connectionUri.",
      );
   });

   it("rejects a publisher connection whose connectionUri is not a valid URL", () => {
      const conn: ApiConnection = {
         name: "analytics",
         type: "publisher",
         publisherConnection: { connectionUri: "not a url" },
      };
      expect(() => assembleEnvironmentConnections([conn])).toThrow(
         "Invalid publisher connection 'analytics': connectionUri is not a valid URL.",
      );
   });

   it("rejects a publisher connection whose connectionUri uses a non-http(s) scheme", () => {
      const conn: ApiConnection = {
         name: "analytics",
         type: "publisher",
         publisherConnection: { connectionUri: "file:///etc/passwd" },
      };
      expect(() => assembleEnvironmentConnections([conn])).toThrow(
         "connectionUri must use http or https (got 'file:')",
      );
   });

   it("does not echo a credential-bearing connectionUri in the validation error", () => {
      const conn: ApiConnection = {
         name: "analytics",
         type: "publisher",
         // Userinfo present but the URI is otherwise malformed (space in host)
         // so it fails to parse and must not be reflected back verbatim.
         publisherConnection: {
            connectionUri: "https://user:s3cret@bad host/connections/x",
         },
      };
      expect(() => assembleEnvironmentConnections([conn])).toThrow(
         "connectionUri is not a valid URL",
      );
      expect(() => assembleEnvironmentConnections([conn])).not.toThrow(
         /s3cret/,
      );
   });

   it("still rejects the reserved 'duckdb' name for a publisher connection", () => {
      const conn: ApiConnection = {
         name: "duckdb",
         type: "publisher",
         publisherConnection: { connectionUri: "https://x/connections/duckdb" },
      };
      expect(() => assembleEnvironmentConnections([conn])).toThrow(
         "Connection name 'duckdb' is reserved",
      );
   });

   it("still rejects a publisher connection with no name", () => {
      const conn = {
         type: "publisher",
         publisherConnection: { connectionUri: "https://x/connections/y" },
      } as ApiConnection;
      expect(() => assembleEnvironmentConnections([conn])).toThrow(
         "Invalid connection configuration. No name.",
      );
   });

   describe("SSRF gate (PUBLISHER_ALLOW_PROXY_CONNECTIONS)", () => {
      it("denies a valid publisher connection when the flag is unset (default-deny)", () => {
         installEnv({});
         expect(() => assembleEnvironmentConnections([validBase])).toThrow(
            "Publisher proxy connection 'analytics' is disabled in this deployment",
         );
      });

      it("error names the env var to flip", () => {
         installEnv({});
         expect(() => assembleEnvironmentConnections([validBase])).toThrow(
            "Fix: set the environment variable PUBLISHER_ALLOW_PROXY_CONNECTIONS=true",
         );
      });

      it("denies for a value that reads as off (fail-closed)", () => {
         for (const value of ["false", "0"]) {
            installEnv({ PUBLISHER_ALLOW_PROXY_CONNECTIONS: value });
            expect(() => assembleEnvironmentConnections([validBase])).toThrow(
               "is disabled in this deployment",
            );
         }
      });

      it("refuses a value its old reading took as off and every other boolean reads as on", () => {
         installEnv({ PUBLISHER_ALLOW_PROXY_CONNECTIONS: "1" });
         expect(() => assembleEnvironmentConnections([validBase])).toThrow(
            "PUBLISHER_ALLOW_PROXY_CONNECTIONS=1 is refused",
         );
      });

      it("gate fires before the connectionUri shape check", () => {
         // A publisher connection missing connectionUri still surfaces the
         // disabled error first when the gate is closed — the type is refused
         // outright, not validated.
         installEnv({});
         const conn: ApiConnection = { name: "analytics", type: "publisher" };
         expect(() => assembleEnvironmentConnections([conn])).toThrow(
            "is disabled in this deployment",
         );
      });

      it("allows a valid publisher connection when the flag is 'true'", () => {
         installEnv({ PUBLISHER_ALLOW_PROXY_CONNECTIONS: "true" });
         const { pojo } = assembleEnvironmentConnections([validBase]);
         expect(pojo.connections["analytics"].is).toBe("publisher");
      });
   });
});

describe("SSH proxy validation", () => {
   const validSshProxy: ApiConnection = {
      name: "pg-via-bastion",
      type: "postgres",
      postgresConnection: {
         host: "127.0.0.1",
         port: 5432,
         databaseName: "mydb",
         userName: "user",
         password: "pass",
      },
      proxy: {
         type: "ssh",
         ssh: {
            host: "bastion.example.com",
            username: "ec2-user",
            privateKey:
               "-----BEGIN OPENSSH PRIVATE KEY-----\nfake\n-----END OPENSSH PRIVATE KEY-----",
         },
      },
   };

   it("allows a postgres+ssh-proxy connection with no env flag required", () => {
      // The SSH proxy is a normal connection capability — deliberately NOT gated
      // by PUBLISHER_ALLOW_PROXY_CONNECTIONS (that flag is for the `publisher`
      // HTTP multi-hop type). Prove it assembles with the flag unset.
      installEnv({});
      const { pojo } = assembleEnvironmentConnections([validSshProxy]);
      expect(pojo.connections["pg-via-bastion"].is).toBe("postgres");
   });

   it("rejects a non-postgres (bigquery) connection with a proxy", () => {
      const conn: ApiConnection = {
         name: "bq-via-bastion",
         type: "bigquery",
         bigqueryConnection: {
            serviceAccountKeyJson: JSON.stringify({
               type: "service_account",
               project_id: "proj",
               private_key: "key",
               client_email: "sa@proj.iam.gserviceaccount.com",
            }),
         },
         proxy: {
            type: "ssh",
            ssh: {
               host: "bastion.example.com",
               username: "ec2-user",
               privateKey: "key",
            },
         },
      };
      expect(() => assembleEnvironmentConnections([conn])).toThrow(
         "Connection proxy is not supported for type 'bigquery' (only 'postgres' today)",
      );
   });

   it("rejects an ssh proxy with no ssh config object", () => {
      const conn: ApiConnection = {
         name: "pg-no-ssh-config",
         type: "postgres",
         postgresConnection: {
            host: "127.0.0.1",
            databaseName: "mydb",
         },
         proxy: {
            type: "ssh",
         },
      };
      expect(() => assembleEnvironmentConnections([conn])).toThrow(
         "Connection proxy on 'pg-no-ssh-config' has type 'ssh' but no 'ssh' config object",
      );
   });

   it("rejects a proxied postgres connection that also carries a connectionString", () => {
      const conn: ApiConnection = {
         ...validSshProxy,
         name: "pg-with-connstring",
         postgresConnection: {
            connectionString: "postgresql://real-db.example.com:5432/mydb",
            host: "127.0.0.1",
            port: 5432,
            databaseName: "mydb",
         },
      };
      // The tunnel forwards to host/port; a connectionString would be silently
      // ignored and could point at a different database, so it's rejected.
      expect(() => assembleEnvironmentConnections([conn])).toThrow(
         "does not support the connectionString form",
      );
   });

   it("rejects a proxied postgres connection missing explicit host/port", () => {
      const conn: ApiConnection = {
         ...validSshProxy,
         name: "pg-no-host-port",
         postgresConnection: {
            databaseName: "mydb",
            userName: "user",
         },
      };
      expect(() => assembleEnvironmentConnections([conn])).toThrow(
         "requires explicit host and port",
      );
   });

   it("accepts a multi-line hostKey and sslmode=no-verify", () => {
      const conn: ApiConnection = {
         ...validSshProxy,
         postgresConnection: {
            ...validSshProxy.postgresConnection!,
            sslmode: "no-verify",
         },
         proxy: {
            type: "ssh",
            ssh: {
               ...validSshProxy.proxy!.ssh!,
               hostKey:
                  "bastion ssh-ed25519 AAAAdecoy\nbastion ssh-rsa AAAAreal",
            },
         },
      };
      expect(() => assembleEnvironmentConnections([conn])).not.toThrow();
   });

   it("rejects a hostKey that parses to zero keys (comment/blank only) — fail-closed at config load", () => {
      const conn: ApiConnection = {
         ...validSshProxy,
         proxy: {
            type: "ssh",
            ssh: {
               ...validSshProxy.proxy!.ssh!,
               hostKey: "# ssh-keyscan bastion timed out\n   \n",
            },
         },
      };
      expect(() => assembleEnvironmentConnections([conn])).toThrow(
         "no usable host-key line",
      );
   });

   it("rejects a whitespace-only hostKey (must not silently connect unpinned)", () => {
      const conn: ApiConnection = {
         ...validSshProxy,
         proxy: {
            type: "ssh",
            ssh: {
               ...validSshProxy.proxy!.ssh!,
               hostKey: "   ",
            },
         },
      };
      expect(() => assembleEnvironmentConnections([conn])).toThrow(
         "no usable host-key line",
      );
   });

   it("treats an empty-string hostKey as unpinned (omission-equivalent)", () => {
      const conn: ApiConnection = {
         ...validSshProxy,
         proxy: {
            type: "ssh",
            ssh: { ...validSshProxy.proxy!.ssh!, hostKey: "" },
         },
      };
      expect(() => assembleEnvironmentConnections([conn])).not.toThrow();
   });

   it("rejects an unsupported sslmode", () => {
      const conn = {
         ...validSshProxy,
         postgresConnection: {
            ...validSshProxy.postgresConnection!,
            sslmode: "require",
         },
      } as unknown as ApiConnection;
      expect(() => assembleEnvironmentConnections([conn])).toThrow(
         "unsupported sslmode 'require'",
      );
   });

   it("rejects an empty-string sslmode at config load (not deferred to connect)", () => {
      const conn = {
         ...validSshProxy,
         postgresConnection: {
            ...validSshProxy.postgresConnection!,
            sslmode: "",
         },
      } as unknown as ApiConnection;
      expect(() => assembleEnvironmentConnections([conn])).toThrow(
         "unsupported sslmode",
      );
   });

   it("rejects sslmode=verify-ca when no CA bundle is available", () => {
      const prior = process.env.NODE_EXTRA_CA_CERTS;
      delete process.env.NODE_EXTRA_CA_CERTS;
      try {
         const conn: ApiConnection = {
            ...validSshProxy,
            postgresConnection: {
               ...validSshProxy.postgresConnection!,
               sslmode: "verify-ca",
            },
         };
         expect(() => assembleEnvironmentConnections([conn])).toThrow(
            "verify-ca",
         );
      } finally {
         if (prior !== undefined) process.env.NODE_EXTRA_CA_CERTS = prior;
      }
   });

   it("accepts sslmode=verify-full on a proxied connection with no CA bundle (verifies against Node's bundled CA roots + NODE_EXTRA_CA_CERTS)", () => {
      // Unlike verify-ca (which passes an explicit sslrootcert path and so
      // fails fast without NODE_EXTRA_CA_CERTS), verify-full trusts Node's
      // bundled Mozilla CA roots + NODE_EXTRA_CA_CERTS — so it must NOT require
      // a bundle at load.
      const prior = process.env.NODE_EXTRA_CA_CERTS;
      delete process.env.NODE_EXTRA_CA_CERTS;
      try {
         const conn: ApiConnection = {
            ...validSshProxy,
            postgresConnection: {
               ...validSshProxy.postgresConnection!,
               sslmode: "verify-full",
            },
         };
         expect(() => assembleEnvironmentConnections([conn])).not.toThrow();
      } finally {
         if (prior !== undefined) process.env.NODE_EXTRA_CA_CERTS = prior;
      }
   });

   const directPg = (
      extra: Partial<components["schemas"]["PostgresConnection"]>,
   ): ApiConnection => ({
      name: "pg-direct",
      type: "postgres",
      postgresConnection: {
         host: "db.example.com",
         port: 5432,
         databaseName: "mydb",
         userName: "user",
         password: "pass",
         ...extra,
      },
   });

   it("applies a direct connection's own sslmode to its connectionString", () => {
      const { pojo } = assembleEnvironmentConnections([
         directPg({ sslmode: "no-verify" }),
      ]);
      expect(pojo.connections["pg-direct"].connectionString).toBe(
         "postgresql://user:pass@db.example.com:5432/mydb?sslmode=no-verify",
      );
   });

   it("prefers a direct connection's sslmode over the deployment PGSSLMODE", () => {
      const prior = process.env.PGSSLMODE;
      process.env.PGSSLMODE = "require";
      try {
         const { pojo } = assembleEnvironmentConnections([
            directPg({ sslmode: "disable" }),
         ]);
         expect(pojo.connections["pg-direct"].connectionString).toBe(
            "postgresql://user:pass@db.example.com:5432/mydb?sslmode=disable",
         );
      } finally {
         if (prior === undefined) delete process.env.PGSSLMODE;
         else process.env.PGSSLMODE = prior;
      }
   });

   it("falls back to the deployment PGSSLMODE when a direct connection sets none", () => {
      const prior = process.env.PGSSLMODE;
      process.env.PGSSLMODE = "require";
      try {
         const { pojo } = assembleEnvironmentConnections([directPg({})]);
         expect(pojo.connections["pg-direct"].connectionString).toBe(
            "postgresql://user:pass@db.example.com:5432/mydb?sslmode=require",
         );
      } finally {
         if (prior === undefined) delete process.env.PGSSLMODE;
         else process.env.PGSSLMODE = prior;
      }
   });

   it("leaves a direct connection on its individual fields when neither sslmode nor PGSSLMODE is set", () => {
      const prior = process.env.PGSSLMODE;
      delete process.env.PGSSLMODE;
      try {
         const { pojo } = assembleEnvironmentConnections([directPg({})]);
         expect(pojo.connections["pg-direct"].connectionString).toBeUndefined();
      } finally {
         if (prior !== undefined) process.env.PGSSLMODE = prior;
      }
   });

   it("pins verify-ca on a direct connection to the CA bundle with libpq-compatible parsing", () => {
      const prior = process.env.NODE_EXTRA_CA_CERTS;
      // Any readable file satisfies the config-load check; this one always exists.
      process.env.NODE_EXTRA_CA_CERTS = __filename;
      try {
         const { pojo } = assembleEnvironmentConnections([
            directPg({ sslmode: "verify-ca" }),
         ]);
         const url = new URL(
            pojo.connections["pg-direct"].connectionString as string,
         );
         expect(url.searchParams.get("sslmode")).toBe("verify-ca");
         expect(url.searchParams.get("uselibpqcompat")).toBe("true");
         expect(url.searchParams.get("sslrootcert")).toBe(__filename);
      } finally {
         if (prior === undefined) delete process.env.NODE_EXTRA_CA_CERTS;
         else process.env.NODE_EXTRA_CA_CERTS = prior;
      }
   });

   it("rejects verify-ca on a direct connection when no CA bundle is readable", () => {
      const prior = process.env.NODE_EXTRA_CA_CERTS;
      delete process.env.NODE_EXTRA_CA_CERTS;
      try {
         expect(() =>
            assembleEnvironmentConnections([
               directPg({ sslmode: "verify-ca" }),
            ]),
         ).toThrow(
            "Connection 'pg-direct' uses sslmode 'verify-ca' but no readable CA bundle is available",
         );
      } finally {
         if (prior !== undefined) process.env.NODE_EXTRA_CA_CERTS = prior;
      }
   });

   it("rejects an unsupported sslmode on a direct connection", () => {
      expect(() =>
         assembleEnvironmentConnections([
            directPg({ sslmode: "require" as never }),
         ]),
      ).toThrow(
         "Connection 'pg-direct' has unsupported sslmode 'require' (expected disable | no-verify | verify-ca | verify-full).",
      );
   });

   it("ignores sslmode alongside a connectionString, and warns that it did", () => {
      const warn = spyOn(logger, "warn");
      try {
         const conn: ApiConnection = {
            name: "pg-direct",
            type: "postgres",
            postgresConnection: {
               connectionString: "postgresql://u:p@db.example.com/mydb",
               sslmode: "no-verify",
            },
         };
         const { pojo } = assembleEnvironmentConnections([conn]);
         expect(pojo.connections["pg-direct"].connectionString).toBe(
            "postgresql://u:p@db.example.com/mydb",
         );
         expect(warn).toHaveBeenCalledWith(
            "Connection 'pg-direct' sets both postgresConnection.sslmode and connectionString; " +
               "sslmode is ignored and the connectionString's own sslmode applies.",
         );
      } finally {
         warn.mockRestore();
      }
   });

   it("keeps a proxied connection's sslmode off the real-host connectionString", () => {
      const prior = process.env.PGSSLMODE;
      delete process.env.PGSSLMODE;
      try {
         const { pojo } = assembleEnvironmentConnections([
            {
               ...validSshProxy,
               postgresConnection: {
                  ...validSshProxy.postgresConnection!,
                  sslmode: "no-verify",
               },
            },
         ]);
         expect(
            pojo.connections[validSshProxy.name!].connectionString,
         ).toBeUndefined();
      } finally {
         if (prior !== undefined) process.env.PGSSLMODE = prior;
      }
   });

   // 2147483647 is Postgres's own ceiling for statement_timeout (an int, in
   // ms); above it the session SET fails on every pool acquire.
   it.each([0, -1, 1.5, "5000; DROP TABLE users", 2147483648, 1e21])(
      "rejects statementTimeoutMilliseconds %p",
      (value) => {
         expect(() =>
            assembleEnvironmentConnections([
               directPg({ statementTimeoutMilliseconds: value as never }),
            ]),
         ).toThrow(
            `Connection 'pg-direct' has an invalid statementTimeoutMilliseconds ${JSON.stringify(value)} (expected an integer from 1 to 2147483647).`,
         );
      },
   );

   it("warns at each load, once per connection, that its sessionLimit is ignored, and sizes nothing from it (j)", () => {
      const warn = spyOn(logger, "warn");
      try {
         for (let i = 0; i < 2; i++) {
            assembleEnvironmentConnections([
               { ...directPg({}), name: "pg-retired-limit", sessionLimit: 2 },
            ]);
         }
         const calls = warn.mock.calls.filter(([message]) =>
            String(message).includes(
               "Connection 'pg-retired-limit' sets sessionLimit, which is ignored",
            ),
         );
         // Two loads, one warning each.
         expect(calls).toHaveLength(2);
         expect(String(calls[0][0])).toContain("sessions.queryPoolSize");
         expect(String(calls[0][0])).toContain("sessions.buildPoolSize");
      } finally {
         warn.mockRestore();
      }
   });

   it.each([-1, 1.5, 2147483648])(
      "rejects buildStatementTimeoutMs %p, past what Postgres accepts too",
      (value) => {
         expect(() =>
            assembleEnvironmentConnections([
               { ...directPg({}), buildStatementTimeoutMs: value },
            ]),
         ).toThrow(
            `Connection 'pg-direct' has buildStatementTimeoutMs ${JSON.stringify(value)}: expected a whole number of milliseconds from 0 (none) to 2147483647.`,
         );
      },
   );

   it.each(["queryPoolSize", "buildPoolSize"] as const)(
      "refuses a %s below 1, or not a whole number",
      (field) => {
         for (const value of [0, -1, 1.5]) {
            expect(() =>
               assembleEnvironmentConnections([
                  { ...directPg({}), [field]: value },
               ]),
            ).toThrow(
               `Connection 'pg-direct' has ${field} ${JSON.stringify(value)}: expected a whole number of sessions, at least 1.`,
            );
         }
         expect(() =>
            assembleEnvironmentConnections([{ ...directPg({}), [field]: 1 }]),
         ).not.toThrow();
      },
   );

   it("accepts a retired sessionLimit, ignores it and warns once per load, naming the connection and the pool fields", () => {
      const warn = spyOn(logger, "warn");
      try {
         assembleEnvironmentConnections([
            { ...directPg({}), name: "pg-limited", sessionLimit: 3 },
         ]);
         const calls = warn.mock.calls.filter(([message]) =>
            String(message).includes("sets sessionLimit"),
         );
         expect(calls).toHaveLength(1);
         expect(String(calls[0][0])).toContain("Connection 'pg-limited'");
         expect(String(calls[0][0])).toContain("queryPoolSize");
         expect(String(calls[0][0])).toContain("buildPoolSize");
      } finally {
         warn.mockRestore();
      }
   });

   it.each([0, -1, 1.5, "2"])(
      "still refuses a retired sessionLimit of %p, as the schema does",
      (value) => {
         expect(() =>
            assembleEnvironmentConnections([
               {
                  ...directPg({}),
                  sessionLimit: value as unknown as number,
               },
            ]),
         ).toThrow(
            `Connection 'pg-direct' has sessionLimit ${JSON.stringify(value)}: expected a whole number of sessions, at least 1.`,
         );
      },
   );

   it.each([1, 30000, 2147483647])(
      "accepts statementTimeoutMilliseconds %p",
      (value) => {
         expect(() =>
            assembleEnvironmentConnections([
               directPg({ statementTimeoutMilliseconds: value }),
            ]),
         ).not.toThrow();
      },
   );

   it("rejects a proxied database name with URI-reserved characters", () => {
      const conn: ApiConnection = {
         ...validSshProxy,
         postgresConnection: {
            ...validSshProxy.postgresConnection!,
            databaseName: "sales@prod",
         },
      };
      expect(() => assembleEnvironmentConnections([conn])).toThrow(
         "URI-reserved characters",
      );
   });
});

describe("ducklake shape validation", () => {
   // A DuckLake destination is only attached at its first BUILD, so without an
   // eager check a missing catalog or bucketUrl surfaced hours after the config
   // change that caused it. Validated at load like its duckdb-family siblings.
   const valid: ApiConnection = {
      name: "lake",
      type: "ducklake",
      ducklakeConnection: {
         catalog: {
            postgresConnection: {
               host: "127.0.0.1",
               port: 5432,
               databaseName: "catalog",
               userName: "u",
               password: "p",
            },
         },
         storage: { bucketUrl: "/tmp/lake" },
      },
   };

   it("accepts a fully configured destination", () => {
      expect(() =>
         assembleEnvironmentConnections([valid], "/tmp/env"),
      ).not.toThrow();
   });

   it("rejects a missing catalog connection at load", () => {
      const c = {
         ...valid,
         ducklakeConnection: { storage: { bucketUrl: "/tmp/lake" } },
      } as ApiConnection;
      expect(() => assembleEnvironmentConnections([c], "/tmp/env")).toThrow(
         /PostgreSQL connection configuration is required for DuckLake catalog/i,
      );
   });

   it("accepts a missing bucketUrl at load: the catalog's recorded data path is used", () => {
      const c = {
         ...valid,
         ducklakeConnection: { catalog: valid.ducklakeConnection!.catalog },
      } as ApiConnection;
      expect(() =>
         assembleEnvironmentConnections([c], "/tmp/env"),
      ).not.toThrow();
   });

   // metadataSchema reaches TWO grammars: a quoted string literal in the ATTACH,
   // and a quoted identifier in the catalog-format preflight's table reference.
   // Restricting it to a plain identifier at load is what keeps one value valid in
   // both, so these pin the accept/reject boundary rather than trusting escaping.
   const withSchema = (metadataSchema: unknown): ApiConnection =>
      ({
         ...valid,
         ducklakeConnection: {
            ...valid.ducklakeConnection,
            catalog: {
               ...valid.ducklakeConnection!.catalog,
               metadataSchema,
            },
         },
      }) as ApiConnection;

   it("accepts an absent metadataSchema", () => {
      // Optional: absence keeps DuckLake's default schema, the prior behavior.
      expect(() =>
         assembleEnvironmentConnections([valid], "/tmp/env"),
      ).not.toThrow();
   });

   it("accepts a plain identifier metadataSchema", () => {
      for (const ok of ["org_a", "_private", "Lake1", "a"]) {
         expect(() =>
            assembleEnvironmentConnections([withSchema(ok)], "/tmp/env"),
         ).not.toThrow();
      }
   });

   it("rejects a metadataSchema that is not a plain identifier", () => {
      for (const bad of [
         "foo'; DROP TABLE x; --",
         "has space",
         "dotted.name",
         "1leading_digit",
         "",
         '"quoted"',
      ]) {
         expect(() =>
            assembleEnvironmentConnections([withSchema(bad)], "/tmp/env"),
         ).toThrow(/metadataSchema must be a plain identifier/i);
      }
   });

   it("rejects a non-string metadataSchema rather than coercing it", () => {
      // The value comes from untyped JSON and RegExp.test() coerces, so `true` and
      // `null` match the identifier pattern as "true"/"null" and would pass a
      // pattern-only check — then reach escapeSQL's String.replace as a non-string
      // and throw TypeError at the connection's first attach. That runtime failure is
      // the thing this load-time check exists to prevent, so the type is part of the
      // contract, not a formality.
      for (const bad of [true, false, 0, 1, null, {}, [], ["org_a"]]) {
         expect(() =>
            assembleEnvironmentConnections([withSchema(bad)], "/tmp/env"),
         ).toThrow(/metadataSchema must be a plain identifier/i);
      }
   });

   it("answers every DuckLake shape error as a BadRequestError, a 400 and not an unhandled 500", () => {
      const lake = valid.ducklakeConnection!;
      const shapes: ApiConnection[] = [
         { name: "lake", type: "ducklake" },
         {
            ...valid,
            ducklakeConnection: { storage: lake.storage },
         } as ApiConnection,
         withSchema("not a plain identifier"),
         {
            ...valid,
            ducklakeConnection: { ...lake, destinationSchema: "has space" },
         },
         {
            ...valid,
            ducklakeConnection: { ...lake, readableSchemas: ["stripe"] },
         },
         {
            ...valid,
            managed: true,
            ducklakeConnection: { ...lake, readableSchemas: ["Stripe"] },
         },
         {
            ...valid,
            managed: true,
            ducklakeConnection: {
               ...lake,
               readableSchemas: ["information_schema"],
            },
         },
      ];
      for (const shape of shapes) {
         expect(() =>
            assembleEnvironmentConnections([shape], "/tmp/env"),
         ).toThrow(BadRequestError);
      }
   });

   describe("readableSchemas", () => {
      const withReadable = (
         readableSchemas: unknown,
         extra: Partial<ApiConnection> = { managed: true },
         readOnly?: boolean,
      ): ApiConnection =>
         ({
            ...valid,
            ...extra,
            ducklakeConnection: {
               ...valid.ducklakeConnection,
               ...(readOnly === undefined ? {} : { readOnly }),
               readableSchemas,
            },
         }) as ApiConnection;
      const assemble = (connection: ApiConnection) =>
         assembleEnvironmentConnections([connection], "/tmp/env");

      it("accepts lowercase schema names on a managed read-only connection", () => {
         expect(() =>
            assemble(withReadable(["extra_a", "_b2", "main", "extra_a"])),
         ).not.toThrow();
         expect(() => assemble(withReadable([]))).not.toThrow();
         expect(() =>
            assemble(withReadable(["extra_a"], { managed: true }, true)),
         ).not.toThrow();
      });

      it("rejects a name that is not a plain lowercase identifier", () => {
         for (const bad of [
            "Extra_A",
            "extra-a",
            "1extra",
            "",
            "a.b",
            "x'; --",
            "a b",
            1,
            null,
         ]) {
            expect(() => assemble(withReadable([bad]))).toThrow(
               /readableSchemas must be a list of lowercase schema names/,
            );
         }
         expect(() => assemble(withReadable("extra_a"))).toThrow(
            /readableSchemas must be a list/,
         );
      });

      it("rejects the names a schema create refuses, and the metadata catalog's prefix", () => {
         for (const name of [
            "memory",
            "information_schema",
            "pg_catalog",
            "temp",
            "system",
            "__ducklake_metadata_",
            "__ducklake_metadata_lake",
         ]) {
            expect(() => assemble(withReadable(["extra_a", name]))).toThrow(
               new RegExp(`readableSchemas names '${name}', a reserved schema`),
            );
         }
         // Only the whole name is reserved.
         expect(() =>
            assemble(
               withReadable(["memory_x", "system_a", "_ducklake_metadata"]),
            ),
         ).not.toThrow();
      });

      it("rejects the field on a connection that is not managed", () => {
         for (const extra of [{}, { managed: false }]) {
            expect(() => assemble(withReadable(["extra_a"], extra))).toThrow(
               /readableSchemas requires a managed, read-only connection/,
            );
         }
      });

      it("rejects the field on a read-write connection", () => {
         expect(() =>
            assemble(withReadable(["extra_a"], { managed: true }, false)),
         ).toThrow(/readableSchemas requires a managed, read-only connection/);
      });

      it("rejects the field on a storage destination, even a managed one", () => {
         const { accepted, rejected } = validateStorageDestinations([
            withReadable(["extra_a"]),
            valid,
         ]);
         expect(accepted).toHaveLength(1);
         expect(rejected).toHaveLength(1);
         expect(rejected[0].reason).toMatch(
            /readableSchemas applies to a managed connection view, not a storage destination/,
         );
      });

      it("accepts an absent or empty field without a managed connection", () => {
         expect(() => assemble(valid)).not.toThrow();
         expect(() => assemble(withReadable(undefined, {}))).not.toThrow();
         expect(() => assemble(withReadable([], {}))).not.toThrow();
         expect(() =>
            assemble(withReadable([], { managed: true }, false)),
         ).not.toThrow();
         expect(
            validateStorageDestinations([withReadable([])]).rejected,
         ).toEqual([]);
      });
   });

   describe("setup identity of a managed view", () => {
      const tempDirectory = (readableSchemas?: string[]): unknown => {
         const { pojo } = assembleEnvironmentConnections(
            [
               {
                  ...valid,
                  managed: true,
                  ducklakeConnection: {
                     ...valid.ducklakeConnection,
                     readableSchemas,
                  },
               } as ApiConnection,
            ],
            "/tmp/env",
         );
         return (pojo.connections.lake as { tempDirectory?: string })
            .tempDirectory;
      };

      it("is the same for absent, empty, main-only and reordered or duplicated lists", () => {
         const same = tempDirectory(["extra_a", "extra_b"]);
         expect(same).toBeDefined();
         expect(tempDirectory(["extra_b", "extra_a", "extra_b"])).toBe(same);
         expect(tempDirectory(["main", "extra_b", "extra_a"])).toBe(same);
         const none = tempDirectory(undefined);
         expect(tempDirectory([])).toBe(none);
         expect(tempDirectory(["main"])).toBe(none);
      });

      it("differs when the readable set changes", () => {
         const base = tempDirectory(["extra_a"]);
         expect(tempDirectory(["extra_a", "extra_b"])).not.toBe(base);
         expect(tempDirectory(undefined)).not.toBe(base);
      });
   });

   describe("normalizeReadableSchemas", () => {
      it("sorts, dedupes, drops main, and returns undefined for nothing", () => {
         expect(normalizeReadableSchemas(["b", "a", "b", "main"])).toEqual([
            "a",
            "b",
         ]);
         expect(normalizeReadableSchemas([])).toBeUndefined();
         expect(normalizeReadableSchemas(["main"])).toBeUndefined();
         expect(normalizeReadableSchemas(undefined)).toBeUndefined();
      });
   });

   // The attach applies a catalog's own sslmode and throws on one it cannot
   // honor, so a bad value is caught here instead of at every query or build.
   const withCatalogPg = (pg: Record<string, unknown>): ApiConnection =>
      ({
         ...valid,
         ducklakeConnection: {
            ...valid.ducklakeConnection,
            catalog: {
               postgresConnection: {
                  ...valid.ducklakeConnection!.catalog!.postgresConnection,
                  ...pg,
               },
            },
         },
      }) as ApiConnection;

   it("accepts a catalog sslmode the attach can apply", () => {
      for (const ok of ["disable", "no-verify", "verify-full"]) {
         expect(() =>
            assembleEnvironmentConnections(
               [withCatalogPg({ sslmode: ok })],
               "/tmp/env",
            ),
         ).not.toThrow();
      }
   });

   it("rejects a catalog sslmode the attach would refuse", () => {
      for (const bad of ["require", "prefer", "allow", ""]) {
         expect(() =>
            assembleEnvironmentConnections(
               [withCatalogPg({ sslmode: bad })],
               "/tmp/env",
            ),
         ).toThrow(
            /DuckLake catalog of connection 'lake' has unsupported sslmode/,
         );
      }
   });

   it("rejects a catalog verify-ca with no CA bundle", () => {
      const saved = process.env.NODE_EXTRA_CA_CERTS;
      delete process.env.NODE_EXTRA_CA_CERTS;
      try {
         expect(() =>
            assembleEnvironmentConnections(
               [withCatalogPg({ sslmode: "verify-ca" })],
               "/tmp/env",
            ),
         ).toThrow(/uses sslmode 'verify-ca' but no readable CA bundle/);
      } finally {
         if (saved === undefined) delete process.env.NODE_EXTRA_CA_CERTS;
         else process.env.NODE_EXTRA_CA_CERTS = saved;
      }
   });

   it("ignores a catalog sslmode beside a connectionString, which the attach ignores too", () => {
      expect(() =>
         assembleEnvironmentConnections(
            [
               withCatalogPg({
                  connectionString: "host=h dbname=d sslmode=require",
                  sslmode: "require",
               }),
            ],
            "/tmp/env",
         ),
      ).not.toThrow();
   });

   it("rejects a destination whose catalog sslmode the attach would refuse, alone", () => {
      const { accepted, rejected } = validateStorageDestinations([
         withCatalogPg({ sslmode: "require" }),
         valid,
      ]);
      expect(rejected.map((r) => r.name)).toEqual(["lake"]);
      expect(rejected[0].reason).toMatch(/unsupported sslmode 'require'/);
      expect(accepted).toHaveLength(1);
   });
});

// Malloy qualifies every `dataset.table` path with the connection's projectId.
// Left unset, the BigQuery SDK falls back to its own `{{projectId}}` token,
// which the SDK rewrites in the requests it sends but which reaches the
// warehouse verbatim from any path that sends compiled SQL another way, such
// as DuckDB's bigquery_query() during a storage-destination build.
describe("assembleEnvironmentConnections — bigquery projectId", () => {
   const keyJson = JSON.stringify({
      type: "service_account",
      project_id: "key-project",
      private_key: "key",
      client_email: "sa@key-project.iam.gserviceaccount.com",
   });

   it("takes projectId from the service account key when no default is set", () => {
      const { pojo } = assembleEnvironmentConnections([
         {
            name: "bq",
            type: "bigquery",
            bigqueryConnection: { serviceAccountKeyJson: keyJson },
         },
      ]);
      expect(pojo.connections["bq"].projectId).toBe("key-project");
   });

   it("treats a blank defaultProjectId as unset", () => {
      const { pojo } = assembleEnvironmentConnections([
         {
            name: "bq",
            type: "bigquery",
            bigqueryConnection: {
               defaultProjectId: "",
               serviceAccountKeyJson: keyJson,
            },
         },
      ]);
      expect(pojo.connections["bq"].projectId).toBe("key-project");
   });

   it("prefers an explicit defaultProjectId over the key's project", () => {
      const { pojo } = assembleEnvironmentConnections([
         {
            name: "bq",
            type: "bigquery",
            bigqueryConnection: {
               defaultProjectId: "data-project",
               serviceAccountKeyJson: keyJson,
            },
         },
      ]);
      expect(pojo.connections["bq"].projectId).toBe("data-project");
   });
});

describe("assembleEnvironmentConnections — bigquery dbmeta", () => {
   const bigquery = (dbmeta?: unknown): ApiConnection => ({
      name: "bq",
      type: "bigquery",
      bigqueryConnection: {
         defaultProjectId: "data-project",
         dbmeta: dbmeta as boolean | undefined,
      },
   });

   it("forwards dbmeta to the core entry", () => {
      const { pojo } = assembleEnvironmentConnections([bigquery(true)]);
      expect(pojo.connections["bq"].dbmeta).toBe(true);
   });

   it("leaves dbmeta off when the connection does not set it", () => {
      const { pojo } = assembleEnvironmentConnections([bigquery()]);
      expect(pojo.connections["bq"].dbmeta).toBeUndefined();
   });

   it("forwards an explicit false", () => {
      const { pojo } = assembleEnvironmentConnections([bigquery(false)]);
      expect(pojo.connections["bq"].dbmeta).toBe(false);
   });

   it.each([
      ["true", true],
      ["On", true],
      ["false", false],
      ["0", false],
      ["", undefined],
   ])(
      "reads the string %p, as ${VAR} substitution delivers it",
      (raw, want) => {
         const { pojo } = assembleEnvironmentConnections([bigquery(raw)]);
         expect(pojo.connections["bq"].dbmeta).toBe(want);
      },
   );

   it.each([
      ["true", true],
      ["false", false],
   ])(
      "stores the string %p as a boolean, and the API returns it so",
      (raw, want) => {
         const { apiConnections } = assembleEnvironmentConnections([
            bigquery(raw),
         ]);
         expect(apiConnections[0].bigqueryConnection?.dbmeta).toBe(want);
         expect(
            toPublicConnection(apiConnections[0]).bigqueryConnection?.dbmeta,
         ).toBe(want);
      },
   );

   it("returns a ${VAR} value from publisher.config.json as a boolean", () => {
      const serverRoot = fs.mkdtempSync(path.join(os.tmpdir(), "dbmeta-"));
      process.env.BQ_DBMETA = "true";
      try {
         fs.writeFileSync(
            path.join(serverRoot, PUBLISHER_CONFIG_NAME),
            JSON.stringify({
               frozenConfig: true,
               environments: [
                  {
                     name: "env",
                     packages: [{ name: "pkg", location: "./pkg" }],
                     connections: [
                        {
                           name: "bq",
                           type: "bigquery",
                           bigqueryConnection: {
                              defaultProjectId: "data-project",
                              dbmeta: "${BQ_DBMETA}",
                           },
                        },
                     ],
                  },
               ],
            }),
         );
         const [environment] =
            getProcessedPublisherConfig(serverRoot).environments;
         const { apiConnections, pojo } = assembleEnvironmentConnections(
            environment.connections,
         );
         expect(pojo.connections["bq"].dbmeta).toBe(true);
         expect(
            toPublicConnection(apiConnections[0]).bigqueryConnection?.dbmeta,
         ).toBe(true);
      } finally {
         delete process.env.BQ_DBMETA;
         fs.rmSync(serverRoot, { recursive: true, force: true });
      }
   });

   it.each(["ture", 1])("refuses %p", (raw) => {
      expect(() => assembleEnvironmentConnections([bigquery(raw)])).toThrow(
         /Invalid value for dbmeta on BigQuery connection "bq"/,
      );
   });
});

describe("assembleEnvironmentConnections — bigquery impersonation", () => {
   const impersonated: ApiConnection = {
      name: "bigquery",
      type: "bigquery",
      bigqueryConnection: {
         defaultProjectId: "tenant-project",
         billingProjectId: "tenant-project",
         impersonateServiceAccount:
            "sa-viewer@tenant-project.iam.gserviceaccount.com",
      },
   };

   it("emits an authClient overlay reference and no key material", () => {
      const { pojo } = assembleEnvironmentConnections([impersonated]);
      const entry = pojo.connections["bigquery"];
      expect(entry.is).toBe("bigquery");
      expect(entry.authClient).toEqual({
         gcpImpersonation: "sa-viewer@tenant-project.iam.gserviceaccount.com",
      });
      expect(entry.serviceAccountKey).toBeUndefined();
      expect(entry.projectId).toBe("tenant-project");
      expect(entry.billingProjectId).toBe("tenant-project");
   });

   it("emits no authClient when impersonation is not configured", () => {
      const plain: ApiConnection = {
         name: "bigquery",
         type: "bigquery",
         bigqueryConnection: { defaultProjectId: "tenant-project" },
      };
      const { pojo } = assembleEnvironmentConnections([plain]);
      // The KEY must be absent, not merely undefined: authClient is
      // mustHaveValue in core, and a present-but-undefined property fails the
      // connection with "no value arrived".
      expect("authClient" in pojo.connections["bigquery"]).toBe(false);
   });

   it("rejects impersonation combined with a service account key", () => {
      const both: ApiConnection = {
         ...impersonated,
         bigqueryConnection: {
            ...impersonated.bigqueryConnection,
            serviceAccountKeyJson: JSON.stringify({
               type: "service_account",
               project_id: "tenant-project",
            }),
         },
      };
      expect(() => assembleEnvironmentConnections([both])).toThrow(
         /impersonateServiceAccount and serviceAccountKeyJson/,
      );
   });

   it("rejects impersonation without an explicit billingProjectId", () => {
      const noBilling: ApiConnection = {
         ...impersonated,
         bigqueryConnection: {
            defaultProjectId: "tenant-project",
            impersonateServiceAccount:
               "sa-viewer@tenant-project.iam.gserviceaccount.com",
         },
      };
      expect(() => assembleEnvironmentConnections([noBilling])).toThrow(
         /no billingProjectId/,
      );
   });

   it("rejects impersonation on a DuckDB attached database", () => {
      const duckdb: ApiConnection = {
         name: "duck",
         type: "duckdb",
         duckdbConnection: {
            attachedDatabases: [
               {
                  name: "bq_attached",
                  type: "bigquery",
                  bigqueryConnection: {
                     defaultProjectId: "tenant-project",
                     impersonateServiceAccount:
                        "sa-viewer@tenant-project.iam.gserviceaccount.com",
                  },
               },
            ],
         },
      };
      expect(() => assembleEnvironmentConnections([duckdb])).toThrow(
         /not supported on attached databases/,
      );
   });
});

// A credential problem used to surface only at the connection's first ATTACH — for a
// storage destination, the first BUILD, hours after the config change that caused it.
// These pin where each check now fires, including the one deliberately NOT moved.
describe("assembleEnvironmentConnections — S3 credential shape at config load", () => {
   const ducklake = (s3Connection: Record<string, unknown>): ApiConnection =>
      ({
         name: "tier",
         type: "ducklake",
         ducklakeConnection: {
            catalog: {
               postgresConnection: {
                  host: "h",
                  port: 5432,
                  userName: "u",
                  password: "p",
                  databaseName: "d",
               },
            },
            storage: { bucketUrl: "s3://bucket/prefix", s3Connection },
         },
      }) as unknown as ApiConnection;

   const duckdbWithS3 = (
      s3Connection: Record<string, unknown>,
   ): ApiConnection =>
      ({
         name: "generic",
         type: "duckdb",
         duckdbConnection: {
            attachedDatabases: [{ name: "root", type: "s3", s3Connection }],
         },
      }) as unknown as ApiConnection;

   describe("ducklake connection — shape only, to bound the blast radius", () => {
      // The counterpart of the duckdb case below, and the reason both are shape-only:
      // this validator's throw fails the WHOLE environment. A DuckLake carrying a
      // present-but-incomplete s3Connection has always loaded and failed when used,
      // and taking every other connection down with it is the worse trade. A storage
      // DESTINATION gets the full check instead — see the describe below.
      it("still LOADS a keyless key-based storage root", () => {
         const { pojo } = assembleEnvironmentConnections([
            ducklake({ region: "us-east-1" }),
         ]);
         expect(pojo.connections["tier"]).toBeDefined();
      });

      it("accepts a chain-auth storage root with no key pair", () => {
         const { pojo } = assembleEnvironmentConnections([
            ducklake({ provider: "credential_chain" }),
         ]);
         expect(pojo.connections["tier"]).toBeDefined();
      });

      // Azure the same way: only what is wrong on its face fails the
      // environment; a missing provider or account fails when used.
      it.each([
         ["no account", { provider: "credential_chain" }],
         [
            "an account name Azure refuses",
            { provider: "credential_chain", accountName: "MyLake" },
         ],
         ["no provider", { accountName: "mylake" }],
         [
            "a service principal with no clientSecret",
            {
               provider: "service_principal",
               accountName: "mylake",
               tenantId: "t",
               clientId: "c",
            },
         ],
      ])("still LOADS an Azure storage root with %s", (_label, azure) => {
         const { pojo } = assembleEnvironmentConnections([
            {
               name: "tier",
               type: "ducklake",
               ducklakeConnection: {
                  catalog: {
                     postgresConnection: {
                        host: "h",
                        port: 5432,
                        userName: "u",
                        password: "p",
                        databaseName: "d",
                     },
                  },
                  storage: {
                     bucketUrl: "abfss://lake@mylake.dfs.core.windows.net/",
                     azureConnection: azure,
                  },
               },
            } as unknown as ApiConnection,
         ]);
         expect(pojo.connections["tier"]).toBeDefined();
      });

      it("rejects a key supplied alongside chain auth at load", () => {
         expect(() =>
            assembleEnvironmentConnections([
               ducklake({ provider: "credential_chain", accessKeyId: "AKIA" }),
            ]),
         ).toThrow(/must not be set when provider is 'credential_chain'/);
      });

      // Without the enum check this reads as `config`, and the error names a missing
      // access key — pointing at the wrong field for what is a typo in `provider`.
      it("names the provider field for a misspelled provider", () => {
         expect(() =>
            assembleEnvironmentConnections([
               ducklake({ provider: "credentialchain" }),
            ]),
         ).toThrow(
            /provider must be one of config, credential_chain for: tier/,
         );
      });

      it("rejects a non-string provider rather than treating it as config", () => {
         expect(() =>
            assembleEnvironmentConnections([ducklake({ provider: true })]),
         ).toThrow(/provider must be one of/);
      });

      it("rejects a non-string chain before it reaches trim()", () => {
         expect(() =>
            assembleEnvironmentConnections([
               ducklake({ provider: "credential_chain", chain: 7 }),
            ]),
         ).toThrow(/chain must be a string for: tier/);
      });
   });

   describe("duckdb attached database — shape only, on purpose", () => {
      it("rejects a misspelled provider at load", () => {
         expect(() =>
            assembleEnvironmentConnections([
               duckdbWithS3({ provider: "credentialchain" }),
            ]),
         ).toThrow(
            /provider must be one of config, credential_chain for: root/,
         );
      });

      it("rejects a key supplied alongside chain auth at load", () => {
         expect(() =>
            assembleEnvironmentConnections([
               duckdbWithS3({
                  provider: "credential_chain",
                  secretAccessKey: "shhh",
               }),
            ]),
         ).toThrow(/must not be set when provider is 'credential_chain'/);
      });

      // The deliberate asymmetry with the ducklake branch above. This validator's
      // throw fails the WHOLE environment, and nothing here checked an attached
      // database's credentials before, so moving the key-pair requirement to load
      // would stop environments loading that load today. It still fails at attach.
      it("still LOADS a keyless key-based attachment", () => {
         const { pojo } = assembleEnvironmentConnections([
            duckdbWithS3({ region: "us-east-1" }),
         ]);
         expect(pojo.connections["generic"]).toBeDefined();
      });
   });
});

// A storage destination is rejected on its own, so it can afford the check the
// environment-wide validator cannot: a destination is only attached at its first
// BUILD, which is the late failure that motivated moving these guards at all.
describe("validateStorageDestinations — S3 credential, checked in full", () => {
   const destination = (s3Connection: Record<string, unknown>): ApiConnection =>
      ({
         name: "credible",
         type: "ducklake",
         ducklakeConnection: {
            catalog: {
               postgresConnection: {
                  host: "h",
                  port: 5432,
                  userName: "u",
                  password: "p",
                  databaseName: "d",
               },
            },
            storage: { bucketUrl: "s3://bucket/prefix", s3Connection },
         },
      }) as unknown as ApiConnection;

   it("rejects a keyless key-based destination, naming it", () => {
      const { accepted, rejected } = validateStorageDestinations([
         destination({ region: "us-east-1" }),
      ]);
      expect(accepted).toHaveLength(0);
      expect(rejected).toHaveLength(1);
      expect(rejected[0].name).toBe("credible");
      expect(rejected[0].reason).toMatch(
         /accessKeyId and secretAccessKey are required/,
      );
   });

   it("accepts a chain-auth destination with no key pair", () => {
      const { accepted, rejected } = validateStorageDestinations([
         destination({ provider: "credential_chain" }),
      ]);
      expect(rejected).toHaveLength(0);
      expect(accepted).toHaveLength(1);
   });

   // The Azure arm too: a destination is checked whole when it is configured.
   const azureDestination = (azureConnection: Record<string, unknown>) =>
      ({
         name: "credible",
         type: "ducklake",
         ducklakeConnection: {
            catalog: {
               postgresConnection: {
                  host: "h",
                  port: 5432,
                  userName: "u",
                  password: "p",
                  databaseName: "d",
               },
            },
            storage: {
               bucketUrl: "abfss://ducklake@acct.dfs.core.windows.net/",
               azureConnection,
            },
         },
      }) as unknown as ApiConnection;

   it("accepts an Azure destination on the host's identity, and refuses a partial service principal", () => {
      const ok = validateStorageDestinations([
         azureDestination({
            provider: "credential_chain",
            accountName: "acct",
            chain: "workload_identity",
         }),
      ]);
      expect(ok.rejected).toHaveLength(0);
      expect(ok.accepted).toHaveLength(1);
      const partial = validateStorageDestinations([
         azureDestination({
            provider: "service_principal",
            accountName: "acct",
            tenantId: "t",
         }),
      ]);
      expect(partial.accepted).toHaveLength(0);
      expect(partial.rejected[0].reason).toMatch(
         /tenantId, clientId and clientSecret are required/,
      );
   });

   // The GCS arm is the same late failure, so it gets the same treatment.
   it("rejects a destination with a partial gcsConnection", () => {
      const gcs = {
         name: "credible",
         type: "ducklake",
         ducklakeConnection: {
            catalog: {
               postgresConnection: {
                  host: "h",
                  port: 5432,
                  userName: "u",
                  password: "p",
                  databaseName: "d",
               },
            },
            storage: {
               bucketUrl: "gs://bucket/prefix",
               gcsConnection: { keyId: "GOOG" },
            },
         },
      } as unknown as ApiConnection;
      const { accepted, rejected } = validateStorageDestinations([gcs]);
      expect(accepted).toHaveLength(0);
      expect(rejected[0].reason).toMatch(/GCS keyId and secret are required/);
   });

   // The whole point of doing it here rather than in validateConnectionShape.
   it("rejects only the bad destination, leaving its neighbour accepted", () => {
      const good = destination({ provider: "credential_chain" });
      good.name = "good";
      const bad = destination({ region: "us-east-1" });
      bad.name = "bad";
      const { accepted, rejected } = validateStorageDestinations([good, bad]);
      expect(accepted.map((d) => d.name)).toEqual(["good"]);
      expect(rejected.map((r) => r.name)).toEqual(["bad"]);
   });

   describe("under S3_CREDENTIAL_CHAIN_POLICY=destinations-only", () => {
      let restoreSettings: () => void;
      beforeEach(() => {
         restoreSettings = installSettings({
            env: { S3_CREDENTIAL_CHAIN_POLICY: "destinations-only" },
         }).restore;
      });
      afterEach(() => restoreSettings());

      // The policy exists to refuse chain auth on author-supplied connections; a
      // destination is the operator's own, and its shape check runs the same gate.
      it("accepts a chain-auth destination", () => {
         const { accepted, rejected } = validateStorageDestinations([
            destination({ provider: "credential_chain" }),
         ]);
         expect(rejected).toEqual([]);
         expect(accepted).toHaveLength(1);
      });

      it("assembles a chain-auth destination only when told its origin", () => {
         const chain = destination({ provider: "credential_chain" });
         expect(() => assembleEnvironmentConnections([chain])).toThrow(
            /not permitted/,
         );
         expect(() =>
            assembleEnvironmentConnections([chain], "", "storage-destination"),
         ).not.toThrow();
      });
   });
});

describe("assembleEnvironmentConnections — duckdb setupSQL", () => {
   const withSetupSQL = (): ApiConnection => ({
      name: "my_duckdb",
      type: "duckdb",
      duckdbConnection: {
         setupSQL: "ATTACH 'ducklake:storage/orca.ducklake' AS orca;",
      },
   });

   it("refuses setupSQL unless PUBLISHER_ALLOW_DUCKDB_SETUP_SQL is set", () => {
      installEnv({});

      expect(() =>
         assembleEnvironmentConnections([withSetupSQL()], "/tmp/env"),
      ).toThrow(
         /setupSQL on DuckDB connection "my_duckdb" is disabled in this deployment\..*PUBLISHER_ALLOW_DUCKDB_SETUP_SQL=true/,
      );
   });

   it("refuses setupSQL when PUBLISHER_ALLOW_DUCKDB_SETUP_SQL is false", () => {
      installEnv({ PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "false" });

      expect(() =>
         assembleEnvironmentConnections([withSetupSQL()], "/tmp/env"),
      ).toThrow(/is disabled in this deployment/);
   });

   it("rejects a misspelled PUBLISHER_ALLOW_DUCKDB_SETUP_SQL rather than reading it as off", () => {
      installEnv({ PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "ture" });

      expect(() =>
         assembleEnvironmentConnections([withSetupSQL()], "/tmp/env"),
      ).toThrow(
         'allow.duckdbSetupSql from PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: expected a boolean (true/false, 1/0, yes/no or on/off), got "ture"',
      );
   });

   it("accepts a DuckDB connection with setupSQL, sets metadata, and passes setupSQL to POJO", () => {
      installEnv({ PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "true" });
      const conn: ApiConnection = {
         name: "my_duckdb",
         type: "duckdb",
         duckdbConnection: {
            setupSQL:
               "ATTACH 'ducklake:storage/orca.ducklake' AS orca;\nUSE orca.marts;",
         },
      };

      const { metadata, pojo } = assembleEnvironmentConnections(
         [conn],
         "/tmp/env",
      );

      expect(metadata.has("my_duckdb")).toBe(true);
      expect(pojo.connections["my_duckdb"]).toBeDefined();
      expect(pojo.connections["my_duckdb"].setupSQL).toBe(
         "ATTACH 'ducklake:storage/orca.ducklake' AS orca;\nUSE orca.marts;",
      );
   });

   it("refuses setupSQL when EXTENSION_FETCH_POLICY is local-only, even when allowed", () => {
      installEnv({
         EXTENSION_FETCH_POLICY: "local-only",
         PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "true",
      });

      expect(() =>
         assembleEnvironmentConnections([withSetupSQL()], "/tmp/env"),
      ).toThrow(
         /setupSQL is not allowed on DuckDB connection "my_duckdb" when PUBLISHER_DUCKDB_EXTENSION_FETCH_POLICY is "local-only"/i,
      );
   });

   it("rejects a DuckDB connection with whitespace-only setupSQL", () => {
      installEnv({});
      const conn: ApiConnection = {
         name: "empty_duckdb",
         type: "duckdb",
         duckdbConnection: {
            setupSQL: "   \n  ",
         },
      };

      expect(() => assembleEnvironmentConnections([conn], "/tmp/env")).toThrow(
         /must provide either attachedDatabases or non-empty setupSQL/i,
      );
   });

   it("rejects a DuckDB connection with neither attachedDatabases nor setupSQL", () => {
      installEnv({});
      const conn: ApiConnection = {
         name: "empty_duckdb",
         type: "duckdb",
         duckdbConnection: {},
      };

      expect(() => assembleEnvironmentConnections([conn], "/tmp/env")).toThrow(
         /must provide either attachedDatabases or non-empty setupSQL/i,
      );
   });
});

describe("attachedDatabases[].name is held to its documented pattern", () => {
   const withAttached = (name: unknown): ApiConnection =>
      ({
         name: "lake",
         type: "duckdb",
         duckdbConnection: {
            attachedDatabases: [
               { name: "first_ok", type: "s3" },
               { name, type: "bigquery" },
            ],
         },
      }) as ApiConnection;

   it.each([
      'evil"; SELECT 1 --',
      "evil'",
      "has space",
      "1starts_with_digit",
      "dash-ed",
      "",
      "semi;colon",
   ])("refuses %p, naming the entry by position, not by its text", (name) => {
      const refuse = () => validateConnectionSqlFields(withAttached(name));
      expect(refuse).toThrow(
         /attachedDatabases\[1\]\.name on connection "lake" is invalid/,
      );
      expect(refuse).toThrow("^[a-zA-Z_][a-zA-Z0-9_]*$");
      // The rejected text is not echoed back.
      if (name.length > 3) expect(refuse).not.toThrow(name);
   });

   it("refuses a name that is not a string", () => {
      expect(() => validateConnectionSqlFields(withAttached(42))).toThrow(
         /is invalid/,
      );
   });

   it.each(["sales", "_sales", "Sales_DB_1", "a"])("accepts %p", (name) => {
      expect(() =>
         validateConnectionSqlFields(withAttached(name)),
      ).not.toThrow();
   });

   it("leaves an absent name to the attach that reads it", () => {
      expect(() =>
         validateConnectionSqlFields(withAttached(undefined)),
      ).not.toThrow();
   });

   it("is part of the DuckDB surface check, even with no type (a PATCH)", () => {
      const patch = withAttached("bad name");
      delete (patch as { type?: string }).type;
      expect(() => validateDuckdbApiSurface(patch)).toThrow(/is invalid/);
   });

   it("refuses the name at config load, before any connection is built", () => {
      expect(() =>
         assembleEnvironmentConnections(
            [withAttached('evil"; SELECT 1 --')],
            "/tmp/env",
         ),
      ).toThrow(/attachedDatabases\[1\]\.name/);
   });
});

describe("attachedDatabases[].type is never an Object.prototype member", () => {
   const withType = (type: string): ApiConnection =>
      ({
         name: "lake",
         type: "duckdb",
         duckdbConnection: {
            attachedDatabases: [
               { name: "first_ok", type: "s3" },
               { name: "second", type },
            ],
         },
      }) as unknown as ApiConnection;

   it.each([
      "constructor",
      "toString",
      "valueOf",
      "hasOwnProperty",
      "__proto__",
      "isPrototypeOf",
   ])("refuses %p, naming the entry by position", (type) => {
      const refuse = () => validateConnectionSqlFields(withType(type));
      expect(refuse).toThrow(
         /attachedDatabases\[1\]\.type on connection "lake" is invalid/,
      );
   });

   it.each(["bigquery", "snowflake", "postgres", "gcs", "s3", "azure"])(
      "accepts %p",
      (type) => {
         expect(() =>
            validateConnectionSqlFields(withType(type)),
         ).not.toThrow();
      },
   );

   it("leaves a type no attach supports to the attach, which refuses it", () => {
      expect(() =>
         validateConnectionSqlFields(withType("trino")),
      ).not.toThrow();
   });

   it("refuses the type at config load, before any connection is built", () => {
      expect(() =>
         assembleEnvironmentConnections([withType("constructor")], "/tmp/env"),
      ).toThrow(/attachedDatabases\[1\]\.type/);
   });
});

describe("attachedDatabases[].s3Connection.region is held to a region's shape", () => {
   const withRegion = (region: unknown): ApiConnection =>
      ({
         name: "lake",
         type: "duckdb",
         duckdbConnection: {
            attachedDatabases: [
               {
                  name: "bucket",
                  type: "s3",
                  s3Connection: {
                     accessKeyId: "AK",
                     secretAccessKey: "SK",
                     region,
                  },
               },
            ],
         },
      }) as ApiConnection;

   it.each([
      "us-east-1'); SET threads=1; --",
      "us east 1",
      "us-east-1;",
      "eu/west",
   ])("refuses %p without echoing it", (region) => {
      const refuse = () => validateConnectionSqlFields(withRegion(region));
      expect(refuse).toThrow(
         /attachedDatabases\[0\]\.s3Connection\.region on connection "lake" is invalid/,
      );
      expect(refuse).not.toThrow(region);
   });

   it("refuses a region that is not a string", () => {
      expect(() => validateConnectionSqlFields(withRegion(7))).toThrow(
         /region .* is invalid/,
      );
   });

   it.each(["us-east-1", "eu-west-2", "auto", "garage_1", undefined, ""])(
      "accepts %p",
      (region) => {
         expect(() =>
            validateConnectionSqlFields(withRegion(region)),
         ).not.toThrow();
      },
   );

   it("is refused by the surface check without a type (a PATCH), and at config load", () => {
      const patch = withRegion("x'y");
      delete (patch as { type?: string }).type;
      expect(() => validateDuckdbApiSurface(patch)).toThrow(/region/);
      expect(() =>
         assembleEnvironmentConnections([withRegion("x'y")], "/tmp/env"),
      ).toThrow(/s3Connection\.region/);
   });
});

describe("ducklakeConnection.storage.s3Connection.region is held to a region's shape", () => {
   const withRegion = (region: unknown): ApiConnection =>
      ({
         name: "lake",
         type: "ducklake",
         ducklakeConnection: {
            catalog: {
               postgresConnection: {
                  host: "127.0.0.1",
                  port: 5432,
                  databaseName: "catalog",
                  userName: "u",
                  password: "p",
               },
            },
            storage: {
               bucketUrl: "s3://bucket/lake",
               s3Connection: {
                  accessKeyId: "AK",
                  secretAccessKey: "SK",
                  region,
               },
            },
         },
      }) as ApiConnection;
   const hostile = "us-east-1'); SET threads=1; --";

   it("refuses a bad region by path, without echoing it", () => {
      const refuse = () => validateConnectionSqlFields(withRegion(hostile));
      expect(refuse).toThrow(
         /ducklakeConnection\.storage\.s3Connection\.region on connection "lake" is invalid/,
      );
      expect(refuse).not.toThrow(hostile);
      expect(() => validateConnectionSqlFields(withRegion(7))).toThrow(
         /is invalid/,
      );
   });

   it("refuses it in the surface check without a type (a PATCH), and at config load", () => {
      const patch = withRegion("x'y");
      delete (patch as { type?: string }).type;
      expect(() => validateDuckdbApiSurface(patch)).toThrow(/region/);
      expect(() =>
         assembleEnvironmentConnections([withRegion("x'y")], "/tmp/env"),
      ).toThrow(/ducklakeConnection\.storage\.s3Connection\.region/);
   });

   it.each(["us-east-1", "auto", undefined, ""])("accepts %p", (region) => {
      expect(() =>
         validateConnectionSqlFields(withRegion(region)),
      ).not.toThrow();
   });
});

describe("storageDestinationFile", () => {
   it("puts a destination's file under the destinations root", () => {
      expect(storageDestinationFile("/env", "lake")).toBe(
         // Resolved, so Windows adds the current drive (`D:\env\…`).
         path.resolve(storageDestinationRoot("/env"), "lake.duckdb"),
      );
   });

   it("refuses a traversal-shaped or separator-bearing name", () => {
      for (const name of ["../escape", "..", "a/b", "a\\b", "x/../../y", ""]) {
         expect(() => storageDestinationFile("/env", name)).toThrow(
            BadRequestError,
         );
      }
   });

   it("names the allowed pattern for a name it refuses, as a config load reports it", () => {
      for (const name of ["my lake", "lakè", "../escape", "a/b", ""]) {
         expect(destinationFileNameRefusal(name)).toContain(
            "only ASCII letters, digits, '_', '-' and '.'",
         );
      }
      for (const name of ["lake", "Lake_2", "lake-prod.v1"]) {
         expect(destinationFileNameRefusal(name)).toBeUndefined();
      }
   });

   it("leaves a DuckLake destination's name alone: no file is named from it", () => {
      const { accepted, rejected } = validateStorageDestinations([
         {
            name: "my lake",
            type: "ducklake",
            ducklakeConnection: {
               catalog: {
                  postgresConnection: {
                     host: "h",
                     port: 5432,
                     userName: "u",
                     password: "p",
                     databaseName: "d",
                  },
               },
               storage: { bucketUrl: "/tmp/lake" },
            },
         } as unknown as ApiConnection,
      ]);
      expect(rejected).toEqual([]);
      expect(accepted.map((d) => d.name)).toEqual(["my lake"]);
   });
});

describe("a name DuckDB reserves for its own catalogs is refused where it becomes an attach name", () => {
   const ducklakeNamed = (name: string): ApiConnection => ({
      name,
      type: "ducklake",
      ducklakeConnection: {
         catalog: {
            postgresConnection: {
               host: "127.0.0.1",
               port: 5432,
               databaseName: "catalog",
               userName: "u",
               password: "p",
            },
         },
         storage: { bucketUrl: "/tmp/lake" },
      },
   });
   const attachedNamed = (name: string): ApiConnection =>
      ({
         name: "warehouse",
         type: "duckdb",
         duckdbConnection: {
            attachedDatabases: [
               { name: "first_ok", type: "s3" },
               { name, type: "bigquery" },
            ],
         },
      }) as ApiConnection;
   const RESERVED = [
      "main",
      "memory",
      "system",
      "temp",
      "MAIN",
      "System",
      "Temp",
      "information_schema",
      "PG_Catalog",
   ];

   it.each(RESERVED)("refuses a DuckLake connection named %p", (name) => {
      expect(() => validateReservedAttachNames(ducklakeNamed(name))).toThrow(
         /The name of DuckLake connection .* is a catalog name DuckDB reserves/,
      );
   });

   it.each(RESERVED)(
      "refuses an attached database named %p, by position",
      (name) => {
         expect(() => validateReservedAttachNames(attachedNamed(name))).toThrow(
            /attachedDatabases\[1\]\.name on connection "warehouse" is invalid: .* DuckDB reserves/,
         );
      },
   );

   it.each(["maintenance", "temp_db", "memory_lake", "lake", "systems"])(
      "accepts %p, which only begins like a reserved name",
      (name) => {
         expect(() =>
            validateReservedAttachNames(ducklakeNamed(name)),
         ).not.toThrow();
         expect(() =>
            validateReservedAttachNames(attachedNamed(name)),
         ).not.toThrow();
      },
   );

   // A gcs, s3 or azure entry creates only a secret named from it; nothing is
   // ATTACHed under its name.
   it.each(["gcs", "s3", "azure"])(
      "accepts a %s attached entry named main or System",
      (type) => {
         for (const name of ["main", "System"]) {
            const conn = {
               name: "warehouse",
               type: "duckdb",
               duckdbConnection: { attachedDatabases: [{ name, type }] },
            } as ApiConnection;
            expect(() => validateReservedAttachNames(conn)).not.toThrow();
         }
      },
   );

   // Only a DuckLake connection is attached by its own name; a Postgres
   // connection named `main` is not, and an existing one must keep loading.
   it("accepts a connection of another type named main", () => {
      const pg = {
         name: "main",
         type: "postgres",
         postgresConnection: { host: "h", port: 5432, databaseName: "d" },
      } as ApiConnection;
      expect(() => validateReservedAttachNames(pg)).not.toThrow();
   });

   // A config written before the check must still load: a throw at load fails
   // the whole environment, so load warns and the attach refuses the name.
   it("still loads such a config, and warns naming each field", () => {
      const warn = spyOn(logger, "warn");
      try {
         const { metadata } = assembleEnvironmentConnections(
            [ducklakeNamed("System"), attachedNamed("temp")],
            "/tmp/env",
         );
         expect([...metadata.keys()]).toEqual(["System", "warehouse"]);
         const messages = warn.mock.calls.map((call) => String(call[0]));
         expect(messages.filter((m) => /DuckDB reserves/.test(m))).toHaveLength(
            2,
         );
         expect(messages.join("\n")).toContain(
            'attachedDatabases[1].name on connection "warehouse"',
         );
      } finally {
         warn.mockRestore();
      }
   });

   it("is not part of the shape check config load runs", () => {
      expect(() =>
         validateConnectionSqlFields(attachedNamed("temp")),
      ).not.toThrow();
   });

   it("rejects a storage destination named System, and only that one", () => {
      const { accepted, rejected } = validateStorageDestinations([
         ducklakeNamed("System"),
         ducklakeNamed("lake"),
      ]);
      expect(accepted.map((d) => d.name)).toEqual(["lake"]);
      expect(rejected).toHaveLength(1);
      expect(rejected[0].name).toBe("System");
      expect(rejected[0].reason).toMatch(/DuckDB reserves/);
   });
});

describe("assembleEnvironmentConnections — managed", () => {
   const postgres = (managed: boolean): ApiConnection => ({
      name: "wh",
      type: "postgres",
      managed,
      postgresConnection: { host: "h", databaseName: "d" },
   });

   it("rejects managed: true on a connection that is not DuckLake, naming it", () => {
      expect(() => assembleEnvironmentConnections([postgres(true)])).toThrow(
         "Connection 'wh' sets managed: true, which only a DuckLake connection takes",
      );
      // A 400 an API caller can act on, not a 500.
      expect(() => assembleEnvironmentConnections([postgres(true)])).toThrow(
         BadRequestError,
      );
   });

   it("accepts managed: false on any type", () => {
      expect(() =>
         assembleEnvironmentConnections([postgres(false)]),
      ).not.toThrow();
   });
});
