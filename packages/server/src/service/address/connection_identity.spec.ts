// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import type { components } from "../../api";
import {
   connectionIdentity,
   destinationPlace,
   sameDestination,
} from "./connection_identity";

type ApiConnection = components["schemas"]["Connection"];

/** The identity that may be stored; undefined where there is none. */
function lasting(...of: Parameters<typeof connectionIdentity>) {
   const identity = connectionIdentity(...of);
   return identity.lasting ? identity.value : undefined;
}

const PG: ApiConnection = {
   name: "pg",
   type: "postgres",
   postgresConnection: {
      host: "db.internal",
      databaseName: "sales",
      userName: "reader",
      password: "p",
   },
};
const LAKE: ApiConnection = {
   name: "lake",
   type: "ducklake",
   ducklakeConnection: {
      storage: {
         bucketUrl: "s3://lake/data",
         s3Connection: { accessKeyId: "K1", secretAccessKey: "s" },
      },
      catalog: {
         postgresConnection: {
            host: "catalog.internal",
            databaseName: "lake",
            userName: "u",
            password: "p",
         },
      },
      destinationSchema: "extracts",
   },
};

/** `config` with the field at `path` set to `value` (undefined: unset). */
function set(
   config: ApiConnection,
   path: string,
   value: unknown,
): ApiConnection {
   const copy = JSON.parse(JSON.stringify(config));
   const keys = path.split(".");
   const last = keys.pop() as string;
   let at = copy;
   for (const key of keys) at = at[key] ??= {};
   at[last] = value;
   return copy;
}

/** Each type's settings, with an edit of every part that must move the identity, and of some that must not. */
const CASES: {
   config: ApiConnection;
   moves: [string, unknown][];
   stays: [string, unknown][];
}[] = [
   {
      config: PG,
      moves: [
         ["postgresConnection.host", "other"],
         ["postgresConnection.port", 5433],
         ["postgresConnection.databaseName", "other"],
         ["postgresConnection.userName", "other"],
      ],
      stays: [
         ["postgresConnection.password", "rotated"],
         ["postgresConnection.port", 5432],
         ["postgresConnection.sslmode", "require"],
         ["fingerprint", "f"],
         ["queryPoolSize", 3],
         ["proxy", { type: "ssh", ssh: { host: "h", username: "tunnel" } }],
      ],
   },
   {
      config: {
         name: "bq",
         type: "bigquery",
         bigqueryConnection: {
            defaultProjectId: "data",
            impersonateServiceAccount: "a@x",
         },
      },
      moves: [
         ["bigqueryConnection.defaultProjectId", "other"],
         ["bigqueryConnection.impersonateServiceAccount", "b@x"],
      ],
      stays: [["bigqueryConnection.maximumBytesBilled", "1"]],
   },
   {
      config: {
         name: "sf",
         type: "snowflake",
         snowflakeConnection: { account: "a", username: "u", role: "r" },
      },
      moves: [
         ["snowflakeConnection.account", "b"],
         ["snowflakeConnection.username", "v"],
         ["snowflakeConnection.role", "s"],
      ],
      stays: [
         ["snowflakeConnection.password", "x"],
         ["snowflakeConnection.warehouse", "w"],
      ],
   },
   {
      config: {
         name: "ms",
         type: "sqlserver",
         sqlserverConnection: {
            server: "s",
            user: "u",
            authentication: "sql",
         },
      },
      moves: [
         ["sqlserverConnection.user", "v"],
         ["sqlserverConnection.authentication", "azure-service-principal"],
         ["sqlserverConnection.clientId", "c"],
      ],
      stays: [["sqlserverConnection.clientSecret", "x"]],
   },
   {
      config: {
         name: "dbx",
         type: "databricks",
         databricksConnection: { host: "h", oauthClientId: "c" },
      },
      moves: [["databricksConnection.oauthClientId", "d"]],
      stays: [["databricksConnection.oauthClientSecret", "x"]],
   },
   {
      config: {
         name: "tr",
         type: "trino",
         trinoConnection: { server: "https://t:8443", user: "u" },
      },
      moves: [["trinoConnection.user", "v"]],
      stays: [["trinoConnection.password", "x"]],
   },
   {
      config: LAKE,
      moves: [
         ["managed", true],
         ["ducklakeConnection.storage.bucketUrl", "s3://other"],
         ["ducklakeConnection.catalog.metadataSchema", "m"],
         ["ducklakeConnection.catalog.postgresConnection.userName", "v"],
      ],
      stays: [
         ["ducklakeConnection.storage.s3Connection.accessKeyId", "K2"],
         ["ducklakeConnection.storage.s3Connection.secretAccessKey", "x"],
         ["ducklakeConnection.readableSchemas", ["a"]],
         ["ducklakeConnection.readOnly", true],
      ],
   },
];

describe("connectionIdentity", () => {
   for (const { config, moves, stays } of CASES) {
      it(`${config.type}: moves with the place and the login, and with nothing else`, () => {
         const identity = lasting(config);
         expect(identity).toMatch(/^[0-9a-f]{64}$/);
         const same = ([path, value]: [string, unknown]) =>
            lasting(set(config, path, value)) === identity;
         expect(moves.filter(same)).toEqual([]);
         expect(stays.filter((edit) => !same(edit))).toEqual([]);
      });
   }

   it("is pinned: it is stored", () => {
      expect(lasting(PG)).toBe(
         "4df2b69257ca90037628ec37b440d2adb7a50d6f1036fd3734228d26e3ef1066",
      );
      expect(lasting(LAKE, [LAKE])).toBe(
         "6a99e1acb7e569c8dc989d221659cb8d1841d4b93a4bedcf8dee0dbc7c42d12d",
      );
   });

   it("reads the user in a URL or a connection string, and not the password", () => {
      const postgres = (connectionString: string) =>
         lasting({
            name: "pg",
            type: "postgres",
            postgresConnection: { connectionString },
         });
      const attached = (connectionString: string) =>
         lasting({
            name: "d",
            type: "duckdb",
            duckdbConnection: {
               attachedDatabases: [
                  {
                     name: "a",
                     type: "postgres",
                     postgresConnection: { connectionString },
                  },
               ],
            },
         });
      const trino = (server: string) =>
         lasting({
            name: "t",
            type: "trino",
            trinoConnection: { server },
         });
      for (const [of, text] of [
         [postgres, "postgres://USER:PASS@h/d"],
         [attached, "postgres://USER:PASS@h/d"],
         [attached, "host=h dbname=d user=USER password=PASS"],
         [trino, "https://USER:PASS@h:8443"],
      ] as const) {
         const as = (user: string, password: string) =>
            of(text.replace("USER", user).replace("PASS", password));
         expect(as("a", "p")).toBeDefined();
         expect(as("a", "q")).toBe(as("a", "p"));
         expect(as("b", "p")).not.toBe(as("a", "p"));
      }
      // As a field or in the string, one user is one login.
      expect(postgres("postgres://reader:x@db.internal/sales")).toBe(
         lasting(PG),
      );
   });

   it("is none where the settings do not tell the place or the login", () => {
      for (const [type, field, settings] of [
         ["motherduck", "motherduckConnection", { accessToken: "t" }],
         ["duckdb", "duckdbConnection", { setupSQL: "ATTACH 'x'" }],
         ["postgres", "postgresConnection", { userName: "u" }],
         [
            "bigquery",
            "bigqueryConnection",
            { defaultProjectId: "p", serviceAccountKeyJson: "{}" },
         ],
         ["databricks", "databricksConnection", { host: "h", token: "t" }],
         [
            "publisher",
            "publisherConnection",
            { connectionUri: "https://h/c", accessToken: "t" },
         ],
         [
            "duckdb",
            "duckdbConnection",
            {
               attachedDatabases: [
                  {
                     name: "b",
                     type: "bigquery",
                     bigqueryConnection: {
                        defaultProjectId: "p",
                        serviceAccountKeyJson: "{}",
                     },
                  },
               ],
            },
         ],
      ] as const) {
         const config = { name: "c", type, [field]: settings } as ApiConnection;
         expect({ type, identity: lasting(config) }).toEqual({
            type,
            identity: undefined,
         });
      }
   });

   it("tells an edit of such a connection in this process, and is not stored", () => {
      const keyed = (key: string): ApiConnection => ({
         name: "bq",
         type: "bigquery",
         bigqueryConnection: {
            defaultProjectId: "p",
            serviceAccountKeyJson: key,
         },
      });
      const one = connectionIdentity(keyed("one"));
      expect(one.lasting).toBe(false);
      expect(connectionIdentity(keyed("one"))).toEqual(one);
      expect(connectionIdentity(keyed("two")).value).not.toBe(one.value);
   });

   it("moves with a storage destination it reads through, in any order of them", () => {
      const other = set(LAKE, "ducklakeConnection.destinationSchema", "b");
      expect(lasting(LAKE, [LAKE])).not.toBe(lasting(LAKE));
      expect(lasting(LAKE, [other])).not.toBe(lasting(LAKE, [LAKE]));
      expect(lasting(LAKE, [LAKE, other])).toBe(lasting(LAKE, [other, LAKE]));
      expect(lasting(LAKE, [PG])).toBeUndefined();
   });
});

describe("sameDestination", () => {
   const catalog = "ducklakeConnection.catalog";
   const server = `${catalog}.postgresConnection.host`;
   const files = "ducklakeConnection.storage.bucketUrl";

   it("is moved by the files path, the database and either schema", () => {
      for (const [path, value] of [
         [files, "s3://lake/other"],
         [files, undefined],
         ["ducklakeConnection.storage.s3Connection.endpoint", "minio:9000"],
         ["ducklakeConnection.storage.azureConnection", { accountName: "a" }],
         [`${catalog}.postgresConnection.databaseName`, "other"],
         [`${catalog}.metadataSchema`, "other"],
         ["ducklakeConnection.destinationSchema", "other"],
      ] as const) {
         expect(
            `${path}: ${sameDestination(LAKE, set(LAKE, path, value))}`,
         ).toBe(`${path}: false`);
      }
   });

   it("is not moved by a credential, the default schema's name or a new server for the same files", () => {
      for (const [path, value] of [
         [server, "other.internal"],
         [`${catalog}.postgresConnection.userName`, "other"],
         [`${catalog}.postgresConnection.password`, "rotated"],
         [`${catalog}.postgresConnection.sslmode`, "require"],
         [`${catalog}.metadataSchema`, "public"],
         ["ducklakeConnection.storage.s3Connection.accessKeyId", "K2"],
         [files, "s3://lake/data/"],
      ] as const) {
         expect(
            `${path}: ${sameDestination(LAKE, set(LAKE, path, value))}`,
         ).toBe(`${path}: true`);
      }
   });

   it("is moved by the catalog's server where no files path is set", () => {
      const bare = set(LAKE, files, undefined);
      expect(sameDestination(bare, bare)).toBe(true);
      expect(sameDestination(bare, set(bare, server, "other"))).toBe(false);
      expect(
         sameDestination(
            bare,
            set(bare, `${catalog}.postgresConnection.port`, 5433),
         ),
      ).toBe(false);
   });

   it("takes a destination whose settings do not name its database as the same only unedited", () => {
      const unnamed = set(LAKE, `${catalog}.postgresConnection`, {});
      expect(destinationPlace(unnamed)).toBeUndefined();
      expect(sameDestination(unnamed, unnamed)).toBe(true);
      expect(sameDestination(unnamed, set(unnamed, files, "s3://x"))).toBe(
         false,
      );
   });
});
