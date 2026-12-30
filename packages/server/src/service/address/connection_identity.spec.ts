// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import type { components } from "../../api";
import {
   buildPlaceDigest,
   catalogServerOf,
   connectionIdentity,
   destinationPlace,
   placeOf,
   sameDestination,
} from "./connection_identity";
import { storedIdentity, UnknownConnectionKeys } from "./stored_identity";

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

   it("is moved by no targetTag, where it is stored and where it is not", () => {
      const digested: ApiConnection = {
         name: "md",
         type: "motherduck",
         motherduckConnection: { accessToken: "t", database: "d" },
      };
      expect(connectionIdentity(digested).lasting).toBe(false);
      for (const config of [PG, digested]) {
         expect(connectionIdentity({ ...config, targetTag: "db-b" })).toEqual(
            connectionIdentity(config),
         );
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

   const endpoint = "ducklakeConnection.storage.s3Connection.endpoint";
   const at = (path: string, value: unknown) => set(LAKE, path, value);

   it("compares an S3 endpoint in one spelling", () => {
      for (const [a, b, same] of [
         ["store.internal", "https://store.internal", true],
         ["store.internal", "store.internal:443", true],
         ["Store.Internal", "https://store.internal:443/", true],
         ["store.internal:9000", "https://store.internal:9000", true],
         ["store.internal:9000", "http://store.internal:9000", true],
         ["http://store.internal", "store.internal:80", true],
         ["store.internal/a", "https://store.internal/a/", true],
         ["store.internal", "http://store.internal", false],
         ["store.internal:9000", "store.internal:9001", false],
         ["store.internal:9000", "other.internal:9000", false],
         ["store.internal/a", "store.internal/b", false],
         ["store.internal", undefined, false],
      ] as const) {
         expect(
            `${a} ${b}: ${sameDestination(at(endpoint, a), at(endpoint, b))}`,
         ).toBe(`${a} ${b}: ${same}`);
      }
   });

   it("tells two Azure containers of one account apart, however the path is written", () => {
      const to = (path: string) => at(files, path);
      const a = to("abfss://a@acct.dfs.core.windows.net/data");
      expect(
         sameDestination(a, to("abfss://b@acct.dfs.core.windows.net/data")),
      ).toBe(false);
      expect(
         sameDestination(a, to("abfss://acct.dfs.core.windows.net/a/data/")),
      ).toBe(true);
   });

   it("tells two Azure containers apart where a table's address does not", () => {
      const to = (container: string) =>
         at(files, `abfss://${container}@acct.dfs.core.windows.net/data`);
      const identity = (of: ApiConnection) =>
         storedIdentity(of, {
            driverDigest: () => "",
            unknownKeys: new UnknownConnectionKeys(() => {}),
         });
      expect(identity(to("a"))).toEqual(identity(to("b")));
      expect(placeOf(to("a"))).not.toBe(placeOf(to("b")));
      expect(buildPlaceDigest(to("a"))).not.toBe(buildPlaceDigest(to("b")));
   });

   it("names the catalog's server apart from the place, and no credential in either", () => {
      const moved = set(LAKE, server, "other.internal");
      expect(placeOf(moved)).toBe(placeOf(LAKE));
      expect(catalogServerOf(moved)).not.toBe(catalogServerOf(LAKE));
      expect(
         catalogServerOf(set(LAKE, `${catalog}.postgresConnection.port`, 5432)),
      ).toBe(catalogServerOf(LAKE));
      expect(placeOf(LAKE) + catalogServerOf(LAKE)).not.toMatch(
         /K1|"p"|"s"|"u"/,
      );
   });

   describe("buildPlaceDigest", () => {
      it("is the digest of the files path and its store", () => {
         // Kept in the catalogs that builds wrote: a new value would take
         // every table that carries this one out of use.
         expect(buildPlaceDigest(LAKE)).toBe(
            "6db19aceb46d50fa3fd45b627da20600c3f729ea2ed426f6659569a68c70ddf8",
         );
         expect(buildPlaceDigest(at(endpoint, "minio:9000"))).toBe(
            "e09fcd9c3e1a9a9b697d541ccbf91f8e98854495afb0c231309c7483d395cf09",
         );
      });

      it("changes with the files path, the endpoint and the account, and with nothing else", () => {
         const place = buildPlaceDigest(LAKE);
         for (const [path, value] of [
            [files, "s3://lake/other"],
            [files, undefined],
            [endpoint, "minio:9000"],
            [
               "ducklakeConnection.storage.azureConnection",
               { accountName: "a" },
            ],
         ] as const) {
            expect(buildPlaceDigest(at(path, value))).not.toBe(place);
         }
         for (const [path, value] of [
            [server, "other.internal"],
            [`${catalog}.postgresConnection.databaseName`, "other"],
            [`${catalog}.postgresConnection.password`, "rotated"],
            ["ducklakeConnection.storage.s3Connection.accessKeyId", "K2"],
            [files, "s3://lake/data/"],
         ] as const) {
            expect(buildPlaceDigest(at(path, value))).toBe(place);
         }
         expect(buildPlaceDigest(at(endpoint, "https://minio:9000/"))).toBe(
            buildPlaceDigest(at(endpoint, "minio:9000")),
         );
      });

      it("reads no login that an endpoint holds", () => {
         expect(buildPlaceDigest(at(endpoint, "key:s@minio:9000"))).toBe(
            buildPlaceDigest(at(endpoint, "minio:9000")),
         );
      });

      it("tells the place of the files where the settings do not name the catalog", () => {
         const unnamed = at(`${catalog}.postgresConnection`, {});
         expect(destinationPlace(unnamed)).toBeUndefined();
         expect(buildPlaceDigest(unnamed)).toBe(buildPlaceDigest(LAKE));
         expect(
            buildPlaceDigest(set(unnamed, files, "s3://lake/other")),
         ).not.toBe(buildPlaceDigest(LAKE));
      });

      it("keeps apart two paths that differ after a character a URL gives a meaning", () => {
         const paths = [
            "s3://b/a",
            "s3://b/a#1",
            "s3://b/a#2",
            "s3://b/a/#1",
            "s3://b/a?1",
            "s3://b/a%231",
         ];
         expect(
            new Set(paths.map((path) => buildPlaceDigest(at(files, path))))
               .size,
         ).toBe(paths.length);
         expect(
            sameDestination(at(files, "s3://b/a#1"), at(files, "s3://b/a#2")),
         ).toBe(false);
      });
   });
});
