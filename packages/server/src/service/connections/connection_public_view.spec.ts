import { describe, expect, it } from "bun:test";
import { readFileSync } from "fs";
import { resolve } from "path";
import { components } from "../../api";
import { BadRequestError } from "../../errors";
import { UNREADABLE_SECRET } from "../../storage/sealed_values";
import { assembleEnvironmentConnections } from "./connection_config";
import {
   PUBLIC_FIELDS_BY_INLINE_PATH,
   PUBLIC_FIELDS_BY_SCHEMA,
   mergeConnectionUpdate,
   settingsDigest,
   toPublicConnection,
   toPublicConnections,
} from "./connection_public_view";

type ApiConnection = components["schemas"]["Connection"];

const SENTINEL = "SENTINEL-SECRET-DO-NOT-RETURN";

/**
 * Every property api-doc.yaml declares on a connection schema is either public
 * (allowlisted in connection_public_view.ts) or a credential listed here. A
 * field added to the contract belongs to neither until someone says which, and
 * the parity test below fails until they do. That is the whole safety property:
 * the next connection type cannot ship a readable credential by omission.
 */
/**
 * Returned, but not projected from the stored config: the server computes it
 * from what the projection withheld. A third category, so the parity test below
 * still fails on a field that is genuinely unclassified.
 */
const COMPUTED_FIELDS: Readonly<Record<string, readonly string[]>> = {
   Connection: ["withheldFields"],
   Sync: ["withheldFields"],
};

const KNOWN_SECRET_FIELDS: Readonly<Record<string, readonly string[]>> = {
   Connection: [],
   Sync: ["secrets"],
   PostgresConnection: ["password", "connectionString"],
   BigqueryConnection: ["serviceAccountKeyJson"],
   SnowflakeConnection: ["password", "privateKey", "privateKeyPass"],
   TrinoConnection: ["password", "peakaKey"],
   DatabricksConnection: ["token", "oauthClientSecret"],
   MysqlConnection: ["password"],
   SqlserverConnection: ["password", "clientSecret"],
   DuckdbConnection: ["setupSQL"],
   MotherDuckConnection: ["accessToken"],
   DucklakeConnection: [],
   PublisherConnection: ["accessToken"],
   S3Connection: ["secretAccessKey", "sessionToken"],
   GCSConnection: ["secret"],
   AzureConnection: ["sasUrl", "clientSecret"],
   AzureStorageConnection: ["clientSecret"],
   SshProxyConfig: ["privateKey", "privateKeyPass"],
   AttachedDatabase: [],
   ConnectionProxy: [],
   ConnectionAttributes: [],
};

/** Same split, for the objects DucklakeConnection declares inline. */
const KNOWN_SECRET_INLINE_FIELDS: Readonly<Record<string, readonly string[]>> =
   {
      "DucklakeConnection.storage": [],
      "DucklakeConnection.catalog": [],
   };

/**
 * Property names a schema declares, read out of api-doc.yaml as text. Same
 * approach as theme_key_parity.spec.ts: the contract is the shared artifact and
 * there is no YAML parser in this package's dependencies.
 */
function contractProperties(apiDoc: string, schemaName: string): string[] {
   const start = apiDoc.indexOf(`\n    ${schemaName}:\n`);
   if (start === -1) throw new Error(`schema ${schemaName} not found`);
   const rest = apiDoc.slice(start + 1);
   // Schema names carry digits (S3Connection, GCSConnection); a name-only
   // pattern here silently ran one schema block into the next.
   const nextSchema = rest.search(/\n {4}[A-Za-z][A-Za-z0-9]*:\n/);
   const block = nextSchema === -1 ? rest : rest.slice(0, nextSchema);
   const propsAt = block.indexOf("\n      properties:\n");
   if (propsAt === -1) return [];
   const propsBlock = block.slice(propsAt + 1);
   return [...propsBlock.matchAll(/\n {8}([A-Za-z][A-Za-z0-9_]*):/g)].map(
      (match) => match[1],
   );
}

/**
 * Property names of an object a schema declares INLINE rather than by $ref.
 * Their keys sit at 12 spaces, not 8, which is why the schema-level extractor
 * above cannot see them and a credential added there once passed unnoticed.
 */
function inlineProperties(
   apiDoc: string,
   schemaName: string,
   fieldName: string,
): string[] {
   const start = apiDoc.indexOf(`\n    ${schemaName}:\n`);
   if (start === -1) throw new Error(`schema ${schemaName} not found`);
   const rest = apiDoc.slice(start + 1);
   const nextSchema = rest.search(/\n {4}[A-Za-z][A-Za-z0-9]*:\n/);
   const block = nextSchema === -1 ? rest : rest.slice(0, nextSchema);
   const fieldAt = block.indexOf(`\n        ${fieldName}:\n`);
   if (fieldAt === -1) throw new Error(`${schemaName}.${fieldName} not found`);
   const afterField = block.slice(fieldAt + 1);
   const nextField = afterField.search(/\n {8}[A-Za-z][A-Za-z0-9]*:/);
   const fieldBlock =
      nextField === -1 ? afterField : afterField.slice(0, nextField);
   const propsAt = fieldBlock.indexOf("\n          properties:\n");
   if (propsAt === -1) return [];
   return [
      ...fieldBlock
         .slice(propsAt + 1)
         .matchAll(/\n {12}([A-Za-z][A-Za-z0-9_]*):/g),
   ].map((match) => match[1]);
}

function readApiDoc(): string {
   // Line endings normalised because every extractor below anchors on "\n".
   // A CRLF checkout, which is what Windows CI gets, otherwise leaves each
   // anchor unmatched and fails all twenty-odd parity cases at once while the
   // contract is perfectly fine. These extractors are about the contract's
   // CONTENT, so the newline convention is noise to them.
   return readFileSync(
      resolve(import.meta.dir, "../../../../../api-doc.yaml"),
      {
         encoding: "utf8",
      },
   ).replace(/\r\n/g, "\n");
}

/** Every string anywhere in a JSON-serializable value. */
function allStrings(value: unknown, found: string[] = []): string[] {
   if (typeof value === "string") found.push(value);
   else if (Array.isArray(value)) value.forEach((v) => allStrings(v, found));
   else if (value && typeof value === "object") {
      Object.values(value).forEach((v) => allStrings(v, found));
   }
   return found;
}

describe("connection public view: contract parity", () => {
   const apiDoc = readApiDoc();

   for (const schemaName of Object.keys(PUBLIC_FIELDS_BY_SCHEMA)) {
      it(`classifies every ${schemaName} property as public or secret`, () => {
         const declared = contractProperties(apiDoc, schemaName);
         expect(declared.length).toBeGreaterThan(0);
         const classified = new Set([
            ...PUBLIC_FIELDS_BY_SCHEMA[schemaName],
            ...KNOWN_SECRET_FIELDS[schemaName],
            ...(COMPUTED_FIELDS[schemaName] ?? []),
         ]);
         const unclassified = declared.filter((p) => !classified.has(p));
         expect(unclassified).toEqual([]);
      });

      it(`does not allowlist a known ${schemaName} credential`, () => {
         const publicFields = new Set(PUBLIC_FIELDS_BY_SCHEMA[schemaName]);
         const leaked = KNOWN_SECRET_FIELDS[schemaName].filter((f) =>
            publicFields.has(f),
         );
         expect(leaked).toEqual([]);
      });
   }

   for (const path of Object.keys(PUBLIC_FIELDS_BY_INLINE_PATH)) {
      it(`classifies every ${path} property as public or secret`, () => {
         const [schemaName, fieldName] = path.split(".");
         const declared = inlineProperties(apiDoc, schemaName, fieldName);
         expect(declared.length).toBeGreaterThan(0);
         const classified = new Set([
            ...PUBLIC_FIELDS_BY_INLINE_PATH[path],
            ...KNOWN_SECRET_INLINE_FIELDS[path],
         ]);
         expect(declared.filter((p) => !classified.has(p))).toEqual([]);
      });
   }

   it("registers every schema reachable from Connection", () => {
      // The parity checks above iterate a hand-maintained map, so on their own
      // they prove nothing about a schema nobody added to it: the next
      // connection type could ship an allowlist that publishes its password and
      // the suite would stay green. This walks the contract instead, so the
      // guarantee is "everything reachable is classified" rather than
      // "everything listed is classified".
      const blockOf = (name: string): string => {
         const start = apiDoc.indexOf(`\n    ${name}:\n`);
         if (start === -1) throw new Error(`schema ${name} not found`);
         const rest = apiDoc.slice(start + 1);
         const next = rest.search(/\n {4}[A-Za-z][A-Za-z0-9]*:\n/);
         return next === -1 ? rest : rest.slice(0, next);
      };

      const seen = new Set<string>();
      const queue = ["Connection"];
      while (queue.length > 0) {
         const name = queue.shift() as string;
         if (seen.has(name)) continue;
         seen.add(name);
         for (const match of blockOf(name).matchAll(
            /\$ref: "#\/components\/schemas\/([A-Za-z][A-Za-z0-9]*)"/g,
         )) {
            queue.push(match[1]);
         }
      }

      expect(seen.has("PostgresConnection")).toBe(true);
      expect(seen.size).toBeGreaterThan(10);

      // QueryMetadata is a free-form string bag the contract documents as
      // non-secret and round-trips verbatim, so it is mapped to "any" rather
      // than field-by-field and has no allowlist to hold against the contract.
      const notAConnectionConfig = new Set(["QueryMetadata"]);
      const unregistered = [...seen].filter(
         (name) =>
            !Object.hasOwn(PUBLIC_FIELDS_BY_SCHEMA, name) &&
            !notAConnectionConfig.has(name),
      );
      expect(unregistered).toEqual([]);
   });

   it("has a shape for every connection type in the contract enum", () => {
      // A new connection type has to be given a shape, or its whole config
      // (credentials included) would be dropped silently rather than served.
      const connectionBlock = apiDoc.slice(apiDoc.indexOf("\n    Connection:"));
      const enumStart = connectionBlock.indexOf("enum:");
      const enumBlock = connectionBlock.slice(
         enumStart,
         connectionBlock.indexOf("]", enumStart),
      );
      const types = [...enumBlock.matchAll(/\n\s+([a-z]+),?/g)].map(
         (m) => m[1],
      );
      expect(types).toContain("postgres");
      expect(types.length).toBeGreaterThanOrEqual(10);

      const publicTop = new Set(PUBLIC_FIELDS_BY_SCHEMA.Connection);
      for (const type of types) {
         const field =
            type === "motherduck"
               ? "motherduckConnection"
               : `${type}Connection`;
         expect(publicTop.has(field)).toBe(true);
      }
   });
});

describe("toPublicConnection", () => {
   it("returns a managed DuckLake connection's managed and readOnly flags", () => {
      const view = toPublicConnection({
         name: "sales",
         type: "ducklake",
         managed: true,
         ducklakeConnection: {
            readOnly: true,
            storage: { bucketUrl: "gs://b/ds_x" },
            catalog: {
               postgresConnection: {
                  host: "catalog.internal",
                  databaseName: "ducklake",
                  userName: "ds_x_r",
                  password: SENTINEL,
               },
               metadataSchema: "ds_x",
            },
         },
      } as ApiConnection);

      expect(view.managed).toBe(true);
      expect(view.ducklakeConnection?.readOnly).toBe(true);
      expect(JSON.stringify(view)).not.toContain(SENTINEL);
   });

   it("keeps the public fields of a postgres connection", () => {
      const view = toPublicConnection({
         name: "pg",
         type: "postgres",
         resource: "/api/v0/connections/pg",
         postgresConnection: {
            host: "db.internal",
            port: 5432,
            databaseName: "analytics",
            userName: "readonly",
            password: SENTINEL,
         },
      } as ApiConnection);

      expect(view).toEqual({
         name: "pg",
         type: "postgres",
         resource: "/api/v0/connections/pg",
         postgresConnection: {
            host: "db.internal",
            port: 5432,
            databaseName: "analytics",
            userName: "readonly",
         },
         withheldFields: ["postgresConnection.password"],
      } as ApiConnection);
   });

   it("keeps a bigquery connection's dbmeta switch", () => {
      const view = toPublicConnection({
         name: "bq",
         type: "bigquery",
         bigqueryConnection: {
            defaultProjectId: "data-project",
            serviceAccountKeyJson: SENTINEL,
            dbmeta: true,
         },
      } as ApiConnection);
      expect(view.bigqueryConnection).toEqual({
         defaultProjectId: "data-project",
         dbmeta: true,
      });
   });

   it("omits the credential rather than masking it", () => {
      // A masked placeholder would be echoed back by any caller that
      // round-trips what it reads, and stored as the real credential.
      const view = toPublicConnection({
         name: "pg",
         type: "postgres",
         postgresConnection: { host: "h", password: SENTINEL },
      } as ApiConnection);
      const pg = (view as { postgresConnection: Record<string, unknown> })
         .postgresConnection;
      expect("password" in pg).toBe(false);
   });

   it("drops a field nobody has allowlisted", () => {
      // The fail-safe property: a credential field added to a future connection
      // type is invisible until someone deliberately publishes it.
      const view = toPublicConnection({
         name: "pg",
         type: "postgres",
         postgresConnection: { host: "h", futureSecret: SENTINEL },
         futureTopLevelSecret: SENTINEL,
      } as unknown as ApiConnection);
      expect(allStrings(view)).not.toContain(SENTINEL);
   });

   it("drops a declared-scalar field that arrives as an object", () => {
      const view = toPublicConnection({
         name: "pg",
         type: "postgres",
         postgresConnection: { host: { nested: SENTINEL } },
      } as unknown as ApiConnection);
      expect(allStrings(view)).not.toContain(SENTINEL);
   });

   it("passes through the query metadata bags the contract calls non-secret", () => {
      const view = toPublicConnection({
         name: "pg",
         type: "postgres",
         queryMetadata: { team: "growth" },
         queryMetadataEnforced: { tenant: "acme" },
      } as unknown as ApiConnection);
      expect(view.queryMetadata).toEqual({ team: "growth" });
      expect(view.queryMetadataEnforced).toEqual({ tenant: "acme" });
   });

   it("keeps a bastion's public host key and drops its private key", () => {
      const view = toPublicConnection({
         name: "pg",
         type: "postgres",
         proxy: {
            type: "ssh",
            ssh: {
               host: "bastion",
               port: 22,
               username: "tunnel",
               hostKey: "ssh-ed25519 AAAA-public",
               privateKey: SENTINEL,
               privateKeyPass: SENTINEL,
            },
         },
      } as unknown as ApiConnection);
      const ssh = (
         view as unknown as { proxy: { ssh: Record<string, unknown> } }
      ).proxy.ssh;
      expect(ssh.hostKey).toBe("ssh-ed25519 AAAA-public");
      expect(allStrings(view)).not.toContain(SENTINEL);
   });

   it("strips credentials nested in duckdb attached databases", () => {
      const view = toPublicConnection({
         name: "dd",
         type: "duckdb",
         duckdbConnection: {
            attachedDatabases: [
               {
                  name: "warehouse",
                  type: "snowflake",
                  snowflakeConnection: {
                     account: "acct",
                     privateKey: SENTINEL,
                     password: SENTINEL,
                  },
               },
               {
                  name: "lake",
                  type: "s3",
                  s3Connection: {
                     region: "us-east-1",
                     accessKeyId: "AKIAPUBLIC",
                     secretAccessKey: SENTINEL,
                     sessionToken: SENTINEL,
                  },
               },
            ],
         },
      } as unknown as ApiConnection);

      expect(allStrings(view)).not.toContain(SENTINEL);
      const dbs = (
         view as unknown as {
            duckdbConnection: { attachedDatabases: Record<string, unknown>[] };
         }
      ).duckdbConnection.attachedDatabases;
      expect(dbs.length).toBe(2);
      expect(dbs[0].name).toBe("warehouse");
      expect((dbs[1].s3Connection as Record<string, unknown>).accessKeyId).toBe(
         "AKIAPUBLIC",
      );
   });

   it("strips the ducklake catalog password and keeps the bucket url", () => {
      const view = toPublicConnection({
         name: "lake",
         type: "ducklake",
         ducklakeConnection: {
            storage: {
               bucketUrl: "s3://bucket/prefix",
               s3Connection: { region: "eu-west-1", secretAccessKey: SENTINEL },
            },
            catalog: {
               metadataSchema: "ducklake_meta",
               postgresConnection: { host: "catalog.db", password: SENTINEL },
            },
         },
      } as unknown as ApiConnection);

      expect(allStrings(view)).not.toContain(SENTINEL);
      const dl = (
         view as unknown as {
            ducklakeConnection: {
               storage: Record<string, unknown>;
               catalog: Record<string, unknown>;
            };
         }
      ).ducklakeConnection;
      expect(dl.storage.bucketUrl).toBe("s3://bucket/prefix");
      expect(dl.catalog.metadataSchema).toBe("ducklake_meta");
   });

   it("keeps the ducklake readableSchemas list, which a scalar slot would drop", () => {
      const view = toPublicConnection({
         name: "lake",
         type: "ducklake",
         ducklakeConnection: {
            catalog: { postgresConnection: { host: "catalog.db" } },
            readableSchemas: ["extra_a", "extra_b"],
         },
      } as unknown as ApiConnection);

      expect(view.ducklakeConnection?.readableSchemas).toEqual([
         "extra_a",
         "extra_b",
      ]);
   });

   it("returns no credential for a connection of every contract type", () => {
      // One fixture per type, every credential field that type declares set to
      // the sentinel, so a shape that forgets one fails here.
      const fixtures: ApiConnection[] = [
         {
            name: "a",
            type: "postgres",
            postgresConnection: {
               password: SENTINEL,
               connectionString: SENTINEL,
            },
         },
         {
            name: "b",
            type: "bigquery",
            bigqueryConnection: { serviceAccountKeyJson: SENTINEL },
         },
         {
            name: "c",
            type: "snowflake",
            snowflakeConnection: {
               password: SENTINEL,
               privateKey: SENTINEL,
               privateKeyPass: SENTINEL,
            },
         },
         {
            name: "d",
            type: "trino",
            trinoConnection: { password: SENTINEL, peakaKey: SENTINEL },
         },
         {
            name: "e",
            type: "databricks",
            databricksConnection: {
               token: SENTINEL,
               oauthClientSecret: SENTINEL,
            },
         },
         {
            name: "f",
            type: "mysql",
            mysqlConnection: { password: SENTINEL },
         },
         {
            name: "g",
            type: "motherduck",
            motherduckConnection: { accessToken: SENTINEL },
         },
         {
            name: "h",
            type: "publisher",
            publisherConnection: { accessToken: SENTINEL },
         },
      ] as unknown as ApiConnection[];

      for (const fixture of fixtures) {
         expect(allStrings(toPublicConnection(fixture))).not.toContain(
            SENTINEL,
         );
      }
   });

   it("maps a list and tolerates a missing one", () => {
      expect(toPublicConnections(undefined)).toEqual([]);
      expect(
         toPublicConnections([
            {
               name: "pg",
               type: "postgres",
               postgresConnection: { password: SENTINEL },
            },
         ] as unknown as ApiConnection[]),
      ).toEqual([
         {
            name: "pg",
            type: "postgres",
            postgresConnection: {},
            withheldFields: ["postgresConnection.password"],
         },
      ]);
   });
});

describe("withheldFields", () => {
   it("names the withheld credential without returning it", () => {
      const view = toPublicConnection({
         name: "pg",
         type: "postgres",
         postgresConnection: {
            host: "db.internal",
            password: SENTINEL,
            connectionString: SENTINEL,
         },
      } as ApiConnection);

      expect(view.withheldFields).toEqual([
         "postgresConnection.connectionString",
         "postgresConnection.password",
      ]);
      // Names only. This is the whole point: it must not become a second way
      // to read the value it describes.
      expect(allStrings(view)).not.toContain(SENTINEL);
   });

   it("withholds a SQL Server service principal's client secret and keeps its identity fields", () => {
      const view = toPublicConnection({
         name: "fabric",
         type: "sqlserver",
         sqlserverConnection: {
            server: "ws.datawarehouse.fabric.microsoft.com",
            database: "lake",
            authentication: "azure-service-principal",
            tenantId: "tenant-1",
            clientId: "client-1",
            clientSecret: SENTINEL,
         },
      } as ApiConnection);

      expect(view.withheldFields).toEqual(["sqlserverConnection.clientSecret"]);
      expect(allStrings(view)).not.toContain(SENTINEL);
      expect(view.sqlserverConnection).toEqual({
         server: "ws.datawarehouse.fabric.microsoft.com",
         database: "lake",
         authentication: "azure-service-principal",
         tenantId: "tenant-1",
         clientId: "client-1",
      });
   });

   it("is absent when the connection holds no credential", () => {
      const view = toPublicConnection({
         name: "pg",
         type: "postgres",
         postgresConnection: { host: "db.internal", port: 5432 },
      } as ApiConnection);
      expect(view.withheldFields).toBeUndefined();
   });

   it("distinguishes a set credential from an absent one", () => {
      // The distinction the connection editor needs: an empty box means "keep
      // what is stored" only when something is stored.
      const withCred = toPublicConnection({
         name: "a",
         type: "postgres",
         postgresConnection: { connectionString: SENTINEL },
      } as ApiConnection);
      const withoutCred = toPublicConnection({
         name: "b",
         type: "postgres",
         postgresConnection: { host: "h" },
      } as ApiConnection);
      expect(withCred.withheldFields).toContain(
         "postgresConnection.connectionString",
      );
      expect(withoutCred.withheldFields ?? []).not.toContain(
         "postgresConnection.connectionString",
      );
   });

   it("labels an attached database's credential by name, not index", () => {
      const view = toPublicConnection({
         name: "dd",
         type: "duckdb",
         duckdbConnection: {
            attachedDatabases: [
               {
                  name: "lake",
                  type: "s3",
                  s3Connection: { secretAccessKey: SENTINEL },
               },
            ],
         },
      } as unknown as ApiConnection);
      expect(view.withheldFields).toEqual([
         "duckdbConnection.attachedDatabases.lake.s3Connection.secretAccessKey",
      ]);
   });

   it("does not report an empty stored credential as withheld", () => {
      const view = toPublicConnection({
         name: "pg",
         type: "postgres",
         postgresConnection: { host: "h", password: "" },
      } as ApiConnection);
      expect(view.withheldFields ?? []).not.toContain(
         "postgresConnection.password",
      );
   });

   it("ignores a withheldFields a client sent, and never stores one", () => {
      const view = toPublicConnection({
         name: "pg",
         type: "postgres",
         withheldFields: ["postgresConnection.somethingInvented"],
         postgresConnection: { host: "h" },
      } as unknown as ApiConnection);
      expect(view.withheldFields).toBeUndefined();

      const merged = mergeConnectionUpdate(
         {
            name: "pg",
            type: "postgres",
            postgresConnection: { host: "h", password: "stored" },
         } as ApiConnection,
         {
            withheldFields: ["anything"],
            postgresConnection: { host: "h2" },
         } as unknown as Partial<ApiConnection>,
      );
      expect("withheldFields" in (merged as object)).toBe(false);
      expect(
         (merged.postgresConnection as Record<string, unknown>).password,
      ).toBe("stored");
   });
});

describe("configEtag", () => {
   const tagged = {
      name: "pg",
      type: "postgres",
      configEtag: "sha256:abc",
      postgresConnection: { host: "db.internal", password: SENTINEL },
   } as ApiConnection;

   it("is returned rather than withheld", () => {
      // The whole point of the field is that a writer can compare the tag a
      // server reports against the one it would send now. A view that dropped
      // it would report every server as diverged forever, so this has to fail
      // if someone ever reclassifies it as a credential.
      const view = toPublicConnection(tagged);
      expect(view.configEtag).toBe("sha256:abc");
      expect(view.withheldFields ?? []).not.toContain("configEtag");
   });

   it("still withholds the credentials beside it", () => {
      const view = toPublicConnection(tagged);
      expect(allStrings(view)).not.toContain(SENTINEL);
      expect(view.withheldFields).toEqual(["postgresConnection.password"]);
   });

   it("is absent from the view when the connection carries none", () => {
      const view = toPublicConnection({
         name: "pg",
         type: "postgres",
         postgresConnection: { host: "db.internal" },
      } as ApiConnection);
      expect("configEtag" in view).toBe(false);
   });

   it("is replaced by an update that carries one", () => {
      const merged = mergeConnectionUpdate(tagged, {
         configEtag: "sha256:def",
         postgresConnection: { host: "db.new" },
      } as Partial<ApiConnection>);
      expect(merged.configEtag).toBe("sha256:def");
   });

   it("is cleared by an update that does not mention it", () => {
      // The tag describes the configuration the writer that set it sent. This
      // update replaces that configuration and supplies no tag, so the old one
      // no longer describes anything stored here.
      const merged = mergeConnectionUpdate(tagged, {
         postgresConnection: { host: "db.new" },
      } as Partial<ApiConnection>);
      expect(merged.configEtag).toBeUndefined();
      expect(merged.postgresConnection?.host).toBe("db.new");
   });

   it("keeps a writer that stops sending tags convergent", () => {
      // The loop this prevents: a writer downgraded to a version that does not
      // know the field pushes its own untagged config and then compares. If the
      // stale tag survived, every comparison would differ from a config the
      // writer itself just sent, and it would re-push on every poll forever.
      const untaggedPush = { ...tagged } as Record<string, unknown>;
      delete untaggedPush["configEtag"];

      const afterPush = mergeConnectionUpdate(
         tagged,
         untaggedPush as Partial<ApiConnection>,
      );
      expect(afterPush.configEtag).toBeUndefined();

      // Second poll: what the writer would send still carries no tag, and what
      // is stored now carries none either, so they agree and it stops pushing.
      const afterSecond = mergeConnectionUpdate(
         afterPush,
         untaggedPush as Partial<ApiConnection>,
      );
      expect(afterSecond.configEtag).toBeUndefined();
   });

   it("is left alone by a null patch, which writes nothing", () => {
      expect(
         mergeConnectionUpdate(
            tagged,
            null as unknown as Partial<ApiConnection>,
         ).configEtag,
      ).toBe("sha256:abc");
   });

   it("is stored verbatim rather than interpreted", () => {
      // Opaque means opaque: the server does not parse, normalize or validate
      // the value, so a tag in a shape no hash produces round-trips unchanged.
      const opaque = "  not/a*hash  ";
      const view = toPublicConnection({
         name: "pg",
         type: "postgres",
         configEtag: opaque,
      } as ApiConnection);
      expect(view.configEtag).toBe(opaque);
   });
});

describe("targetTag", () => {
   const tagged = {
      name: "pg",
      type: "postgres",
      targetTag: "db-a",
      postgresConnection: {
         host: "db.internal",
         databaseName: "orders",
         password: SENTINEL,
      },
   } as ApiConnection;

   it("is returned rather than withheld", () => {
      const view = toPublicConnection(tagged);
      expect(view.targetTag).toBe("db-a");
      expect(view.withheldFields).toEqual(["postgresConnection.password"]);
   });

   it("is kept by an update that leaves it out, replaced by one that sends it", () => {
      const update = (patch: Partial<ApiConnection>) =>
         mergeConnectionUpdate(tagged, patch).targetTag;
      expect(update({ sessionLimit: 2 })).toBe("db-a");
      expect(update({ targetTag: "db-b" })).toBe("db-b");
      expect(update({ targetTag: "" })).toBe("");
   });
});

describe("configEtag survives storage", () => {
   /**
    * The two tests above cover the projection and the merge, which are pure. The claim the docs
    * actually make -- Publisher stores the tag with the connection and returns it on reads -- rests
    * on the step between them: a write goes through assembleEnvironmentConnections, whose
    * apiConnections are what a later read projects.
    *
    * That step preserves the tag only because it clones with a spread. Nothing else asserts it, so
    * hardening that clone into a field-by-field rebuild -- exactly the allowlist reasoning that
    * produced PUBLIC_CONNECTION in the file beside this one -- would kill the feature with every
    * other test in this file still green. This is the one that would go red.
    */
   it("is carried through assembleEnvironmentConnections onto the read", () => {
      const written = {
         name: "warehouse",
         type: "postgres",
         configEtag: "sha256:abc",
         postgresConnection: { host: "db.internal", password: SENTINEL },
      } as ApiConnection;

      const stored = assembleEnvironmentConnections([written]).apiConnections;
      expect(stored).toHaveLength(1);
      expect(stored[0].configEtag).toBe("sha256:abc");

      const read = toPublicConnection(stored[0]);
      expect(read.configEtag).toBe("sha256:abc");
      expect(allStrings(read)).not.toContain(SENTINEL);
   });

   it("does not leak into the Malloy connection pojo", () => {
      // The pojo is what the engine connects with; the tag is orchestration metadata and has no
      // business there. It is assembled field by field, so this holds today -- pinned because the
      // tag reaching it would put a credential-derived value somewhere nobody audits for one.
      const assembled = assembleEnvironmentConnections([
         {
            name: "warehouse",
            type: "postgres",
            configEtag: "sha256:abc",
            postgresConnection: { host: "db.internal", password: SENTINEL },
         } as ApiConnection,
      ]);
      expect(JSON.stringify(assembled.pojo)).not.toContain("sha256:abc");
   });
});

describe("mergeConnectionUpdate over a secret the store could not decrypt", () => {
   const unreadable = {
      name: "w",
      type: "postgres",
      postgresConnection: {
         host: "h",
         userName: "u",
         password: UNREADABLE_SECRET,
      },
   } as ApiConnection;

   it("carries the mark, which the store refuses to write, for an update that sends no secret", () => {
      for (const patch of [
         {},
         { postgresConnection: { host: "h2" } },
         toPublicConnection(unreadable),
      ]) {
         expect(
            mergeConnectionUpdate(unreadable, patch).postgresConnection,
         ).toHaveProperty("password", UNREADABLE_SECRET);
      }
   });

   it("takes the secret an update sends in its place", () => {
      const merged = mergeConnectionUpdate(unreadable, {
         postgresConnection: { password: "new-pw" },
      });
      expect(merged.postgresConnection).toEqual({ password: "new-pw" });
   });

   it("says which secret is set, and shows nothing of it", () => {
      const view = toPublicConnection(unreadable);
      expect(view.withheldFields).toEqual(["postgresConnection.password"]);
      expect(JSON.stringify(view)).not.toContain("$pubsec$");
   });
});

describe("mergeConnectionUpdate", () => {
   const stored = {
      name: "pg",
      type: "postgres",
      postgresConnection: {
         host: "db.internal",
         port: 5432,
         userName: "readonly",
         password: "stored-secret",
      },
   } as ApiConnection;

   it("lets a malformed scalar patch win rather than resurrecting the stored object", () => {
      // Not a shape any client should send, but the rule stated above is that a
      // value the patch supplies wins. Returning the stored object instead made
      // that false and silently dropped what the patch did send.
      const merged = mergeConnectionUpdate(stored, {
         postgresConnection: "oops",
      } as unknown as Partial<ApiConnection>);
      expect(merged.postgresConnection).toBe(
         "oops" as unknown as ApiConnection["postgresConnection"],
      );
   });

   it("tolerates an absent stored config", () => {
      // The spread this replaced accepted null, and a stored config can be
      // absent, so losing that tolerance would crash the update path.
      expect(
         mergeConnectionUpdate(
            null as unknown as ApiConnection,
            {
               postgresConnection: { host: "h" },
            } as Partial<ApiConnection>,
         ),
      ).toEqual({ postgresConnection: { host: "h" } } as ApiConnection);
      expect(
         mergeConnectionUpdate(
            stored,
            null as unknown as Partial<ApiConnection>,
         ),
      ).toEqual(stored);
   });

   it("keeps the stored credential when the update omits it", () => {
      // The response never showed the password, so its absence here cannot mean
      // "clear it". Without this the edit would destroy the credential.
      const merged = mergeConnectionUpdate(stored, {
         postgresConnection: { host: "db.new", port: 5432 },
      } as Partial<ApiConnection>);
      expect(merged.postgresConnection).toEqual({
         host: "db.new",
         port: 5432,
         password: "stored-secret",
      });
   });

   it("takes a credential the update supplies", () => {
      const merged = mergeConnectionUpdate(stored, {
         postgresConnection: { host: "db.internal", password: "rotated" },
      } as Partial<ApiConnection>);
      expect(
         (merged.postgresConnection as Record<string, unknown>).password,
      ).toBe("rotated");
   });

   it("lets an explicit empty value clear a credential", () => {
      const merged = mergeConnectionUpdate(stored, {
         postgresConnection: { host: "db.internal", password: "" },
      } as Partial<ApiConnection>);
      expect(
         (merged.postgresConnection as Record<string, unknown>).password,
      ).toBe("");
   });

   it("keeps stored top-level fields the update does not mention", () => {
      const merged = mergeConnectionUpdate(
         stored,
         {} as Partial<ApiConnection>,
      );
      expect(merged.postgresConnection).toEqual({
         host: "db.internal",
         port: 5432,
         userName: "readonly",
         password: "stored-secret",
      });
   });

   it("does not resurrect a connection string when the patch re-points the host", () => {
      // The worst shape this can take: buildPostgresConnectionString returns
      // connectionString when set, so a resurrected one would keep the
      // connection talking to the OLD database while reporting success, and the
      // caller cannot clear a field it cannot read.
      const storedWithUri = {
         name: "pg",
         type: "postgres",
         postgresConnection: {
            connectionString: "postgresql://old:pw@oldhost/olddb",
         },
      } as ApiConnection;

      const merged = mergeConnectionUpdate(storedWithUri, {
         postgresConnection: {
            host: "newhost",
            port: 5432,
            databaseName: "newdb",
            userName: "u",
            password: "newpw",
         },
      } as Partial<ApiConnection>);

      expect(merged.postgresConnection).toEqual({
         host: "newhost",
         port: 5432,
         databaseName: "newdb",
         userName: "u",
         password: "newpw",
      });
   });

   it("does not resurrect a private key when the patch switches to a password", () => {
      // A Snowflake connection uses key-pair auth on presence, so a stale
      // key would beat the new password and make rotating off a revoked key
      // impossible through the API.
      const storedKeyPair = {
         name: "sf",
         type: "snowflake",
         snowflakeConnection: {
            account: "a",
            username: "u",
            warehouse: "w",
            privateKey: "OLD-KEY",
            privateKeyPass: "OLD-PASS",
         },
      } as ApiConnection;

      const merged = mergeConnectionUpdate(storedKeyPair, {
         snowflakeConnection: {
            account: "a",
            username: "u",
            warehouse: "w",
            password: "newpw",
         },
      } as Partial<ApiConnection>);

      const sf = merged.snowflakeConnection as Record<string, unknown>;
      expect(sf.password).toBe("newpw");
      expect(sf.privateKey).toBeUndefined();
      expect(sf.privateKeyPass).toBeUndefined();
   });

   it.each([
      {
         from: "a SQL login",
         stored: { user: "u", password: "OLD-PASS" },
         patch: {
            authentication: "azure-service-principal",
            tenantId: "t",
            clientId: "c",
            clientSecret: "new-secret",
         },
         dropped: "password",
         kept: ["clientSecret", "new-secret"],
      },
      {
         from: "a service principal",
         stored: {
            authentication: "azure-service-principal",
            tenantId: "t",
            clientId: "c",
            clientSecret: "OLD-SECRET",
         },
         patch: { authentication: "sql", user: "u", password: "new-pass" },
         dropped: "clientSecret",
         kept: ["password", "new-pass"],
      },
   ])(
      "drops the stored SQL Server secret when switching from $from",
      ({ stored, patch, dropped, kept }) => {
         const merged = mergeConnectionUpdate(
            {
               name: "ms",
               type: "sqlserver",
               sqlserverConnection: { server: "h", ...stored },
            } as ApiConnection,
            {
               sqlserverConnection: { server: "h", ...patch },
            } as Partial<ApiConnection>,
         );
         const ms = merged.sqlserverConnection as Record<string, unknown>;
         expect(ms[kept[0]]).toBe(kept[1]);
         expect(ms[dropped]).toBeUndefined();
      },
   );

   it("keeps the stored SQL Server client secret on an edit that leaves it blank", () => {
      const merged = mergeConnectionUpdate(
         {
            name: "ms",
            type: "sqlserver",
            sqlserverConnection: {
               server: "h",
               authentication: "azure-service-principal",
               tenantId: "t",
               clientId: "c",
               clientSecret: "SECRET",
            },
         } as ApiConnection,
         {
            sqlserverConnection: {
               server: "h2",
               authentication: "azure-service-principal",
               tenantId: "t",
               clientId: "c",
            },
         } as Partial<ApiConnection>,
      );
      expect(
         (merged.sqlserverConnection as Record<string, unknown>).clientSecret,
      ).toBe("SECRET");
   });

   describe("a SQL Server service principal edited without its authentication", () => {
      const stored = {
         name: "fabric",
         type: "sqlserver",
         sqlserverConnection: {
            server: "ws.datawarehouse.fabric.microsoft.com",
            port: 1433,
            database: "lake",
            authentication: "azure-service-principal",
            tenantId: "t",
            clientId: "c",
            clientSecret: "SECRET",
            encrypt: true,
         },
      } as ApiConnection;

      it("refuses the Console-shaped update, which would make it a SQL login", () => {
         // What EditConnectionDialog sent: name, type and only the fields its
         // form renders, with `user` typed in because the form requires it and
         // no authentication, tenantId or clientId.
         const consoleUpdate = {
            name: "fabric",
            type: "sqlserver",
            sqlserverConnection: {
               server: "ws.datawarehouse.fabric.microsoft.com",
               port: 1433,
               database: "lake",
               user: "someone",
               encrypt: true,
            },
         } as Partial<ApiConnection>;
         expect(() => mergeConnectionUpdate(stored, consoleUpdate)).toThrow(
            BadRequestError,
         );
         expect(() => mergeConnectionUpdate(stored, consoleUpdate)).toThrow(
            /service principal.*authentication "sql" with user and password/s,
         );
      });

      it("accepts an update that names either method", () => {
         const keep = mergeConnectionUpdate(stored, {
            sqlserverConnection: {
               server: "h2",
               authentication: "azure-service-principal",
               tenantId: "t",
               clientId: "c",
            },
         } as Partial<ApiConnection>);
         expect(keep.sqlserverConnection?.authentication).toBe(
            "azure-service-principal",
         );
         const toSql = mergeConnectionUpdate(stored, {
            sqlserverConnection: {
               server: "h2",
               authentication: "sql",
               user: "u",
               password: "pw",
            },
         } as Partial<ApiConnection>);
         expect(toSql.sqlserverConnection?.authentication).toBe("sql");
         expect(
            (toSql.sqlserverConnection as Record<string, unknown>).clientSecret,
         ).toBeUndefined();
      });

      it("accepts an update that leaves sqlserverConnection out, or round-trips a read", () => {
         expect(
            mergeConnectionUpdate(stored, { name: "fabric" })
               .sqlserverConnection?.authentication,
         ).toBe("azure-service-principal");
         const roundTrip = mergeConnectionUpdate(
            stored,
            toPublicConnection(stored),
         );
         expect(
            (roundTrip.sqlserverConnection as Record<string, unknown>)
               .clientSecret,
         ).toBe("SECRET");
      });

      it("does not refuse a SQL login edited without authentication", () => {
         const merged = mergeConnectionUpdate(
            {
               name: "ms",
               type: "sqlserver",
               sqlserverConnection: { server: "h", user: "u", password: "p" },
            } as ApiConnection,
            {
               sqlserverConnection: { server: "h2", user: "u" },
            } as Partial<ApiConnection>,
         );
         expect(
            (merged.sqlserverConnection as Record<string, unknown>).password,
         ).toBe("p");
      });
   });

   it("does not resurrect an s3 secret when the patch switches storage to gcs", () => {
      // hasS3 wins over GCS by presence, so the remnant would both override the
      // new provider and fail the attach for a missing accessKeyId.
      const storedLakeS3 = {
         name: "lake",
         type: "ducklake",
         ducklakeConnection: {
            storage: {
               bucketUrl: "s3://old",
               s3Connection: { accessKeyId: "AK", secretAccessKey: "SECRET" },
            },
         },
      } as unknown as ApiConnection;

      const merged = mergeConnectionUpdate(storedLakeS3, {
         ducklakeConnection: {
            storage: {
               bucketUrl: "gs://new",
               gcsConnection: { keyId: "KID", secret: "GCSSECRET" },
            },
         },
      } as unknown as Partial<ApiConnection>);

      const storage = (
         merged as unknown as {
            ducklakeConnection: { storage: Record<string, unknown> };
         }
      ).ducklakeConnection.storage;
      expect(storage.bucketUrl).toBe("gs://new");
      expect(storage.s3Connection).toBeUndefined();
   });

   it("keeps a connection string when the patch supplies only untouched blanks", () => {
      // The regression this exclusivity rule itself introduced. A connection
      // described solely by a connection string projects to an empty
      // postgresConnection, so the editor renders every visible box blank and
      // submits empty strings for them. Reading an empty box as "the caller
      // chose the discrete form" destroyed the only credential the connection
      // had, and answered 200.
      const storedUri = {
         name: "pg",
         type: "postgres",
         postgresConnection: { connectionString: "postgresql://u:p@h/db" },
      } as ApiConnection;

      const merged = mergeConnectionUpdate(storedUri, {
         postgresConnection: {
            host: "",
            port: "",
            databaseName: "",
            userName: "",
         },
      } as unknown as Partial<ApiConnection>);

      expect(
         (merged.postgresConnection as Record<string, unknown>)
            .connectionString,
      ).toBe("postgresql://u:p@h/db");
   });

   it("does not resurrect a peaka key when the patch switches to a password", () => {
      // Trino returns early on peakaKey and never reads password, so a stale
      // key silently ignores the new credential.
      const storedPeaka = {
         name: "tr",
         type: "trino",
         trinoConnection: {
            server: "https://s",
            user: "u",
            peakaKey: "PK_OLD",
         },
      } as unknown as ApiConnection;

      const merged = mergeConnectionUpdate(storedPeaka, {
         trinoConnection: { server: "https://s", user: "u", password: "newpw" },
      } as unknown as Partial<ApiConnection>);

      const trino = merged.trinoConnection as Record<string, unknown>;
      expect(trino.password).toBe("newpw");
      expect(trino.peakaKey).toBeUndefined();
   });

   it("drops a stale oauth secret even though the client echoes the public client id", () => {
      // oauthClientId is public, so it comes back on every write. Selecting the
      // OAuth slot on it kept that slot permanently selected and the stale
      // secret alive, and the driver prefers OAuth over a PAT.
      const storedOauth = {
         name: "db",
         type: "databricks",
         databricksConnection: {
            host: "h",
            path: "/p",
            oauthClientId: "cid",
            oauthClientSecret: "SEC_OLD",
         },
      } as unknown as ApiConnection;

      const merged = mergeConnectionUpdate(storedOauth, {
         databricksConnection: {
            host: "h",
            path: "/p",
            oauthClientId: "cid",
            token: "NEW-PAT",
         },
      } as unknown as Partial<ApiConnection>);

      const db = merged.databricksConnection as Record<string, unknown>;
      expect(db.token).toBe("NEW-PAT");
      expect(db.oauthClientSecret).toBeUndefined();
   });

   it("drops a stale s3 secret when a round-tripped read adds gcs", () => {
      // The sub-objects come back on every read carrying region/accessKeyId, so
      // selecting a storage slot on their PRESENCE kept two slots selected for
      // any client that resubmits what it read, exclusionsFor bailed on the
      // ambiguity, and the stale secret survived. hasS3 then beats GCS on the
      // connect path, so the connection kept authenticating against the old
      // store while the operator believed they had moved it.
      const storedS3 = {
         name: "lake",
         type: "ducklake",
         ducklakeConnection: {
            storage: {
               bucketUrl: "s3://old",
               s3Connection: {
                  region: "us-east-1",
                  accessKeyId: "AK",
                  secretAccessKey: "S3-SECRET",
               },
            },
         },
      } as unknown as ApiConnection;

      const asRead = toPublicConnection(storedS3) as unknown as {
         ducklakeConnection: { storage: Record<string, unknown> };
      };
      const merged = mergeConnectionUpdate(storedS3, {
         ducklakeConnection: {
            storage: {
               ...asRead.ducklakeConnection.storage,
               bucketUrl: "gs://new",
               gcsConnection: { keyId: "KID", secret: "GCS-SECRET" },
            },
         },
      } as unknown as Partial<ApiConnection>);

      const storage = (
         merged as unknown as {
            ducklakeConnection: {
               storage: { s3Connection?: Record<string, unknown> };
            };
         }
      ).ducklakeConnection.storage;
      expect(storage.s3Connection?.secretAccessKey).toBeUndefined();
   });

   it("drops a stale s3 secret when the store switches and the new secret is left blank", () => {
      // The editor's documented flow: change storage type, leave the credential
      // box empty because a blank box means keep what is stored. That sends
      // gcsConnection with a keyId and NO secret, so no slot has a supplied
      // credential. Reading that as "selected nothing" reinstated the stale S3
      // secret next to a gs:// bucketUrl, and hasS3 beats hasGCS at connect
      // time, so the connection kept using the store the operator had just
      // moved off. Selecting on which sub-object was sent is what separates
      // this from a round-tripped read, which carries both.
      const storedS3 = {
         name: "lake",
         type: "ducklake",
         ducklakeConnection: {
            storage: {
               bucketUrl: "s3://old",
               s3Connection: {
                  region: "us-east-1",
                  accessKeyId: "AK",
                  secretAccessKey: "S3-SECRET",
               },
            },
         },
      } as unknown as ApiConnection;

      const merged = mergeConnectionUpdate(storedS3, {
         ducklakeConnection: {
            storage: {
               bucketUrl: "gs://new",
               gcsConnection: { keyId: "KID" },
            },
         },
      } as unknown as Partial<ApiConnection>);

      const storage = (
         merged as unknown as {
            ducklakeConnection: {
               storage: {
                  bucketUrl?: string;
                  s3Connection?: Record<string, unknown>;
                  gcsConnection?: Record<string, unknown>;
               };
            };
         }
      ).ducklakeConnection.storage;
      expect(storage.bucketUrl).toBe("gs://new");
      expect(storage.s3Connection).toBeUndefined();
      // And the slot the caller did select keeps what it holds: a blank secret
      // box must never destroy a stored GCS credential.
      expect(storage.gcsConnection?.keyId).toBe("KID");
   });

   it("keeps the selected slot's own stored secret when its box is left blank", () => {
      // The other direction of the same rule. Declaring gcsConnection selects
      // that slot, and a selected slot never drops its own fields, so the
      // stored GCS secret survives an edit that only changes the key id.
      const storedGcs = {
         name: "lake",
         type: "ducklake",
         ducklakeConnection: {
            storage: {
               bucketUrl: "gs://b",
               gcsConnection: { keyId: "OLD", secret: "GCS-SECRET" },
            },
         },
      } as unknown as ApiConnection;

      const merged = mergeConnectionUpdate(storedGcs, {
         ducklakeConnection: {
            storage: { bucketUrl: "gs://b", gcsConnection: { keyId: "NEW" } },
         },
      } as unknown as Partial<ApiConnection>);

      const gcs = (
         merged as unknown as {
            ducklakeConnection: {
               storage: { gcsConnection: Record<string, unknown> };
            };
         }
      ).ducklakeConnection.storage.gcsConnection;
      expect(gcs.keyId).toBe("NEW");
      expect(gcs.secret).toBe("GCS-SECRET");
   });

   it("does not resurrect a databricks token when the patch switches to OAuth", () => {
      const storedToken = {
         name: "db",
         type: "databricks",
         databricksConnection: {
            host: "h",
            path: "/p",
            defaultCatalog: "c",
            token: "OLD-TOKEN",
         },
      } as unknown as ApiConnection;

      const merged = mergeConnectionUpdate(storedToken, {
         databricksConnection: {
            host: "h",
            path: "/p",
            defaultCatalog: "c",
            oauthClientId: "cid",
            oauthClientSecret: "csecret",
         },
      } as unknown as Partial<ApiConnection>);

      const db = merged.databricksConnection as Record<string, unknown>;
      expect(db.oauthClientId).toBe("cid");
      expect(db.token).toBeUndefined();
   });

   it("keeps a databricks token when the patch touches neither credential", () => {
      const storedToken = {
         name: "db",
         type: "databricks",
         databricksConnection: { host: "h", path: "/p", token: "KEEP-ME" },
      } as unknown as ApiConnection;
      const merged = mergeConnectionUpdate(storedToken, {
         databricksConnection: { host: "h2", path: "/p" },
      } as unknown as Partial<ApiConnection>);
      expect(
         (merged.databricksConnection as Record<string, unknown>).token,
      ).toBe("KEEP-ME");
   });

   it("keeps an ssh proxy private key when the patch edits the bastion host", () => {
      // The exclusivity rules match by field name at every level, and host/port
      // also name the postgres detail group, so this is the case where a rule
      // could misfire and drop a credential it should keep.
      const storedProxy = {
         name: "pg",
         type: "postgres",
         postgresConnection: { host: "db", password: "PW" },
         proxy: {
            type: "ssh",
            ssh: {
               host: "bastion",
               port: 22,
               username: "u",
               privateKey: "SSH-KEY",
            },
         },
      } as unknown as ApiConnection;

      const merged = mergeConnectionUpdate(storedProxy, {
         proxy: {
            type: "ssh",
            ssh: { host: "bastion2", port: 22, username: "u" },
         },
      } as unknown as Partial<ApiConnection>);

      const ssh = (
         merged as unknown as { proxy: { ssh: Record<string, unknown> } }
      ).proxy.ssh;
      expect(ssh.host).toBe("bastion2");
      expect(ssh.privateKey).toBe("SSH-KEY");
   });

   it("keeps a mysql and a trino password when the patch edits other fields", () => {
      const storedMysql = {
         name: "my",
         type: "mysql",
         mysqlConnection: {
            host: "h",
            port: 3306,
            user: "u",
            password: "MYPW",
         },
      } as unknown as ApiConnection;
      expect(
         (
            mergeConnectionUpdate(storedMysql, {
               mysqlConnection: { host: "h2", port: 3306, user: "u" },
            } as unknown as Partial<ApiConnection>).mysqlConnection as Record<
               string,
               unknown
            >
         ).password,
      ).toBe("MYPW");

      const storedTrino = {
         name: "tr",
         type: "trino",
         trinoConnection: {
            server: "https://s",
            port: 443,
            user: "u",
            password: "TRPW",
            peakaKey: "PK",
         },
      } as unknown as ApiConnection;
      const trino = mergeConnectionUpdate(storedTrino, {
         trinoConnection: { server: "https://s2", port: 443, user: "u" },
      } as unknown as Partial<ApiConnection>).trinoConnection as Record<
         string,
         unknown
      >;
      expect(trino.password).toBe("TRPW");
      expect(trino.peakaKey).toBe("PK");
   });

   it("still keeps the credential when the patch stays on the same method", () => {
      // The exclusivity rule must not break the case the whole change exists
      // for: same method, credential omitted, credential kept.
      const merged = mergeConnectionUpdate(stored, {
         postgresConnection: {
            host: "db.internal",
            port: 5432,
            databaseName: "d",
            userName: "readonly",
         },
      } as Partial<ApiConnection>);
      expect(
         (merged.postgresConnection as Record<string, unknown>).password,
      ).toBe("stored-secret");
   });

   it("treats an explicit null as clearing the sub-object", () => {
      const merged = mergeConnectionUpdate(stored, {
         postgresConnection: null,
      } as unknown as Partial<ApiConnection>);
      expect(merged.postgresConnection).toBeNull();
   });

   it("survives a stored config carrying prototype-addressing keys", () => {
      // Reachable: a POSTed config round-trips through JSON storage, and the
      // read path walks the same table, so a throw here would 500 every
      // connection read for the environment.
      const nasty = JSON.parse(
         '{"name":"pg","type":"postgres","__proto__":{"__proto__":{"a":1}},' +
            '"postgresConnection":{"host":"h","password":"P"}}',
      ) as ApiConnection;
      expect(() => toPublicConnection(nasty)).not.toThrow();
      expect(() => mergeConnectionUpdate(nasty, {})).not.toThrow();
      expect(
         (Object.prototype as unknown as Record<string, unknown>).a,
      ).toBeUndefined();
   });

   it("matches attached databases by name, not by position", () => {
      const storedDuck = {
         name: "dd",
         type: "duckdb",
         duckdbConnection: {
            attachedDatabases: [
               {
                  name: "one",
                  type: "s3",
                  s3Connection: { secretAccessKey: "s1" },
               },
               {
                  name: "two",
                  type: "s3",
                  s3Connection: { secretAccessKey: "s2" },
               },
            ],
         },
      } as unknown as ApiConnection;

      // Reordered, and neither entry can carry the secret it never received.
      const merged = mergeConnectionUpdate(storedDuck, {
         duckdbConnection: {
            attachedDatabases: [
               { name: "two", type: "s3", s3Connection: { region: "eu" } },
               { name: "one", type: "s3", s3Connection: { region: "us" } },
            ],
         },
      } as unknown as Partial<ApiConnection>);

      const dbs = (
         merged as unknown as {
            duckdbConnection: { attachedDatabases: Record<string, unknown>[] };
         }
      ).duckdbConnection.attachedDatabases;
      expect(
         (dbs[0].s3Connection as Record<string, unknown>).secretAccessKey,
      ).toBe("s2");
      expect(
         (dbs[1].s3Connection as Record<string, unknown>).secretAccessKey,
      ).toBe("s1");
   });

   it("does not graft a credential onto an unidentifiable entry", () => {
      const storedDuck = {
         name: "dd",
         type: "duckdb",
         duckdbConnection: {
            attachedDatabases: [
               {
                  name: "one",
                  type: "s3",
                  s3Connection: { secretAccessKey: "s1" },
               },
            ],
         },
      } as unknown as ApiConnection;

      const merged = mergeConnectionUpdate(storedDuck, {
         duckdbConnection: {
            attachedDatabases: [{ type: "s3", s3Connection: { region: "us" } }],
         },
      } as unknown as Partial<ApiConnection>);

      const dbs = (
         merged as unknown as {
            duckdbConnection: { attachedDatabases: Record<string, unknown>[] };
         }
      ).duckdbConnection.attachedDatabases;
      expect(
         (dbs[0].s3Connection as Record<string, unknown>).secretAccessKey,
      ).toBeUndefined();
   });

   it("preserves a nested ducklake catalog password", () => {
      const storedLake = {
         name: "lake",
         type: "ducklake",
         ducklakeConnection: {
            storage: { bucketUrl: "s3://b/p" },
            catalog: {
               postgresConnection: { host: "c.db", password: "catalog-secret" },
            },
         },
      } as unknown as ApiConnection;

      const merged = mergeConnectionUpdate(storedLake, {
         ducklakeConnection: {
            storage: { bucketUrl: "s3://b/p2" },
            catalog: { postgresConnection: { host: "c.db" } },
         },
      } as unknown as Partial<ApiConnection>);

      const dl = (
         merged as unknown as {
            ducklakeConnection: {
               storage: Record<string, unknown>;
               catalog: { postgresConnection: Record<string, unknown> };
            };
         }
      ).ducklakeConnection;
      expect(dl.storage.bucketUrl).toBe("s3://b/p2");
      expect(dl.catalog.postgresConnection.password).toBe("catalog-secret");
   });

   it("round-trips what the API returned without losing the credential", () => {
      // The path that matters: read a connection over the API, send it back
      // with one field changed, and the credential survives.
      const asRead = toPublicConnection(stored);
      const merged = mergeConnectionUpdate(stored, {
         ...asRead,
         postgresConnection: {
            ...(asRead.postgresConnection as Record<string, unknown>),
            userName: "writer",
         },
      } as unknown as Partial<ApiConnection>);
      expect(merged.postgresConnection).toEqual({
         host: "db.internal",
         port: 5432,
         userName: "writer",
         password: "stored-secret",
      });
   });
});

describe("settingsDigest", () => {
   const connection = (
      postgresConnection: ApiConnection["postgresConnection"],
      more: Partial<ApiConnection> = {},
   ): ApiConnection => ({
      name: "pg",
      type: "postgres",
      postgresConnection,
      ...more,
   });
   const parts = { host: "db", databaseName: "a", userName: "u" };
   const text = (password: string, host = "db") => ({
      connectionString: `postgresql://u:${password}@${host}/a`,
   });
   const base = settingsDigest(connection(parts));

   it("is another for another place, login or limit", () => {
      for (const other of [
         connection({ ...parts, host: "db2" }),
         connection({ ...parts, databaseName: "b" }),
         connection({ ...parts, userName: "v" }),
         connection(parts, { queryPoolSize: 3 }),
         connection(parts, { fingerprint: "f" }),
      ]) {
         expect(settingsDigest(other)).not.toBe(base);
      }
      expect(settingsDigest(connection(text("one", "db2")))).not.toBe(
         settingsDigest(connection(text("one"))),
      );
   });

   it("has no secret and no tag in it", () => {
      expect(
         settingsDigest(
            connection(
               { ...parts, password: "secret" },
               { targetTag: "t", configEtag: "e" },
            ),
         ),
      ).toBe(base);
      expect(settingsDigest(connection(text("one")))).toBe(
         settingsDigest(connection(text("two"))),
      );
   });
});
