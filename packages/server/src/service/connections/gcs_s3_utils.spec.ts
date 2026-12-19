import { afterEach, describe, expect, it } from "bun:test";
import {
   checkS3Endpoint,
   createCloudStorageClient,
   parseS3Endpoint,
   resolveCloudStorageCredentials,
   DEFAULT_AZURE_CREDENTIAL_CHAIN,
   DEFAULT_S3_CREDENTIAL_CHAIN,
   s3ConnectionToCredentials,
   validateAzureStorageShape,
   validateS3ProviderShape,
} from "./gcs_s3_utils";
import { BadRequestError } from "../../errors";
import { installSettings } from "../../test_helpers/settings_env";

// The SDK's default chain reads the environment first, so seeding it keeps these
// tests off the network — no IMDS probe, no shared credentials file.
const CHAIN_ENV = {
   AWS_ACCESS_KEY_ID: "AKIAFROMENV",
   AWS_SECRET_ACCESS_KEY: "secretfromenv",
};

const saved: Record<string, string | undefined> = {};
const seedEnv = () => {
   for (const [key, value] of Object.entries(CHAIN_ENV)) {
      saved[key] = process.env[key];
      process.env[key] = value;
   }
};

let restoreSettings: (() => void) | undefined;

/** Make `env` the only variables the settings were loaded from. */
function installEnv(env: Record<string, string>): void {
   restoreSettings?.();
   restoreSettings = installSettings({ env }).restore;
}

afterEach(() => {
   for (const [key, value] of Object.entries(saved)) {
      if (value === undefined) delete process.env[key];
      else process.env[key] = value;
   }
   restoreSettings?.();
   restoreSettings = undefined;
});

describe("parseS3Endpoint", () => {
   it("reads a bare host as TLS", () => {
      expect(parseS3Endpoint("minio:9000")).toEqual({
         hostAndPath: "minio:9000",
         useSsl: true,
         url: "https://minio:9000",
      });
   });

   it("turns TLS off only for http://, in any case, and drops trailing slashes", () => {
      expect(parseS3Endpoint("HTTP://minio:9000/")).toEqual({
         hostAndPath: "minio:9000",
         useSsl: false,
         url: "http://minio:9000",
      });
      expect(parseS3Endpoint("https://s3.example.com/base").useSsl).toBe(true);
   });

   // What DuckDB and the SDK read differently, each refused. `https:///foo`
   // would otherwise write ENDPOINT '/foo'.
   it.each([
      ["ftp://minio", "scheme must be http:// or https://, got ftp://"],
      ["http://", "must include a host"],
      ["https:///foo", "must include a host before any path"],
      ["https://user:pw@minio", "must not contain userinfo"],
      ["minio?x=1", "query string or fragment"],
      ["minio#frag", "query string or fragment"],
      ["minio name", "must not contain whitespace"],
   ])("refuses %p", (endpoint, message) => {
      expect(() => parseS3Endpoint(endpoint)).toThrow(message);
   });

   it("handles a long run of slashes without backtracking", () => {
      expect(parseS3Endpoint(`minio${"/".repeat(100_000)}`).hostAndPath).toBe(
         "minio",
      );
      expect(() => parseS3Endpoint(`https://${"/".repeat(100_000)}`)).toThrow(
         "must include a host",
      );
   });

   it("never repeats an endpoint that carries a credential", () => {
      for (const endpoint of [
         "ftp://key:secret@minio",
         "https://key:secret@minio",
      ]) {
         try {
            parseS3Endpoint(endpoint);
            throw new Error("expected a refusal");
         } catch (error) {
            expect((error as Error).message).not.toContain("secret");
         }
      }
   });
});

describe("checkS3Endpoint", () => {
   it("refuses plain http for credential_chain, whose requests carry the host's credentials", () => {
      expect(() =>
         checkS3Endpoint("http://minio:9000", "credential_chain"),
      ).toThrow("must use https:// with provider credential_chain");
      expect(checkS3Endpoint("http://minio:9000", "config").useSsl).toBe(false);
      expect(
         checkS3Endpoint("https://minio:9000", "credential_chain").useSsl,
      ).toBe(true);
   });
});

describe("resolveCloudStorageCredentials endpoint", () => {
   // A storage destination resolves its credentials when it is configured, so
   // an unusable endpoint is refused then, not at its first build.
   it("refuses an unusable endpoint when the credentials are resolved, naming the connection", () => {
      expect(() =>
         resolveCloudStorageCredentials({
            name: "lake",
            type: "s3",
            s3Connection: {
               accessKeyId: "AKIA",
               secretAccessKey: "s",
               endpoint: "ftp://minio",
            },
         }),
      ).toThrow("got ftp:// (lake)");
   });
});

describe("createCloudStorageClient", () => {
   it("signs with the configured key pair under provider 'config'", async () => {
      const client = createCloudStorageClient(
         s3ConnectionToCredentials({
            accessKeyId: "AKIACONFIGURED",
            secretAccessKey: "configured",
            region: "us-west-2",
         }),
      );
      const resolved = await client.config.credentials();
      expect(resolved.accessKeyId).toBe("AKIACONFIGURED");
      expect(resolved.secretAccessKey).toBe("configured");
   });

   // The bug this pins: a keyless S3Connection used to be passed through as
   // accessKeyId: "", so every request was signed with an empty key and failed
   // on signature rather than on configuration.
   it("defers to the host under provider 'credential_chain'", async () => {
      seedEnv();
      const client = createCloudStorageClient(
         s3ConnectionToCredentials({
            provider: "credential_chain",
            region: "us-west-2",
         }),
      );
      const resolved = await client.config.credentials();
      expect(resolved.accessKeyId).toBe(CHAIN_ENV.AWS_ACCESS_KEY_ID);
      expect(resolved.accessKeyId).not.toBe("");
   });

   // The SDK rejects a bare host as `Invalid URL`; DuckDB's form must reach it as a URL.
   it("gives the SDK a URL for an endpoint written as a bare host", async () => {
      const client = createCloudStorageClient(
         s3ConnectionToCredentials({
            accessKeyId: "AKIA",
            secretAccessKey: "s",
            region: "us-east-1",
            endpoint: "minio:9000",
         }),
      );
      const endpoint = await client.config.endpoint!();
      expect(
         `${endpoint.protocol}//${endpoint.hostname}:${endpoint.port}`,
      ).toBe("https://minio:9000");
   });

   it("leaves GCS on its HMAC key pair", async () => {
      seedEnv();
      const client = createCloudStorageClient({
         type: "gcs",
         accessKeyId: "GOOGHMAC",
         secretAccessKey: "hmacsecret",
         // GCS has no chain equivalent through this path; a provider set here
         // must not divert it to the AWS environment.
         provider: "credential_chain",
      });
      const resolved = await client.config.credentials();
      expect(resolved.accessKeyId).toBe("GOOGHMAC");
   });
});

describe("s3ConnectionToCredentials", () => {
   it("carries the provider and chain through", () => {
      const credentials = s3ConnectionToCredentials({
         provider: "credential_chain",
         chain: "env;instance",
      });
      expect(credentials.provider).toBe("credential_chain");
      expect(credentials.chain).toBe("env;instance");
   });

   it("leaves both unset for a key-based connection", () => {
      const credentials = s3ConnectionToCredentials({
         accessKeyId: "AKIA",
         secretAccessKey: "shhh",
      });
      expect(credentials.provider).toBeUndefined();
      expect(credentials.chain).toBeUndefined();
   });
});

describe("DEFAULT_S3_CREDENTIAL_CHAIN", () => {
   // `config` is a shared credentials file, which is the one source a container
   // image does not have, and it is what DuckDB falls back to when CHAIN is
   // omitted. Naming it here would defeat the point of the default.
   it("omits config and covers a projected token", () => {
      const providers = DEFAULT_S3_CREDENTIAL_CHAIN.split(";");
      expect(providers).toContain("web_identity");
      expect(providers).not.toContain("config");
   });
});

describe("S3_CREDENTIAL_CHAIN_POLICY", () => {
   const chainConn = () => ({ provider: "credential_chain" }) as never;

   it("permits chain auth anywhere when unset, so no deployment changes", () => {
      installEnv({});
      expect(() => validateS3ProviderShape(chainConn(), "c")).not.toThrow();
      expect(() =>
         validateS3ProviderShape(chainConn(), "c", "storage-destination"),
      ).not.toThrow();
   });

   it("under destinations-only, refuses a connection and permits a destination", () => {
      // The whole point of the setting: a storage destination is the OPERATOR's
      // configuration, while a connection may be authored by whoever can reach the
      // connection endpoints — and Publisher's take an arbitrary body.
      installEnv({ S3_CREDENTIAL_CHAIN_POLICY: "destinations-only" });
      expect(() => validateS3ProviderShape(chainConn(), "c")).toThrow(
         /not permitted.*destinations-only/s,
      );
      expect(() =>
         validateS3ProviderShape(chainConn(), "c", "storage-destination"),
      ).not.toThrow();
   });

   it("under off, refuses both", () => {
      installEnv({ S3_CREDENTIAL_CHAIN_POLICY: "off" });
      expect(() => validateS3ProviderShape(chainConn(), "c")).toThrow(
         /not permitted/,
      );
      expect(() =>
         validateS3ProviderShape(chainConn(), "c", "storage-destination"),
      ).toThrow(/not permitted/);
   });

   it("defaults an unstated origin to the refused case", () => {
      // A caller that does not say which path it is on is treated as the
      // author-supplied one. Failing closed is the only safe default for a
      // parameter whose whole job is to decide whether to lend the host identity.
      installEnv({ S3_CREDENTIAL_CHAIN_POLICY: "destinations-only" });
      expect(() => validateS3ProviderShape(chainConn(), "c")).toThrow(
         /not permitted/,
      );
   });

   it("leaves a key-pair connection alone under every policy", () => {
      const keyed = { accessKeyId: "AKIA", secretAccessKey: "s" } as never;
      for (const p of ["any", "destinations-only", "off"]) {
         installEnv({ S3_CREDENTIAL_CHAIN_POLICY: p });
         expect(() => validateS3ProviderShape(keyed, "c")).not.toThrow();
      }
   });

   it("refuses an unrecognized policy value rather than choosing the permissive one", () => {
      installEnv({ S3_CREDENTIAL_CHAIN_POLICY: "destinations_only" });
      expect(() => validateS3ProviderShape(chainConn(), "c")).toThrow(
         'allow.s3CredentialChain from S3_CREDENTIAL_CHAIN_POLICY: expected one of "any", "destinations-only" or "off", got "destinations_only"',
      );
   });
});

describe("validateS3ProviderShape's refusals are 400s", () => {
   it.each([
      ["a provider that is not one of the list", { provider: "nope" }],
      ["a chain that is not a string", { chain: 1 }],
      ["a chain under key-based auth", { chain: "env" }],
      [
         "static keys beside credential_chain",
         { provider: "credential_chain", accessKeyId: "AK" },
      ],
   ])("answers %s as a BadRequestError", (_label, s3) => {
      installEnv({});
      expect(() => validateS3ProviderShape(s3 as never, "c")).toThrow(
         BadRequestError,
      );
   });

   it("answers a policy refusal of credential_chain as a BadRequestError", () => {
      installEnv({ S3_CREDENTIAL_CHAIN_POLICY: "off" });
      expect(() =>
         validateS3ProviderShape(
            { provider: "credential_chain" } as never,
            "c",
         ),
      ).toThrow(BadRequestError);
   });
});

describe("Azure storage for a DuckLake catalog", () => {
   const chainConn = (extra: Record<string, unknown> = {}) =>
      ({
         provider: "credential_chain",
         accountName: "credibledevlake",
         ...extra,
      }) as never;
   const resolve = (
      azureStorageConnection: unknown,
      origin?: "connection" | "storage-destination",
   ) =>
      resolveCloudStorageCredentials(
         {
            name: "lake_storage",
            type: "azure_storage",
            azureStorageConnection: azureStorageConnection as never,
         },
         origin,
      );

   it("resolves a credential chain to the account and chain, with no secret", () => {
      installEnv({});
      expect(resolve(chainConn({ chain: "workload_identity" }))).toEqual({
         type: "azure",
         accessKeyId: "",
         secretAccessKey: "",
         provider: "credential_chain",
         chain: "workload_identity",
         accountName: "credibledevlake",
         tenantId: undefined,
         clientId: undefined,
         clientSecret: undefined,
      });
   });

   it("defaults to a chain that reaches an AKS pod's workload identity, and neither a workstation sign-in nor a managed identity", () => {
      const sources = DEFAULT_AZURE_CREDENTIAL_CHAIN.split(";");
      expect(sources).toContain("workload_identity");
      expect(sources).not.toContain("cli");
      expect(sources).not.toContain("default");
      // On a host without one, DuckDB waits about five minutes for this link
      // to fail, on every read.
      expect(sources).not.toContain("managed_identity");
   });

   it("needs a service principal's three fields", () => {
      installEnv({});
      expect(() =>
         resolve({
            provider: "service_principal",
            accountName: "acct",
            tenantId: "t",
            clientId: "c",
         }),
      ).toThrow(/tenantId, clientId and clientSecret are required/);
      expect(
         resolve({
            provider: "service_principal",
            accountName: "acct",
            tenantId: "t",
            clientId: "c",
            clientSecret: "s",
         }).clientSecret,
      ).toBe("s");
   });

   it.each([
      ["no provider", { accountName: "acct" }],
      ["no account", { provider: "credential_chain" }],
      [
         "an account name Azure refuses",
         { provider: "credential_chain", accountName: "Credible-Dev" },
      ],
   ])(
      "loads %s, and refuses it as a BadRequestError when the storage is used",
      (_label, azure) => {
         installEnv({});
         // An environment loads its connections through the shape check, so a
         // throw there would fail every connection in it.
         expect(() =>
            validateAzureStorageShape(azure as never, "c"),
         ).not.toThrow();
         expect(() => resolve(azure)).toThrow(BadRequestError);
      },
   );

   it.each([
      ["an unknown provider", { provider: "sas_token", accountName: "acct" }],
      [
         "a chain source DuckDB does not take",
         {
            provider: "credential_chain",
            accountName: "acct",
            chain: "env;msi",
         },
      ],
      [
         "a chain under a service principal",
         {
            provider: "service_principal",
            accountName: "acct",
            chain: "cli",
         },
      ],
      [
         "a secret beside the credential chain",
         {
            provider: "credential_chain",
            accountName: "acct",
            clientSecret: "s",
         },
      ],
   ])("answers %s as a BadRequestError", (_label, azure) => {
      installEnv({});
      expect(() => validateAzureStorageShape(azure as never, "c")).toThrow(
         BadRequestError,
      );
   });

   it("gates the credential chain by allow.azureCredentialChain, as S3's by its policy", () => {
      installEnv({});
      expect(() => validateAzureStorageShape(chainConn(), "c")).not.toThrow();
      installEnv({
         PUBLISHER_ALLOW_AZURE_CREDENTIAL_CHAIN: "destinations-only",
      });
      expect(() => validateAzureStorageShape(chainConn(), "c")).toThrow(
         /not permitted.*destinations-only/s,
      );
      expect(() =>
         validateAzureStorageShape(chainConn(), "c", "storage-destination"),
      ).not.toThrow();
      installEnv({ PUBLISHER_ALLOW_AZURE_CREDENTIAL_CHAIN: "off" });
      expect(() =>
         validateAzureStorageShape(chainConn(), "c", "storage-destination"),
      ).toThrow(/not permitted/);
      // The S3 policy does not govern Azure.
      installEnv({ S3_CREDENTIAL_CHAIN_POLICY: "off" });
      expect(() => validateAzureStorageShape(chainConn(), "c")).not.toThrow();
   });
});
