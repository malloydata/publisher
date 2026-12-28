// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// A PUT reads the manifest it is sent, every time: naming the recorded https
// location again is no exception (nor is naming the bare location of a manifest
// bound from a signed link, whose kept copy serves loads only), so a failed read
// of it is the bind's error, and one that also names a `contractLocation` or a
// `bindingRecord` puts the contract back, with no part of the request answered
// as applied.
import {
   afterAll,
   afterEach,
   beforeAll,
   beforeEach,
   describe,
   expect,
   it,
} from "bun:test";
import * as fs from "fs";
import * as path from "path";
import { internalErrorToHttpError } from "../errors";
import { Environment } from "../service/environment/environment";
import type { PackageAdmin } from "../service/server_root/environment_ports";
import { MANIFEST_HTTPS_FOR_TESTS } from "../service/materialization/run/manifest_loader";
import type { VersionContract } from "../service/inputs/contract";
import type { Package } from "../service/package/package";
import type {
   ResourceRepository,
   VersionContractStore,
} from "../storage/DatabaseInterface";
import type { DuckDBConnection } from "../storage/duckdb/DuckDBConnection";
import { installSettings } from "../test_helpers/settings_env";
import { fakeOf } from "../test_helpers/store_fakes";
import { writePackageFiles } from "../test_helpers/temp_package";
import {
   disposeTempStorage,
   openTempStorage,
} from "../test_helpers/temp_storage";
import { VersionController } from "./version.controller";

const ENV_ID = "env-1";
const PKG = "sales";
const V = "1.0.0";
const MANIFEST = "https://host.example.test/m.json";

/** How the host answers a read of the manifest, and what it holds. */
let mode: "ok" | "timeout" | "refuse" | "signed-only" = "ok";
let manifestBody: Record<string, unknown> = { entries: {} };
/** What the host was asked for, as path and query. */
const requested: string[] = [];
const originalFetch = MANIFEST_HTTPS_FOR_TESTS.fetch;

beforeAll(() => {
   MANIFEST_HTTPS_FOR_TESTS.fetch = (async (input: string | URL) => {
      const url = new URL(String(input));
      requested.push(`${url.pathname}${url.search}`);
      if (mode === "timeout") {
         throw Object.assign(new Error("timed out"), { code: "ETIMEDOUT" });
      }
      if (mode === "refuse") return new Response("denied", { status: 403 });
      if (mode === "signed-only" && !url.searchParams.has("sig")) {
         return new Response("denied", { status: 403 });
      }
      return Response.json(manifestBody);
   }) as never;
});
afterAll(() => {
   MANIFEST_HTTPS_FOR_TESTS.fetch = originalFetch;
});

let root: string;
let envPath: string;
let db: DuckDBConnection;
let repo: ResourceRepository;
let store: VersionContractStore;
const opened: Environment[] = [];

beforeEach(async () => {
   ({ root, envPath, db, repo } = await openTempStorage("put-manifest-", {
      id: ENV_ID,
      name: "testEnv",
   }));
   store = repo as VersionContractStore;
   mode = "ok";
   manifestBody = { entries: {} };
   requested.length = 0;
});
afterEach(async () => {
   for (const env of opened.splice(0)) await env.closeAllConnections();
   await disposeTempStorage({ db, root });
});

function source(): string {
   const dir = path.join(root, "sources", V);
   writePackageFiles(
      dir,
      {
         "model.malloy": `source: numbers is duckdb.sql("SELECT 1 AS answer, 'x' AS label")\n`,
      },
      { manifest: { name: PKG, version: V } },
   );
   return dir;
}

async function newEnvironment(): Promise<Environment> {
   const env = await Environment.create("testEnv", envPath, []);
   env.bindVersions(repo, ENV_ID, {
      downloaderFor: (_packageName, location) => async (stagingPath) => {
         await fs.promises.cp(location, stagingPath, { recursive: true });
      },
      contracts: store,
   });
   opened.push(env);
   return env;
}

/** A contract file whose inputs differ from the copy's own, so naming it loads the version again. */
function hostContract(copy: Package): string {
   const forms = copy.inputsAnswer().contract!;
   const schema = forms.schema as unknown as VersionContract;
   const [first, ...rest] = schema.inputs;
   const [column, ...columns] = first.columns;
   const other: VersionContract = {
      ...schema,
      capturedAt: "2001-01-01T00:00:00.000Z",
      inputs: [
         {
            ...first,
            columns: [{ ...column, nativeType: "SMALLINT" }, ...columns],
         },
         ...rest,
      ],
   };
   const at = path.join(envPath, "other.json");
   fs.writeFileSync(at, JSON.stringify({ ...forms, schema: other }));
   return at;
}

/** A version published and not yet bound, whose server `restart` restarts. */
async function published() {
   let env = await newEnvironment();
   const dir = source();
   const copy = (
      await env.getVersionService()!.publish(
         PKG,
         async (stagingPath) => {
            await fs.promises.cp(dir, stagingPath, { recursive: true });
         },
         { sourceLocation: dir, promotion: "on-publish" },
      )
   ).loaded;
   const controller = () =>
      new VersionController(
         fakeOf<PackageAdmin>({
            publisherConfigIsFrozen: false,
            getEnvironment: async () => env,
         }),
      );
   const restart = async () => {
      await env.closeAllConnections();
      env = await newEnvironment();
   };
   return { env: () => env, controller, copy, restart };
}

/** A version published and bound to MANIFEST, on a server that may have restarted since. */
async function bound(restart: boolean) {
   const server = await published();
   await server.controller().setManifest("testEnv", PKG, V, {
      manifestLocation: MANIFEST,
   });
   const contractLocation = hostContract(server.copy);
   if (restart) await server.restart();
   return {
      env: server.env,
      controller: server.controller,
      contractLocation,
      held: server.copy.getInputContract()!.inputs,
   };
}

const answer = (error: unknown) =>
   internalErrorToHttpError(error as Error, { log: false });

/** The digest of the manifest the version binds now. */
const boundDigest = async (env: () => Environment) =>
   env().boundManifestSnapshot(
      (await env().getVersionService()!.getLoaded(PKG, V))!.loaded,
   )?.digest;

/** What the version serving now reports of its binding. */
const bindingStatus = async (env: () => Environment) =>
   (await env().getVersionService()!.getLoaded(PKG, V))!.loaded
      .materialization()
      .binding.bindingState().manifestBindingStatus;

/** A memory unload of the version. */
const evict = (env: () => Environment) =>
   (
      env().getVersionService()! as unknown as {
         cache: { evict(packageName: string, versionId: string): void };
      }
   ).cache.evict(PKG, V);

/** What a request answers: its status, or 200 with the version's contract location. */
async function answered(send: () => Promise<unknown>) {
   return send().then(
      () => ({ status: 200 }),
      (error: unknown) => ({ status: answer(error).status }),
   );
}

describe("a PUT that names the recorded https manifest again", () => {
   for (const restart of [false, true]) {
      for (const [failure, status] of [
         ["timeout", 503],
         ["refuse", 400],
      ] as const) {
         it(`answers the bind's ${status} when it also changes the contract location and the read ${failure === "timeout" ? "times out" : "is refused"} (restart: ${restart})`, async () => {
            const { env, controller, contractLocation, held } =
               await bound(restart);
            mode = failure;
            requested.length = 0;

            const result = await answered(() =>
               controller().setManifest("testEnv", PKG, V, {
                  manifestLocation: MANIFEST,
                  contractLocation,
               }),
            );

            expect(result).toEqual({ status });
            expect(requested).toEqual(["/m.json"]);
            // The contract is put back: neither stored nor served.
            expect(
               (await store.getVersionContract(ENV_ID, PKG, V))
                  ?.contractLocation ?? null,
            ).toBeNull();
            expect(
               (
                  await env().getVersionService()!.getLoaded(PKG, V)
               )?.loaded.getInputContract()?.inputs,
            ).toEqual(held);
         });
      }

      it(`answers the bind's 503 when it also carries a binding record and the read times out (restart: ${restart})`, async () => {
         const { controller } = await bound(restart);
         mode = "timeout";
         requested.length = 0;

         expect(
            await answered(() =>
               controller().setManifest("testEnv", PKG, V, {
                  manifestLocation: MANIFEST,
                  bindingRecord: { generation: 7, handles: [] },
               }),
            ),
         ).toEqual({ status: 503 });
         expect(requested).toEqual(["/m.json"]);
      });
   }

   it("answers the bind's 400 when it names nothing else and the read is refused (restart: true)", async () => {
      const { controller } = await bound(true);
      mode = "refuse";

      expect(
         await answered(() =>
            controller().setManifest("testEnv", PKG, V, {
               manifestLocation: MANIFEST,
            }),
         ),
      ).toEqual({ status: 400 });
   });
});

describe("a PUT that names the bare location of a manifest bound from a signed link", () => {
   /** A version bound from `?sig=one`, whose object the host has rewritten since. */
   async function signedThenRewritten() {
      const bind = await bound(false);
      await bind.controller().setManifest("testEnv", PKG, V, {
         manifestLocation: `${MANIFEST}?sig=one`,
      });
      const signed = await boundDigest(bind.env);
      // The host rewrites the object in place.
      manifestBody = { entries: {}, build: "B" };
      requested.length = 0;
      return { ...bind, signed };
   }

   it("reads the location and binds what it holds now, not the copy kept from the signed read", async () => {
      const { env, controller, signed } = await signedThenRewritten();

      await controller().setManifest("testEnv", PKG, V, {
         manifestLocation: MANIFEST,
      });

      expect(requested).toEqual(["/m.json"]);
      expect(await boundDigest(env)).toBeDefined();
      expect(await boundDigest(env)).not.toBe(signed);
   });

   it("does so when it also names a contract location that loads the version again", async () => {
      const { env, controller, contractLocation, signed } =
         await signedThenRewritten();

      expect(
         await answered(() =>
            controller().setManifest("testEnv", PKG, V, {
               manifestLocation: MANIFEST,
               contractLocation,
            }),
         ),
      ).toEqual({ status: 200 });

      expect(requested).toEqual(["/m.json"]);
      expect(await boundDigest(env)).not.toBe(signed);
   });

   it("does so when it carries a binding record for a version that is not loaded", async () => {
      const { env, controller, signed } = await signedThenRewritten();
      evict(env);

      expect(
         await answered(() =>
            controller().setManifest("testEnv", PKG, V, {
               manifestLocation: MANIFEST,
               bindingRecord: { generation: 7, handles: [] },
            }),
         ),
      ).toEqual({ status: 200 });

      expect(requested).toEqual(["/m.json"]);
      expect(await boundDigest(env)).not.toBe(signed);
   });
});

describe("a PUT that names the bare location of a manifest bound from a signed link, while the version loads", () => {
   it("reads the location when a lazy load of the version is already running", async () => {
      const { env, controller } = await bound(false);
      await controller().setManifest("testEnv", PKG, V, {
         manifestLocation: `${MANIFEST}?sig=one`,
      });
      const signed = await boundDigest(env);
      manifestBody = { entries: {}, build: "B" };
      requested.length = 0;
      evict(env);
      const lazy = env().getVersionService()!.getLoaded(PKG, V);

      await controller().setManifest("testEnv", PKG, V, {
         manifestLocation: MANIFEST,
      });
      await lazy;

      expect(requested).toEqual(["/m.json"]);
      expect(await boundDigest(env)).not.toBe(signed);
   });

   it("answers the host's refusal, and puts the contract back, when it also names a contract location", async () => {
      const { env, controller, contractLocation } = await bound(false);
      await controller().setManifest("testEnv", PKG, V, {
         manifestLocation: `${MANIFEST}?sig=one`,
      });
      const signed = await boundDigest(env);
      mode = "refuse";
      requested.length = 0;

      expect(
         await answered(() =>
            controller().setManifest("testEnv", PKG, V, {
               manifestLocation: MANIFEST,
               contractLocation,
            }),
         ),
      ).toEqual({ status: 400 });

      expect(requested).toEqual(["/m.json"]);
      expect(await boundDigest(env)).toBe(signed);
      expect(await bindingStatus(env)).toBe("bound");
      expect(
         (await store.getVersionContract(ENV_ID, PKG, V))?.contractLocation ??
            null,
      ).toBeNull();
   });

   it("answers the host's refusal when it carries a binding record for a version that is not loaded", async () => {
      const { env, controller } = await bound(false);
      await controller().setManifest("testEnv", PKG, V, {
         manifestLocation: `${MANIFEST}?sig=one`,
      });
      const signed = await boundDigest(env);
      evict(env);
      mode = "refuse";
      requested.length = 0;

      expect(
         await answered(() =>
            controller().setManifest("testEnv", PKG, V, {
               manifestLocation: MANIFEST,
               bindingRecord: { generation: 7, handles: [] },
            }),
         ),
      ).toEqual({ status: 400 });

      expect(requested).toEqual(["/m.json"]);
      expect(await boundDigest(env)).toBe(signed);
      expect(await bindingStatus(env)).toBe("bound");
   });

   it("answers the host's refusal, and keeps the signed binding, for a version that is not loaded", async () => {
      const { env, controller } = await bound(false);
      await controller().setManifest("testEnv", PKG, V, {
         manifestLocation: `${MANIFEST}?sig=one`,
      });
      const signed = await boundDigest(env);
      evict(env);
      mode = "refuse";
      requested.length = 0;

      expect(
         await answered(() =>
            controller().setManifest("testEnv", PKG, V, {
               manifestLocation: MANIFEST,
            }),
         ),
      ).toEqual({ status: 400 });

      expect(requested).toEqual(["/m.json"]);
      expect(await boundDigest(env)).toBe(signed);
      expect(await bindingStatus(env)).toBe("bound");
   });

   it("answers the host's refusal, and keeps the signed binding, when a lazy load of the version is already running", async () => {
      const { env, controller } = await bound(false);
      await controller().setManifest("testEnv", PKG, V, {
         manifestLocation: `${MANIFEST}?sig=one`,
      });
      const signed = await boundDigest(env);
      evict(env);
      const lazy = env().getVersionService()!.getLoaded(PKG, V);
      mode = "refuse";
      requested.length = 0;

      expect(
         await answered(() =>
            controller().setManifest("testEnv", PKG, V, {
               manifestLocation: MANIFEST,
            }),
         ),
      ).toEqual({ status: 400 });
      await lazy;

      expect(await boundDigest(env)).toBe(signed);
      expect(await bindingStatus(env)).toBe("bound");
   });
});

describe("a PUT of an unsigned location that loads the version again", () => {
   it("reads the manifest once", async () => {
      const { controller, contractLocation } = await bound(false);
      requested.length = 0;

      await controller().setManifest("testEnv", PKG, V, {
         manifestLocation: MANIFEST,
         contractLocation,
      });

      expect(requested).toEqual(["/m.json"]);
   });
});

describe("a PUT under simulated materialization", () => {
   it("is refused with 409 SIMULATION_ACTIVE before the version is looked up, a version that does not exist included", async () => {
      const { controller } = await bound(false);
      const { restore } = installSettings({
         env: { PUBLISHER_MATERIALIZE_SIMULATE: "true" },
      });
      try {
         const refused = await controller()
            .setManifest("testEnv", PKG, "9.9.9", {
               manifestLocation: MANIFEST,
            })
            .catch((error: unknown) => answer(error));
         expect(refused).toMatchObject({
            status: 409,
            json: { reason: "SIMULATION_ACTIVE" },
         });
      } finally {
         restore();
      }
   });
});

describe("a signed PUT on a version holding a contract this server captured", () => {
   it("serves a fresh live copy bound to the signed manifest, and reads the bare location again on the next PUT", async () => {
      const { env, controller, copy } = await published();
      mode = "signed-only";

      await controller().setManifest("testEnv", PKG, V, {
         manifestLocation: `${MANIFEST}?sig=one`,
      });

      const served = (await env().getVersionService()!.getLoaded(PKG, V))!
         .loaded;
      // The capture is set aside: a host's version is never held to one.
      expect(served).not.toBe(copy);
      expect(await bindingStatus(env)).toBe("bound");
      expect(env().boundManifestSnapshot(served)).toBeDefined();
      expect(requested).toEqual(["/m.json?sig=one"]);

      requested.length = 0;
      expect(
         await answered(() =>
            controller().setManifest("testEnv", PKG, V, {
               manifestLocation: MANIFEST,
            }),
         ),
      ).toEqual({ status: 400 });
      expect(requested).toEqual(["/m.json"]);
   });
});
