// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// A PUT that names the recorded https manifest again asks for no change, so a
// failed read of it is answered with the version as served. One that also
// names a `contractLocation` or a `bindingRecord` asks for more than an echo,
// and a failed read is the bind's error: the contract is put back and no part
// of the request is answered as applied.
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
import { Environment } from "../service/environment";
import type { PackageAdmin } from "../service/environment_ports";
import { MANIFEST_HTTPS_FOR_TESTS } from "../service/materialization/run/manifest_loader";
import type { VersionContract } from "../service/inputs/contract";
import type { Package } from "../service/package";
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

/** How the host answers a read of the manifest. */
let mode: "ok" | "timeout" | "refuse" = "ok";
const originalFetch = MANIFEST_HTTPS_FOR_TESTS.fetch;

beforeAll(() => {
   MANIFEST_HTTPS_FOR_TESTS.fetch = (async () => {
      if (mode === "timeout") {
         throw Object.assign(new Error("timed out"), { code: "ETIMEDOUT" });
      }
      if (mode === "refuse") return new Response("denied", { status: 403 });
      return Response.json({ entries: {} });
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
   ({ root, envPath, db, repo } = await openTempStorage("echo-contract-", {
      id: ENV_ID,
      name: "testEnv",
   }));
   store = repo as VersionContractStore;
   mode = "ok";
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

/** A version published and bound to MANIFEST, on a server that may have restarted since. */
async function bound(restart: boolean) {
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
   await controller().setManifest("testEnv", PKG, V, {
      manifestLocation: MANIFEST,
   });
   const contractLocation = hostContract(copy);
   if (restart) {
      await env.closeAllConnections();
      env = await newEnvironment();
   }
   return { env: () => env, controller, contractLocation };
}

const answer = (error: unknown) =>
   internalErrorToHttpError(error as Error, { log: false });

/** What a request answers: its status, or 200 with the version's contract location. */
async function answered(send: () => Promise<unknown>) {
   return send().then(
      () => ({ status: 200 }),
      (error: unknown) => ({ status: answer(error).status }),
   );
}

describe("a PUT that names the recorded https manifest again with more than an echo", () => {
   for (const restart of [false, true]) {
      for (const [failure, status] of [
         ["timeout", 503],
         ["refuse", 400],
      ] as const) {
         it(`answers the bind's ${status} when it also changes the contract location and the read ${failure === "timeout" ? "times out" : "is refused"} (restart: ${restart})`, async () => {
            const { env, controller, contractLocation } = await bound(restart);
            mode = failure;

            const result = await answered(() =>
               controller().setManifest("testEnv", PKG, V, {
                  manifestLocation: MANIFEST,
                  contractLocation,
               }),
            );

            expect(result).toEqual({ status });
            // The contract is put back: neither stored nor served.
            expect(
               (await store.getVersionContract(ENV_ID, PKG, V))
                  ?.contractLocation ?? null,
            ).toBeNull();
            expect(
               (
                  await env().getVersionService()!.getLoaded(PKG, V)
               )?.loaded.getLoadedContractLocation() ?? null,
            ).toBeNull();
         });
      }

      it(`answers the bind's 503 when it also carries a binding record and the read times out (restart: ${restart})`, async () => {
         const { controller } = await bound(restart);
         mode = "timeout";

         expect(
            await answered(() =>
               controller().setManifest("testEnv", PKG, V, {
                  manifestLocation: MANIFEST,
                  bindingRecord: { generation: 7, handles: [] },
               }),
            ),
         ).toEqual({ status: 503 });
      });
   }

   it("still answers an echo that names neither unchanged when the read is refused", async () => {
      const { controller } = await bound(true);
      mode = "refuse";

      expect(
         await answered(() =>
            controller().setManifest("testEnv", PKG, V, {
               manifestLocation: MANIFEST,
            }),
         ),
      ).toEqual({ status: 200 });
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
