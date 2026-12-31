// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Where a published version's input contract lives (docs/inputs.md): in
// publisher.db, captured by the version's publish or taken from the
// `contractLocation` that a host names, and read by its later loads.
import { unloadVersion } from "../../test_helpers/unload_version";
import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import { BadRequestError, internalErrorToHttpError } from "../../errors";
import { logger } from "../../logger";
import type { DuckDBConnection } from "../../storage/duckdb/DuckDBConnection";
import { moveOldContracts } from "../../storage/duckdb/VersionContractRepository";
import { sha256Hex } from "../address/digest";
import type {
   ResourceRepository,
   VersionContractStore,
} from "../../storage/DatabaseInterface";
import {
   disposeTempStorage,
   openTempStorage,
} from "../../test_helpers/temp_storage";
import { expectRefused } from "../../test_helpers/expect_refused";
import { inputChecksSettled } from "../../test_helpers/input_checks";
import { writePackageFiles } from "../../test_helpers/temp_package";
import { Environment } from "../environment/environment";
import * as locations from "./contract_location";
import { parsePackageName, VersionRef } from "../core/identity";
import { withSettings } from "../../test_helpers/settings_env";
import { PackageLoadPool } from "../package/load/package_load_pool";
import { Package as PackageClass } from "../package/package";
import { VersionController } from "../../controller/version.controller";
import type { Package } from "../package/package";
import type { VersionContract } from "./contract";
import { versionSlotField } from "../../test_helpers/version_slot_state";

const ENV_ID = "env-1";

/** A contract with no readings of its tables' types says so by an empty list or by none. */
const withReadings = (contract: object | undefined) => ({
   upstreamSchemas: {},
   ...contract,
});
const PKG = "sales";

let root: string;
let envPath: string;
let db: DuckDBConnection;
let repo: ResourceRepository;
let store: VersionContractStore;
const opened: Environment[] = [];

function source(version: string): string {
   const dir = path.join(root, "sources", version);
   writePackageFiles(
      dir,
      {
         "model.malloy": `source: numbers is duckdb.sql("SELECT 1 AS answer, 'x' AS label")\n`,
      },
      { manifest: { name: PKG, version } },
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

async function publish(
   env: Environment,
   location: string,
   contractLocation?: string,
): Promise<Package> {
   const { loaded } = await env.getVersionService()!.publish(
      PKG,
      async (stagingPath) => {
         await fs.promises.cp(location, stagingPath, { recursive: true });
      },
      {
         sourceLocation: location,
         promotion: "on-publish",
         ...(contractLocation
            ? { contract: { location: contractLocation } }
            : {}),
      },
   );
   await inputChecksSettled(env, PKG, loaded.getVersionId()!);
   return loaded;
}

/** The version, loaded, once its inputs are checked. */
async function version(env: Environment, versionId: string): Promise<Package> {
   const loaded = await env.getPackage(parsePackageName(PKG), false, {
      versionId: VersionRef.parse(versionId),
   });
   await inputChecksSettled(env, PKG, versionId);
   return loaded;
}

/** A `versions` row for `versionId` holding `contentHash`, as a publish's commit writes one. */
async function versionRow(
   versionId: string,
   contentHash: string,
): Promise<void> {
   const now = new Date().toISOString();
   await db.run(
      `INSERT INTO versions (version_id, environment_id, package_name, dir_name, content_hash, archive_status, created_at, updated_at)
       VALUES (?, ?, ?, ?, ?, 'active', CAST(? AS TIMESTAMP), CAST(? AS TIMESTAMP))`,
      [versionId, ENV_ID, PKG, versionId, contentHash, now, now],
   );
}

beforeEach(async () => {
   ({ root, envPath, db, repo } = await openTempStorage("version-contracts-", {
      id: ENV_ID,
      name: "testEnv",
   }));
   store = repo as VersionContractStore;
});

afterEach(async () => {
   // Each environment's package connections close before their files go.
   for (const env of opened.splice(0)) await env.closeAllConnections();
   await disposeTempStorage({ db, root });
});

describe("a version's input contract, standalone", () => {
   it("is captured by its publish, kept in publisher.db, and read by its next load", async () => {
      const published = await publish(await newEnvironment(), source("1.0.0"));
      const captured = published.getInputContract();
      expect(captured?.inputs.map((i) => i.kind)).toEqual(["sql"]);
      expect(published.inputsAnswer().contract?.contractsMalloy).toContain(
         "answer :: number",
      );

      const row = await store.getVersionContract(ENV_ID, PKG, "1.0.0");
      const versionRow = await repo.getVersion(ENV_ID, PKG, "1.0.0");
      expect(row?.contentHash).toBe(versionRow!.contentHash);
      expect(withReadings(JSON.parse(row!.contract!))).toEqual(
         withReadings(captured),
      );

      // A restart: the version compiles from its registry row, with the
      // contract it stored, and captures none.
      const restarted = await version(await newEnvironment(), "1.0.0");
      expect(withReadings(restarted.getInputContract())).toEqual(
         withReadings(captured),
      );
   });

   it("is not kept for a publish refused after its load", async () => {
      const env = await newEnvironment();
      const location = source("1.0.0");
      await expectRefused(
         env.getVersionService()!.publish(
            PKG,
            async (stagingPath) => {
               await fs.promises.cp(location, stagingPath, { recursive: true });
            },
            {
               sourceLocation: location,
               promotion: "on-publish",
               validate: () => "refused by the publish checks",
            },
         ),
         /refused by the publish checks/,
      );
      expect(await store.getVersionContract(ENV_ID, PKG, "1.0.0")).toBeNull();
   });

   it("goes with its package's last version, in the delete's own transaction", async () => {
      const env = await newEnvironment();
      await publish(env, source("1.0.0"));
      expect(
         await store.getVersionContract(ENV_ID, PKG, "1.0.0"),
      ).not.toBeNull();
      await env.getVersionService()!.deleteVersion(PKG, "1.0.0");
      expect(await store.getVersionContract(ENV_ID, PKG, "1.0.0")).toBeNull();
   });

   it("goes with its package, in the package delete's own transaction", async () => {
      // The transaction `DELETE …/packages/{pkg}` runs
      // (EnvironmentStore.deletePackageFromDatabase).
      const env = await newEnvironment();
      await publish(env, source("1.0.0"));
      await publish(env, source("2.0.0"));
      const pkg = await repo.getPackageByName(ENV_ID, PKG);
      await repo.deletePackage(pkg!.id);
      expect(await store.getVersionContract(ENV_ID, PKG, "1.0.0")).toBeNull();
      expect(await store.getVersionContract(ENV_ID, PKG, "2.0.0")).toBeNull();
   });

   it("forgets a capture when a location is recorded for other content, and keeps it for the same", async () => {
      await versionRow("9.1.0", "content-a");
      await store.putCapturedVersionContract(ENV_ID, PKG, "9.1.0", {
         contract: "{}",
         contentHash: "content-a",
      });
      // A location for the same content keeps the capture.
      await store.setVersionContractLocation(
         ENV_ID,
         PKG,
         "9.1.0",
         "/hosted/a.json",
         "content-a",
      );
      expect(
         (await store.getVersionContract(ENV_ID, PKG, "9.1.0"))?.contract,
      ).toBe("{}");
      // The version published again as other content, and a location
      // recorded for it: the old capture is not relabelled as its.
      await db.run(
         "UPDATE versions SET content_hash = 'content-b' WHERE environment_id = ? AND package_name = ? AND version_id = ?",
         [ENV_ID, PKG, "9.1.0"],
      );
      await store.setVersionContractLocation(
         ENV_ID,
         PKG,
         "9.1.0",
         "/hosted/b.json",
         "content-b",
      );
      const row = await store.getVersionContract(ENV_ID, PKG, "9.1.0");
      expect(row).toMatchObject({
         contentHash: "content-b",
         contractLocation: "/hosted/b.json",
         contract: null,
      });
   });

   it("forgets a recorded location when a capture is stored for other content", async () => {
      await versionRow("9.0.0", "content-a");
      await store.setVersionContractLocation(
         ENV_ID,
         PKG,
         "9.0.0",
         "/hosted/c.json",
         "content-a",
      );
      const captured = {
         contract: "{}",
         contractsMalloy: "",
         capturedAt: "2026-01-01T00:00:00.000Z",
      };
      await store.putCapturedVersionContract(ENV_ID, PKG, "9.0.0", {
         ...captured,
         contentHash: "content-a",
      });
      expect(
         (await store.getVersionContract(ENV_ID, PKG, "9.0.0"))
            ?.contractLocation,
      ).toBe("/hosted/c.json");
      // The version deleted and published again, as other content.
      await db.run(
         "UPDATE versions SET content_hash = 'content-b' WHERE environment_id = ? AND package_name = ? AND version_id = ?",
         [ENV_ID, PKG, "9.0.0"],
      );
      await store.putCapturedVersionContract(ENV_ID, PKG, "9.0.0", {
         ...captured,
         contentHash: "content-b",
      });
      const row = await store.getVersionContract(ENV_ID, PKG, "9.0.0");
      expect(row?.contentHash).toBe("content-b");
      expect(row?.contractLocation).toBeNull();
   });

   it("is never written for a version with no row, or for content its row does not hold (a load a delete overtook)", async () => {
      const captured = {
         contract: "{}",
         contractsMalloy: "",
         capturedAt: "2026-01-01T00:00:00.000Z",
      };
      // No row: the version was deleted while its load ran.
      await store.putCapturedVersionContract(ENV_ID, PKG, "7.0.0", {
         ...captured,
         contentHash: "content-a",
      });
      await store.setVersionContractLocation(
         ENV_ID,
         PKG,
         "7.0.0",
         "/hosted/c.json",
         "content-a",
      );
      expect(await store.getVersionContract(ENV_ID, PKG, "7.0.0")).toBeNull();
      // A row for other content: published again under the same id.
      await versionRow("7.0.0", "content-b");
      await store.putCapturedVersionContract(ENV_ID, PKG, "7.0.0", {
         ...captured,
         contentHash: "content-a",
      });
      expect(await store.getVersionContract(ENV_ID, PKG, "7.0.0")).toBeNull();
      await store.putCapturedVersionContract(ENV_ID, PKG, "7.0.0", {
         ...captured,
         contentHash: "content-b",
      });
      expect(
         (await store.getVersionContract(ENV_ID, PKG, "7.0.0"))?.contentHash,
      ).toBe("content-b");
   });

   it("goes with its version", async () => {
      const env = await newEnvironment();
      await publish(env, source("1.0.0"));
      await publish(env, source("2.0.0"));
      await env.getVersionService()!.deleteVersion(PKG, "1.0.0");
      expect(await store.getVersionContract(ENV_ID, PKG, "1.0.0")).toBeNull();
      expect(
         await store.getVersionContract(ENV_ID, PKG, "2.0.0"),
      ).not.toBeNull();
   });
});

/** When a host's own file says it was captured, which tells it from the store's. */
const HOSTED_AT = "2001-01-01T00:00:00.000Z";

const hostedText = (
   forms: NonNullable<ReturnType<Package["inputsAnswer"]>["contract"]>,
) =>
   JSON.stringify({
      ...forms,
      schema: { ...forms.schema, capturedAt: HOSTED_AT },
   });

describe("a version's input contract, behind a host", () => {
   it("is read from the contractLocation a placement names, in place of a capture", async () => {
      // What a first publish returned, kept by the host with a marker.
      const first = await publish(await newEnvironment(), source("1.0.0"));
      const forms = first.inputsAnswer().contract!;
      const hosted = path.join(envPath, "hosted-contract.json");
      fs.writeFileSync(
         hosted,
         JSON.stringify({
            ...forms,
            schema: {
               ...forms.schema,
               capturedAt: "2001-01-01T00:00:00.000Z",
            },
         }),
      );
      const placed = await publish(
         await newEnvironment(),
         source("1.1.0"),
         hosted,
      );
      expect(placed.getInputContract()?.capturedAt).toBe(
         "2001-01-01T00:00:00.000Z",
      );
      expect(placed.inputsAnswer().contract).toBeUndefined();
      expect(
         (await store.getVersionContract(ENV_ID, PKG, "1.1.0"))
            ?.contractLocation,
      ).toBe(hosted);
      // A restart reads the location again.
      const restarted = await version(await newEnvironment(), "1.1.0");
      expect(restarted.getInputContract()?.capturedAt).toBe(
         "2001-01-01T00:00:00.000Z",
      );
   });

   it("never commits a placement whose contract location could not be recorded", async () => {
      const first = await publish(await newEnvironment(), source("1.0.0"));
      const hosted = path.join(envPath, "hosted-unrecorded.json");
      fs.writeFileSync(hosted, JSON.stringify(first.inputsAnswer().contract!));
      // The store cannot record a location now.
      await db.run("DROP TABLE version_contracts");
      await expect(
         publish(await newEnvironment(), source("1.4.0"), hosted),
      ).rejects.toThrow();
      expect(await repo.getVersion(ENV_ID, PKG, "1.4.0")).toBeNull();
   });

   it("checks a repeat placement against the contract it names, not the copy served", async () => {
      const env = await newEnvironment();
      const first = await publish(env, source("1.0.0"));
      const forms = first.inputsAnswer().contract!;
      const hosted = path.join(envPath, "hosted-repeat.json");
      // Its inputs differ from the copy's: an equal contract is adopted in
      // place (bind_adopts_contract.spec.ts).
      const [input, ...inputs] = (forms.schema as unknown as VersionContract)
         .inputs;
      const [column, ...columns] = input.columns;
      fs.writeFileSync(
         hosted,
         JSON.stringify({
            ...forms,
            schema: {
               ...forms.schema,
               capturedAt: "2002-02-02T00:00:00.000Z",
               inputs: [
                  {
                     ...input,
                     columns: [
                        { ...column, nativeType: "SMALLINT" },
                        ...columns,
                     ],
                  },
                  ...inputs,
               ],
            },
         }),
      );
      // The same content placed again, naming the host's contract.
      const placed = await publish(env, source("1.0.0"), hosted);
      expect(placed).not.toBe(first);
      expect(placed.getInputContract()?.capturedAt).toBe(
         "2002-02-02T00:00:00.000Z",
      );
   });

   it.each(["before it writes", "once it has written"])(
      "keeps the contract that it has when a placement that names another fails %s",
      async (at) => {
         const env = await newEnvironment();
         const first = await publish(env, source("1.0.0"));
         const hosted = path.join(envPath, "hosted-failed.json");
         fs.writeFileSync(hosted, hostedText(first.inputsAnswer().contract!));
         const held = async () => ({
            version: await repo.getVersion(ENV_ID, PKG, "1.0.0"),
            package: await repo.getPackageByName(ENV_ID, PKG),
         });
         const before = await held();
         const failed = new Error("the store failed");
         let failing = false;
         let rolledBack = 0;
         const bind = repo.bindVersion.bind(repo);
         const binds = spyOn(repo, "bindVersion").mockImplementation(
            async (...given: Parameters<typeof repo.bindVersion>) => {
               if (at === "before it writes") throw failed;
               failing = true;
               return bind(...given);
            },
         );
         const transaction = db.transaction.bind(db) as (
            fn: (tx: unknown) => Promise<unknown>,
         ) => Promise<unknown>;
         const transactions = spyOn(db, "transaction").mockImplementation(((
            fn: (tx: unknown) => Promise<unknown>,
         ) =>
            transaction(async (tx) => {
               const written = await fn(tx);
               if (!failing) return written;
               rolledBack++;
               throw failed;
            })) as never);
         try {
            const location = source("1.0.0");
            await expect(
               env.getVersionService()!.publish(
                  PKG,
                  async (stagingPath) => {
                     await fs.promises.cp(location, stagingPath, {
                        recursive: true,
                     });
                  },
                  {
                     sourceLocation: location,
                     promotion: "on-publish",
                     contract: { location: hosted },
                     description: "new",
                  },
               ),
            ).rejects.toThrow(failed.message);
            expect(binds).toHaveBeenCalledTimes(1);
            expect(rolledBack).toBe(at === "before it writes" ? 0 : 1);
         } finally {
            binds.mockRestore();
            transactions.mockRestore();
         }
         expect(await held()).toEqual(before);
         const cached = env.getVersionService()!.cache.peek(PKG, "1.0.0");
         expect(cached?.getInputContract()?.capturedAt).not.toBe(HOSTED_AT);
         for (const served of [env, await newEnvironment()]) {
            const contract = (
               await version(served, "1.0.0")
            ).getInputContract();
            expect(contract).toBeDefined();
            expect(contract?.capturedAt).not.toBe(HOSTED_AT);
         }
      },
   );

   it("keeps its previous location when the manifest bind naming a new one fails", async () => {
      const env = await newEnvironment();
      const first = await publish(env, source("1.0.0"));
      const hosted = path.join(envPath, "hosted-contract.json");
      fs.writeFileSync(hosted, JSON.stringify(first.inputsAnswer().contract));
      await expect(
         env
            .getVersionService()!
            .setManifest(
               PKG,
               "1.0.0",
               path.join(envPath, "absent-manifest.json"),
               { location: hosted },
            ),
      ).rejects.toThrow();
      const row = await store.getVersionContract(ENV_ID, PKG, "1.0.0");
      expect(row?.contract).not.toBeNull();
      expect(row?.contractLocation).toBeNull();
      // A bind that succeeds (to no manifest: serves live) records it.
      await env
         .getVersionService()!
         .setManifest(PKG, "1.0.0", null, { location: hosted });
      expect(
         (await store.getVersionContract(ENV_ID, PKG, "1.0.0"))
            ?.contractLocation,
      ).toBe(hosted);
   });

   it("puts back the verdicts kept for the location it restores", async () => {
      const env = await newEnvironment();
      const first = await publish(env, source("1.0.0"));
      const row = (await repo.getVersion(ENV_ID, PKG, "1.0.0"))!;
      const one = path.join(envPath, "contract-1.json");
      fs.writeFileSync(one, JSON.stringify(first.inputsAnswer().contract));
      const lastVerdicts = versionSlotField<unknown>(env, {
         get: (slot) => slot.inputs.lastVerdicts,
         set: (slot, value) => {
            slot.inputs.lastVerdicts = value as never;
         },
      });
      const key = JSON.stringify([PKG, "1.0.0"]);
      const accepted = { contentHash: row.contentHash, verdicts: new Map() };
      lastVerdicts.set(key, accepted);
      const restore = await env.recordVersionContractLocation(PKG, row, one);
      // A load against the placement's location keeps its own verdicts.
      lastVerdicts.set(key, {
         contentHash: row.contentHash,
         verdicts: new Map(),
      });
      await restore();
      expect(lastVerdicts.get(key)).toBe(accepted);
   });

   it("restores only the location its own request recorded, never a newer one", async () => {
      const env = await newEnvironment();
      const first = await publish(env, source("1.0.0"));
      const row = (await repo.getVersion(ENV_ID, PKG, "1.0.0"))!;
      const captured = await store.getWholeVersionContract!(
         ENV_ID,
         PKG,
         "1.0.0",
      );
      expect(captured).not.toBeNull();
      const one = path.join(envPath, "contract-1.json");
      const two = path.join(envPath, "contract-2.json");
      for (const file of [one, two]) {
         fs.writeFileSync(file, JSON.stringify(first.inputsAnswer().contract));
      }
      const restoreOne = await env.recordVersionContractLocation(PKG, row, one);
      // Another request records its location before the first fails.
      await env.recordVersionContractLocation(PKG, row, two);
      await restoreOne();
      expect(
         (await store.getVersionContract(ENV_ID, PKG, "1.0.0"))
            ?.contractLocation,
      ).toBe(two);
      // A restore whose own write still stands puts the earlier one back.
      const restoreTwo = await env.recordVersionContractLocation(PKG, row, one);
      await restoreTwo();
      expect(
         (await store.getVersionContract(ENV_ID, PKG, "1.0.0"))
            ?.contractLocation,
      ).toBe(two);
      // A row the capture filled keeps its contract when restored.
      expect(
         await store.getWholeVersionContract!(ENV_ID, PKG, "1.0.0"),
      ).toEqual(captured);
   });

   it("refuses a reload resolved for content the version no longer holds, recording nothing", async () => {
      const env = await newEnvironment();
      const first = await publish(env, source("1.0.0"));
      const row = (await repo.getVersion(ENV_ID, PKG, "1.0.0"))!;
      const located = path.join(envPath, "contract-stale.json");
      fs.writeFileSync(located, JSON.stringify(first.inputsAnswer().contract));
      await expect(
         env.reloadVersionInputs(
            PKG,
            { ...row, contentHash: "content-resolved-before" },
            { contract: { location: located } },
         ),
      ).rejects.toMatchObject({ reason: "VERSION_CONFLICT" });
      expect(
         (await store.getVersionContract(ENV_ID, PKG, "1.0.0"))
            ?.contractLocation ?? null,
      ).toBeNull();
   });

   it("refuses, as the caller's, a contractLocation with nothing at it", async () => {
      const env = await newEnvironment();
      await expect(
         publish(env, source("1.0.0"), path.join(envPath, "absent.json")),
      ).rejects.toBeInstanceOf(BadRequestError);
   });

   describe("a contractLocation that holds no contract answers 424 CONTRACT_UNREADABLE", () => {
      const answered = (error: unknown) =>
         internalErrorToHttpError(error as Error, { log: false });
      const expectUnreadable = (error: unknown, message: RegExp) => {
         const answer = answered(error);
         expect(answer.status).toBe(424);
         expect(answer.json.reason).toBe("CONTRACT_UNREADABLE");
         expect(answer.json.message).toMatch(message);
         // No database error text, nor words that read as one.
         expect(JSON.stringify(answer.json)).not.toMatch(
            /does ?n[o']t exist|not found/i,
         );
      };

      it("on a placement (publish)", async () => {
         const absent = path.join(envPath, "absent.json");
         const error = await publish(
            await newEnvironment(),
            source("1.0.0"),
            absent,
         ).then(
            () => undefined,
            (e: unknown) => e,
         );
         expectUnreadable(error, /^No contract could be read at /);
      });

      it("on a manifest bind", async () => {
         const env = await newEnvironment();
         await publish(env, source("1.0.0"));
         const bad = path.join(envPath, "bind-not-json.json");
         fs.writeFileSync(bad, "not json");
         const error = await env
            .getVersionService()!
            .setManifest(PKG, "1.0.0", null, { location: bad })
            .then(
               () => undefined,
               (e: unknown) => e,
            );
         expectUnreadable(error, /is no contract that this release can read/);
      });

      it("on a reload", async () => {
         const env = await newEnvironment();
         await publish(env, source("1.0.0"));
         const row = (await repo.getVersion(ENV_ID, PKG, "1.0.0"))!;
         const error = await env
            .reloadVersionInputs(PKG, row, {
               contract: { location: path.join(envPath, "reload-absent.json") },
            })
            .then(
               () => undefined,
               (e: unknown) => e,
            );
         expectUnreadable(error, /^No contract could be read at /);
      });

      describe("a contractLocation that is a directory", () => {
         const directory = () => {
            const dir = path.join(envPath, "contract-dir");
            fs.mkdirSync(dir, { recursive: true });
            return dir;
         };
         const isDirectory = /^No contract could be read at /;

         it("on a placement (publish)", async () => {
            const error = await publish(
               await newEnvironment(),
               source("1.0.0"),
               directory(),
            ).then(
               () => undefined,
               (e: unknown) => e,
            );
            expectUnreadable(error, isDirectory);
         });

         it("on a manifest bind", async () => {
            const env = await newEnvironment();
            await publish(env, source("1.0.0"));
            const error = await env
               .getVersionService()!
               .setManifest(PKG, "1.0.0", null, { location: directory() })
               .then(
                  () => undefined,
                  (e: unknown) => e,
               );
            expectUnreadable(error, isDirectory);
         });

         it("on a reload", async () => {
            const env = await newEnvironment();
            await publish(env, source("1.0.0"));
            const row = (await repo.getVersion(ENV_ID, PKG, "1.0.0"))!;
            const error = await env
               .reloadVersionInputs(PKG, row, {
                  contract: { location: directory() },
               })
               .then(
                  () => undefined,
                  (e: unknown) => e,
               );
            expectUnreadable(error, isDirectory);
         });
      });

      it("but not on a location outside where this server reads, which answers 424 CONTRACT_LOCATION_NOT_ALLOWED", async () => {
         const env = await newEnvironment();
         await publish(env, source("1.0.0"));
         const row = (await repo.getVersion(ENV_ID, PKG, "1.0.0"))!;
         const error = await env
            .reloadVersionInputs(PKG, row, {
               contract: { location: path.join(root, "outside.json") },
            })
            .then(
               () => undefined,
               (e: unknown) => e,
            );
         const answer = answered(error);
         expect(answer.status).toBe(424);
         expect(answer.json.reason).toBe("CONTRACT_LOCATION_NOT_ALLOWED");
      });
   });

   it("refuses a contractLocation that holds no JSON", async () => {
      const bad = path.join(envPath, "not-json.json");
      fs.writeFileSync(bad, "{ not json");
      const env = await newEnvironment();
      await expect(publish(env, source("1.0.0"), bad)).rejects.toBeInstanceOf(
         BadRequestError,
      );
   });
});

describe("where a contractLocation may point", () => {
   it("refuses one outside the version's storage, an escape through .., and a symlink out", async () => {
      const outside = path.join(root, "outside.json");
      fs.writeFileSync(outside, "{}");
      const env = await newEnvironment();
      await expect(env.readContractLocationFor(outside)).rejects.toThrow(
         /outside where this server keeps versions' files/,
      );
      await expect(
         env.readContractLocationFor(`${envPath}/../outside.json`),
      ).rejects.toThrow(/may not contain \. or \.\. segments/);
      const link = path.join(envPath, "link.json");
      fs.symlinkSync(outside, link);
      await expect(env.readContractLocationFor(link)).rejects.toThrow(
         /outside where this server keeps versions' files/,
      );
   });

   it("is not widened by a manifestLocation the same request names", async () => {
      const attacker = path.join(root, "attacker");
      fs.mkdirSync(attacker, { recursive: true });
      const forms = (
         await publish(await newEnvironment(), source("1.0.0"))
      ).inputsAnswer().contract!;
      const planted = path.join(attacker, "contract.json");
      fs.writeFileSync(planted, JSON.stringify(forms));
      const env = await newEnvironment();
      // A publish naming a manifest beside it is still refused.
      const location = source("1.1.0");
      await expect(
         env.getVersionService()!.publish(
            PKG,
            async (stagingPath) => {
               await fs.promises.cp(location, stagingPath, { recursive: true });
            },
            {
               sourceLocation: location,
               promotion: "on-publish",
               manifestLocation: path.join(attacker, "manifest.json"),
               contract: { location: planted },
            },
         ),
      ).rejects.toBeInstanceOf(BadRequestError);
      // As is the direct read a dry run or a bind makes.
      await expect(env.readContractLocationFor(planted)).rejects.toThrow(
         /outside where this server keeps versions' files/,
      );
   });

   it("reads one under a configured root, which a request's manifestLocation still cannot widen", async () => {
      const kept = path.join(root, "host-contracts");
      const attacker = path.join(root, "attacker-2");
      fs.mkdirSync(kept, { recursive: true });
      fs.mkdirSync(attacker, { recursive: true });
      const forms = (
         await publish(await newEnvironment(), source("1.0.0"))
      ).inputsAnswer().contract!;
      const good = path.join(kept, "contract.json");
      const planted = path.join(attacker, "contract.json");
      fs.writeFileSync(good, JSON.stringify(forms));
      fs.writeFileSync(planted, JSON.stringify(forms));
      await withSettings(
         { env: { PUBLISHER_CONTRACT_LOCATION_ROOTS: kept } },
         async () => {
            const env = await newEnvironment();
            await expect(
               env.readContractLocationFor(good),
            ).resolves.toBeDefined();
            const location = source("1.2.0");
            await expect(
               env.getVersionService()!.publish(
                  PKG,
                  async (stagingPath) => {
                     await fs.promises.cp(location, stagingPath, {
                        recursive: true,
                     });
                  },
                  {
                     sourceLocation: location,
                     promotion: "on-publish",
                     manifestLocation: path.join(attacker, "manifest.json"),
                     contract: { location: planted },
                  },
               ),
            ).rejects.toBeInstanceOf(BadRequestError);
         },
      );
   });

   it("refuses an object-store location, which no configured root covers", async () => {
      const env = await newEnvironment();
      await expect(
         env.readContractLocationFor("gs://host-bucket/c.json"),
      ).rejects.toThrow(/no configured object-store root/);
      await expect(
         env.readContractLocationFor("s3://host-bucket/c.json"),
      ).rejects.toThrow(/no configured object-store root/);
   });

   it("reads the path it checked", async () => {
      const env = await newEnvironment();
      const forms = (await publish(env, source("1.0.0"))).inputsAnswer()
         .contract!;
      const inside = path.join(envPath, "kept-contract.json");
      fs.writeFileSync(inside, JSON.stringify(forms));
      const link = path.join(envPath, "kept-link.json");
      fs.symlinkSync(inside, link);
      const reads = spyOn(locations, "readContractLocation");
      try {
         expect(
            (await env.readContractLocationFor(link)).contract!.inputs.length,
         ).toBe(
            forms.schema.inputs instanceof Array
               ? (forms.schema.inputs as unknown[]).length
               : 0,
         );
         // The reader opens the target the check resolved, not the alias.
         expect(reads).toHaveBeenCalledTimes(1);
         expect(reads.mock.calls[0][0]).toBe(fs.realpathSync(inside));
      } finally {
         reads.mockRestore();
      }
   });
});

/** A package over two CSV tables in its own folder. */
function twoTables(version: string): string {
   const dir = path.join(root, "sources", `two-${version}`);
   writePackageFiles(
      dir,
      {
         "data/a.csv": "id,label\n1,a\n",
         "data/b.csv": "id,label\n1,b\n",
         "model.malloy": [
            "source: a is duckdb.table('data/a.csv')",
            "source: b is duckdb.table('data/b.csv')",
            "",
         ].join("\n"),
      },
      { manifest: { name: PKG, version } },
   );
   return dir;
}

/** The input whose handle is table `file` (a handle is the quoted path). */
const inputOf = (schema: Record<string, unknown>, file: string) =>
   (schema.inputs as Record<string, unknown>[]).find(
      (i) => i.handle === `'${file}'`,
   )!;

// A contract is decoded input by input (docs/inputs.md, §2 and item 26): after a
// format change, or a rollback across one, what this release cannot read is held
// to what its table holds at the load, with a warning.
describe("a contract this release cannot fully decode", () => {
   it("refuses a placement naming JSON that is not a contract, or a build manifest, with 424 CONTRACT_UNREADABLE", async () => {
      const env = await newEnvironment();
      for (const [name, body] of [
         ["empty.json", {}],
         ["hello.json", { hello: "world" }],
         ["manifest.json", { builtAt: "2026-01-01T00:00:00Z", entries: {} }],
         ["no-format.json", { schema: { capturedAt: "x", inputs: [] } }],
      ] as const) {
         const bad = path.join(envPath, name);
         fs.writeFileSync(bad, JSON.stringify(body));
         const error = await publish(env, twoTables("2.0.0"), bad).catch(
            (e: unknown) => e,
         );
         const answer = internalErrorToHttpError(error as Error, {
            log: false,
         });
         expect(answer.status).toBe(424);
         expect(answer.json.reason).toBe("CONTRACT_UNREADABLE");
      }
   });

   it("refuses a placement naming a contract whose declared type the check cannot declare, as 0.25 did", async () => {
      const env = await newEnvironment();
      const forms = (await publish(env, twoTables("1.0.0"))).inputsAnswer()
         .contract!;
      const schema = structuredClone(forms.schema) as Record<string, unknown>;
      (schema.inputs as unknown[]).push({
         connectionName: "duckdb",
         handle: "events",
         kind: "virtual",
         origin: "declared",
         columns: [],
         schema: { fields: [{ name: "payload", type: "json" }] },
      });
      const located = path.join(envPath, "unchecked-contract.json");
      fs.writeFileSync(located, JSON.stringify({ ...forms, schema }));
      const error = await publish(env, twoTables("2.0.0"), located).catch(
         (e: unknown) => e,
      );
      const answer = internalErrorToHttpError(error as Error, { log: false });
      expect(answer.status).toBe(424);
      expect(answer.json.reason).toBe("CONTRACT_UNREADABLE");
      expect(answer.json.message).toContain("events on duckdb");
      expect(answer.json.message).toContain("payload");
   });

   it("answers GET …/contract with the inputs a stored contract holds that this release reads", async () => {
      await publish(await newEnvironment(), twoTables("1.0.0"));
      const row = await store.getVersionContract(ENV_ID, PKG, "1.0.0");
      const stored = JSON.parse(row!.contract!) as Record<string, unknown>;
      inputOf(stored, "data/a.csv").kind = "a-kind-from-a-later-release";
      await db.run(
         `UPDATE version_contracts SET contract = ?
          WHERE environment_id = ? AND package_name = ? AND version_id = ?`,
         [JSON.stringify(stored), ENV_ID, PKG, "1.0.0"],
      );
      await moveOldContracts(db);
      const env = await newEnvironment();
      const answer = await new VersionController({
         getEnvironment: async () => env,
      } as unknown as ConstructorParameters<
         typeof VersionController
      >[0]).getContract("testEnv", PKG, "1.0.0");
      expect(answer.origin).toBe("captured");
      expect(
         (answer.schema.inputs as { handle: string }[]).map((i) => i.handle),
      ).toEqual(["'data/b.csv'"]);
   });

   it("answers GET …/contract 404 for a host's file that lacks an input and is gone, not the capture before it", async () => {
      await publish(await newEnvironment(), source("1.0.0"));
      const content = (await repo.getVersion(ENV_ID, PKG, "1.0.0"))!;
      const file = JSON.stringify({ schema: { formatVersion: 1, inputs: [] } });
      await store.nameVersionContract!(
         ENV_ID,
         PKG,
         "1.0.0",
         content.contentHash,
         {
            file,
            hash: sha256Hex(file),
            location: path.join(envPath, "gone.json"),
            inputsHash: null,
         },
      );
      const env = await newEnvironment();
      await expect(
         new VersionController({
            getEnvironment: async () => env,
         } as unknown as ConstructorParameters<
            typeof VersionController
         >[0]).getContract("testEnv", PKG, "1.0.0"),
      ).rejects.toMatchObject({ name: "VersionContractNotFoundError" });
   });
});

describe("a contract that this release cannot use", () => {
   const UNCHECKED = {
      formatVersion: 1,
      capturedAt: "2026-12-12T00:00:00.000Z",
      inputs: [
         {
            connectionName: "duckdb",
            handle: "events",
            kind: "virtual",
            origin: "declared",
            columns: [],
            schema: { fields: [{ name: "payload", type: "json" }] },
         },
      ],
   };

   /** What a query of the version hears, on a server that starts now, and what /status says. */
   async function answerOf() {
      const env = await newEnvironment();
      const ask = () =>
         env
            .getPackage(parsePackageName(PKG), false, {
               versionId: VersionRef.parse("1.0.0"),
            })
            .then(
               () => "answers" as const,
               (error: Error) =>
                  internalErrorToHttpError(error, { log: false }),
            );
      const answer = await ask();
      const status = await env.describeServingState(
         PKG,
         VersionRef.parse("1.0.0"),
      );
      return { env, ask, answer, status };
   }

   it("names a table to the operator alone, and a handle of the author's to whoever asks", async () => {
      await publish(await newEnvironment(), twoTables("1.0.0"));
      const row = await store.getVersionContract(ENV_ID, PKG, "1.0.0");
      const stored = JSON.parse(row!.contract!) as Record<string, unknown>;
      inputOf(stored, "data/a.csv").kind = "a-kind-from-a-later-release";
      (stored.inputs as unknown[]).push({
         connectionName: "duckdb",
         handle: "events",
         kind: "virtual",
         origin: "declared",
         columns: "none",
      });
      for (const set of [
         ["contract = ?, contract_file = NULL", JSON.stringify(stored)],
         ["contract_file = ?", JSON.stringify({ schema: stored })],
      ]) {
         await db.run(
            `UPDATE version_contracts SET ${set[0]}
             WHERE environment_id = ? AND package_name = ? AND version_id = ?`,
            [set[1], ENV_ID, PKG, "1.0.0"],
         );
         await moveOldContracts(db);
         const warn = spyOn(logger, "warn");
         const { answer, status } = await answerOf();
         const logged = JSON.stringify(warn.mock.calls);
         warn.mockRestore();
         const { message } = (answer as { json: { message: string } }).json;
         expect(answer).toMatchObject({ status: 424 });
         expect(message).toContain("an input on duckdb (");
         expect(message).toContain("events on duckdb (");
         expect(JSON.stringify([answer, status])).not.toContain("a.csv");
         expect(logged).toContain("a.csv");
      }
   });

   it("keeps the version from loading, and names the input and the column", async () => {
      await publish(await newEnvironment(), source("1.0.0"));
      for (const set of [
         ["contract = ?, contract_file = NULL", JSON.stringify(UNCHECKED)],
         ["contract_file = ?", JSON.stringify({ schema: UNCHECKED })],
      ]) {
         await db.run(
            `UPDATE version_contracts SET ${set[0]}
             WHERE environment_id = ? AND package_name = ? AND version_id = ?`,
            [set[1], ENV_ID, PKG, "1.0.0"],
         );
         await moveOldContracts(db);
         const { answer, status } = await answerOf();
         expect(answer).toMatchObject({
            status: 424,
            json: {
               reason: "CONTRACT_UNREADABLE",
               detail: { reason: "format_unsupported" },
            },
         });
         const message = (answer as { json: { message: string } }).json.message;
         expect(message).toContain(`Version 1.0.0 of package ${PKG}`);
         expect(message).toContain("events on duckdb");
         expect(message).toContain("payload");
         expect(message).toContain("publish a new version");
         expect(message).not.toMatch(/reload/i);
         expect(status).toMatchObject({
            loaded: false,
            notLoadedReason: "load_failed",
            notLoadedMessage: message,
         });
      }
   });

   it("of a host is one to mend where nothing or no contract is there, and answers once it is", async () => {
      const first = await publish(await newEnvironment(), source("1.0.0"));
      const forms = JSON.stringify(first.inputsAnswer().contract!);
      const hosted = path.join(envPath, "hosted-contract.json");
      fs.writeFileSync(hosted, forms);
      await db.run(
         `UPDATE version_contracts
          SET contract = NULL, contract_file = NULL, contract_location = ?
          WHERE environment_id = ? AND package_name = ? AND version_id = ?`,
         [hosted, ENV_ID, PKG, "1.0.0"],
      );
      for (const [text, why] of [
         ["not a contract", "format_unsupported"],
         [undefined, "not_found"],
      ] as const) {
         fs.rmSync(hosted, { force: true });
         if (text) fs.writeFileSync(hosted, text);
         const { answer, ask } = await answerOf();
         expect(answer).toMatchObject({
            status: 424,
            json: { reason: "CONTRACT_UNREADABLE", detail: { reason: why } },
         });
         fs.writeFileSync(hosted, forms);
         for (let i = 0; i < 50 && (await ask()) !== "answers"; i++) {
            await Bun.sleep(20);
         }
         expect(await ask()).toBe("answers");
         // As before, for the next.
         await db.run(
            `UPDATE version_contracts SET contract = NULL, contract_file = NULL
             WHERE environment_id = ? AND package_name = ? AND version_id = ?`,
            [ENV_ID, PKG, "1.0.0"],
         );
      }
   });

   it("that a later release wrote stays as it is, says what holds the version meanwhile, and is used again by a release that reads it", async () => {
      await publish(await newEnvironment(), source("1.0.0"));
      const inContract = async (formatVersion: number) => {
         const row = await store.getWholeVersionContract!(ENV_ID, PKG, "1.0.0");
         const forms = JSON.parse(row!.file);
         forms.schema.formatVersion = formatVersion;
         forms.schema.capturedAt = "2001-01-01T00:00:00.000Z";
         await db.run(
            `UPDATE version_contracts SET contract_file = ?
             WHERE environment_id = ? AND package_name = ? AND version_id = ?`,
            [JSON.stringify(forms), ENV_ID, PKG, "1.0.0"],
         );
      };
      const rows = () =>
         db.all(`SELECT * FROM version_contracts WHERE package_name = ?`, [
            PKG,
         ]);
      const first = await store.getWholeVersionContract!(ENV_ID, PKG, "1.0.0");
      await inContract(999);
      const before = await rows();

      const env = await newEnvironment();
      const older = await version(env, "1.0.0");
      expect(older.getInputContract()?.capturedAt).not.toBe(
         "2001-01-01T00:00:00.000Z",
      );
      const [told] = env.inputFindingsForStatus()[0]!.findings;
      expect(told).toMatchObject({
         code: "load-contract-unreadable",
         severity: "warn",
         why: expect.stringMatching(
            /later release .* held to what its tables hold/,
         ),
      });
      await env.reloadVersionInputs(
         PKG,
         (await repo.getVersion(ENV_ID, PKG, "1.0.0"))!,
         {},
      );
      expect(await rows()).toEqual(before);

      await inContract(JSON.parse(first!.file).schema.formatVersion);
      const upgraded = await version(await newEnvironment(), "1.0.0");
      expect(upgraded.getInputContract()?.capturedAt).toBe(
         "2001-01-01T00:00:00.000Z",
      );
      expect(upgraded.getInputFindings()).toEqual([]);
   });

   it("is tried again, with 503, where its storage does not answer now", async () => {
      await publish(await newEnvironment(), source("1.0.0"));
      const hosted = path.join(envPath, "away.json");
      await db.run(
         `UPDATE version_contracts
          SET contract = NULL, contract_file = NULL, contract_location = ?
          WHERE environment_id = ? AND package_name = ? AND version_id = ?`,
         [hosted, ENV_ID, PKG, "1.0.0"],
      );
      const away = spyOn(
         Environment.prototype,
         "readContractLocationFor",
      ).mockRejectedValue(new Error("connect ETIMEDOUT"));
      try {
         const { answer } = await answerOf();
         expect(answer).toMatchObject({ status: 503 });
      } finally {
         away.mockRestore();
      }
   });
});

describe("a binding record on a host's placement that names no contractLocation", () => {
   const RECORD = {
      generation: 1,
      handles: [
         {
            connectionName: "duckdb",
            handle: "sql:numbers",
            verdict: "refused",
            reason: "refused",
         },
      ],
   } as never;

   it("is passed over with a warning, now and at each load, and the version is placed", async () => {
      const env = await newEnvironment();
      const location = source("1.0.0");
      const manifest = path.join(root, "manifest.json");
      fs.writeFileSync(
         manifest,
         JSON.stringify({ builtAt: new Date().toISOString(), entries: {} }),
      );
      const place = async () =>
         (
            await env.getVersionService()!.publish(
               PKG,
               async (stagingPath) => {
                  await fs.promises.cp(location, stagingPath, {
                     recursive: true,
                  });
               },
               {
                  sourceLocation: location,
                  promotion: "on-publish",
                  manifestLocation: manifest,
                  bindingRecord: RECORD,
               },
            )
         ).loaded;
      const told = (pkg: Package) =>
         pkg
            .getInputFindings()
            .filter((f) => f.code === "load-binding-record-passed-over");
      // A new version, then one that is its host's.
      for (const placed of [await place(), await place()]) {
         expect(placed.refusedInputCount()).toBe(0);
         expect(told(placed)).toMatchObject([
            { severity: "warn", detail: { generation: 1 } },
         ]);
         expect(env.appliedGenerationOf(PKG, "1.0.0")).toBeNull();
      }
      expect(
         env.inputFindingsForStatus()[0]?.findings.map((f) => f.code),
      ).toContain("load-binding-record-passed-over");
      unloadVersion(env, PKG, "1.0.0");
      expect(told(await version(env, "1.0.0"))).toHaveLength(1);
   });
});

describe("a stored table a bind kept, widened", () => {
   it("is reported as load-type-field-widened on /status, as an input's widening is", async () => {
      const env = await newEnvironment();
      const loaded = await publish(env, source("1.0.0"));
      const widened = spyOn(
         loaded.materialization().binding,
         "widenedTables",
      ).mockReturnValue([
         {
            sourceEntityId: "addr1",
            tableName: "orders_t",
            sourceName: "orders",
            columns: ["id"],
            detectedAt: "2026-12-01T00:00:00.000Z",
         },
         {
            sourceEntityId: "addr2",
            tableName: "items_t",
            sourceName: "items",
            columns: ["qty"],
            detectedAt: "2026-12-01T00:00:00.000Z",
         },
      ]);
      try {
         const findings = loaded
            .getInputFindings()
            .filter((f) => f.code === "load-type-field-widened");
         expect(findings[0]).toMatchObject({
            severity: "warn",
            location: { sourceName: "orders" },
            detail: { tableName: "orders_t", tableColumns: ["id"] },
            // Stamped when the bind found it, not when it is read.
            detectedAt: "2026-12-01T00:00:00.000Z",
         });
         // One finding per table, each with its own id.
         expect(new Set(findings.map((f) => f.id)).size).toBe(2);
         expect(
            env.inputFindingsForStatus()[0]?.findings.map((f) => f.code),
         ).toContain("load-type-field-widened");
      } finally {
         widened.mockRestore();
      }
   });
});

describe("what a version's binding check reports", () => {
   /** A package over a CSV in its own folder, so a test can change its data. */
   function csvSource(version: string): string {
      const dir = path.join(root, "sources", `csv-${version}`);
      writePackageFiles(
         dir,
         {
            "data/t.csv": "id,label,extra\n1,a,x\n",
            "model.malloy": "source: t is duckdb.table('data/t.csv')\n",
         },
         { manifest: { name: PKG, version } },
      );
      return dir;
   }

   it("warns load-contract-large on the publish answer, above the setting", async () => {
      await withSettings(
         { env: { PUBLISHER_CONTRACT_LARGE_COLUMNS: "2" } },
         async () => {
            const published = await publish(
               await newEnvironment(),
               csvSource("1.0.0"),
            );
            const warnings = published.getPackageMetadata().warnings ?? [];
            expect(warnings.map((w) => w.code)).toContain(
               "load-contract-large",
            );
         },
      );
   });
});

describe("a bounded location read", () => {
   it("refuses a file past its cap while reading it", async () => {
      const { readLocationBounded, LocationTooLargeError } = await import(
         "../materialization"
      );
      const big = path.join(root, "big.json");
      fs.writeFileSync(big, "x".repeat(200_000));
      await expect(
         readLocationBounded(big, { maxBytes: 1024, timeoutMs: 5_000 }),
      ).rejects.toBeInstanceOf(LocationTooLargeError);
      expect(
         (
            await readLocationBounded(big, {
               maxBytes: 300_000,
               timeoutMs: 5_000,
            })
         ).byteLength,
      ).toBe(200_000);
   });
});

describe("GET …/versions/{v}/contract: the contract this server holds", () => {
   const controllerOf = (env: Environment) =>
      new VersionController({
         getEnvironment: async () => env,
      } as unknown as ConstructorParameters<typeof VersionController>[0]);
   const answered = (error: unknown) =>
      internalErrorToHttpError(error as Error, { log: false });

   /** A version a host owns, with no contract stored, as one published before contracts. */
   async function hostVersion() {
      const first = await publish(await newEnvironment(), source("1.0.0"));
      await repo.markVersionHostOwned(ENV_ID, PKG, "1.0.0");
      await store.deleteVersionContract(ENV_ID, PKG, "1.0.0");
      const row = (await repo.getVersion(ENV_ID, PKG, "1.0.0"))!;
      return { forms: first.inputsAnswer().contract!, row };
   }

   it("answers a standalone version's own capture with origin captured", async () => {
      await publish(await newEnvironment(), source("1.0.0"));
      const stored = (await store.getVersionContract(ENV_ID, PKG, "1.0.0"))!;
      const answer = await controllerOf(await newEnvironment()).getContract(
         "testEnv",
         PKG,
         "1.0.0",
      );
      expect(answer.origin).toBe("captured");
      expect(withReadings(answer.schema)).toEqual(
         withReadings(JSON.parse(stored.contract!)),
      );
      expect(answer.contractsMalloy).toContain("answer :: number");
   });

   it("answers the contract at a host's recorded location with origin host, and the new one after the location changes", async () => {
      const { forms, row } = await hostVersion();
      const env = await newEnvironment();
      const first = path.join(envPath, "host-a.json");
      fs.writeFileSync(first, JSON.stringify(forms));
      await env.recordVersionContractLocation(PKG, row, first);
      const a = await controllerOf(env).getContract("testEnv", PKG, "1.0.0");
      expect(a.origin).toBe("host");
      expect(withReadings(a.schema)).toEqual(withReadings(forms.schema));

      const marked = {
         ...forms,
         schema: { ...forms.schema, capturedAt: "2001-01-01T00:00:00.000Z" },
      };
      const second = path.join(envPath, "host-b.json");
      fs.writeFileSync(second, JSON.stringify(marked));
      await env.recordVersionContractLocation(PKG, row, second);
      const b = await controllerOf(env).getContract("testEnv", PKG, "1.0.0");
      expect(b.origin).toBe("host");
      expect(b.schema.capturedAt).toBe("2001-01-01T00:00:00.000Z");
   });

   it("answers 404 with no reason for a version with none, and VERSION_NOT_FOUND for an unknown version", async () => {
      await hostVersion();
      const controller = controllerOf(await newEnvironment());
      const none = answered(
         await controller.getContract("testEnv", PKG, "1.0.0").catch((e) => e),
      );
      expect(none.status).toBe(404);
      expect(none.json.reason).toBeUndefined();
      expect(String(none.json.message)).toContain("has no stored contract");
      expect(none.json.missingInputs).toEqual([]);
      const unknown = answered(
         await controller.getContract("testEnv", PKG, "9.9.9").catch((e) => e),
      );
      expect(unknown.status).toBe(404);
      expect(unknown.json.reason).toBe("VERSION_NOT_FOUND");
   });

   it("answers the file that the store keeps, with the hash of its bytes, for a host's version too", async () => {
      const { forms } = await hostVersion();
      const { content_hash: contentHash } = (await db.get<{
         content_hash: string;
      }>("SELECT content_hash FROM versions", []))!;
      const get = async () =>
         controllerOf(await newEnvironment()).getContract(
            "testEnv",
            PKG,
            "1.0.0",
         );
      await store.keepWholeVersionContract!(ENV_ID, PKG, "1.0.0", contentHash, {
         text: JSON.stringify(forms.schema),
         inputsHash: "inputs",
         capturedAt: new Date("2026-12-25T10:00:00.000Z"),
      });
      const captured = await get();
      expect(captured).toMatchObject({
         origin: "captured",
         capturedAt: "2026-12-25T10:00:00.000Z",
         contractHash: sha256Hex(captured.contractFile!),
      });
      // The form that every release from 0.30.0 reads at a location.
      expect(JSON.parse(captured.contractFile!)).toEqual({
         schema: forms.schema,
      });

      // A host's file in its own spacing and key order keeps both, and its hash.
      const file = `${JSON.stringify({ note: "ours", schema: forms.schema }, null, 3)}\n`;
      await store.nameVersionContract!(ENV_ID, PKG, "1.0.0", contentHash, {
         file,
         hash: sha256Hex(file),
         location: "https://files.example.com/c.json",
         inputsHash: "inputs",
      });
      const named = await get();
      expect(named).toMatchObject({
         origin: "host",
         contractFile: file,
         contractHash: sha256Hex(file),
         capturedAt: forms.schema.capturedAt as string,
      });
      expect(named.contractHash).not.toBe(captured.contractHash);
   });

   it("answers 404 for a stored capture of other content", async () => {
      await publish(await newEnvironment(), source("1.0.0"));
      await db.run(
         `UPDATE version_contracts SET content_hash = 'other-content'
          WHERE environment_id = ? AND package_name = ? AND version_id = ?`,
         [ENV_ID, PKG, "1.0.0"],
      );
      const error = await controllerOf(await newEnvironment())
         .getContract("testEnv", PKG, "1.0.0")
         .catch((e) => e);
      expect(answered(error).status).toBe(404);
   });

   it("answers an archived version's contract", async () => {
      await publish(await newEnvironment(), source("1.0.0"));
      const env = await newEnvironment();
      await publish(env, source("1.1.0"));
      await env.getVersionService()!.setArchived(PKG, "1.0.0", true);
      expect((await repo.getVersion(ENV_ID, PKG, "1.0.0"))?.archived).toBe(
         true,
      );
      const answer = await controllerOf(env).getContract(
         "testEnv",
         PKG,
         "1.0.0",
      );
      expect(answer.origin).toBe("captured");
   });

   it("loads, compiles and writes nothing: a version not loaded stays unloaded", async () => {
      await publish(await newEnvironment(), source("1.0.0"));
      const env = await newEnvironment();
      const versions = env.getVersionService()!;
      expect(versions.cache.peek(PKG, "1.0.0")).toBeUndefined();
      const compiles = spyOn(PackageLoadPool.prototype, "makeSaves");
      const makes = spyOn(PackageClass, "ofVersion");
      const loads = spyOn(versions, "getLoaded");
      const writes = spyOn(store, "putCapturedVersionContract");
      const locates = spyOn(store, "setVersionContractLocation");
      try {
         const answer = await controllerOf(env).getContract(
            "testEnv",
            PKG,
            "1.0.0",
         );
         expect(answer.origin).toBe("captured");
         expect(compiles).not.toHaveBeenCalled();
         expect(makes).not.toHaveBeenCalled();
         expect(loads).not.toHaveBeenCalled();
         expect(writes).not.toHaveBeenCalled();
         expect(locates).not.toHaveBeenCalled();
      } finally {
         compiles.mockRestore();
         makes.mockRestore();
         loads.mockRestore();
         writes.mockRestore();
         locates.mockRestore();
      }
      expect(versions.cache.peek(PKG, "1.0.0")).toBeUndefined();
   });
});
