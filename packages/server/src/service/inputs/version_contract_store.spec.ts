// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Where a published version's input contract lives (docs/inputs.md, §2):
// standalone, in publisher.db, captured by the version's publish and read by
// its later loads; behind a host, at the `contractLocation` a placement names,
// read in place of a capture; and the host's one-time capture load.
import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import {
   BadRequestError,
   ConflictError,
   InputsRefusedError,
   internalErrorToHttpError,
   PackageAdmissionRefusedError,
} from "../../errors";
import type { DuckDBConnection } from "../../storage/duckdb/DuckDBConnection";
import type {
   ResourceRepository,
   VersionContractStore,
} from "../../storage/DatabaseInterface";
import {
   disposeTempStorage,
   openTempStorage,
} from "../../test_helpers/temp_storage";
import { inputChecksSettled } from "../../test_helpers/input_checks";
import { writePackageFiles } from "../../test_helpers/temp_package";
import { Environment, holdsTableRefusal } from "../environment/environment";
import {
   holdsIncompleteUpstreamCheck,
   refusedRecheckDelay,
} from "../environment/refusal_recheck";
import * as locations from "./contract_location";
import { parsePackageName, VersionRef } from "../core/identity";
import { withSettings } from "../../test_helpers/settings_env";
import { Package as PackageClass } from "../package/package";
import { VersionController } from "../../controller/version.controller";
import { MISSING_CONFIRM_DELAY_MS } from "../package/load/check_reads";
import type { Package } from "../package/package";
import { unrecordedAudit } from "../governance/access_record";
import { contractsMalloyText, type VersionContract } from "./contract";
import {
   peekVersionSlot,
   versionSlotField,
   versionSlotOf,
} from "../../test_helpers/version_slot_state";
import { LEGACY_HOST } from "../versions/version_owner";

/** `<package>@<version>`, as the environment's per-version maps keyed it. */
function splitKey(key: string): [string, string] {
   const at = key.lastIndexOf("@");
   return [key.slice(0, at), key.slice(at + 1)];
}

const ENV_ID = "env-1";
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
         ...(contractLocation ? { contractLocation } : {}),
      },
   );
   await inputChecksSettled(env, PKG, loaded.getVersionId()!);
   return loaded;
}

/** The version, loaded, once the background check of its inputs has ended. */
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
      expect(JSON.parse(row!.contract!)).toEqual(captured);
      // The text is regenerated from `contract` (RETIRED_COLUMNS, #2851), and
      // the capture time is inside it: `captured_at` is written only beside a
      // `contract_file`.
      expect(
         await db.get(
            `SELECT contracts_malloy, captured_at FROM version_contracts
             WHERE environment_id = ? AND package_name = ? AND version_id = ?`,
            [ENV_ID, PKG, "1.0.0"],
         ),
      ).toEqual({ contracts_malloy: null, captured_at: null });

      // A restart: the version compiles from its registry row, with the
      // contract it stored, and captures none.
      const restarted = await version(await newEnvironment(), "1.0.0");
      expect(restarted.getInputContract()).toEqual(captured);
      expect(restarted.capturedInputContract()).toBe(false);
      expect(restarted.inputsAnswer().contract).toBeUndefined();
   });

   it("is not read for content other than the one it was captured from", async () => {
      await publish(await newEnvironment(), source("1.0.0"));
      const row = (await store.getVersionContract(ENV_ID, PKG, "1.0.0"))!;
      const marked = {
         ...JSON.parse(row.contract!),
         capturedAt: "2001-01-01T00:00:00.000Z",
      };
      // A row left for other content (a version deleted and published
      // again under its id): written past the store's version check.
      await db.run(
         `UPDATE version_contracts SET content_hash = 'other-content', contract = ?
          WHERE environment_id = ? AND package_name = ? AND version_id = ?`,
         [JSON.stringify(marked), ENV_ID, PKG, "1.0.0"],
      );
      const restarted = await version(await newEnvironment(), "1.0.0");
      expect(restarted.capturedInputContract()).toBe(true);
      expect(restarted.getInputContract()?.capturedAt).not.toBe(
         marked.capturedAt,
      );
   });

   it("reports load-input-type-unchecked, naming the input and its columns, when a stored contract declares a type the check cannot declare", async () => {
      await publish(await newEnvironment(), source("1.0.0"));
      // A declared input whose type holds a json column: the check file
      // cannot declare it, so the contract is refused whole.
      const unchecked = {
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
      await db.run(
         `UPDATE version_contracts SET contract = ?
          WHERE environment_id = ? AND package_name = ? AND version_id = ?`,
         [JSON.stringify(unchecked), ENV_ID, PKG, "1.0.0"],
      );
      const env = await newEnvironment();
      const restarted = await version(env, "1.0.0");
      const findings = restarted.getInputFindings();
      expect(findings.map((f) => f.code)).toEqual([
         "load-input-type-unchecked",
      ]);
      expect(findings[0]).toMatchObject({
         severity: "warn",
         cause: "contract",
         detail: { virtualName: "events", tableColumns: ["payload"] },
      });
      expect(findings[0].why).toContain("no input checks");
      // It surfaces on /status, in the caller's form.
      expect(
         env.inputFindingsForStatus()[0]?.findings.map((f) => f.code),
      ).toEqual(["load-input-type-unchecked"]);
      // Compiled live, never re-captured on its own.
      expect(restarted.capturedInputContract()).toBe(false);
   });

   it("is not kept for a publish refused after its load", async () => {
      const env = await newEnvironment();
      const location = source("1.0.0");
      await expect(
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
      ).rejects.toThrow(/refused by the publish checks/);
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

   it("is kept by a strict capture when its first write was lost, and answered from the store once kept", async () => {
      const env = await newEnvironment();
      const published = await publish(env, source("1.0.0"));
      expect(published.capturedInputContract()).toBe(true);
      // The write the publish made is lost (as a store that failed it).
      await store.deleteVersionContract(ENV_ID, PKG, "1.0.0");
      const row = (await repo.getVersion(ENV_ID, PKG, "1.0.0"))!;
      const answer = await env.captureVersionContract(PKG, row);
      expect(answer.contract).toBeDefined();
      expect(
         JSON.parse(
            (await store.getVersionContract(ENV_ID, PKG, "1.0.0"))!.contract!,
         ),
      ).toEqual(answer.contract!.schema);
      // Kept: a second capture load answers it again, and captures nothing.
      const writes = spyOn(store, "putCapturedVersionContract");
      try {
         expect((await env.captureVersionContract(PKG, row)).contract).toEqual(
            answer.contract,
         );
         expect(writes).not.toHaveBeenCalled();
      } finally {
         writes.mockRestore();
      }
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
      expect(placed.capturedInputContract()).toBe(false);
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

   it("runs the capture load for a version whose recorded location can no longer be read, and refuses it while the location reads", async () => {
      const first = await publish(await newEnvironment(), source("1.0.0"));
      const hosted = path.join(envPath, "hosted-lost.json");
      fs.writeFileSync(hosted, JSON.stringify(first.inputsAnswer().contract));
      await publish(await newEnvironment(), source("1.1.0"), hosted);
      const row = (await repo.getVersion(ENV_ID, PKG, "1.1.0"))!;
      const capture = (env: Environment) =>
         env.captureVersionContract(PKG, {
            versionId: "1.1.0",
            contentHash: row.contentHash,
            hostOwned: true,
         });
      await expect(capture(await newEnvironment())).rejects.toBeInstanceOf(
         BadRequestError,
      );
      // The host's object is gone: the version compiles live, unchecked,
      // and its capture load is how it is captured again.
      fs.writeFileSync(hosted, "not a contract");
      const answer = await capture(await newEnvironment());
      expect(answer.contract).toBeDefined();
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

   it("drops a copy a read loaded against a placement's location when the placement fails", async () => {
      const env = await newEnvironment();
      const first = await publish(env, source("1.0.0"));
      const hosted = path.join(envPath, "hosted-read-during.json");
      fs.writeFileSync(hosted, JSON.stringify(first.inputsAnswer().contract));
      // A read loads the version while the placement runs, then the
      // placement fails before its own load.
      const write = spyOn(repo, "setVersionManifestPath").mockImplementation(
         async () => {
            const during = await version(env, "1.0.0");
            expect(during.getLoadedContractLocation()).toBe(hosted);
            throw new Error("manifest write failed");
         },
      );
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
                  contractLocation: hosted,
                  manifestLocation: path.join(envPath, "manifest.json"),
               },
            ),
         ).rejects.toThrow(/manifest write failed/);
      } finally {
         write.mockRestore();
      }
      const cached = env.getVersionService()!.cache.peek(PKG, "1.0.0");
      expect(cached?.getLoadedContractLocation()).not.toBe(hosted);
   });

   it("never answers a placement with a cold load that read the location before it", async () => {
      const first = await publish(await newEnvironment(), source("1.0.0"));
      const env = await newEnvironment();
      const hosted = path.join(envPath, "hosted-cold.json");
      fs.writeFileSync(hosted, JSON.stringify(first.inputsAnswer().contract));
      // A cold read reads the version's contract state, then waits.
      const internals = env as unknown as {
         versionContractFor(...args: unknown[]): Promise<unknown>;
      };
      const original = internals.versionContractFor.bind(env);
      let release!: () => void;
      const gate = new Promise<void>((resolve) => (release = resolve));
      let read!: () => void;
      const hasRead = new Promise<void>((resolve) => (read = resolve));
      let calls = 0;
      const spy = spyOn(internals, "versionContractFor").mockImplementation(
         async (...args: unknown[]) => {
            const answer = await original(...args);
            if (calls++ === 0) {
               read();
               await gate;
            }
            return answer;
         },
      );
      try {
         const cold = version(env, "1.0.0").catch(() => undefined);
         await hasRead;
         const placing = publish(env, source("1.0.0"), hosted);
         // Let the placement record its location and reach the cache first.
         await new Promise((resolve) => setTimeout(resolve, 200));
         release();
         const placed = await placing;
         expect(placed.getLoadedContractLocation()).toBe(hosted);
         await cold;
      } finally {
         spy.mockRestore();
      }
      expect(
         env
            .getVersionService()!
            .cache.peek(PKG, "1.0.0")
            ?.getLoadedContractLocation(),
      ).toBe(hosted);
   });

   it("checks a repeat placement against the contract it names, not the copy served", async () => {
      const env = await newEnvironment();
      const first = await publish(env, source("1.0.0"));
      expect(first.capturedInputContract()).toBe(true);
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
      expect(placed.getLoadedContractLocation()).toBe(hosted);
      expect(placed.getInputContract()?.capturedAt).toBe(
         "2002-02-02T00:00:00.000Z",
      );
   });

   it("drops a copy loaded against a placement's location when the placement then fails", async () => {
      const env = await newEnvironment();
      const first = await publish(env, source("1.0.0"));
      const forms = first.inputsAnswer().contract!;
      const hosted = path.join(envPath, "hosted-failed.json");
      fs.writeFileSync(hosted, JSON.stringify(forms));
      const write = spyOn(repo, "setPackageDescription").mockRejectedValue(
         new Error("description write failed"),
      );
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
                  contractLocation: hosted,
                  description: "new",
               },
            ),
         ).rejects.toThrow(/description write failed/);
      } finally {
         write.mockRestore();
      }
      const cached = env.getVersionService()!.cache.peek(PKG, "1.0.0");
      expect(cached?.getLoadedContractLocation()).not.toBe(hosted);
   });

   it("drops a copy loaded against a placement's location when its final registry read fails", async () => {
      const env = await newEnvironment();
      const first = await publish(env, source("1.0.0"));
      const hosted = path.join(envPath, "hosted-final-read.json");
      fs.writeFileSync(hosted, JSON.stringify(first.inputsAnswer().contract));
      // Every step of the placement succeeds until its last read of the row.
      let described = false;
      const describe = spyOn(repo, "setPackageDescription").mockImplementation(
         async () => {
            described = true;
            return true;
         },
      );
      const getVersion = repo.getVersion.bind(repo);
      const read = spyOn(repo, "getVersion").mockImplementation(
         async (...args: Parameters<typeof repo.getVersion>) => {
            if (described) throw new Error("final read failed");
            return getVersion(...args);
         },
      );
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
                  contractLocation: hosted,
                  description: "new",
               },
            ),
         ).rejects.toThrow(/final read failed/);
      } finally {
         describe.mockRestore();
         read.mockRestore();
      }
      const cached = env.getVersionService()!.cache.peek(PKG, "1.0.0");
      expect(cached?.getLoadedContractLocation()).not.toBe(hosted);
   });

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
               hosted,
            ),
      ).rejects.toThrow();
      const row = await store.getVersionContract(ENV_ID, PKG, "1.0.0");
      expect(row?.contract).not.toBeNull();
      expect(row?.contractLocation).toBeNull();
      // A bind that succeeds (to no manifest: serves live) records it.
      await env.getVersionService()!.setManifest(PKG, "1.0.0", null, hosted);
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
         (await store.getVersionContract(ENV_ID, PKG, "1.0.0"))?.contract,
      ).not.toBeNull();
   });

   it("keeps a concurrent reload's location when an earlier reload's capture fails", async () => {
      const env = await newEnvironment();
      const first = await publish(env, source("1.0.0"));
      const row = (await repo.getVersion(ENV_ID, PKG, "1.0.0"))!;
      const located = path.join(envPath, "contract-r.json");
      fs.writeFileSync(located, JSON.stringify(first.inputsAnswer().contract));
      // R1's capture is held, then fails, after R2 has started.
      let release!: () => void;
      const held = new Promise<void>((resolve) => (release = resolve));
      let captureStarted!: () => void;
      const started = new Promise<void>(
         (resolve) => (captureStarted = resolve),
      );
      const capture = spyOn(
         env as unknown as {
            captureVersionContractLocked: (...a: unknown[]) => Promise<unknown>;
         },
         "captureVersionContractLocked",
      ).mockImplementation(async () => {
         captureStarted();
         await held;
         throw new BadRequestError("capture refused");
      });
      // R1 is released once R2 has either recorded its location (nothing
      // serialized it) or is waiting for the lock R1 holds: no timer.
      let r2Recorded!: () => void;
      const recorded = new Promise<void>((resolve) => (r2Recorded = resolve));
      let r2Queued!: () => void;
      const queued = new Promise<void>((resolve) => (r2Queued = resolve));
      const target = env as unknown as {
         recordVersionContractLocation: (
            ...a: unknown[]
         ) => Promise<() => Promise<void>>;
         withPackageLock: (...a: unknown[]) => Promise<unknown>;
      };
      const record = target.recordVersionContractLocation.bind(env);
      let records = 0;
      const recordSpy = spyOn(
         target,
         "recordVersionContractLocation",
      ).mockImplementation(async (...a: unknown[]) => {
         const restore = await record(...a);
         if (++records === 2) r2Recorded();
         return restore;
      });
      const lock = target.withPackageLock.bind(env);
      let locks = 0;
      const lockSpy = spyOn(target, "withPackageLock").mockImplementation(
         (...a: unknown[]) => {
            if (++locks === 2) r2Queued();
            return lock(...a);
         },
      );
      try {
         const r1 = env.reloadVersionInputs(PKG, row, {
            strict: true,
            contractLocation: located,
         });
         await started;
         // R2 names the same location, without strict: acknowledged once it
         // returns.
         const r2 = env.reloadVersionInputs(PKG, row, {
            contractLocation: located,
         });
         await Promise.race([recorded, queued]);
         release();
         await expect(r1).rejects.toBeInstanceOf(BadRequestError);
         await r2;
      } finally {
         capture.mockRestore();
         recordSpy.mockRestore();
         lockSpy.mockRestore();
      }
      expect(
         (await store.getVersionContract(ENV_ID, PKG, "1.0.0"))
            ?.contractLocation,
      ).toBe(located);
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
            { contractLocation: located },
         ),
      ).rejects.toBeInstanceOf(ConflictError);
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
         expectUnreadable(error, /^No contract at /);
      });

      it("on a manifest bind", async () => {
         const env = await newEnvironment();
         await publish(env, source("1.0.0"));
         const bad = path.join(envPath, "bind-not-json.json");
         fs.writeFileSync(bad, "not json");
         const error = await env
            .getVersionService()!
            .setManifest(PKG, "1.0.0", null, bad)
            .then(
               () => undefined,
               (e: unknown) => e,
            );
         expectUnreadable(error, /^The contract at .* is unusable: /);
      });

      it("on a reload", async () => {
         const env = await newEnvironment();
         await publish(env, source("1.0.0"));
         const row = (await repo.getVersion(ENV_ID, PKG, "1.0.0"))!;
         const error = await env
            .reloadVersionInputs(PKG, row, {
               contractLocation: path.join(envPath, "reload-absent.json"),
            })
            .then(
               () => undefined,
               (e: unknown) => e,
            );
         expectUnreadable(error, /^No contract at /);
      });

      describe("a contractLocation that is a directory", () => {
         const directory = () => {
            const dir = path.join(envPath, "contract-dir");
            fs.mkdirSync(dir, { recursive: true });
            return dir;
         };
         const isDirectory = /^No contract at .*: it is a directory\.$/;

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
               .setManifest(PKG, "1.0.0", null, directory())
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
               .reloadVersionInputs(PKG, row, { contractLocation: directory() })
               .then(
                  () => undefined,
                  (e: unknown) => e,
               );
            expectUnreadable(error, isDirectory);
         });

         it("recorded, and a directory since: the next load compiles live and the capture load captures", async () => {
            const first = await publish(
               await newEnvironment(),
               source("1.0.0"),
            );
            const row = (await repo.getVersion(ENV_ID, PKG, "1.0.0"))!;
            await repo.markVersionHostOwned(ENV_ID, PKG, "1.0.0");
            await store.deleteVersionContract(ENV_ID, PKG, "1.0.0");
            const hosted = path.join(envPath, "hosted-then-dir.json");
            fs.writeFileSync(
               hosted,
               JSON.stringify(first.inputsAnswer().contract),
            );
            const env = await newEnvironment();
            const hostRow = { ...row, hostOwned: true };
            await env.recordVersionContractLocation(PKG, hostRow, hosted);
            fs.rmSync(hosted);
            fs.mkdirSync(hosted);
            const served = await version(env, "1.0.0");
            expect(served.getInputContract()).toBeUndefined();
            const answer = await env.captureVersionContract(PKG, hostRow);
            expect(answer.contract?.contractsMalloy).toContain(
               "answer :: number",
            );
         });
      });

      it("but not on a location outside where this server reads, which answers 424 CONTRACT_LOCATION_NOT_ALLOWED", async () => {
         const env = await newEnvironment();
         await publish(env, source("1.0.0"));
         const row = (await repo.getVersion(ENV_ID, PKG, "1.0.0"))!;
         const error = await env
            .reloadVersionInputs(PKG, row, {
               contractLocation: path.join(root, "outside.json"),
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

   it("loads a host's version with no contract live; its capture load returns the contract, stores none, and may run again until a location is named", async () => {
      await publish(await newEnvironment(), source("1.0.0"));
      // A version a host owns, with no contract: as one published before
      // contracts existed.
      await repo.markVersionHostOwned(ENV_ID, PKG, "1.0.0");
      await store.deleteVersionContract(ENV_ID, PKG, "1.0.0");

      const env = await newEnvironment();
      const served = await version(env, "1.0.0");
      expect(served.getInputContract()).toBeUndefined();

      const row = (await repo.getVersion(ENV_ID, PKG, "1.0.0"))!;
      expect(row.hostOwned).toBe(true);
      const answer = await env.captureVersionContract(PKG, row);
      expect(answer.contract?.contractsMalloy).toContain("answer :: number");
      expect(answer.inferredContracts?.length).toBe(1);
      // The host keeps it, not this server.
      expect(await store.getVersionContract(ENV_ID, PKG, "1.0.0")).toBeNull();
      // A lost answer is recoverable: it runs again.
      expect(
         (await env.captureVersionContract(PKG, row)).contract,
      ).toBeDefined();
      // Two at once: the package's lock runs them one after the other.
      const both = await Promise.all([
         env.captureVersionContract(PKG, row),
         env.captureVersionContract(PKG, row),
      ]);
      expect(both.every((a) => a.contract !== undefined)).toBe(true);
      // Once the host names where it keeps it, a capture load is refused.
      const hosted = path.join(envPath, "kept.json");
      fs.writeFileSync(hosted, JSON.stringify(answer.contract));
      await env.recordVersionContractLocation(PKG, row, hosted);
      await expect(env.captureVersionContract(PKG, row)).rejects.toBeInstanceOf(
         BadRequestError,
      );
   });

   it("writes a cold standalone capture once, the load's own write standing", async () => {
      const first = await publish(await newEnvironment(), source("1.0.0"));
      expect(first.capturedInputContract()).toBe(true);
      // Its stored contract is gone: the version has none.
      await store.deleteVersionContract(ENV_ID, PKG, "1.0.0");
      const row = (await repo.getVersion(ENV_ID, PKG, "1.0.0"))!;
      const env = await newEnvironment();
      const writes = spyOn(store, "putCapturedVersionContract");
      try {
         const answer = await env.captureVersionContract(PKG, {
            versionId: "1.0.0",
            contentHash: row.contentHash,
            hostOwned: false,
         });
         expect(answer.contract).toBeDefined();
         expect(writes).toHaveBeenCalledTimes(1);
      } finally {
         writes.mockRestore();
      }
      expect(
         (await store.getVersionContract(ENV_ID, PKG, "1.0.0"))?.contract,
      ).toBeTruthy();
   });

   it("stores a standalone version's capture once, and answers a second from the store, even two at once", async () => {
      // A version published before contracts: no stored contract, and not
      // loaded on this server yet.
      await publish(await newEnvironment(), source("1.0.0"));
      await store.deleteVersionContract(ENV_ID, PKG, "1.0.0");
      const env = await newEnvironment();
      const row = (await repo.getVersion(ENV_ID, PKG, "1.0.0"))!;
      const writes = spyOn(store, "putCapturedVersionContract");
      let answers: Awaited<ReturnType<Environment["captureVersionContract"]>>[];
      try {
         answers = await Promise.all([
            env.captureVersionContract(PKG, row),
            env.captureVersionContract(PKG, row),
         ]);
         // Captured once: the second is the stored baseline, never a
         // capture over it.
         expect(writes).toHaveBeenCalledTimes(1);
      } finally {
         writes.mockRestore();
      }
      expect(answers[1].contract).toEqual(answers[0].contract);
      const row2 = await store.getVersionContract(ENV_ID, PKG, "1.0.0");
      expect(JSON.parse(row2!.contract!)).toEqual(answers[0].contract!.schema);
   });

   it("answers a standalone version's own stored capture, in both forms, writing and compiling nothing, until a location is named", async () => {
      // Published standalone: its first load captured and stored its
      // contract, and no host named a location.
      await publish(await newEnvironment(), source("1.0.0"));
      const stored = (await store.getVersionContract(ENV_ID, PKG, "1.0.0"))!;
      const row = (await repo.getVersion(ENV_ID, PKG, "1.0.0"))!;
      expect(row.hostOwned).toBe(false);
      const env = await newEnvironment();
      // Served from the store, as any load of it is.
      await version(env, "1.0.0");
      const writes = spyOn(store, "putCapturedVersionContract");
      const locate = spyOn(store, "setVersionContractLocation");
      const compiles = spyOn(PackageClass, "create");
      try {
         for (let i = 0; i < 2; i++) {
            const answer = await env.captureVersionContract(PKG, row);
            expect(answer.contract?.schema).toEqual(
               JSON.parse(stored.contract!),
            );
            expect(answer.contract?.contractsMalloy).toBe(
               contractsMalloyText(JSON.parse(stored.contract!)),
            );
            expect(answer.inferredContracts?.length).toBe(1);
            expect(answer.inputs?.map((i) => i.kind)).toEqual(["sql"]);
         }
         expect(writes).not.toHaveBeenCalled();
         expect(locate).not.toHaveBeenCalled();
         expect(compiles).not.toHaveBeenCalled();
      } finally {
         writes.mockRestore();
         locate.mockRestore();
         compiles.mockRestore();
      }
      expect(await store.getVersionContract(ENV_ID, PKG, "1.0.0")).toEqual(
         stored,
      );
      // Once a location is named and reads, it is refused.
      const hosted = path.join(envPath, "kept-standalone.json");
      fs.writeFileSync(
         hosted,
         JSON.stringify((await env.captureVersionContract(PKG, row)).contract),
      );
      await env.recordVersionContractLocation(PKG, row, hosted);
      await expect(env.captureVersionContract(PKG, row)).rejects.toBeInstanceOf(
         BadRequestError,
      );
   });

   it("answers a standalone copy's own stored capture once its recorded location cannot be read, never capturing over it", async () => {
      const first = await publish(await newEnvironment(), source("1.0.0"));
      const row = (await repo.getVersion(ENV_ID, PKG, "1.0.0"))!;
      const env = await newEnvironment();
      const hosted = path.join(envPath, "hosted-gone.json");
      fs.writeFileSync(hosted, JSON.stringify(first.inputsAnswer().contract));
      await env.recordVersionContractLocation(PKG, row, hosted);
      // The location keeps the copy's same-content capture beside it.
      const kept = (await store.getVersionContract(ENV_ID, PKG, "1.0.0"))!;
      expect(kept.contractLocation).toBe(hosted);
      expect(kept.contract).toBeTruthy();
      await expect(env.captureVersionContract(PKG, row)).rejects.toBeInstanceOf(
         BadRequestError,
      );
      // The host's object is gone: the documented recovery is the capture
      // load. A cold copy answers the baseline it stored, writing nothing.
      fs.writeFileSync(hosted, "not a contract");
      const writes = spyOn(store, "putCapturedVersionContract");
      let answer: Awaited<ReturnType<Environment["captureVersionContract"]>>;
      try {
         answer = await (
            await newEnvironment()
         ).captureVersionContract(PKG, row);
         expect(writes).not.toHaveBeenCalled();
      } finally {
         writes.mockRestore();
      }
      expect(answer.contract?.schema).toEqual(JSON.parse(kept.contract!));
      expect(await store.getVersionContract(ENV_ID, PKG, "1.0.0")).toEqual(
         kept,
      );
   });

   it("refuses a capture load over a stored contract captured from other content, answering none of it", async () => {
      await publish(await newEnvironment(), source("1.0.0"));
      const kept = (await store.getVersionContract(ENV_ID, PKG, "1.0.0"))!;
      // A row left for other content, as in "is not read for content other
      // than the one it was captured from".
      await db.run(
         `UPDATE version_contracts SET content_hash = 'other-content'
          WHERE environment_id = ? AND package_name = ? AND version_id = ?`,
         [ENV_ID, PKG, "1.0.0"],
      );
      const row = (await repo.getVersion(ENV_ID, PKG, "1.0.0"))!;
      const env = await newEnvironment();
      const refused = await env.captureVersionContract(PKG, row).then(
         () => undefined,
         (e: unknown) => e,
      );
      expect(refused).toBeInstanceOf(BadRequestError);
      expect((refused as Error).message).toContain("other content");
      expect(
         (await store.getVersionContract(ENV_ID, PKG, "1.0.0"))?.contentHash,
      ).toBe("other-content");
      // The recovery it names: a load captures this content's contract in
      // its place, and the capture load then answers that one.
      const loaded = await version(env, "1.0.0");
      const answer = await env.captureVersionContract(PKG, row);
      expect(answer.contract?.schema).toEqual({ ...loaded.getInputContract() });
      expect(kept.contentHash).toBe(row.contentHash);
   });

   it("keeps, on the capture load, a resident copy's capture over a row left for other content when its own write failed", async () => {
      await publish(await newEnvironment(), source("1.0.0"));
      await db.run(
         `UPDATE version_contracts SET content_hash = 'other-content'
          WHERE environment_id = ? AND package_name = ? AND version_id = ?`,
         [ENV_ID, PKG, "1.0.0"],
      );
      const row = (await repo.getVersion(ENV_ID, PKG, "1.0.0"))!;
      const env = await newEnvironment();
      // Its load captures over the other content's row, and that write
      // fails: the copy stays resident, and no later read loads it again.
      const failing = spyOn(
         store,
         "putCapturedVersionContract",
      ).mockRejectedValueOnce(new Error("store write failed"));
      let resident: Package;
      try {
         resident = await version(env, "1.0.0");
         expect(failing).toHaveBeenCalledTimes(1);
      } finally {
         failing.mockRestore();
      }
      expect(resident.capturedInputContract()).toBe(true);
      expect(await version(env, "1.0.0")).toBe(resident);
      expect(
         (await store.getVersionContract(ENV_ID, PKG, "1.0.0"))?.contentHash,
      ).toBe("other-content");
      // The capture load retries that write, and answers the copy's capture.
      const writes = spyOn(store, "putCapturedVersionContract");
      const compiles = spyOn(PackageClass, "create");
      let answer: Awaited<ReturnType<Environment["captureVersionContract"]>>;
      try {
         answer = await env.captureVersionContract(PKG, row);
         expect(writes).toHaveBeenCalledTimes(1);
         expect(compiles).not.toHaveBeenCalled();
      } finally {
         writes.mockRestore();
         compiles.mockRestore();
      }
      expect(answer.contract?.schema).toEqual({
         ...resident.getInputContract(),
      });
      const kept = (await store.getVersionContract(ENV_ID, PKG, "1.0.0"))!;
      expect(kept.contentHash).toBe(row.contentHash);
      expect(JSON.parse(kept.contract!)).toEqual(resident.getInputContract());
   });

   it("refuses a capture load over another content's row while a copy that captured none is resident, saying it loads again only after a restart or eviction", async () => {
      await publish(await newEnvironment(), source("1.0.0"));
      await db.run(
         `UPDATE version_contracts SET content_hash = 'other-content'
          WHERE environment_id = ? AND package_name = ? AND version_id = ?`,
         [ENV_ID, PKG, "1.0.0"],
      );
      const row = (await repo.getVersion(ENV_ID, PKG, "1.0.0"))!;
      const env = await newEnvironment();
      // Its load could not read the store: it compiles live and captures
      // nothing.
      const unread = spyOn(store, "getVersionContract").mockRejectedValueOnce(
         new Error("store read failed"),
      );
      let resident: Package;
      try {
         resident = await version(env, "1.0.0");
      } finally {
         unread.mockRestore();
      }
      expect(resident.capturedInputContract()).toBe(false);
      const refused = await env.captureVersionContract(PKG, row).then(
         () => undefined,
         (e: unknown) => e,
      );
      expect(refused).toBeInstanceOf(BadRequestError);
      const message = (refused as Error).message;
      expect(message).toContain("other content");
      expect(message).not.toContain("Load the version once");
      expect(message).toContain("restarts or evicts it");
   });

   it("captures for a host's version whose recorded location was left by other content, never answering 'already has a contract'", async () => {
      const first = await publish(await newEnvironment(), source("1.0.0"));
      await repo.markVersionHostOwned(ENV_ID, PKG, "1.0.0");
      await store.deleteVersionContract(ENV_ID, PKG, "1.0.0");
      const row = (await repo.getVersion(ENV_ID, PKG, "1.0.0"))!;
      const env = await newEnvironment();
      const hosted = path.join(envPath, "hosted-other-content.json");
      fs.writeFileSync(hosted, JSON.stringify(first.inputsAnswer().contract));
      await env.recordVersionContractLocation(PKG, row, hosted);
      // The location was recorded for other content: published again
      // under the same id since.
      await db.run(
         `UPDATE version_contracts SET content_hash = 'other-content'
          WHERE environment_id = ? AND package_name = ? AND version_id = ?`,
         [ENV_ID, PKG, "1.0.0"],
      );
      const answer = await env.captureVersionContract(PKG, row);
      expect(answer.contract?.contractsMalloy).toContain("answer :: number");
   });

   it("captures once for a copy loaded from a recorded location that then cannot be read, with no stored capture", async () => {
      const first = await publish(await newEnvironment(), source("1.0.0"));
      const hosted = path.join(envPath, "hosted-resident.json");
      fs.writeFileSync(hosted, JSON.stringify(first.inputsAnswer().contract));
      // Placed with a location: read in place of a capture, none stored.
      await publish(await newEnvironment(), source("1.1.0"), hosted);
      const row = (await repo.getVersion(ENV_ID, PKG, "1.1.0"))!;
      expect(row.hostOwned).toBe(false);
      expect(
         (await store.getVersionContract(ENV_ID, PKG, "1.1.0"))?.contract ??
            null,
      ).toBeNull();
      // A resident copy, loaded from the location while it read.
      const env = await newEnvironment();
      const resident = await version(env, "1.1.0");
      expect(resident.getInputContract()).toBeDefined();
      expect(resident.capturedInputContract()).toBe(false);
      fs.writeFileSync(hosted, "not a contract");
      const writes = spyOn(store, "putCapturedVersionContract");
      try {
         const answer = await env.captureVersionContract(PKG, row);
         expect(answer.contract?.contractsMalloy).toContain("answer :: number");
         expect(writes).toHaveBeenCalledTimes(1);
      } finally {
         writes.mockRestore();
      }
   });

   it("answers a capture its findings refused 424 INPUTS_REFUSED, with those findings, never as a server failure", async () => {
      await publish(await newEnvironment(), source("1.0.0"));
      await repo.markVersionHostOwned(ENV_ID, PKG, "1.0.0");
      await store.deleteVersionContract(ENV_ID, PKG, "1.0.0");
      const env = await newEnvironment();
      // Served live, with no contract.
      await version(env, "1.0.0");
      const row = (await repo.getVersion(ENV_ID, PKG, "1.0.0"))!;
      const finding = {
         id: "f-1",
         scope: "package",
         cause: "contract",
         code: "load-input-type-unchecked",
         severity: "warn",
         message:
            "A declared input's type cannot be checked. Input events: payload.",
         why: "Its columns run with no input checks.",
      } as unknown as ReturnType<Package["getInputFindings"]>[number];
      // The capture's own compile captured nothing, for that finding.
      const compiles = spyOn(PackageClass, "create").mockImplementationOnce(
         async () =>
            ({
               inputsAnswer: () => ({}),
               getInputFindings: () => [finding],
               releaseConnections: async () => {},
            }) as unknown as Package,
      );
      let refused: unknown;
      try {
         refused = await env.captureVersionContract(PKG, row).catch((e) => e);
      } finally {
         compiles.mockRestore();
      }
      expect(refused).toBeInstanceOf(InputsRefusedError);
      const answer = internalErrorToHttpError(refused as Error, { log: false });
      expect(answer.status).toBe(424);
      expect(answer.json).toMatchObject({
         reason: "INPUTS_REFUSED",
         inputFindings: [{ code: "load-input-type-unchecked" }],
      });
      expect(String(answer.json.message)).toContain(
         "no contract could be captured",
      );
   });
});

// A worker never infers a host's contract (docs/inputs.md, §2): a placement
// that names a host's manifest and no contractLocation is the host's from
// the start, so it compiles live and captures nothing, its record passed
// over, until the host's capture load and contractLocation.
describe("a host's cold placement with no contractLocation", () => {
   function hostPlacement(
      env: Environment,
      versionId: string,
      extra: Record<string, unknown> = {},
   ) {
      const location = source(versionId);
      const manifest = path.join(root, `manifest-${versionId}.json`);
      fs.writeFileSync(
         manifest,
         JSON.stringify({ builtAt: new Date().toISOString(), entries: {} }),
      );
      return env.getVersionService()!.publish(
         PKG,
         async (stagingPath) => {
            await fs.promises.cp(location, stagingPath, { recursive: true });
         },
         {
            sourceLocation: location,
            promotion: "on-publish",
            manifestLocation: manifest,
            ...extra,
         },
      );
   }

   it("compiles live and captures no contract of its own", async () => {
      const env = await newEnvironment();
      const placed = (await hostPlacement(env, "1.0.0")).loaded;
      expect(placed.getInputContract()).toBeUndefined();
      expect(placed.capturedInputContract()).toBe(false);
      expect(await store.getVersionContract(ENV_ID, PKG, "1.0.0")).toBeNull();
      // It says so on /status, on this load and on every later one.
      const absent = (pkg: Package) =>
         pkg
            .getInputFindings()
            .filter((f) => f.code === "load-contract-absent");
      expect(absent(placed)).toMatchObject([
         { severity: "warn", detail: { reason: "no_location" } },
      ]);
      expect(
         env.inputFindingsForStatus()[0]?.findings.map((f) => f.code),
      ).toEqual(["load-contract-absent"]);
      // A reload, an eviction, a restart: each load reports it again.
      const reloaded = await env.getPackage(parsePackageName(PKG), true, {
         versionId: VersionRef.parse("1.0.0"),
      });
      expect(absent(reloaded)).toHaveLength(1);
      env.getVersionService()!.cache.evict(PKG, "1.0.0");
      expect(absent(await version(env, "1.0.0"))).toHaveLength(1);
      const restarted = await version(await newEnvironment(), "1.0.0");
      expect(restarted.getInputContract()).toBeUndefined();
      expect(absent(restarted)).toHaveLength(1);
   });

   it("passes over the binding record it carries, and still places", async () => {
      const env = await newEnvironment();
      const placed = (
         await hostPlacement(env, "1.0.0", {
            bindingRecord: {
               generation: 1,
               handles: [
                  {
                     connectionName: "duckdb",
                     handle: "sql:numbers",
                     verdict: "refused",
                     reason: "refused",
                  },
               ],
            },
         })
      ).loaded;
      expect(placed.getInputContract()).toBeUndefined();
      expect(placed.refusedInputCount()).toBe(0);
      expect(env.appliedGenerationOf(PKG, "1.0.0")).toBeNull();
      // Not only a log line: /status reports it beside the version.
      const status = env.inputFindingsForStatus();
      expect(status).toHaveLength(1);
      expect(status[0]).toMatchObject({ package: PKG, versionId: "1.0.0" });
      expect(
         status[0].findings.map((f) => [f.code, f.severity]).sort(),
      ).toEqual([
         ["load-binding-record-passed-over", "warn"],
         ["load-contract-absent", "warn"],
      ]);
      // And on the version's next load, after an eviction.
      env.getVersionService()!.cache.evict(PKG, "1.0.0");
      const again = await version(env, "1.0.0");
      expect(again.getInputFindings().map((f) => f.code)).toContain(
         "load-binding-record-passed-over",
      );
   });

   it("decides a placement's record by the copy it is about to serve, not one already serving", async () => {
      const env = await newEnvironment();
      // A copy with a contract serves; the placement's copy has none.
      await publish(env, source("1.0.0"));
      const noted: number[] = [];
      const placing = {
         getInputContract: () => undefined,
         notePassedOverRecord: (generation: number) => noted.push(generation),
      };
      (
         env as unknown as {
            applyBindingRecord(...args: unknown[]): void;
         }
      ).applyBindingRecord(
         PKG,
         "1.0.0",
         { generation: 3, handles: [] },
         "placement",
         placing,
      );
      expect(env.appliedGenerationOf(PKG, "1.0.0")).toBeNull();
      expect(noted).toContain(3);
   });

   it("does not read a contract this server captured for a version a host owns", async () => {
      // A 0.25.x capture: a standalone publish stored one, and a host has
      // since taken the version over.
      await publish(await newEnvironment(), source("1.0.0"));
      expect(
         (await store.getVersionContract(ENV_ID, PKG, "1.0.0"))?.contract,
      ).toBeTruthy();
      await repo.markVersionHostOwned(ENV_ID, PKG, "1.0.0");
      const restarted = await version(await newEnvironment(), "1.0.0");
      expect(restarted.getInputContract()).toBeUndefined();
      expect(restarted.capturedInputContract()).toBe(false);
      expect(
         restarted
            .getInputFindings()
            .find((f) => f.code === "load-contract-absent")?.detail,
      ).toEqual({ reason: "capture_set_aside" });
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
               contractLocation: planted,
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
                     contractLocation: planted,
                  },
               ),
            ).rejects.toBeInstanceOf(BadRequestError);
         },
      );
   });

   it("compiles a recorded location the roots no longer admit live, with a warning that says so", async () => {
      const kept = path.join(root, "host-contracts-recorded");
      fs.mkdirSync(kept, { recursive: true });
      const located = path.join(kept, "contract.json");
      await withSettings(
         { env: { PUBLISHER_CONTRACT_LOCATION_ROOTS: kept } },
         async () => {
            const env = await newEnvironment();
            const forms = (await publish(env, source("1.0.0"))).inputsAnswer()
               .contract!;
            fs.writeFileSync(located, JSON.stringify(forms));
            const row = (await repo.getVersion(ENV_ID, PKG, "1.0.0"))!;
            await env.recordVersionContractLocation(PKG, row, located);
         },
      );
      // The root is gone from the configuration: the recorded location is
      // read no more, and the load says why.
      const restarted = await version(await newEnvironment(), "1.0.0");
      expect(restarted.getInputContract()).toBeUndefined();
      const findings = restarted.getInputFindings();
      expect(findings.map((f) => f.code)).toEqual(["load-contract-unreadable"]);
      expect(findings[0].severity).toBe("warn");
      expect(String(findings[0].detail?.reason)).toContain(
         "contractLocationRoots",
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

// A contract is decoded input by input (docs/inputs.md, §2): a format
// change, or a rollback across one, compiles what this release cannot read
// live, with a warning, and never refuses a placement.
describe("a contract this release cannot fully decode", () => {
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

   /** Version 1.0.0's captured contract, changed by `edit`, at a location. */
   async function hostContract(
      env: Environment,
      edit: (schema: Record<string, unknown>) => void,
   ): Promise<string> {
      const forms = (await publish(env, twoTables("1.0.0"))).inputsAnswer()
         .contract!;
      const schema = structuredClone(forms.schema);
      edit(schema);
      const located = path.join(envPath, "host-contract.json");
      fs.writeFileSync(located, JSON.stringify({ ...forms, schema }));
      return located;
   }

   /** The input whose handle is table `file` (a handle is the quoted path). */
   const inputOf = (schema: Record<string, unknown>, file: string) =>
      (schema.inputs as Record<string, unknown>[]).find(
         (i) => i.handle === `'${file}'`,
      )!;
   const handles = (pkg: Package) =>
      pkg.getInputContract()?.inputs.map((i) => i.handle);

   it("publishes a placement naming a contract of an unknown formatVersion live, with a warning, not 400", async () => {
      const env = await newEnvironment();
      const located = await hostContract(env, (schema) => {
         schema.formatVersion = 2;
      });
      const placed = await publish(env, twoTables("2.0.0"), located);
      expect(placed.getInputContract()).toBeUndefined();
      expect(placed.capturedInputContract()).toBe(false);
      const findings = placed.getInputFindings();
      expect(findings.map((f) => f.code)).toEqual(["load-contract-unreadable"]);
      expect(findings[0].severity).toBe("warn");
      expect(String(findings[0].detail?.reason)).toContain("formatVersion");
   });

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
      expect(String(answer.json.message)).toContain("payload");
   });

   it("compiles one input it cannot decode live and holds the rest to the contract", async () => {
      const env = await newEnvironment();
      const located = await hostContract(env, (schema) => {
         inputOf(schema, "data/b.csv").kind = "a-kind-from-a-later-release";
      });
      const placed = await publish(env, twoTables("2.0.0"), located);
      expect(handles(placed)).toEqual(["'data/a.csv'"]);
      const findings = placed.getInputFindings();
      expect(findings.map((f) => f.code)).toEqual(["load-contract-unreadable"]);
      expect(findings[0].message).toMatch(/^One input of/);
      expect(String(findings[0].detail?.reason)).toContain("b.csv");
      // Both tables drift: the input it kept is checked, and refused; the
      // one it left out compiles live, unchecked.
      for (const t of ["a", "b"]) {
         fs.writeFileSync(
            path.join(envPath, PKG, "2.0.0", "data", `${t}.csv`),
            "id\n1\n",
         );
      }
      const restarted = await version(await newEnvironment(), "2.0.0");
      const missing = restarted
         .getInputFindings()
         .filter((f) => f.code === "load-type-field-missing");
      expect(missing.map((f) => f.location?.sourceName)).toEqual(["a"]);
   });

   it("leaves out only the input whose schema carries a field from a newer format", async () => {
      const env = await newEnvironment();
      const located = await hostContract(env, (schema) => {
         const b = inputOf(schema, "data/b.csv") as {
            schema: { fields: Record<string, unknown>[] };
         };
         b.schema.fields[0].aFieldFromALaterRelease = true;
      });
      const placed = await publish(env, twoTables("2.0.0"), located);
      expect(handles(placed)).toEqual(["'data/a.csv'"]);
      expect(placed.getInputFindings().map((f) => f.code)).toEqual([
         "load-contract-unreadable",
      ]);
   });

   it("counts a stored contract with an input left out as the version's: a capture load answers its machine form whole and writes nothing", async () => {
      await publish(await newEnvironment(), twoTables("1.0.0"));
      const row = await store.getVersionContract(ENV_ID, PKG, "1.0.0");
      const stored = JSON.parse(row!.contract!) as Record<string, unknown>;
      inputOf(stored, "data/a.csv").kind = "a-kind-from-a-later-release";
      await db.run(
         `UPDATE version_contracts SET contract = ?
          WHERE environment_id = ? AND package_name = ? AND version_id = ?`,
         [JSON.stringify(stored), ENV_ID, PKG, "1.0.0"],
      );
      const env = await newEnvironment();
      const version = (await repo.getVersion(ENV_ID, PKG, "1.0.0"))!;
      const writes = spyOn(store, "putCapturedVersionContract");
      try {
         const answer = await env.captureVersionContract(PKG, version);
         // The rows are what this release read; the machine form is the
         // stored one, whole, so a worker that reads it says what it left
         // out rather than holding a contract that never named it.
         expect(answer.inputs?.map((i) => i.handle)).toEqual(["'data/b.csv'"]);
         expect(answer.contract?.schema).toEqual(stored);
         expect(writes).not.toHaveBeenCalled();
      } finally {
         writes.mockRestore();
      }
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

   it("keeps the inputs of a stored contract it can read", async () => {
      await publish(await newEnvironment(), twoTables("1.0.0"));
      const row = await store.getVersionContract(ENV_ID, PKG, "1.0.0");
      const stored = JSON.parse(row!.contract!) as Record<string, unknown>;
      inputOf(stored, "data/a.csv").origin = "an-origin-from-a-later-release";
      await db.run(
         `UPDATE version_contracts SET contract = ?
          WHERE environment_id = ? AND package_name = ? AND version_id = ?`,
         [JSON.stringify(stored), ENV_ID, PKG, "1.0.0"],
      );
      const restarted = await version(await newEnvironment(), "1.0.0");
      expect(handles(restarted)).toEqual(["'data/b.csv'"]);
      expect(restarted.capturedInputContract()).toBe(false);
      expect(restarted.getInputFindings().map((f) => f.code)).toEqual([
         "load-contract-unreadable",
      ]);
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

   it("lists a drifted version on /status without operator detail or model names", async () => {
      await publish(await newEnvironment(), csvSource("1.0.0"));
      // The warehouse changes under the published version: a contract
      // column goes.
      fs.writeFileSync(
         path.join(envPath, PKG, "1.0.0", "data", "t.csv"),
         "id,label\n1,a\n",
      );
      const env = await newEnvironment();
      const loaded = await version(env, "1.0.0");
      expect(loaded.getInputFindings().map((f) => f.code)).toContain(
         "load-type-field-missing",
      );
      const status = env.inputFindingsForStatus();
      expect(status).toHaveLength(1);
      expect(status[0].versionId).toBe("1.0.0");
      // The status projection carries the finding itself, not only an entry.
      expect(status[0].findings.map((f) => f.code)).toContain(
         "load-type-field-missing",
      );
      for (const f of status[0].findings) {
         expect(f.detail).toBeUndefined();
         expect(f.location).toBeUndefined();
         expect(JSON.stringify(f)).not.toContain("t.csv");
         expect(f.message).not.toMatch(/Source t\b/);
      }
   });

   it("refuses the drifted version's source, lists it as degraded, and heals it on a re-check with no republish", async () => {
      await publish(await newEnvironment(), csvSource("1.0.0"));
      const data = path.join(envPath, PKG, "1.0.0", "data", "t.csv");
      fs.writeFileSync(data, "id,label\n1,a\n");
      const env = await newEnvironment();
      const refused = await version(env, "1.0.0");
      expect(refused.refusedInputCount()).toBe(1);
      expect(env.degradedForStatus()).toEqual([
         {
            package: PKG,
            versionId: "1.0.0",
            refused: [
               expect.objectContaining({
                  source: "t",
                  code: "load-type-field-missing",
               }),
            ],
            hiddenRefused: 0,
            refusedInputs: 1,
         },
      ]);
      // The column comes back: a re-check binds it again.
      fs.writeFileSync(data, "id,label,extra\n1,a,x\n");
      const healed = await env.recheckVersion(PKG, "1.0.0", "route");
      expect(healed.refusedInputCount()).toBe(0);
      expect(healed.inputsAnswer().inputs?.[0]).toMatchObject({
         verdict: "bound",
         reason: "healed",
      });
      expect(env.degradedForStatus()).toEqual([]);
   });

   it("commits a publish's capture with its row, so a later write that fails never leaves a drifted warehouse to become its baseline", async () => {
      // Any contract write outside the publish's commit fails.
      const put = spyOn(store, "putCapturedVersionContract").mockImplementation(
         async () => {
            throw new Error("injected: the store write failed");
         },
      );
      try {
         const published = await publish(
            await newEnvironment(),
            csvSource("1.0.0"),
         );
         expect(published.capturedInputContract()).toBe(true);
      } finally {
         put.mockRestore();
      }
      const row = await store.getVersionContract(ENV_ID, PKG, "1.0.0");
      expect(row?.contract).toBeTruthy();
      expect(row?.contentHash).toBe(
         (await repo.getVersion(ENV_ID, PKG, "1.0.0"))!.contentHash,
      );
      // The warehouse drifts; the next load checks against the publish's
      // capture, and never captures the drifted table as its baseline.
      fs.writeFileSync(
         path.join(envPath, PKG, "1.0.0", "data", "t.csv"),
         "id,label\n1,a\n",
      );
      const loaded = await version(await newEnvironment(), "1.0.0");
      expect(loaded.capturedInputContract()).toBe(false);
      expect(loaded.refusedInputCount()).toBe(1);
      expect(loaded.getInputFindings().map((f) => f.code)).toContain(
         "load-type-field-missing",
      );
   });

   it("re-checks on its timer a version that loaded unchecked because the store could not be read", async () => {
      await publish(await newEnvironment(), csvSource("1.0.0"));
      // The warehouse drifts after publish: a contract column goes.
      fs.writeFileSync(
         path.join(envPath, PKG, "1.0.0", "data", "t.csv"),
         "id,label\n1,a\n",
      );
      const env = await newEnvironment();
      Object.assign(env as unknown as Record<string, number>, {
         refusedRecheckBaseMs: 50,
         refusedRecheckMaxMs: 50,
      });
      const timers = versionSlotField<unknown>(env, {
         get: (slot) => slot.inputs.refusedRecheck,
         set: () => {},
      });
      const key = JSON.stringify([PKG, "1.0.0"]);
      // One transient read error at load.
      const get = spyOn(store, "getVersionContract").mockImplementationOnce(
         async () => {
            throw new Error("injected: IO Error: database is locked");
         },
      );
      let unchecked: Package;
      try {
         unchecked = await version(env, "1.0.0");
      } finally {
         get.mockRestore();
      }
      expect(unchecked.refusedInputCount()).toBe(0);
      expect(unchecked.getInputFindings().map((f) => f.code)).toContain(
         "load-contract-unreadable",
      );
      expect(timers.has(key)).toBe(true);
      // The store reads again: the timer's re-check checks the version
      // against its stored contract and refuses the drift.
      const deadline = Date.now() + 30_000;
      let served = unchecked;
      while (served === unchecked && Date.now() < deadline) {
         await new Promise((r) => setTimeout(r, 50));
         served = env.getVersionService()!.cache.peek(PKG, "1.0.0") ?? served;
      }
      expect(served).not.toBe(unchecked);
      await inputChecksSettled(env, PKG, "1.0.0");
      expect(served.refusedInputCount()).toBe(1);
      expect(served.getInputFindings().map((f) => f.code)).toContain(
         "load-type-field-missing",
      );
      // The store read, the timer now follows the column's refusal, so the
      // version heals once the column is back.
      expect(
         (
            timers.get(key) as { copy: WeakRef<Package> } | undefined
         )?.copy.deref(),
      ).toBe(served);
   }, 60_000);

   it("refuses a table still missing on a second read, a few seconds after the first", async () => {
      await publish(await newEnvironment(), csvSource("1.0.0"));
      const env = await newEnvironment();
      expect((await version(env, "1.0.0")).refusedInputCount()).toBe(0);
      fs.rmSync(path.join(envPath, PKG, "1.0.0", "data", "t.csv"));
      const started = performance.now();
      const refused = await env.recheckVersion(PKG, "1.0.0", "route");
      // The check waited for its confirming read before it refused.
      expect(performance.now() - started).toBeGreaterThanOrEqual(
         MISSING_CONFIRM_DELAY_MS,
      );
      expect(refused.refusedInputCount()).toBe(1);
      expect(refused.getInputFindings().map((f) => f.code)).toContain(
         "load-table-missing",
      );
   }, 60_000);

   it("does not refuse a table that is back by the confirming read (a create-or-replace)", async () => {
      await publish(await newEnvironment(), csvSource("1.0.0"));
      const env = await newEnvironment();
      await version(env, "1.0.0");
      const data = path.join(envPath, PKG, "1.0.0", "data", "t.csv");
      const held = `${data}.swap`;
      fs.renameSync(data, held);
      // The deploy finishes inside the confirmation window.
      const swapped = new Promise<void>((resolve) =>
         setTimeout(() => {
            fs.renameSync(held, data);
            resolve();
         }, MISSING_CONFIRM_DELAY_MS / 3),
      );
      const after = await env.recheckVersion(PKG, "1.0.0", "route");
      await swapped;
      expect(after.refusedInputCount()).toBe(0);
      // Checked in full from the confirming read: nothing missing, and
      // nothing left unread.
      const codes = after.getInputFindings().map((f) => f.code);
      expect(codes).not.toContain("load-table-missing");
      expect(codes).not.toContain("load-check-incomplete");
      expect(after.inputsAnswer().inputs?.[0]).toMatchObject({
         verdict: "bound",
      });
   }, 60_000);

   /** `env` with its timed re-check of refused tables brought down to `ms`. */
   function quickRefusedRechecks(env: Environment, ms: number): void {
      Object.assign(env as unknown as Record<string, number>, {
         refusedRecheckBaseMs: ms,
         refusedRecheckMaxMs: ms * 4,
      });
   }

   async function until(
      check: () => boolean,
      timeoutMs: number,
   ): Promise<boolean> {
      const end = performance.now() + timeoutMs;
      while (performance.now() < end) {
         if (check()) return true;
         await new Promise((resolve) => setTimeout(resolve, 50));
      }
      return check();
   }

   it("heals a missing table's refusal on its own timer once the table is back, with no host action", async () => {
      await publish(await newEnvironment(), csvSource("1.0.0"));
      const data = path.join(envPath, PKG, "1.0.0", "data", "t.csv");
      const held = `${data}.gone`;
      fs.renameSync(data, held);
      const env = await newEnvironment();
      quickRefusedRechecks(env, 100);
      const recheck = spyOn(env, "recheckVersion");
      const refused = await version(env, "1.0.0");
      expect(refused.refusedInputCount()).toBe(1);
      // Still missing: re-checked on the timer, still refused.
      expect(await until(() => timedCalls(recheck).length >= 1, 20_000)).toBe(
         true,
      );
      expect(timedCalls(recheck)[0]?.slice(0, 3)).toEqual([
         PKG,
         "1.0.0",
         "timer",
      ]);
      // That re-check finishes with the table still missing, still refused;
      // only a later timed re-check can heal it.
      const first = (await recheck.mock.results[0]?.value) as Package;
      expect(first.refusedInputCount()).toBe(1);
      fs.renameSync(held, data);
      const served = () => env.getVersionService()!.cache.peek(PKG, "1.0.0");
      expect(
         await until(() => served()?.refusedInputCount() === 0, 30_000),
      ).toBe(true);
      expect(timedCalls(recheck).every((c) => c[2] === "timer")).toBe(true);
      expect(served()!.inputsAnswer().inputs?.[0]).toMatchObject({
         verdict: "bound",
         reason: "healed",
      });
      // Healed: the timer stops.
      const calls = recheck.mock.calls.length;
      await new Promise((resolve) => setTimeout(resolve, 600));
      expect(recheck.mock.calls.length).toBe(calls);
   }, 60_000);

   /** Run `query` against `pkg`'s model, as a request would. */
   function run(pkg: Package, query: string) {
      return pkg.getModel("model.malloy")!.runQuery(unrecordedAudit(), {
         query,
         filterParams: {},
         responseShape: "compact",
      });
   }

   it("heals a dropped column's refusal on its own timer once the column is back, with no reload", async () => {
      await publish(await newEnvironment(), csvSource("1.0.0"));
      const data = path.join(envPath, PKG, "1.0.0", "data", "t.csv");
      // A contract column is dropped while no copy is loaded.
      fs.writeFileSync(data, "id,label\n1,a\n");
      const env = await newEnvironment();
      quickRefusedRechecks(env, 100);
      const recheck = spyOn(env, "recheckVersion");
      const refused = await version(env, "1.0.0");
      expect(refused.refusedInputCount()).toBe(1);
      expect(refused.getInputFindings().map((f) => f.code)).toContain(
         "load-type-field-missing",
      );
      // The column comes back: the timer's re-check heals it, with no
      // reload, route re-check or republish.
      fs.writeFileSync(data, "id,label,extra\n1,a,x\n");
      const served = () => env.getVersionService()!.cache.peek(PKG, "1.0.0");
      expect(
         await until(() => served()?.refusedInputCount() === 0, 30_000),
      ).toBe(true);
      expect(timedCalls(recheck).every((c) => c[2] === "timer")).toBe(true);
      expect(served()!.inputsAnswer().inputs?.[0]).toMatchObject({
         verdict: "bound",
         reason: "healed",
      });
   }, 60_000);

   it("refuses a retyped column after a query's type error, and heals it on its timer once the type is back", async () => {
      await publish(await newEnvironment(), csvSource("1.0.0"));
      const data = path.join(envPath, PKG, "1.0.0", "data", "t.csv");
      const env = await newEnvironment();
      quickRefusedRechecks(env, 100);
      const loaded = await version(env, "1.0.0");
      expect(loaded.refusedInputCount()).toBe(0);
      // The warehouse retypes `id` (a number in the contract) to text under
      // the loaded copy: the next query fails at the warehouse with a type
      // error, not a missing column.
      fs.writeFileSync(data, "id,label,extra\nx,a,x\n");
      const failed = await run(loaded, "run: t -> { aggregate: s is id.sum() }")
         .then(() => undefined)
         .catch((e: unknown) => e);
      expect(String(failed)).toMatch(/No function matches|sum\(VARCHAR\)/);
      // That rejection re-checks the version, which refuses the retype.
      const served = () => env.getVersionService()!.cache.peek(PKG, "1.0.0");
      expect(
         await until(() => served()?.refusedInputCount() === 1, 30_000),
      ).toBe(true);
      const findings = served()!.getInputFindings();
      expect(findings.map((f) => f.code)).toContain("load-type-field-mismatch");
      expect(
         findings.find((f) => f.code === "load-type-field-mismatch")?.phase,
      ).toBe("query");
      // The type comes back: the timed re-check heals it, no reload.
      fs.writeFileSync(data, "id,label,extra\n1,a,x\n");
      expect(
         await until(() => served()?.refusedInputCount() === 0, 30_000),
      ).toBe(true);
   }, 60_000);

   it("starts at most one re-check a minute per version on queries' type errors", async () => {
      await publish(await newEnvironment(), csvSource("1.0.0"));
      const env = await newEnvironment();
      const loaded = await version(env, "1.0.0");
      // The re-check itself does nothing, so the copy queried stays the one
      // served and only the rate limit holds the later queries back.
      const recheck = spyOn(env, "recheckVersion").mockImplementation(
         async () => loaded,
      );
      fs.writeFileSync(
         path.join(envPath, PKG, "1.0.0", "data", "t.csv"),
         "id,label,extra\nx,a,x\n",
      );
      for (let i = 0; i < 3; i++) {
         await run(loaded, "run: t -> { aggregate: s is id.sum() }").catch(
            () => undefined,
         );
      }
      expect(recheck).toHaveBeenCalledTimes(1);
      expect(recheck.mock.calls[0]?.slice(0, 3)).toEqual([
         PKG,
         "1.0.0",
         "query",
      ]);
      recheck.mockRestore();
   }, 60_000);

   it("loads nothing for a timed re-check whose copy left service while it waited", async () => {
      await publish(await newEnvironment(), csvSource("1.0.0"));
      const env = await newEnvironment();
      const scheduled = await version(env, "1.0.0");
      const versions = env.getVersionService()!;
      versions.cache.evict(PKG, "1.0.0");
      const failed = await env
         .recheckVersion(PKG, "1.0.0", "timer", scheduled)
         .catch((e: unknown) => e);
      expect(failed).toBeInstanceOf(Error);
      // Not loaded for the timer: only a request loads it.
      expect(versions.cache.peek(PKG, "1.0.0")).toBeUndefined();
   }, 60_000);

   it("keeps a timer for a still-refused copy a timed re-check loaded when reading latest fails", async () => {
      await publish(await newEnvironment(), csvSource("1.0.0"));
      fs.rmSync(path.join(envPath, PKG, "1.0.0", "data", "t.csv"));
      const env = await newEnvironment();
      quickRefusedRechecks(env, 3_600_000);
      const refused = needsLoad(await version(env, "1.0.0"));
      expect(refused.refusedInputCount()).toBe(1);
      const versions = env.getVersionService()!;
      // The served notice of the copy the re-check loads never comes.
      const latest = spyOn(
         versions as unknown as { latestOf(p: string): Promise<string> },
         "latestOf",
      ).mockRejectedValue(new Error("registry unavailable"));
      const recheck = spyOn(env, "recheckVersion");
      try {
         quickRefusedRechecks(env, 50);
         (
            env as unknown as {
               scheduleRefusedRecheck(p: string, c: Package, b: boolean): void;
            }
         ).scheduleRefusedRecheck(PKG, refused, false);
         expect(await until(() => recheck.mock.calls.length >= 1, 20_000)).toBe(
            true,
         );
         const now = (await recheck.mock.results[0]?.value) as Package;
         expect(now).not.toBe(refused);
         expect(now.refusedInputCount()).toBe(1);
         const timers = versionSlotField<{ copy: WeakRef<Package> }>(env, {
            get: (slot) => slot.inputs.refusedRecheck,
            set: () => {},
         });
         expect(
            await until(
               () =>
                  timers.get(JSON.stringify([PKG, "1.0.0"]))?.copy.deref() ===
                  now,
               5_000,
            ),
         ).toBe(true);
      } finally {
         latest.mockRestore();
         quickRefusedRechecks(env, 3_600_000);
      }
   }, 60_000);

   it.each([
      ["beside the copy served", undefined],
      [
         "in place, with no room for a second copy",
         {
            isBackpressured: () => false,
            getStatus: () => ({ rssBytes: 75, lowWaterBytes: 70 }),
         },
      ],
   ])(
      "never keeps a re-check's copy once its environment has closed (%s)",
      async (_how, governor) => {
         await publish(await newEnvironment(), csvSource("1.0.0"));
         const env = await newEnvironment();
         needsLoad(await version(env, "1.0.0"));
         env.setMemoryGovernor(
            (governor ?? null) as unknown as Parameters<
               Environment["setMemoryGovernor"]
            >[0],
         );
         const versions = env.getVersionService()!;
         const internals = versions as unknown as {
            loadFromRegistry(p: string, v: string): Promise<Package>;
         };
         const original = internals.loadFromRegistry.bind(versions);
         let closed = false;
         spyOn(internals, "loadFromRegistry").mockImplementation(
            async (p, v) => {
               const fresh = await original(p, v);
               // The environment is deleted while the first copy loads.
               if (!closed) {
                  closed = true;
                  await env.closeAllConnections();
               }
               return fresh;
            },
         );
         await env.recheckVersion(PKG, "1.0.0", "route").catch(() => undefined);
         expect(versions.cache.peek(PKG, "1.0.0")).toBeUndefined();
      },
      60_000,
   );

   it("spreads a timed re-check's delay by a fifth either way, backed off and capped", () => {
      expect(refusedRecheckDelay(0, 1000, 8000, () => 0)).toBe(800);
      expect(refusedRecheckDelay(0, 1000, 8000, () => 1)).toBe(1200);
      expect(refusedRecheckDelay(0, 1000, 8000, () => 0.5)).toBe(1000);
      expect(refusedRecheckDelay(2, 1000, 8000, () => 0.5)).toBe(4000);
      expect(refusedRecheckDelay(9, 1000, 8000, () => 1)).toBe(9600);
      // The sweep's longest interval, spread its most, is still a delay a
      // timer can wait (2^31 - 1 ms); past it a timer fires at once.
      const longest = 1_700_000 * 1000;
      expect(refusedRecheckDelay(0, longest, longest, () => 1)).toBeLessThan(
         2 ** 31 - 1,
      );
   });

   it("runs at most two timed re-checks at once in an environment", async () => {
      for (const v of ["1.0.0", "2.0.0", "3.0.0"]) {
         await publish(await newEnvironment(), csvSource(v));
         fs.rmSync(path.join(envPath, PKG, v, "data", "t.csv"));
      }
      const env = await newEnvironment();
      // Loaded with the timer far off, then all three due at once.
      quickRefusedRechecks(env, 3_600_000);
      const loaded = await Promise.all(
         ["1.0.0", "2.0.0", "3.0.0"].map((v) => version(env, v)),
      );
      expect(loaded.map((p) => p.refusedInputCount())).toEqual([1, 1, 1]);
      let inFlight = 0;
      let most = 0;
      const recheck = spyOn(env, "recheckVersion").mockImplementation(
         async () => {
            most = Math.max(most, ++inFlight);
            await new Promise((resolve) => setTimeout(resolve, 3_000));
            inFlight--;
            return undefined as never;
         },
      );
      quickRefusedRechecks(env, 50);
      const schedule = (
         env as unknown as {
            scheduleRefusedRecheck(p: string, c: Package, b: boolean): void;
         }
      ).scheduleRefusedRecheck.bind(env);
      for (const copy of loaded) schedule(PKG, copy, false);
      expect(await until(() => recheck.mock.calls.length >= 3, 20_000)).toBe(
         true,
      );
      expect(most).toBe(2);
      await Promise.all(recheck.mock.results.map((r) => r.value));
   }, 60_000);

   it("re-checks on its timer only a refusal a missing table or a dropped or retyped column made", () => {
      const holding = (code: string) => ({
         getInputVerdicts: () =>
            new Map([
               [
                  "k",
                  {
                     connectionName: "duckdb",
                     handle: "t",
                     verdict: "refused" as const,
                     reason: "refused" as const,
                     findings: [{ code } as never],
                     at: "",
                  },
               ],
            ]),
      });
      expect(holdsTableRefusal(holding("load-table-missing"))).toBe(true);
      // A contract column dropped or retyped, which a later read can find
      // back.
      expect(holdsTableRefusal(holding("load-type-field-missing"))).toBe(true);
      expect(holdsTableRefusal(holding("load-type-field-mismatch"))).toBe(true);
      // A reload does not change an unreadable table or a refused extract.
      expect(holdsTableRefusal(holding("load-table-unreadable"))).toBe(false);
   });

   it("re-checks on its timer a plan whose upstream check the session broker cut short", () => {
      const planned = (reason: string) => ({
         getBuildPlan: () =>
            ({ omittedSources: [{ sourceID: "s@f", reason }] }) as never,
      });
      expect(
         holdsIncompleteUpstreamCheck(planned("upstream_check_incomplete")),
      ).toBe(true);
      expect(holdsIncompleteUpstreamCheck(planned("projection_failed"))).toBe(
         false,
      );
      // A plan that cannot be read now says nothing.
      expect(
         holdsIncompleteUpstreamCheck({
            getBuildPlan: () => {
               throw new Error("refreshing");
            },
         } as never),
      ).toBe(false);
   });

   it("re-derives an unversioned package's plan on its timer while an upstream check is incomplete", async () => {
      // The environment's own method, over a package whose plan left a
      // source out as upstream_check_incomplete.
      const env = Object.create(Environment.prototype) as Record<
         string,
         unknown
      > & { scheduleIncompleteUpstreamRefresh(pkg: unknown): void };
      Object.assign(env, {
         incompleteUpstreamRefreshes: new WeakMap(),
         refusedRecheckBaseMs: 20,
         refusedRecheckMaxMs: 20,
         closed: false,
         // The environment's plan-refresh queue, open (a real Environment
         // makes it as it is constructed).
         planRefreshes: { isClosed: () => false },
         isLoadedCopy: () => true,
         servesOlderModel: () => false,
      });
      let incomplete = true;
      let refreshed = 0;
      const pkg = {
         getVersionId: () => undefined,
         getBuildPlan: () => ({
            omittedSources: incomplete
               ? [{ sourceID: "s@f", reason: "upstream_check_incomplete" }]
               : [],
         }),
         markBuildPlanStale: () => undefined,
         refreshBuildPlan: async () => {
            refreshed++;
            // The second re-derivation reads the table: planned.
            if (refreshed >= 2) incomplete = false;
            return true;
         },
      };
      env.scheduleIncompleteUpstreamRefresh(pkg);
      for (let i = 0; i < 100 && refreshed < 2; i++) {
         await new Promise((resolve) => setTimeout(resolve, 20));
      }
      expect(refreshed).toBe(2);
      // Planned now: no further re-derivation is scheduled.
      await new Promise((resolve) => setTimeout(resolve, 100));
      expect(refreshed).toBe(2);
   });

   it("arms the incomplete-upstream timer when a plan is derived again", () => {
      const env = Object.create(Environment.prototype) as Record<
         string,
         unknown
      > & { reconcileIncompleteUpstream(pkg: unknown): void };
      const calls: string[] = [];
      const unversioned = {
         getVersionId: () => undefined,
         getPackageName: () => "p",
      };
      Object.assign(env, {
         packages: new Map([["p", unversioned]]),
         scheduleIncompleteUpstreamRefresh: () => calls.push("refresh"),
         reconcileRefusedRecheck: (name: string) =>
            calls.push(`recheck ${name}`),
      });
      env.reconcileIncompleteUpstream(unversioned);
      env.reconcileIncompleteUpstream({
         getVersionId: () => "1.0.0",
         getPackageName: () => "v",
      });
      expect(calls).toEqual(["refresh", "recheck v"]);
   });

   it("stops re-checking a version on its timer once it unloads", async () => {
      await publish(await newEnvironment(), csvSource("1.0.0"));
      fs.rmSync(path.join(envPath, PKG, "1.0.0", "data", "t.csv"));
      const env = await newEnvironment();
      quickRefusedRechecks(env, 3_600_000);
      expect((await version(env, "1.0.0")).refusedInputCount()).toBe(1);
      const recheck = spyOn(env, "recheckVersion");
      const scheduled = versionSlotField<unknown>(env, {
         get: (slot) => slot.inputs.refusedRecheck,
         set: () => {},
      });
      const key = JSON.stringify([PKG, "1.0.0"]);
      expect(scheduled.has(key)).toBe(true);
      quickRefusedRechecks(env, 300);
      (
         env as unknown as {
            scheduleRefusedRecheck(p: string, c: Package, b: boolean): void;
         }
      ).scheduleRefusedRecheck(
         PKG,
         env.getVersionService()!.cache.peek(PKG, "1.0.0")!,
         false,
      );
      env.getVersionService()!.cache.evict(PKG, "1.0.0");
      // Its timer is cleared as the copy is released, not left to fire.
      expect(scheduled.has(key)).toBe(false);
      await new Promise((resolve) => setTimeout(resolve, 1_000));
      expect(recheck).not.toHaveBeenCalled();
   }, 60_000);

   /** The triggers of `recheck`'s calls that a timer made, not a load. */
   function timedCalls(recheck: { mock: { calls: unknown[][] } }): unknown[][] {
      return recheck.mock.calls.filter((c) => c[2] !== "background");
   }

   /** `copy` as one whose contract could not be read: a re-check loads it again. */
   function needsLoad(copy: Package): Package {
      copy.bindingFacts.storeUnread = true;
      return copy;
   }

   /** `env` with the opt-in sweep's interval brought to `ms` (0 is off). */
   function sweepEvery(env: Environment, ms: number): void {
      Object.assign(env as unknown as Record<string, number>, {
         recheckSweepMs: ms,
      });
   }

   it("re-checks no healthy version on its timer while the sweep is off, the default", async () => {
      await publish(await newEnvironment(), csvSource("1.0.0"));
      const env = await newEnvironment();
      quickRefusedRechecks(env, 50);
      expect((await version(env, "1.0.0")).refusedInputCount()).toBe(0);
      const recheck = spyOn(env, "recheckVersion");
      const scheduled = versionSlotField<unknown>(env, {
         get: (slot) => slot.inputs.refusedRecheck,
         set: () => {},
      });
      expect(scheduled.has(JSON.stringify([PKG, "1.0.0"]))).toBe(false);
      await new Promise((resolve) => setTimeout(resolve, 1_000));
      expect(recheck).not.toHaveBeenCalled();
   }, 60_000);

   it("finds a retype no query hit when the sweep is on, and refuses it", async () => {
      await publish(await newEnvironment(), csvSource("1.0.0"));
      // The setting, as a server reads it at startup.
      const env = await withSettings(
         { env: { PUBLISHER_INPUTS_RECHECK_SWEEP_SECONDS: "1" } },
         () => newEnvironment(),
      );
      expect(
         (env as unknown as { recheckSweepMs: number }).recheckSweepMs,
      ).toBe(1_000);
      sweepEvery(env, 200);
      const recheck = spyOn(env, "recheckVersion");
      const loaded = await version(env, "1.0.0");
      expect(loaded.refusedInputCount()).toBe(0);
      // The warehouse retypes `id` under the loaded copy; no query runs.
      fs.writeFileSync(
         path.join(envPath, PKG, "1.0.0", "data", "t.csv"),
         "id,label,extra\nx,a,x\n",
      );
      const served = () => env.getVersionService()!.cache.peek(PKG, "1.0.0");
      expect(
         await until(() => served()?.refusedInputCount() === 1, 30_000),
      ).toBe(true);
      expect(
         served()!
            .getInputFindings()
            .map((f) => f.code),
      ).toContain("load-type-field-mismatch");
      expect(timedCalls(recheck).length).toBeGreaterThan(0);
      expect(timedCalls(recheck).every((c) => c[2] === "sweep")).toBe(true);
      // Refused, it moves to the refused-table timer's backoff.
      const entry = peekVersionSlot(env, PKG, "1.0.0")?.inputs.refusedRecheck;
      expect(entry?.sweep).toBe(false);
   }, 60_000);

   it("runs at most one sweep re-check at once, leaving the other to a refused version's", async () => {
      for (const v of ["1.0.0", "2.0.0", "3.0.0", "4.0.0"]) {
         await publish(await newEnvironment(), csvSource(v));
      }
      fs.rmSync(path.join(envPath, PKG, "4.0.0", "data", "t.csv"));
      const env = await newEnvironment();
      // Loaded with both timers far off, then all four due at once.
      sweepEvery(env, 3_600_000);
      quickRefusedRechecks(env, 3_600_000);
      const loaded = await Promise.all(
         ["1.0.0", "2.0.0", "3.0.0", "4.0.0"].map((v) => version(env, v)),
      );
      expect(loaded.map((p) => p.refusedInputCount())).toEqual([0, 0, 0, 1]);
      let sweeps = 0;
      let mostSweeps = 0;
      let refusedStartedBeside = false;
      const recheck = spyOn(env, "recheckVersion").mockImplementation(
         async (_p, _v, trigger) => {
            if (trigger === "sweep") {
               mostSweeps = Math.max(mostSweeps, ++sweeps);
               await new Promise((resolve) => setTimeout(resolve, 3_000));
               sweeps--;
            } else {
               refusedStartedBeside ||= sweeps > 0;
               await new Promise((resolve) => setTimeout(resolve, 100));
            }
            return undefined as never;
         },
      );
      sweepEvery(env, 50);
      quickRefusedRechecks(env, 200);
      const schedule = (
         env as unknown as {
            scheduleRefusedRecheck(p: string, c: Package, b: boolean): void;
         }
      ).scheduleRefusedRecheck.bind(env);
      for (const copy of loaded) schedule(PKG, copy, false);
      expect(
         await until(
            () =>
               recheck.mock.calls.filter((c) => c[2] === "sweep").length >= 3 &&
               recheck.mock.calls.some((c) => c[2] === "timer"),
            30_000,
         ),
      ).toBe(true);
      expect(mostSweeps).toBe(1);
      // The refused version's re-check ran while a sweep held the other slot.
      expect(refusedStartedBeside).toBe(true);
      await Promise.all(recheck.mock.results.map((r) => r.value));
   }, 60_000);

   it("stops the sweep's re-checks of a version once it unloads", async () => {
      await publish(await newEnvironment(), csvSource("1.0.0"));
      const env = await newEnvironment();
      sweepEvery(env, 300);
      const recheck = spyOn(env, "recheckVersion");
      expect((await version(env, "1.0.0")).refusedInputCount()).toBe(0);
      const scheduled = versionSlotField<unknown>(env, {
         get: (slot) => slot.inputs.refusedRecheck,
         set: () => {},
      });
      const key = JSON.stringify([PKG, "1.0.0"]);
      expect(scheduled.has(key)).toBe(true);
      env.getVersionService()!.cache.evict(PKG, "1.0.0");
      expect(scheduled.has(key)).toBe(false);
      // Only a re-check after the unload counts: on a loaded runner the load
      // can outlast one sweep period, so a sweep may run before it.
      recheck.mockClear();
      await new Promise((resolve) => setTimeout(resolve, 1_000));
      expect(recheck).not.toHaveBeenCalled();
   }, 60_000);

   /** Whether the version's slot holds a timed re-check's timer. */
   function hasTimer(env: Environment): boolean {
      return (
         peekVersionSlot(env, PKG, "1.0.0")?.inputs.refusedRecheck !== undefined
      );
   }

   it("stops the sweep's re-checks of a version once it is deleted", async () => {
      await publish(await newEnvironment(), csvSource("1.0.0"));
      const env = await newEnvironment();
      sweepEvery(env, 300);
      const recheck = spyOn(env, "recheckVersion");
      expect((await version(env, "1.0.0")).refusedInputCount()).toBe(0);
      expect(hasTimer(env)).toBe(true);
      await env.getVersionService()!.deleteVersion(PKG, "1.0.0");
      expect(hasTimer(env)).toBe(false);
      // Only a re-check after the delete counts: on a loaded runner the load
      // and the delete can outlast one sweep period, so a sweep may run first.
      recheck.mockClear();
      await new Promise((resolve) => setTimeout(resolve, 1_000));
      expect(recheck).not.toHaveBeenCalled();
   }, 60_000);

   it("stops the sweep's re-checks once the environment closes", async () => {
      await publish(await newEnvironment(), csvSource("1.0.0"));
      const env = await newEnvironment();
      sweepEvery(env, 300);
      const recheck = spyOn(env, "recheckVersion");
      expect((await version(env, "1.0.0")).refusedInputCount()).toBe(0);
      expect(hasTimer(env)).toBe(true);
      await env.closeAllConnections();
      expect(hasTimer(env)).toBe(false);
      // Only a re-check after the close counts: on a loaded runner the load
      // and the close can outlast one sweep period, so a sweep may run first.
      recheck.mockClear();
      await new Promise((resolve) => setTimeout(resolve, 1_000));
      expect(recheck).not.toHaveBeenCalled();
   }, 60_000);

   it("moves the sweep's timer to the copy a rebind serves, and stops the replaced copy's", async () => {
      await publish(await newEnvironment(), csvSource("1.0.0"));
      const env = await newEnvironment();
      sweepEvery(env, 3_600_000);
      const first = await version(env, "1.0.0");
      const before = peekVersionSlot(env, PKG, "1.0.0")?.inputs.refusedRecheck;
      expect(before?.copy.deref()).toBe(first);
      const manifest = path.join(root, "empty-manifest.json");
      fs.writeFileSync(
         manifest,
         JSON.stringify({ builtAt: new Date().toISOString(), entries: {} }),
      );
      await env.getVersionService()!.setManifest(PKG, "1.0.0", manifest);
      const served = env.getVersionService()!.cache.peek(PKG, "1.0.0");
      expect(served).toBeDefined();
      await inputChecksSettled(env, PKG, "1.0.0");
      const after = peekVersionSlot(env, PKG, "1.0.0")?.inputs.refusedRecheck;
      // One timer, for the copy served now.
      expect(after?.copy.deref()).toBe(served);
      expect(after?.sweep).toBe(true);
      if (served !== first) expect(after).not.toBe(before);
      // Its re-checks name only the copy served.
      const recheck = spyOn(env, "recheckVersion");
      sweepEvery(env, 100);
      (
         env as unknown as {
            scheduleRefusedRecheck(p: string, c: Package, b: boolean): void;
         }
      ).scheduleRefusedRecheck(PKG, served!, false);
      expect(await until(() => recheck.mock.calls.length >= 1, 20_000)).toBe(
         true,
      );
      expect(recheck.mock.calls.every((c) => c[3] === served)).toBe(true);
      await Promise.all(
         recheck.mock.results.map((r) =>
            (r.value as Promise<unknown>).catch(() => undefined),
         ),
      );
      sweepEvery(env, 0);
   }, 60_000);

   it("backs the query-started re-check off while re-checks come back incomplete, and resets it when one completes", async () => {
      await publish(await newEnvironment(), csvSource("1.0.0"));
      const env = await newEnvironment();
      await version(env, "1.0.0");
      // The re-check's read says nothing of the table (a warehouse
      // incident): its copy reports the check incomplete.
      const findings = spyOn(
         PackageClass.prototype,
         "getInputFindings",
      ).mockImplementation(
         () =>
            [{ code: "load-check-incomplete" }] as unknown as ReturnType<
               Package["getInputFindings"]
            >,
      );
      const incomplete = await env.recheckVersion(PKG, "1.0.0", "route");
      expect(incomplete.refusedInputCount()).toBe(0);
      expect(incomplete.getInputFindings().map((f) => f.code)).toContain(
         "load-check-incomplete",
      );
      const recheck = spyOn(env, "recheckVersion");
      const at = versionSlotField<number>(env, {
         get: (slot) => slot.inputs.queryRecheck?.at,
         set: (slot, value) => {
            slot.inputs.queryRecheck = {
               ...slot.inputs.queryRecheck,
               at: value,
            };
         },
      });
      const key = JSON.stringify([PKG, "1.0.0"]);
      // A minute and more since the last query-started re-check: backed off,
      // it does not start another yet.
      at.set(key, Date.now() - 61_000);
      env.recheckAfterQueryRejection(PKG, "1.0.0");
      expect(recheck).not.toHaveBeenCalled();
      // The table reads again: a completed re-check resets the backoff.
      findings.mockRestore();
      recheck.mockRestore();
      const complete = await env.recheckVersion(PKG, "1.0.0", "route");
      expect(complete.getInputFindings().map((f) => f.code)).not.toContain(
         "load-check-incomplete",
      );
      const again = spyOn(env, "recheckVersion");
      at.set(key, Date.now() - 61_000);
      env.recheckAfterQueryRejection(PKG, "1.0.0");
      expect(again).toHaveBeenCalledTimes(1);
      await again.mock.results[0]?.value;
   }, 60_000);

   it("backs the query-started re-check off when one refuses nothing", async () => {
      await publish(await newEnvironment(), csvSource("1.0.0"));
      const env = await newEnvironment();
      await version(env, "1.0.0");
      // The warehouse rejected a query, but no input drifted: the re-check
      // completes and refuses nothing.
      const useless = await env.recheckVersion(PKG, "1.0.0", "query");
      expect(useless.refusedInputCount()).toBe(0);
      expect(useless.getInputFindings().map((f) => f.code)).not.toContain(
         "load-check-incomplete",
      );
      const recheck = spyOn(env, "recheckVersion");
      const at = versionSlotField<number>(env, {
         get: (slot) => slot.inputs.queryRecheck?.at,
         set: (slot, value) => {
            slot.inputs.queryRecheck = {
               ...slot.inputs.queryRecheck,
               at: value,
            };
         },
      });
      const key = JSON.stringify([PKG, "1.0.0"]);
      at.set(key, Date.now() - 61_000);
      env.recheckAfterQueryRejection(PKG, "1.0.0");
      expect(recheck).not.toHaveBeenCalled();
      // Twice the minute has passed: the next one runs.
      at.set(key, Date.now() - 121_000);
      env.recheckAfterQueryRejection(PKG, "1.0.0");
      expect(recheck).toHaveBeenCalledTimes(1);
      await recheck.mock.results[0]?.value;
   }, 60_000);

   it("backs the query-started re-check off when one refuses nothing new, on a version already holding a refusal", async () => {
      // Two sources: `t` loses a contract column, `u` stays healthy.
      const dir = path.join(root, "sources", "two-1.0.0");
      writePackageFiles(
         dir,
         {
            "data/t.csv": "id,label,extra\n1,a,x\n",
            "data/u.csv": "id,label\n1,a\n",
            "model.malloy":
               "source: t is duckdb.table('data/t.csv')\nsource: u is duckdb.table('data/u.csv')\n",
         },
         { manifest: { name: PKG, version: "1.0.0" } },
      );
      await publish(await newEnvironment(), dir);
      fs.writeFileSync(
         path.join(envPath, PKG, "1.0.0", "data", "t.csv"),
         "id,label\n1,a\n",
      );
      const env = await newEnvironment();
      // The timer stays out of the way.
      quickRefusedRechecks(env, 3_600_000);
      const holding = await version(env, "1.0.0");
      expect(holding.refusedInputCount()).toBe(1);
      const served = () => env.getVersionService()!.cache.peek(PKG, "1.0.0")!;
      // A user's own type mistake on the healthy source: the warehouse
      // rejects the cast of its values.
      const mistake = "run: u -> { aggregate: s is sum(label::number) }";
      const recheck = spyOn(env, "recheckVersion");
      const failed = await run(served(), mistake).catch((e: unknown) => e);
      expect(String(failed)).toMatch(/Conversion Error/);
      expect(recheck).toHaveBeenCalledTimes(1);
      const first = (await recheck.mock.results[0]?.value) as Package;
      // The same refusal as before, and nothing new.
      expect(first.refusedInputCount()).toBe(1);
      const at = versionSlotField<number>(env, {
         get: (slot) => slot.inputs.queryRecheck?.at,
         set: (slot, value) => {
            slot.inputs.queryRecheck = {
               ...slot.inputs.queryRecheck,
               at: value,
            };
         },
      });
      const key = JSON.stringify([PKG, "1.0.0"]);
      // A minute and more later, the same mistake: backed off, it starts
      // no re-check.
      at.set(key, Date.now() - 61_000);
      await run(served(), mistake).catch(() => undefined);
      expect(recheck).toHaveBeenCalledTimes(1);
      recheck.mockRestore();
   }, 60_000);

   it("marks the findings of a re-check a query started with phase query, and a route's with load", async () => {
      await publish(await newEnvironment(), csvSource("1.0.0"));
      fs.writeFileSync(
         path.join(envPath, PKG, "1.0.0", "data", "t.csv"),
         "id,label\n1,a\n",
      );
      const env = await newEnvironment();
      await version(env, "1.0.0");
      const byQuery = await env.recheckVersion(PKG, "1.0.0", "query");
      const phases = (pkg: Package) =>
         new Set(pkg.getInputFindings().map((f) => f.phase));
      expect(phases(byQuery)).toEqual(new Set(["query"]));
      const byRoute = await env.recheckVersion(PKG, "1.0.0", "route");
      expect(phases(byRoute)).toEqual(new Set(["load"]));
   });

   it("leaves the copy a re-check replaces to a build of it still running", async () => {
      await publish(await newEnvironment(), csvSource("1.0.0"));
      const env = await newEnvironment();
      const before = needsLoad(await version(env, "1.0.0"));
      const release = env.registerVersionBuild(PKG, "1.0.0");
      const pending = {
         get: (key: string) => {
            const retired = peekVersionSlot(env, ...splitKey(key))?.copies
               .retired;
            return retired?.length ? retired : undefined;
         },
         has: (key: string) =>
            (peekVersionSlot(env, ...splitKey(key))?.copies.retired.length ??
               0) > 0,
      };
      try {
         const after = await env.recheckVersion(PKG, "1.0.0", "route");
         expect(after).not.toBe(before);
         // Held until the build settles, not released on the eviction's timer.
         expect(pending.get(`${PKG}@1.0.0`)).toEqual([before]);
      } finally {
         release();
      }
      expect(pending.has(`${PKG}@1.0.0`)).toBe(false);
   });

   it("keeps the copy serving when memory pressure refuses a re-check", async () => {
      await publish(await newEnvironment(), csvSource("1.0.0"));
      const env = await newEnvironment();
      const before = needsLoad(await version(env, "1.0.0"));
      env.setMemoryGovernor({
         isBackpressured: () => true,
      } as unknown as Parameters<Environment["setMemoryGovernor"]>[0]);
      const refused = await env
         .recheckVersion(PKG, "1.0.0", "route")
         .catch((e: unknown) => e);
      expect(refused).toBeInstanceOf(PackageAdmissionRefusedError);
      env.setMemoryGovernor(null);
      expect(env.getVersionService()!.cache.peek(PKG, "1.0.0")).toBe(before);
   });

   it("heals a version on a route re-check with RSS between the low- and high-water marks, reloading in place", async () => {
      await publish(await newEnvironment(), csvSource("1.0.0"));
      const data = path.join(envPath, PKG, "1.0.0", "data", "t.csv");
      const held = `${data}.gone`;
      fs.renameSync(data, held);
      const env = await newEnvironment();
      expect(needsLoad(await version(env, "1.0.0")).refusedInputCount()).toBe(
         1,
      );
      fs.renameSync(held, data);
      // Below back-pressure, above the low-water mark: no room for a second
      // copy, so the copy served is reloaded in place.
      env.setMemoryGovernor({
         isBackpressured: () => false,
         getStatus: () => ({ rssBytes: 75, lowWaterBytes: 70 }),
      } as unknown as Parameters<Environment["setMemoryGovernor"]>[0]);
      const beside = spyOn(env.getVersionService()!, "reloadBeside");
      try {
         const healed = await env.recheckVersion(PKG, "1.0.0", "route");
         expect(healed.refusedInputCount()).toBe(0);
         expect(beside).not.toHaveBeenCalled();
         expect(env.getVersionService()!.cache.peek(PKG, "1.0.0")).toBe(healed);
      } finally {
         env.setMemoryGovernor(null);
      }
   }, 60_000);

   it("never puts a re-check's copy back after a memory unload overtook it", async () => {
      await publish(await newEnvironment(), csvSource("1.0.0"));
      const env = await newEnvironment();
      needsLoad(await version(env, "1.0.0"));
      const versions = env.getVersionService()!;
      const internals = versions as unknown as {
         loadFromRegistry(p: string, v: string): Promise<Package>;
      };
      const original = internals.loadFromRegistry.bind(versions);
      let fresh: Package | undefined;
      spyOn(internals, "loadFromRegistry").mockImplementation(async (p, v) => {
         fresh = await original(p, v);
         // The memory governor unloads the version while it loads.
         versions.cache.evict(p, v);
         return fresh;
      });
      const failed = await env
         .recheckVersion(PKG, "1.0.0", "timer")
         .catch((e: unknown) => e);
      expect(failed).toBeInstanceOf(PackageAdmissionRefusedError);
      expect(fresh).toBeDefined();
      expect(versions.cache.peek(PKG, "1.0.0")).toBeUndefined();
   }, 60_000);

   it("keeps the copy serving when a re-check's load fails", async () => {
      await publish(await newEnvironment(), csvSource("1.0.0"));
      const env = await newEnvironment();
      const before = needsLoad(await version(env, "1.0.0"));
      // The version's files are gone, here and at their location: the
      // re-check's load fails.
      fs.rmSync(path.join(envPath, PKG, "1.0.0"), {
         recursive: true,
         force: true,
      });
      fs.rmSync(path.join(root, "sources", "csv-1.0.0"), {
         recursive: true,
         force: true,
      });
      const failed = await env
         .recheckVersion(PKG, "1.0.0", "route")
         .catch((e: unknown) => e);
      expect(failed).toBeInstanceOf(Error);
      // The copy loaded before serves on, as it was.
      expect(env.getVersionService()!.cache.peek(PKG, "1.0.0")).toBe(before);
      expect(await version(env, "1.0.0")).toBe(before);
   }, 60_000);

   it("keeps a version's last verdicts for its content only, and forgets them when it is deleted", async () => {
      await publish(await newEnvironment(), csvSource("1.0.0"));
      fs.writeFileSync(
         path.join(envPath, PKG, "1.0.0", "data", "t.csv"),
         "id,label\n1,a\n",
      );
      const env = await newEnvironment();
      expect((await version(env, "1.0.0")).refusedInputCount()).toBe(1);
      const row = await repo.getVersion(ENV_ID, PKG, "1.0.0");
      const lastVerdictsFor = (
         env as unknown as {
            lastVerdictsFor(
               p: string,
               v: { versionId: string; contentHash?: string },
            ): unknown;
         }
      ).lastVerdictsFor.bind(env);
      expect(
         lastVerdictsFor(PKG, {
            versionId: "1.0.0",
            contentHash: row!.contentHash,
         }),
      ).toBeDefined();
      // Other content published under the same id inherits nothing.
      expect(
         lastVerdictsFor(PKG, { versionId: "1.0.0", contentHash: "other" }),
      ).toBeUndefined();
      await env.getVersionService()!.deleteVersion(PKG, "1.0.0");
      expect(
         lastVerdictsFor(PKG, {
            versionId: "1.0.0",
            contentHash: row!.contentHash,
         }),
      ).toBeUndefined();
   });

   it("keeps the verdicts a manifest bind reached past the copy's eviction", async () => {
      await publish(await newEnvironment(), csvSource("1.0.0"));
      const env = await newEnvironment();
      const served = await version(env, "1.0.0");
      expect(served.refusedInputCount()).toBe(0);
      const row = await repo.getVersion(ENV_ID, PKG, "1.0.0");
      const lastVerdictsFor = (
         env as unknown as {
            lastVerdictsFor(
               p: string,
               v: { versionId: string; contentHash?: string },
            ): ReadonlyMap<string, { verdict: string }> | undefined;
         }
      ).lastVerdictsFor.bind(env);
      // The column goes, and a manifest bind of the served copy refuses it.
      fs.writeFileSync(
         path.join(envPath, PKG, "1.0.0", "data", "t.csv"),
         "id,label\n1,a\n",
      );
      await served.reloadAllModels({});
      await inputChecksSettled(env, PKG, "1.0.0");
      expect(served.refusedInputCount()).toBe(1);
      env.unloadVersionForMemory(PKG, "1.0.0");
      const kept = lastVerdictsFor(PKG, {
         versionId: "1.0.0",
         contentHash: row!.contentHash,
      });
      expect([...(kept?.values() ?? [])].map((v) => v.verdict)).toEqual([
         "refused",
      ]);
   });

   it("re-checks on a query's warehouse rejection only from the copy served", async () => {
      await publish(await newEnvironment(), csvSource("1.0.0"));
      const env = await newEnvironment();
      const retired = await version(env, "1.0.0");
      env.unloadVersionForMemory(PKG, "1.0.0");
      const served = await version(env, "1.0.0");
      expect(served).not.toBe(retired);
      const recheckOf = (pkg: Package) =>
         (pkg as unknown as { inputRecheck: () => void }).inputRecheck;
      const recheck = spyOn(
         env,
         "recheckAfterQueryRejection",
      ).mockImplementation(() => undefined);
      try {
         // A late failure from the retired copy.
         recheckOf(retired)();
         expect(recheck).not.toHaveBeenCalled();
         recheckOf(served)();
         expect(recheck).toHaveBeenCalledTimes(1);
      } finally {
         recheck.mockRestore();
      }
   });

   it("forgets a version's last verdicts when its whole package is deleted", async () => {
      await publish(await newEnvironment(), csvSource("1.0.0"));
      fs.writeFileSync(
         path.join(envPath, PKG, "1.0.0", "data", "t.csv"),
         "id,label\n1,a\n",
      );
      const env = await newEnvironment();
      expect((await version(env, "1.0.0")).refusedInputCount()).toBe(1);
      const lastVerdicts = versionSlotField<unknown>(env, {
         get: (slot) => slot.inputs.lastVerdicts,
         set: (slot, value) => {
            slot.inputs.lastVerdicts = value as never;
         },
      });
      expect(lastVerdicts.has(JSON.stringify([PKG, "1.0.0"]))).toBe(true);
      await env.deletePackage(PKG, {
         removeRecords: async () => {
            const pkg = await repo.getPackageByName(ENV_ID, PKG);
            await repo.deletePackage(pkg!.id);
         },
      });
      expect(lastVerdicts.has(JSON.stringify([PKG, "1.0.0"]))).toBe(false);
   });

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
      expect(answer.schema).toEqual(JSON.parse(stored.contract!));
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
      expect(a.schema).toEqual(forms.schema);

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

   it("answers a standalone copy's stored capture once its recorded location cannot be read", async () => {
      const first = await publish(await newEnvironment(), source("1.0.0"));
      const row = (await repo.getVersion(ENV_ID, PKG, "1.0.0"))!;
      const env = await newEnvironment();
      const hosted = path.join(envPath, "host-gone.json");
      fs.writeFileSync(hosted, JSON.stringify(first.inputsAnswer().contract));
      await env.recordVersionContractLocation(PKG, row, hosted);
      expect(
         (await controllerOf(env).getContract("testEnv", PKG, "1.0.0")).origin,
      ).toBe("host");
      fs.writeFileSync(hosted, "not a contract");
      expect(
         (await controllerOf(env).getContract("testEnv", PKG, "1.0.0")).origin,
      ).toBe("captured");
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
      const unknown = answered(
         await controller.getContract("testEnv", PKG, "9.9.9").catch((e) => e),
      );
      expect(unknown.status).toBe(404);
      expect(unknown.json.reason).toBe("VERSION_NOT_FOUND");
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

   it("never answers a stored capture for a host's version, host-owned or bound to a manifest: 404 with no reason", async () => {
      await publish(await newEnvironment(), source("1.0.0"));
      expect(
         (await store.getVersionContract(ENV_ID, PKG, "1.0.0"))?.contract,
      ).toBeTruthy();
      await repo.markVersionHostOwned(ENV_ID, PKG, "1.0.0");
      const owned = answered(
         await controllerOf(await newEnvironment())
            .getContract("testEnv", PKG, "1.0.0")
            .catch((e) => e),
      );
      expect(owned.status).toBe(404);
      expect(owned.json.reason).toBeUndefined();

      // Bound to a manifest, with host_owned not set: a host's too.
      await db.run(
         `UPDATE versions SET host_owned = false, owner = 'standalone', manifest_path = 'gs://host/m.json'
          WHERE environment_id = ? AND package_name = ? AND version_id = ?`,
         [ENV_ID, PKG, "1.0.0"],
      );
      const row = (await repo.getVersion(ENV_ID, PKG, "1.0.0"))!;
      expect(row.hostOwned).toBe(false);
      expect(row.manifestPath).toBe("gs://host/m.json");
      const bound = answered(
         await controllerOf(await newEnvironment())
            .getContract("testEnv", PKG, "1.0.0")
            .catch((e) => e),
      );
      expect(bound.status).toBe(404);
   });

   it("never answers a stored capture for a version this server marked host-owned but could not record on its row", async () => {
      await publish(await newEnvironment(), source("1.0.0"));
      const env = await newEnvironment();
      // A host's adopt whose row write fails now changes nothing in memory
      // (composite 9); the mark a load could not record is held as this.
      versionSlotOf(env, PKG, "1.0.0").owner = LEGACY_HOST;
      expect((await repo.getVersion(ENV_ID, PKG, "1.0.0"))?.hostOwned).toBe(
         false,
      );
      const answer = answered(
         await controllerOf(env)
            .getContract("testEnv", PKG, "1.0.0")
            .catch((e) => e),
      );
      expect(answer.status).toBe(404);
      expect(answer.json.reason).toBeUndefined();
   });

   it("answers 500 when a recorded location's read fails other than holding no contract, never the stored capture", async () => {
      const first = await publish(await newEnvironment(), source("1.0.0"));
      const row = (await repo.getVersion(ENV_ID, PKG, "1.0.0"))!;
      const env = await newEnvironment();
      const hosted = path.join(envPath, "host-timeout.json");
      fs.writeFileSync(hosted, JSON.stringify(first.inputsAnswer().contract));
      await env.recordVersionContractLocation(PKG, row, hosted);
      const read = spyOn(env, "readContractLocationFor").mockRejectedValueOnce(
         new Error("Timed out after 30000ms reading the location"),
      );
      let error: unknown;
      try {
         error = await controllerOf(env)
            .getContract("testEnv", PKG, "1.0.0")
            .then(
               () => undefined,
               (e: unknown) => e,
            );
      } finally {
         read.mockRestore();
      }
      expect(error).toBeInstanceOf(Error);
      expect(answered(error).status).toBe(500);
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
      const compiles = spyOn(PackageClass, "create");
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
         expect(loads).not.toHaveBeenCalled();
         expect(writes).not.toHaveBeenCalled();
         expect(locates).not.toHaveBeenCalled();
      } finally {
         compiles.mockRestore();
         loads.mockRestore();
         writes.mockRestore();
         locates.mockRestore();
      }
      expect(versions.cache.peek(PKG, "1.0.0")).toBeUndefined();
   });

   it("never answers a location a manifest bind recorded and then put back when the bind failed", async () => {
      const first = await publish(await newEnvironment(), source("1.0.0"));
      const env = await newEnvironment();
      const hosted = path.join(envPath, "candidate.json");
      fs.writeFileSync(hosted, JSON.stringify(first.inputsAnswer().contract));
      // The bind's record of the location is held open, after its write,
      // until the GET has had its chance to read.
      let recorded!: () => void;
      const wasRecorded = new Promise<void>((r) => (recorded = r));
      let release!: () => void;
      const released = new Promise<void>((r) => (release = r));
      const real = store.setVersionContractLocation.bind(store);
      let calls = 0;
      const locate = spyOn(store, "setVersionContractLocation");
      locate.mockImplementation(async (...args) => {
         await real(...args);
         if (calls++ === 0) {
            recorded();
            await released;
         }
      });
      try {
         // Bound to a manifest that is not there: refused after the record.
         const bind = env
            .getVersionService()!
            .setManifest(
               PKG,
               "1.0.0",
               path.join(envPath, "absent-manifest.json"),
               hosted,
            )
            .then(
               () => "bound",
               () => "refused",
            );
         await wasRecorded;
         expect(
            (await store.getVersionContract(ENV_ID, PKG, "1.0.0"))
               ?.contractLocation,
         ).toBe(hosted);
         // The GET's attempt at the version lock the bind holds, and its
         // read of the stored contract.
         const versions = env.getVersionService()!;
         let attempted!: () => void;
         const getAttemptedLock = new Promise<void>((r) => (attempted = r));
         const realLock = versions.withVersionLock.bind(versions);
         const lock = spyOn(versions, "withVersionLock").mockImplementation(((
            ...args: Parameters<typeof realLock>
         ) => {
            attempted();
            return realLock(...args);
         }) as typeof realLock);
         let readStored = false;
         const realStored = env.storedVersionContract.bind(env);
         const stored = spyOn(env, "storedVersionContract").mockImplementation(
            ((...args: Parameters<typeof realStored>) => {
               readStored = true;
               return realStored(...args);
            }) as typeof realStored,
         );
         const get = controllerOf(env).getContract("testEnv", PKG, "1.0.0");
         try {
            await Promise.race([
               getAttemptedLock,
               get.then(
                  () => {
                     throw new Error(
                        "the GET answered without the version lock",
                     );
                  },
                  () => {
                     throw new Error("the GET failed without the version lock");
                  },
               ),
            ]);
            await new Promise((r) => setTimeout(r, 20));
            expect(readStored).toBe(false);
         } finally {
            release();
            lock.mockRestore();
            stored.mockRestore();
         }
         expect(await bind).toBe("refused");
         const answer = await get;
         expect(answer.origin).toBe("captured");
      } finally {
         release();
         locate.mockRestore();
      }
      expect(
         (await store.getVersionContract(ENV_ID, PKG, "1.0.0"))
            ?.contractLocation,
      ).toBeNull();
   });

   it("judges the stored capture by the row it reads with it: never answers one for a version published again, under its id, bound to a host's manifest", async () => {
      await publish(await newEnvironment(), source("1.0.0"));
      const env = await newEnvironment();
      const versions = env.getVersionService()!;
      const real = versions.getVersion.bind(versions);
      let calls = 0;
      const read = spyOn(versions, "getVersion");
      read.mockImplementation(async (...args) => {
         const row = await real(...args);
         // Once the GET has read the standalone row: the version is
         // deleted and published again with the same content, bound to a
         // manifest, and a capture of that content is stored.
         if (calls++ === 0) {
            await repo.setVersionManifestPath(
               ENV_ID,
               PKG,
               "1.0.0",
               path.join(envPath, "host-manifest.json"),
            );
         }
         return row;
      });
      try {
         expect(
            (await store.getVersionContract(ENV_ID, PKG, "1.0.0"))?.contract,
         ).not.toBeNull();
         const answer = answered(
            await controllerOf(env)
               .getContract("testEnv", PKG, "1.0.0")
               .catch((e) => e),
         );
         expect(answer.status).toBe(404);
         expect(answer.json.reason).toBeUndefined();
      } finally {
         read.mockRestore();
      }
   });
});

// A version published standalone, so held to the contract its publish
// captured, and then bound to a host's manifest naming no contract location:
// the host's version from that bind, which is never held to a capture
// (docs/inputs.md, §2). The bind loads it again, live, at once, rather than
// leaving the capture in force until an eviction, a reload or a restart.
describe("a manifest bind with no contractLocation on a version holding a capture", () => {
   const controllerOf = (env: Environment) =>
      new VersionController({
         getEnvironment: async () => env,
      } as unknown as ConstructorParameters<typeof VersionController>[0]);
   const answered = (error: unknown) =>
      internalErrorToHttpError(error as Error, { log: false });

   /** A package over a CSV in its own folder, so a test can retype a column. */
   function csvSource(version: string): string {
      const dir = path.join(root, "sources", `bind-${version}`);
      writePackageFiles(
         dir,
         {
            "data/t.csv": "id,label\n1,a\n",
            "model.malloy": "source: t is duckdb.table('data/t.csv')\n",
         },
         { manifest: { name: PKG, version } },
      );
      return dir;
   }

   function hostManifest(): string {
      const manifest = path.join(root, "bind-manifest.json");
      fs.writeFileSync(
         manifest,
         JSON.stringify({ builtAt: new Date().toISOString(), entries: {} }),
      );
      return manifest;
   }

   /** The Malloy type the served copy reads `t.id` as. */
   function idType(pkg: Package): string | undefined {
      const t = pkg.getModel("model.malloy")?.getModelDef()?.contents.t as
         | { fields: { name: string; type: string }[] }
         | undefined;
      return t?.fields.find((f) => f.name === "id")?.type;
   }

   it("serves a copy loaded live at once: capture_set_aside on /status, a retyped column read as it is now, and no contract", async () => {
      const env = await newEnvironment();
      const published = await publish(env, csvSource("1.0.0"));
      expect(published.capturedInputContract()).toBe(true);
      expect(idType(published)).toBe("number");
      // The warehouse retypes a contract column after the publish.
      fs.writeFileSync(
         path.join(envPath, PKG, "1.0.0", "data", "t.csv"),
         "id,label\nx1,a\n",
      );
      const bound = await env
         .getVersionService()!
         .setManifest(PKG, "1.0.0", hostManifest());
      expect(bound).not.toBe(published);
      expect(env.getVersionService()!.cache.peek(PKG, "1.0.0")).toBe(bound);
      expect(bound.getInputContract()).toBeUndefined();
      expect(bound.capturedInputContract()).toBe(false);
      expect(
         bound.getInputFindings().find((f) => f.code === "load-contract-absent")
            ?.detail,
      ).toEqual({ reason: "capture_set_aside" });
      expect(
         env.inputFindingsForStatus()[0]?.findings.map((f) => f.code),
      ).toContain("load-contract-absent");
      // Read live: neither refused nor cast back to the captured type.
      expect(idType(bound)).toBe("string");
      expect(bound.refusedInputCount()).toBe(0);
      expect(
         bound
            .getInputFindings()
            .filter((f) => f.code.startsWith("load-type-field")),
      ).toEqual([]);
      const answer = answered(
         await controllerOf(env)
            .getContract("testEnv", PKG, "1.0.0")
            .catch((e) => e),
      );
      expect(answer.status).toBe(404);
      // The stored capture is kept.
      expect(
         (await store.getVersionContract(ENV_ID, PKG, "1.0.0"))?.contract,
      ).toBeTruthy();
   });

   it("keeps the copy bound in place, and answers the bind, when the load again fails", async () => {
      const env = await newEnvironment();
      const published = await publish(env, csvSource("1.0.0"));
      const versions = env.getVersionService()!;
      const internals = versions as unknown as {
         loadOffCache(...args: unknown[]): Promise<unknown>;
      };
      const original = internals.loadOffCache;
      let tried = 0;
      internals.loadOffCache = async () => {
         tried++;
         throw new PackageAdmissionRefusedError("injected: memory pressure");
      };
      const manifest = hostManifest();
      let bound: Package;
      try {
         bound = await versions.setManifest(PKG, "1.0.0", manifest);
      } finally {
         internals.loadOffCache = original;
      }
      expect(tried).toBe(1);
      expect(bound).toBe(published);
      expect(versions.cache.peek(PKG, "1.0.0")).toBe(published);
      expect(bound.getManifestLocation()).toBe(manifest);
      expect((await repo.getVersion(ENV_ID, PKG, "1.0.0"))?.manifestPath).toBe(
         manifest,
      );
   });

   it("loads a placement of the version again live when it names a manifest and no contractLocation, and keeps the copy when that load fails", async () => {
      const env = await newEnvironment();
      const location = csvSource("1.0.0");
      const published = await publish(env, location);
      const versions = env.getVersionService()!;
      const place = (manifestLocation: string) =>
         versions.publish(
            PKG,
            async (stagingPath) => {
               await fs.promises.cp(location, stagingPath, { recursive: true });
            },
            {
               sourceLocation: location,
               promotion: "on-publish",
               manifestLocation,
            },
         );
      // The load again fails: the copy bound in place serves, and the
      // placement answers.
      const internals = versions as unknown as {
         loadOffCache(...args: unknown[]): Promise<unknown>;
      };
      const original = internals.loadOffCache;
      internals.loadOffCache = async () => {
         throw new PackageAdmissionRefusedError("injected: memory pressure");
      };
      const first = hostManifest();
      let kept: Package;
      try {
         kept = (await place(first)).loaded;
      } finally {
         internals.loadOffCache = original;
      }
      expect(kept).toBe(published);
      expect(kept.getManifestLocation()).toBe(first);
      expect(kept.getInputContract()).toBeDefined();
      // Another manifest, and the load succeeds: a live copy serves.
      const second = path.join(root, "bind-manifest-2.json");
      fs.writeFileSync(
         second,
         JSON.stringify({ builtAt: new Date().toISOString(), entries: {} }),
      );
      const placed = (await place(second)).loaded;
      expect(placed).not.toBe(published);
      expect(versions.cache.peek(PKG, "1.0.0")).toBe(placed);
      expect(placed.getInputContract()).toBeUndefined();
      expect(
         placed
            .getInputFindings()
            .find((f) => f.code === "load-contract-absent")?.detail,
      ).toEqual({ reason: "capture_set_aside" });
   });

   it("loads nothing again for a bind that clears the manifest", async () => {
      const env = await newEnvironment();
      const published = await publish(env, csvSource("1.0.0"));
      const bound = await env
         .getVersionService()!
         .setManifest(PKG, "1.0.0", null);
      expect(bound).toBe(published);
      expect(bound.getInputContract()).toBeDefined();
   });
});
