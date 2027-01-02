// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// A host's push of a version's binding record (docs/inputs.md, §3, I13):
// refuse and heal as flags with no reload, a generation that refuses a stale
// push, and a compile started under a superseded generation that never
// becomes active.
import { unloadVersion } from "../../test_helpers/unload_version";
import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import { BadRequestError, InputsGenerationStaleError } from "../../errors";
import { VersionController } from "../../controller/version.controller";
import type { DuckDBConnection } from "../../storage/duckdb/DuckDBConnection";
import type {
   ResourceRepository,
   VersionContractStore,
} from "../../storage/DatabaseInterface";
import {
   disposeTempStorage,
   openTempStorage,
} from "../../test_helpers/temp_storage";
import { checkInputs } from "../../test_helpers/holder_for_specs";
import { installSettings } from "../../test_helpers/settings_env";
import { expectRefused } from "../../test_helpers/expect_refused";
import { inputChecksSettled } from "../../test_helpers/input_checks";
import { writePackageFiles } from "../../test_helpers/temp_package";
import { Environment } from "../environment/environment";
import { parsePackageName, VersionRef } from "../core/identity";
import { Package } from "../package/package";
import {
   type BindingRecord,
   BUILT_TABLE_HANDLE_PREFIX,
   parseBindingRecord,
   recordVerdicts,
} from "./binding_record";
import type { LoadFinding } from "./binding_check";
import * as refusal from "./refusal";
import { unrecordedAudit } from "../governance/access_record";
import { QueryPrivileges } from "../query/model_query_request";
import { heldModel } from "../../test_helpers/spec_environment";

const ENV_ID = "env-1";
const ENV_NAME = "testEnv";
const PKG = "sales";

let root: string;
let envPath: string;
let db: DuckDBConnection;
let repo: ResourceRepository;
let store: VersionContractStore;
const opened: Environment[] = [];
let settings: ReturnType<typeof installSettings>;

/** A package over a table of the warehouse. */
function tableSource(version: string, table = "t"): string {
   const dir = path.join(root, "sources", `table-${version}`);
   writePackageFiles(
      dir,
      { "model.malloy": `source: t is warehouse.table('${table}')\n` },
      { manifest: { name: PKG, version } },
   );
   return dir;
}

const TABLES = "CREATE OR REPLACE TABLE t AS SELECT 1 AS id, 'a' AS label";
/** A table whose name holds a password, as a path can. */
const WITH_PASSWORD = '"data/password=hunter2/t"';

/** `warehouseSql`: the tables that the warehouse has, or none. */
async function newEnvironment(warehouseSql = TABLES): Promise<Environment> {
   const env = await Environment.create(ENV_NAME, envPath, [
      {
         name: "warehouse",
         type: "duckdb",
         duckdbConnection: { setupSQL: warehouseSql },
      },
   ] as never);
   env.bindVersions(repo, ENV_ID, {
      downloaderFor: (_packageName, location) => async (stagingPath) => {
         await fs.promises.cp(location, stagingPath, { recursive: true });
      },
      contracts: store,
   });
   await checkInputs(env);
   opened.push(env);
   return env;
}

async function publish(env: Environment, location: string): Promise<Package> {
   const { loaded } = await env.getVersionService()!.publish(
      PKG,
      async (stagingPath) => {
         await fs.promises.cp(location, stagingPath, { recursive: true });
      },
      { sourceLocation: location, promotion: "on-publish" },
   );
   await inputChecksSettled(env, PKG, loaded.getVersionId()!);
   return loaded;
}

/** The version, loaded, once its inputs are checked. */
async function version(env: Environment, versionId: string): Promise<Package> {
   const loaded = await env.getPackage(parsePackageName(PKG), false, {
      versionId: VersionRef.parse(versionId),
   });
   await loaded.checkInputs();
   return loaded;
}

/** A published, loaded version 1.0.0 and the handle its source reads. */
async function served(): Promise<{
   env: Environment;
   loaded: Package;
   connectionName: string;
   handle: string;
}> {
   await publish(await newEnvironment(), tableSource("1.0.0"));
   // A restart: the version loads from its row, against its stored contract.
   const env = await newEnvironment();
   const loaded = await version(env, "1.0.0");
   const row = loaded.inputsAnswer().inputs![0];
   expect(row.verdict).toBe("bound");
   return {
      env,
      loaded,
      connectionName: row.connectionName,
      handle: row.handle,
   };
}

/**
 * A published version 1.0.0 whose table is gone when it loads, so its own
 * check refuses it (load-table-missing).
 */
async function refusedHere(table = "t"): Promise<{
   env: Environment;
   loaded: Package;
   connectionName: string;
   handle: string;
}> {
   await publish(
      await newEnvironment(
         `CREATE OR REPLACE TABLE ${table} AS SELECT 1 AS id`,
      ),
      tableSource("1.0.0", table),
   );
   const env = await newEnvironment(`DROP TABLE IF EXISTS ${table}`);
   const loaded = await version(env, "1.0.0");
   const row = loaded.inputsAnswer().inputs![0];
   expect(row.verdict).toBe("refused");
   expect(loaded.refusedInputCount()).toBe(1);
   expect(row.findings?.map((f) => f.code)).toContain("load-table-missing");
   return {
      env,
      loaded,
      connectionName: row.connectionName,
      handle: row.handle,
   };
}

/**
 * Wait until `reached` (the load got to the point a test holds it at), or
 * fail at once when `loading` settles first, rather than wait for a signal
 * that cannot come.
 */
async function reachedOrSettled(
   reached: Promise<void>,
   loading: Promise<unknown>,
): Promise<void> {
   await Promise.race([
      reached,
      loading.then(
         () => {
            throw new Error("the load finished before it reached the gate");
         },
         (error: unknown) => {
            throw error;
         },
      ),
   ]);
}

function finding(code = "load-table-missing"): LoadFinding {
   return {
      id: "0123456789abcdef",
      scope: "source",
      cause: "origin",
      code,
      severity: "error",
      message: "The input of source t does not exist.",
      why: "Found by another replica.",
      phase: "load",
      detectedAt: "2026-12-12T00:00:00.000Z",
   };
}

function record(
   generation: number,
   connectionName: string,
   handle: string,
   verdict: "bound" | "refused",
   extra: Record<string, unknown> = {},
   code?: string,
) {
   return parseBindingRecord({
      generation,
      handles: [
         {
            connectionName,
            handle,
            verdict,
            reason: verdict === "refused" ? "refused" : "healed",
            ...(verdict === "refused" ? { findings: [finding(code)] } : {}),
            ...extra,
         },
      ],
   });
}

/** The controller over `env`, as the routes call it. */
function controllerFor(env: Environment): VersionController {
   return new VersionController({
      publisherConfigIsFrozen: false,
      getEnvironment: async () => env,
   } as never);
}

beforeEach(async () => {
   settings = installSettings({
      env: { PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "true" },
   });
   ({ root, envPath, db, repo } = await openTempStorage("binding-record-", {
      id: ENV_ID,
      name: ENV_NAME,
   }));
   store = repo as VersionContractStore;
});

afterEach(async () => {
   for (const env of opened.splice(0)) await env.closeAllConnections();
   await disposeTempStorage({ db, root });
   settings.restore();
});

describe("a binding record's body", () => {
   it("shows no password that an input's path holds, in the row or its findings", async () => {
      const { loaded } = await refusedHere(WITH_PASSWORD);
      const inputs = loaded.inputsAnswer().inputs!;
      expect(inputs[0].findings).not.toEqual([]);
      expect(inputs[0].handle).toContain("password=***");
      expect(JSON.stringify(inputs)).not.toContain("hunter2");
      const { inferredContracts, contract } = loaded.inputsAnswer();
      expect(contract).toBeUndefined();
      expect(inferredContracts!.map((c) => c.handle)).toEqual([
         inputs[0].handle,
      ]);
      // Beside the contract, a host finds each by the contract's own handle.
      loaded.answerContract();
      const whole = loaded.inputsAnswer();
      expect(whole.contract).toBeDefined();
      expect(whole.inferredContracts!.map((c) => c.handle)).toEqual(
         loaded.getInputContract()!.inputs.map((i) => i.handle),
      );
   });

   it("refuses a generation that is not a non-negative integer, a refusal with no findings, and a reason only a provider sets", () => {
      const handle = {
         connectionName: "duckdb",
         handle: "t",
         verdict: "bound",
         reason: "runtime-default",
      };
      for (const body of [
         { handles: [handle] },
         { generation: -1, handles: [handle] },
         { generation: 1.5, handles: [handle] },
         { generation: 1, handles: [{ ...handle, verdict: "refused" }] },
         {
            generation: 1,
            handles: [{ ...handle, verdict: "refused", reason: "refused" }],
         },
         { generation: 1, handles: [{ ...handle, reason: "environment" }] },
         { generation: 1, handles: [handle, handle] },
         { generation: 1, handles: [handle], extra: true },
      ]) {
         expect(() => parseBindingRecord(body)).toThrow(BadRequestError);
      }
      expect(parseBindingRecord({ generation: 0, handles: [handle] })).toEqual({
         generation: 0,
         handles: [handle as never],
      });
   });

   it("refuses a finding whose detectedAt is not a date-time, and keeps Publisher's own", () => {
      const body = (detectedAt: string) => ({
         generation: 1,
         handles: [
            {
               connectionName: "duckdb",
               handle: "t",
               verdict: "refused",
               reason: "refused",
               findings: [{ ...finding(), detectedAt }],
            },
         ],
      });
      for (const bad of ["unknown", "2026-12-12", "2026-13-40T00:00:00Z"]) {
         expect(() => parseBindingRecord(body(bad))).toThrow(/detectedAt/);
      }
      for (const good of [
         new Date().toISOString(),
         "2026-12-12T00:00:00+01:00",
      ]) {
         expect(
            parseBindingRecord(body(good)).handles[0].findings?.[0].detectedAt,
         ).toBe(good);
      }
   });

   it("refuses a handle under the prefix reserved for built tables", () => {
      const built = {
         connectionName: "duckdb",
         handle: `${BUILT_TABLE_HANDLE_PREFIX}6440e1ed280c34031a7f4baa6e6de67ebc3cc582dd6174d4f4b572a9cc7e0ce4`,
         verdict: "bound",
         reason: "runtime-default",
      };
      expect(() =>
         parseBindingRecord({ generation: 1, handles: [built] }),
      ).toThrow(/reserved for built tables/);
      // A table path that only looks alike is a handle like any other.
      expect(() =>
         parseBindingRecord({
            generation: 1,
            handles: [{ ...built, handle: "stored_orders" }],
         }),
      ).not.toThrow();
   });
});

describe("a host's push of a version's binding record", () => {
   it("refuses and heals a handle as a flag, with no reload", async () => {
      const { env, loaded, connectionName, handle } = await served();
      const creates = spyOn(Package, "ofVersion");
      try {
         const controller = controllerFor(env);
         const refused = await controller.putInputs(
            ENV_NAME,
            PKG,
            "1.0.0",
            record(1, connectionName, handle, "refused"),
         );
         expect(refused.appliedGeneration).toBe(1);
         expect(refused.inputs[0]).toMatchObject({
            verdict: "refused",
            reason: "refused",
         });
         expect(refused.inputs[0].findings?.map((f) => f.id)).toEqual([
            finding().id,
         ]);
         // The copy served is the one loaded before: nothing compiled.
         expect(await version(env, "1.0.0")).toBe(loaded);
         expect(loaded.refusedInputCount()).toBe(1);
         expect(env.problemsForStatus().degraded).toEqual([
            expect.objectContaining({
               versionId: "1.0.0",
               refused: [
                  expect.objectContaining({
                     source: "t",
                     findingId: finding().id,
                  }),
               ],
               appliedGeneration: 1,
            }),
         ]);
         // A heal serves the source again.
         const healed = await controller.putInputs(
            ENV_NAME,
            PKG,
            "1.0.0",
            record(2, connectionName, handle, "bound"),
         );
         expect(healed.inputs[0]).toMatchObject({
            verdict: "bound",
            reason: "healed",
         });
         expect(loaded.refusedInputCount()).toBe(0);
         expect(env.problemsForStatus().degraded).toEqual([]);
         expect(creates).toHaveBeenCalledTimes(0);
         // The applied generation, on GET …/inputs and the status entry.
         expect(
            (await controller.getInputs(ENV_NAME, PKG, "1.0.0"))
               .appliedGeneration,
         ).toBe(2);
         const entry = env
            .describeForStatus()
            .packages?.find((p) => p.versionId === "1.0.0");
         expect(entry).toMatchObject({ appliedGeneration: 2 });
      } finally {
         creates.mockRestore();
      }
   });

   it("keeps a host's refusal across an eviction whose reload's check finishes, until a newer record heals it", async () => {
      const { env, loaded, connectionName, handle } = await served();
      const controller = controllerFor(env);
      await controller.putInputs(
         ENV_NAME,
         PKG,
         "1.0.0",
         record(1, connectionName, handle, "refused"),
      );
      expect(loaded.refusedInputCount()).toBe(1);
      /** Memory pressure takes the copy, and the next request loads it again. */
      const evictAndReload = async (): Promise<Package> => {
         unloadVersion(env, PKG, "1.0.0");
         return version(env, "1.0.0");
      };
      const reloaded = await evictAndReload();
      expect(reloaded).not.toBe(loaded);
      // Its own check read the table and passed it; the host's refusal
      // stands, under the generation the replica still reports.
      const inputs = await controller.getInputs(ENV_NAME, PKG, "1.0.0");
      expect(inputs.appliedGeneration).toBe(1);
      expect(inputs.inputs[0]).toMatchObject({
         verdict: "refused",
         reason: "refused",
      });
      expect(reloaded.refusedInputCount()).toBe(1);
      await expect(
         (await heldModel(reloaded, "model.malloy"))!.runQuery(
            unrecordedAudit(),
            { query: "run: t -> { aggregate: n is count() }" },
            QueryPrivileges.of({ bypassFilters: true }),
         ),
      ).rejects.toThrow();
      // The host owns it: no timer re-checks it (0.25.1).
      // A route re-check keeps it too.
      const rechecked = await env.recheckVersion(PKG, "1.0.0", "route");
      expect(rechecked.refusedInputCount()).toBe(1);
      // A newer record heals it, and a later reload keeps it healed.
      await controller.putInputs(
         ENV_NAME,
         PKG,
         "1.0.0",
         record(2, connectionName, handle, "bound"),
      );
      expect(rechecked.refusedInputCount()).toBe(0);
      expect((await evictAndReload()).refusedInputCount()).toBe(0);
   }, 60_000);

   it("keeps the server's own refusal beneath a host's when no copy is loaded, for the next load to keep", async () => {
      const { env, loaded, connectionName, handle } = await refusedHere();
      env.getVersionService()!.cache.evict(PKG, "1.0.0");
      // No copy takes the record (the evicted one, whose contract it is
      // checked against, takes nothing): the verdicts the next load keeps do.
      const applies = spyOn(loaded, "applyRecordedVerdicts").mockReturnValue(
         false,
      );
      (
         env as unknown as {
            applyBindingRecord(
               p: string,
               v: string,
               r: ReturnType<typeof record>,
               m: "push" | "placement",
               c: Package | undefined,
            ): void;
         }
      ).applyBindingRecord(
         PKG,
         "1.0.0",
         record(1, connectionName, handle, "refused"),
         "placement",
         loaded,
      );
      expect(applies).toHaveBeenCalled();
      // The next load's check does not finish and finds nothing: it keeps
      // those verdicts, and the server's own refusal beneath the host's
      // keeps its timer.
      const original = refusal.verdictsOf;
      const verdicts = spyOn(refusal, "verdictsOf").mockImplementation(
         (contract, _findings, previous, at) =>
            original(contract, [], previous, at, new Set()),
      );
      try {
         const reloaded = await version(env, "1.0.0");
         expect(
            reloaded.inputsAnswer().inputs?.[0].findings?.map((f) => f.id),
         ).toContain(finding().id);
      } finally {
         verdicts.mockRestore();
      }
   }, 60_000);

   it("answers 409 to a push no newer than the applied generation, and applies nothing", async () => {
      const { env, loaded, connectionName, handle } = await served();
      const controller = controllerFor(env);
      await controller.putInputs(
         ENV_NAME,
         PKG,
         "1.0.0",
         record(5, connectionName, handle, "bound"),
      );
      for (const generation of [5, 4]) {
         const error = await controller
            .putInputs(
               ENV_NAME,
               PKG,
               "1.0.0",
               record(generation, connectionName, handle, "refused"),
            )
            .catch((e: unknown) => e);
         expect(error).toBeInstanceOf(InputsGenerationStaleError);
         expect((error as InputsGenerationStaleError).appliedGeneration).toBe(
            5,
         );
      }
      expect(loaded.refusedInputCount()).toBe(0);
      expect(env.appliedGenerationOf(PKG, "1.0.0")).toBe(5);
   });

   it("answers a retry of the record applied, at its generation, with nothing applied again", async () => {
      const { env, loaded, connectionName, handle } = await served();
      const controller = controllerFor(env);
      const applied = record(5, connectionName, handle, "refused");
      await controller.putInputs(ENV_NAME, PKG, "1.0.0", applied);
      const apply = spyOn(loaded, "applyRecordedVerdicts");
      try {
         // The same record again, its keys in another order: a 200.
         const again = await controller.putInputs(
            ENV_NAME,
            PKG,
            "1.0.0",
            JSON.parse(
               JSON.stringify({
                  handles: applied.handles,
                  generation: applied.generation,
               }),
            ),
         );
         expect(again.appliedGeneration).toBe(5);
         expect(again.inputs[0]).toMatchObject({ verdict: "refused" });
         expect(apply).not.toHaveBeenCalled();
      } finally {
         apply.mockRestore();
      }
      expect(loaded.refusedInputCount()).toBe(1);
      expect(env.appliedGenerationOf(PKG, "1.0.0")).toBe(5);
   });

   it("refuses a handle the version does not read, and a binding-target change, applying nothing", async () => {
      const { env, loaded, connectionName, handle } = await served();
      const controller = controllerFor(env);
      await expectRefused(
         controller.putInputs(
            ENV_NAME,
            PKG,
            "1.0.0",
            record(1, connectionName, "no_such_table", "refused"),
         ),
         /reads no handle no_such_table/,
      );
      await expect(
         controller.putInputs(
            ENV_NAME,
            PKG,
            "1.0.0",
            record(1, connectionName, handle, "bound", {
               target: "other",
            }),
         ),
      ).rejects.toThrow(/not available in this release/);
      // The handle's own path is its current target: accepted.
      await controller.putInputs(
         ENV_NAME,
         PKG,
         "1.0.0",
         record(1, connectionName, handle, "refused", { target: handle }),
      );
      expect(loaded.refusedInputCount()).toBe(1);
      expect(env.appliedGenerationOf(PKG, "1.0.0")).toBe(1);
   });
});

describe("a push that waited for the version's lock", () => {
   it("applies nothing to a version archived, or published again, while it waited", async () => {
      const { env, loaded, connectionName, handle } = await served();
      const versions = env.getVersionService()!;
      const row = await versions.getVersion(PKG, "1.0.0");
      // A different instance of the version: the push resolved an older row.
      const error = await env
         .pushBindingRecord(
            PKG,
            "1.0.0",
            record(1, connectionName, handle, "refused"),
            loaded,
            { ...row, createdAt: new Date(row.createdAt.getTime() - 1000) },
         )
         .catch((e: unknown) => e);
      expect(error).toMatchObject({ reason: "VERSION_CONFLICT" });
      expect(env.appliedGenerationOf(PKG, "1.0.0")).toBeNull();
      expect(loaded.refusedInputCount()).toBe(0);
      // Archived once another version is latest: refused, applying nothing.
      await publish(env, tableSource("1.1.0"));
      await versions.setArchived(PKG, "1.0.0", true);
      const archived = await env
         .pushBindingRecord(
            PKG,
            "1.0.0",
            record(1, connectionName, handle, "refused"),
            loaded,
            row,
         )
         .catch((e: unknown) => e);
      expect(archived).toMatchObject({ reason: "VERSION_ARCHIVED" });
      expect(env.appliedGenerationOf(PKG, "1.0.0")).toBeNull();
      expect(loaded.refusedInputCount()).toBe(0);
   });
});

describe("a push racing a package delete", () => {
   it("applies nothing when the package's records are forgotten while it reads the version's row", async () => {
      const { env, loaded, connectionName, handle } = await served();
      const versions = env.getVersionService()!;
      const original = versions.getVersion.bind(versions);
      // The delete, which holds the package's lock and not the version's,
      // forgets the package's records between the push's read and its apply.
      const read = spyOn(versions, "getVersion").mockImplementation(
         async (...args: Parameters<typeof versions.getVersion>) => {
            const row = await original(...args);
            (
               env as unknown as {
                  forgetPackageBindingRecords(name: string): void;
               }
            ).forgetPackageBindingRecords(PKG);
            return row;
         },
      );
      try {
         const error = await env
            .pushBindingRecord(
               PKG,
               "1.0.0",
               record(9, connectionName, handle, "refused"),
               loaded,
            )
            .catch((e: unknown) => e);
         expect(error).toMatchObject({ reason: "VERSION_NOT_FOUND" });
      } finally {
         read.mockRestore();
      }
      expect(env.appliedGenerationOf(PKG, "1.0.0")).toBeNull();
      expect(loaded.refusedInputCount()).toBe(0);
   });
});

describe("a package delete", () => {
   it("forgets its versions' binding records, so the same version published again starts at no generation", async () => {
      const { env, connectionName, handle } = await served();
      await env.pushBindingRecord(
         PKG,
         "1.0.0",
         record(9, connectionName, handle, "bound"),
         await version(env, "1.0.0"),
      );
      expect(env.appliedGenerationOf(PKG, "1.0.0")).toBe(9);
      await env.deletePackage(PKG, {
         removeRecords: async () => {
            const row = await repo.getPackageByName(ENV_ID, PKG);
            return repo.deletePackage(row!.id);
         },
      });
      expect(env.appliedGenerationOf(PKG, "1.0.0")).toBeNull();
      await publish(env, tableSource("1.0.0"));
      const again = await version(env, "1.0.0");
      await env.pushBindingRecord(
         PKG,
         "1.0.0",
         record(1, connectionName, handle, "refused"),
         again,
      );
      expect(env.appliedGenerationOf(PKG, "1.0.0")).toBe(1);
   });
});

describe("a later check of a copy that captured its contract", () => {
   it("refuses an input the bind's check finds broken, rather than dropping every verdict", async () => {
      const env = await newEnvironment("SELECT 1");
      const warehouse = (await env.getMalloyConnection(
         "warehouse",
      )) as unknown as { runSQL(sql: string): Promise<unknown> };
      await warehouse.runSQL("CREATE TABLE t AS SELECT 1 AS id");
      const location = tableSource("1.0.0");
      // The publish's own copy, which captured its contract.
      const published = await publish(env, location);
      expect(published.refusedInputCount()).toBe(0);
      await warehouse.runSQL("DROP TABLE t");
      const manifest = path.join(root, "manifest.json");
      fs.writeFileSync(
         manifest,
         JSON.stringify({
            builtAt: new Date().toISOString(),
            strict: false,
            entries: {
               x: {
                  sourceEntityId: "x",
                  sourceName: "x",
                  physicalTableName: "x_tbl",
                  connectionName: "duckdb",
                  dataAsOf: new Date().toISOString(),
                  schema: [{ name: "a", type: "number" }],
               },
            },
         }),
      );
      const bound = await env
         .getVersionService()!
         .setManifest(PKG, "1.0.0", manifest);
      expect(await env.recheckVersion(PKG, "1.0.0", "route")).toBe(bound);
      expect(bound.refusedInputCount()).toBe(1);
   });
});

describe("a manifest bind's check of a version with a refused model file", () => {
   it("keeps the file's load-model-refused finding beside the check's own", async () => {
      await publish(await newEnvironment(), tableSource("1.0.0"));
      const first = await newEnvironment();
      const dir = (await first.getVersionService()!.getVersion(PKG, "1.0.0"))
         .dirName;
      // The accepted version gains a file that no longer compiles (a
      // Malloy upgrade, say), then a restart loads it.
      fs.writeFileSync(
         path.join(envPath, PKG, dir, "broken.malloy"),
         "source: bad is warehouse.table('t') extend { dimension: x is no_such_field }\n",
      );
      const env = await newEnvironment();
      const loaded = await version(env, "1.0.0");
      const codes = () => loaded.getInputFindings().map((f) => f.code);
      expect(codes()).toContain("load-model-refused");
      const manifest = path.join(root, "manifest.json");
      fs.writeFileSync(
         manifest,
         JSON.stringify({
            builtAt: new Date().toISOString(),
            strict: false,
            entries: {
               x: {
                  sourceEntityId: "x",
                  sourceName: "x",
                  physicalTableName: "x_tbl",
                  connectionName: "duckdb",
                  dataAsOf: new Date().toISOString(),
                  schema: [{ name: "a", type: "number" }],
               },
            },
         }),
      );
      const bound = await env
         .getVersionService()!
         .setManifest(PKG, "1.0.0", manifest);
      expect(bound.getInputFindings().map((f) => f.code)).toContain(
         "load-model-refused",
      );
   });
});

describe("a push while a load finishes", () => {
   /** Each step of a load that a push can fall into, held until released. */
   const steps = {
      "makes its copy": (entered: () => void, gate: Promise<void>) => {
         const original = Package.ofVersion.bind(Package);
         return spyOn(Package, "ofVersion").mockImplementation(
            async (...args: Parameters<typeof Package.ofVersion>) => {
               const pkg = await original(...args);
               entered();
               await gate;
               return pkg;
            },
         );
      },
      "records its compile, the copy made and not cached": (
         entered: () => void,
         gate: Promise<void>,
      ) => {
         const original = repo.recordVersionCompile.bind(repo);
         return spyOn(repo, "recordVersionCompile").mockImplementation(
            async (...args: Parameters<typeof repo.recordVersionCompile>) => {
               entered();
               await gate;
               return original(...args);
            },
         );
      },
   };

   /** Load 1.0.0 again, and push `verdict` as `generation` during `step`. */
   async function pushDuring(
      step: keyof typeof steps,
      {
         env,
         loaded,
         connectionName,
         handle,
      }: Awaited<ReturnType<typeof served>>,
      generation: number,
      verdict: "bound" | "refused",
   ): Promise<Package> {
      unloadVersion(env, PKG, "1.0.0");
      let release!: () => void;
      const gate = new Promise<void>((resolve) => (release = resolve));
      let entered!: () => void;
      const reached = new Promise<void>((resolve) => (entered = resolve));
      const held = steps[step](entered, gate);
      const loading = version(env, "1.0.0");
      try {
         await reachedOrSettled(reached, loading);
         expect(env.peekVersion(PKG, "1.0.0")).toBeUndefined();
         await env.pushBindingRecord(
            PKG,
            "1.0.0",
            record(generation, connectionName, handle, verdict),
            loaded,
         );
         release();
         const now = await loading;
         expect(held).toHaveBeenCalledTimes(1);
         expect(now).not.toBe(loaded);
         expect(env.peekVersion(PKG, "1.0.0")).toBe(now);
         expect(env.appliedGenerationOf(PKG, "1.0.0")).toBe(generation);
         return now;
      } finally {
         release();
         await loading.catch(() => {});
         held.mockRestore();
      }
   }

   for (const step of Object.keys(steps) as (keyof typeof steps)[]) {
      it(`reaches the copy of a load that ${step}`, async () => {
         const now = await pushDuring(step, await served(), 1, "refused");
         expect(now.refusedInputCount()).toBe(1);
      });

      it(`lifts an earlier refusal from the copy of a load that ${step}`, async () => {
         const at = await served();
         await at.env.pushBindingRecord(
            PKG,
            "1.0.0",
            record(1, at.connectionName, at.handle, "refused"),
            at.loaded,
         );
         expect(at.loaded.refusedInputCount()).toBe(1);
         const now = await pushDuring(step, at, 2, "bound");
         expect(now.refusedInputCount()).toBe(0);
      });
   }
});

describe("a binding record on a placement and a manifest bind (I16)", () => {
   /** Publish `location` with `bindingRecord`, as a host's placement does. */
   async function place(
      env: Environment,
      location: string,
      bindingRecord: ReturnType<typeof record>,
   ): Promise<Package> {
      return (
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
               bindingRecord,
            },
         )
      ).loaded;
   }

   it("applies on a new version's first load, so the replica starts converged", async () => {
      const { connectionName, handle } = await served();
      const env = await newEnvironment();
      const placed = await place(
         env,
         tableSource("1.1.0"),
         record(4, connectionName, handle, "refused"),
      );
      expect(placed.refusedInputCount()).toBe(1);
      expect(env.appliedGenerationOf(PKG, "1.1.0")).toBe(4);
      expect(env.problemsForStatus().degraded).toEqual([
         expect.objectContaining({ versionId: "1.1.0", appliedGeneration: 4 }),
      ]);
   });

   it("applies on a placement of a version already published, and passes over an older one", async () => {
      const { connectionName, handle } = await served();
      // A restart: the placement loads the version from its row.
      const env = await newEnvironment();
      const source = path.join(root, "sources", "table-1.0.0");
      const placed = await place(
         env,
         source,
         record(2, connectionName, handle, "refused"),
      );
      expect(placed.refusedInputCount()).toBe(1);
      // An older record on a later placement: the applied one stands.
      const again = await place(
         env,
         source,
         record(1, connectionName, handle, "bound"),
      );
      expect(again.refusedInputCount()).toBe(1);
      expect(env.appliedGenerationOf(PKG, "1.0.0")).toBe(2);
   });

   it("refuses a placement naming a handle the version does not read, publishing nothing", async () => {
      const { connectionName } = await served();
      const env = await newEnvironment();
      await expectRefused(
         place(
            env,
            tableSource("1.2.0"),
            record(1, connectionName, "no_such_table", "refused"),
         ),
         /reads no handle no_such_table/,
      );
      await expect(
         env.getVersionService()!.getVersion(PKG, "1.2.0"),
      ).rejects.toThrow();
      expect(env.appliedGenerationOf(PKG, "1.2.0")).toBeNull();
   });

   it("applies again on a retry of a publish refused before its row was written", async () => {
      const { connectionName, handle } = await served();
      const env = await newEnvironment();
      const location = tableSource("1.3.0");
      const refused = record(1, connectionName, handle, "refused");
      await expectRefused(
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
               bindingRecord: refused,
               validate: () => "refused by the publish checks",
            },
         ),
         /refused by the publish checks/,
      );
      expect(env.appliedGenerationOf(PKG, "1.3.0")).toBeNull();
      // The retry, with the same record, applies it.
      const placed = await place(env, location, refused);
      expect(placed.refusedInputCount()).toBe(1);
      expect(env.appliedGenerationOf(PKG, "1.3.0")).toBe(1);
   });

   it("refuses a placement or a bind whose record names an unknown handle before its manifest is written", async () => {
      const { env, connectionName } = await served();
      const versions = env.getVersionService()!;
      const manifest = path.join(root, "manifest.json");
      fs.writeFileSync(
         manifest,
         JSON.stringify({ builtAt: new Date().toISOString(), entries: {} }),
      );
      const registry = (
         versions as unknown as {
            registry: { setVersionManifestPath: (...a: unknown[]) => unknown };
         }
      ).registry;
      const writes = spyOn(registry, "setVersionManifestPath");
      const unknown = record(1, connectionName, "no_such_table", "refused");
      try {
         // A placement of the version already published.
         await expectRefused(
            versions.publish(
               PKG,
               async (stagingPath) => {
                  await fs.promises.cp(
                     path.join(root, "sources", "table-1.0.0"),
                     stagingPath,
                     { recursive: true },
                  );
               },
               {
                  sourceLocation: path.join(root, "sources", "table-1.0.0"),
                  promotion: "on-publish",
                  manifestLocation: manifest,
                  bindingRecord: unknown,
               },
            ),
            /reads no handle no_such_table/,
         );
         expect((await versions.getVersion(PKG, "1.0.0")).manifestPath).toBe(
            null,
         );
         // A manifest bind of a version not loaded.
         unloadVersion(env, PKG, "1.0.0");
         await expectRefused(
            controllerFor(env).setManifest(ENV_NAME, PKG, "1.0.0", {
               manifestLocation: manifest,
               bindingRecord: unknown,
            }),
            /reads no handle no_such_table/,
         );
         // Never written, so no read reached the proposed manifest.
         expect(
            writes.mock.calls.filter((call) => call.includes(manifest)),
         ).toEqual([]);
         expect((await versions.getVersion(PKG, "1.0.0")).manifestPath).toBe(
            null,
         );
      } finally {
         writes.mockRestore();
      }
   });

   it("refuses and binds again an input by the masked handle that the answer lists", async () => {
      const { loaded, connectionName, handle } =
         await refusedHere(WITH_PASSWORD);
      const contract = loaded.getInputContract()!;
      const [input] = contract.inputs;
      expect(handle).not.toBe(input.handle);
      const set = (body: BindingRecord, of = contract) => [
         ...recordVerdicts(body, of, new Date()).values(),
      ];
      const refused = record(1, connectionName, handle, "refused");
      refused.handles[0].target = handle;
      expect(set(refused)).toMatchObject([
         {
            handle: input.handle,
            verdict: "refused",
            findings: [{ detail: { virtualName: input.handle } }],
         },
      ]);
      expect(set(record(2, connectionName, handle, "bound"))).toMatchObject([
         { handle: input.handle, verdict: "bound" },
      ]);
      // Both forms of one input, and one form of two.
      const [byMask] = refused.handles;
      const both = [byMask, { ...byMask, handle: input.handle }];
      expect(() => set({ generation: 3, handles: both })).toThrow(/twice/);
      const other = {
         ...input,
         handle: input.handle.replace("hunter2", "hunter3"),
      };
      const two = { ...contract, inputs: [input, other] };
      expect(() => set(refused, two)).toThrow(/more than one input/);
      const moved = { ...byMask, target: "elsewhere" };
      expect(() => set({ generation: 4, handles: [moved] })).toThrow(
         /^(?!.*hunter2).*binding-target change/,
      );
   });

   it("applies on a manifest bind, beside a null manifestLocation", async () => {
      const { env, loaded, connectionName, handle } = await served();
      await controllerFor(env).setManifest(ENV_NAME, PKG, "1.0.0", {
         manifestLocation: null,
         bindingRecord: record(3, connectionName, handle, "refused"),
      });
      expect(loaded.refusedInputCount()).toBe(1);
      expect(env.appliedGenerationOf(PKG, "1.0.0")).toBe(3);
      // A bind body without one leaves the record as it is.
      await controllerFor(env).setManifest(ENV_NAME, PKG, "1.0.0", {});
      expect(loaded.refusedInputCount()).toBe(1);
      expect(env.appliedGenerationOf(PKG, "1.0.0")).toBe(3);
   });
});
