// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// A host's push of a version's binding record (docs/inputs.md, §3, I13):
// refuse and heal as flags with no reload, a generation that refuses a stale
// push, and a compile started under a superseded generation that never
// becomes active.
import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import {
   BadRequestError,
   CompileSupersededError,
   InputsGenerationStaleError,
   internalErrorToHttpError,
} from "../../errors";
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
import { inputChecksSettled } from "../../test_helpers/input_checks";
import { writePackageFiles } from "../../test_helpers/temp_package";
import { Environment } from "../environment/environment";
import { parsePackageName, VersionRef } from "../core/identity";
import { Package } from "../package/package";
import {
   BUILT_TABLE_HANDLE_PREFIX,
   parseBindingRecord,
} from "./binding_record";
import type { LoadFinding } from "./binding_check";
import * as refusal from "./refusal";
import { unrecordedAudit } from "../governance/access_record";
import { QueryPrivileges } from "../query/model_query_request";
import {
   peekVersionSlot,
   versionSlotField,
} from "../../test_helpers/version_slot_state";

const ENV_ID = "env-1";
const ENV_NAME = "testEnv";
const PKG = "sales";

let root: string;
let envPath: string;
let db: DuckDBConnection;
let repo: ResourceRepository;
let store: VersionContractStore;
const opened: Environment[] = [];

/** A package over a CSV in its own folder. */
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

async function newEnvironment(): Promise<Environment> {
   const env = await Environment.create(ENV_NAME, envPath, []);
   env.bindVersions(repo, ENV_ID, {
      downloaderFor: (_packageName, location) => async (stagingPath) => {
         await fs.promises.cp(location, stagingPath, { recursive: true });
      },
      contracts: store,
   });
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

/** The version, loaded, once the background check of its inputs has ended. */
async function version(env: Environment, versionId: string): Promise<Package> {
   const loaded = await env.getPackage(parsePackageName(PKG), false, {
      versionId: VersionRef.parse(versionId),
   });
   await inputChecksSettled(env, PKG, versionId);
   return loaded;
}

/** A published, loaded version 1.0.0 and the handle its source reads. */
async function served(): Promise<{
   env: Environment;
   loaded: Package;
   connectionName: string;
   handle: string;
}> {
   await publish(await newEnvironment(), csvSource("1.0.0"));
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
 * check refuses it (load-table-missing), with its timed re-check scheduled
 * far off.
 */
async function refusedHere(): Promise<{
   env: Environment;
   loaded: Package;
   connectionName: string;
   handle: string;
}> {
   await publish(await newEnvironment(), csvSource("1.0.0"));
   fs.rmSync(path.join(envPath, PKG, "1.0.0", "data", "t.csv"));
   const env = await newEnvironment();
   Object.assign(env as unknown as Record<string, number>, {
      refusedRecheckBaseMs: 3_600_000,
      refusedRecheckMaxMs: 3_600_000,
   });
   const loaded = await version(env, "1.0.0");
   const row = loaded.inputsAnswer().inputs![0];
   expect(row.verdict).toBe("refused");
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

/** `env`'s timed re-checks of refused tables, by `<package>@<version>` key. */
function refusedRechecksOf(env: Environment) {
   return versionSlotField<{ copy: WeakRef<Package> }>(env, {
      get: (slot) => slot.inputs.refusedRecheck,
      set: () => {},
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
   ({ root, envPath, db, repo } = await openTempStorage("binding-record-", {
      id: ENV_ID,
      name: ENV_NAME,
   }));
   store = repo as VersionContractStore;
});

afterEach(async () => {
   for (const env of opened.splice(0)) await env.closeAllConnections();
   await disposeTempStorage({ db, root });
});

describe("a binding record's body", () => {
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
      const creates = spyOn(Package, "create");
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
         expect(env.degradedForStatus()).toEqual([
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
         expect(env.degradedForStatus()).toEqual([]);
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

   it("starts no timed re-check for a missing table's refusal a push set, nor on a reload that keeps it", async () => {
      const { env, loaded, connectionName, handle } = await served();
      const timers = refusedRechecksOf(env);
      const key = JSON.stringify([PKG, "1.0.0"]);
      await controllerFor(env).putInputs(
         ENV_NAME,
         PKG,
         "1.0.0",
         record(1, connectionName, handle, "refused"),
      );
      expect(loaded.refusedInputCount()).toBe(1);
      // The host owns the refusal: a timer would reload the version for
      // nothing until the host heals it.
      expect(timers.has(key)).toBe(false);
      // A load whose check does not finish keeps the host's refusal, and
      // still starts no timer.
      loaded.bindingFacts.storeUnread = true;
      const original = refusal.verdictsOf;
      const verdicts = spyOn(refusal, "verdictsOf").mockImplementation(
         (contract, findings, previous, at) =>
            original(contract, findings, previous, at, new Set()),
      );
      try {
         const reloaded = await env.recheckVersion(PKG, "1.0.0", "route");
         expect(reloaded).not.toBe(loaded);
         expect(reloaded.refusedInputCount()).toBe(1);
         expect(timers.has(key)).toBe(false);
      } finally {
         verdicts.mockRestore();
      }
   });

   it.each(["load-type-field-missing", "load-type-field-mismatch"])(
      "starts no timed re-check for a column's refusal a push set (%s)",
      async (code) => {
         const { env, loaded, connectionName, handle } = await served();
         Object.assign(env as unknown as Record<string, number>, {
            refusedRecheckBaseMs: 50,
            refusedRecheckMaxMs: 50,
         });
         const recheck = spyOn(env, "recheckVersion");
         const timers = refusedRechecksOf(env);
         await controllerFor(env).putInputs(
            ENV_NAME,
            PKG,
            "1.0.0",
            record(1, connectionName, handle, "refused", {}, code),
         );
         expect(loaded.refusedInputCount()).toBe(1);
         // The host owns the refusal: the column reads as the contract
         // says, yet no timer re-checks the version to heal it against the
         // host.
         expect(timers.has(JSON.stringify([PKG, "1.0.0"]))).toBe(false);
         await new Promise((resolve) => setTimeout(resolve, 300));
         expect(recheck).not.toHaveBeenCalled();
         expect(loaded.refusedInputCount()).toBe(1);
      },
      60_000,
   );

   it("keeps a host's refusal across an eviction whose reload's check finishes, until a newer record heals it", async () => {
      const { env, loaded, connectionName, handle } = await served();
      const controller = controllerFor(env);
      const timers = refusedRechecksOf(env);
      const key = JSON.stringify([PKG, "1.0.0"]);
      await controller.putInputs(
         ENV_NAME,
         PKG,
         "1.0.0",
         record(1, connectionName, handle, "refused"),
      );
      expect(loaded.refusedInputCount()).toBe(1);
      /** Memory pressure takes the copy, and the next request loads it again. */
      const evictAndReload = async (): Promise<Package> => {
         env.getVersionService()!.cache.evict(PKG, "1.0.0");
         const slot = peekVersionSlot(env, PKG, "1.0.0");
         if (slot) slot.copies.accepted = undefined;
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
         reloaded
            .getModel("model.malloy")!
            .runQuery(
               unrecordedAudit(),
               { query: "run: t -> { aggregate: n is count() }" },
               QueryPrivileges.of({ bypassFilters: true }),
            ),
      ).rejects.toThrow();
      // The host owns it: no timer re-checks it (0.25.1).
      expect(timers.has(key)).toBe(false);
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

   it("keeps the timed re-check of a missing table its own check refused when a push refuses it too", async () => {
      const { env, loaded, connectionName, handle } = await refusedHere();
      const timers = refusedRechecksOf(env);
      const key = JSON.stringify([PKG, "1.0.0"]);
      expect(timers.get(key)?.copy.deref()).toBe(loaded);
      await controllerFor(env).putInputs(
         ENV_NAME,
         PKG,
         "1.0.0",
         record(1, connectionName, handle, "refused"),
      );
      // The server's own finding governs: its timer runs on.
      expect(
         loaded.inputsAnswer().inputs?.[0].findings?.map((f) => f.id),
      ).toEqual(expect.arrayContaining([finding().id]));
      expect(timers.get(key)?.copy.deref()).toBe(loaded);
   }, 60_000);

   it("stops the timed re-check of a missing table its own check refused when a push heals it", async () => {
      const { env, loaded, connectionName, handle } = await refusedHere();
      const timers = refusedRechecksOf(env);
      const key = JSON.stringify([PKG, "1.0.0"]);
      expect(timers.get(key)?.copy.deref()).toBe(loaded);
      await controllerFor(env).putInputs(
         ENV_NAME,
         PKG,
         "1.0.0",
         record(1, connectionName, handle, "bound"),
      );
      expect(loaded.refusedInputCount()).toBe(0);
      expect(timers.has(key)).toBe(false);
   }, 60_000);

   it("keeps the server's own refusal beneath a host's when no copy is loaded, for the next load to keep", async () => {
      const { env, loaded, connectionName, handle } = await refusedHere();
      const timers = refusedRechecksOf(env);
      const key = JSON.stringify([PKG, "1.0.0"]);
      env.getVersionService()!.cache.evict(PKG, "1.0.0");
      // Nor a compiled copy waiting to serve.
      const slot = peekVersionSlot(env, PKG, "1.0.0");
      if (slot) slot.copies.accepted = undefined;
      expect(timers.has(key)).toBe(false);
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
         expect(timers.get(key)?.copy.deref()).toBe(reloaded);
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
      await expect(
         controller.putInputs(
            ENV_NAME,
            PKG,
            "1.0.0",
            record(1, connectionName, "no_such_table", "refused"),
         ),
      ).rejects.toThrow(/reads no handle no_such_table/);
      await expect(
         controller.putInputs(
            ENV_NAME,
            PKG,
            "1.0.0",
            record(1, connectionName, handle, "bound", {
               target: "data/other.csv",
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

   it("never makes active a compile started under a generation a newer push superseded", async () => {
      const { env, loaded, connectionName, handle } = await served();
      const versions = env.getVersionService()!;
      versions.cache.evict(PKG, "1.0.0");
      const original = Package.create.bind(Package);
      const made: Package[] = [];
      let release!: () => void;
      const gate = new Promise<void>((resolve) => (release = resolve));
      let entered!: () => void;
      const reached = new Promise<void>((resolve) => (entered = resolve));
      const creates = spyOn(Package, "create").mockImplementation(
         async (...args: Parameters<typeof Package.create>) => {
            const pkg = await original(...args);
            made.push(pkg);
            // The first compile waits while a push lands.
            if (made.length === 1) {
               entered();
               await gate;
            }
            return pkg;
         },
      );
      const loading = version(env, "1.0.0");
      try {
         await reachedOrSettled(reached, loading);
         // No copy is served while it compiles: the push is kept for the
         // load, and its generation applied.
         try {
            await env.pushBindingRecord(
               PKG,
               "1.0.0",
               record(1, connectionName, handle, "refused"),
               loaded,
            );
         } finally {
            release();
         }
         const now = await loading;
         expect(creates).toHaveBeenCalledTimes(2);
         expect(now).toBe(made[1]);
         expect(now).not.toBe(made[0]);
         expect(versions.cache.peek(PKG, "1.0.0")).toBe(made[1]);
      } finally {
         release();
         await loading.catch(() => {});
         creates.mockRestore();
      }
   });
});

describe("a load newer binding records keep superseding", () => {
   it("gives up with 409 COMPILE_SUPERSEDED after its last compile again", async () => {
      const { env, loaded, connectionName, handle } = await served();
      env.getVersionService()!.cache.evict(PKG, "1.0.0");
      const original = Package.create.bind(Package);
      let generation = 0;
      // Every compile is superseded by a push that lands while it runs.
      const creates = spyOn(Package, "create").mockImplementation(
         async (...args: Parameters<typeof Package.create>) => {
            const pkg = await original(...args);
            await env.pushBindingRecord(
               PKG,
               "1.0.0",
               record(++generation, connectionName, handle, "refused"),
               loaded,
            );
            return pkg;
         },
      );
      try {
         const error = await version(env, "1.0.0").catch((e: unknown) => e);
         expect(error).toBeInstanceOf(CompileSupersededError);
         const answer = internalErrorToHttpError(error as Error, {
            log: false,
         });
         expect(answer.status).toBe(409);
         expect(answer.json.reason).toBe("COMPILE_SUPERSEDED");
      } finally {
         creates.mockRestore();
      }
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
      await publish(env, csvSource("1.1.0"));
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
      await publish(env, csvSource("1.0.0"));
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
      const env = await newEnvironment();
      const location = csvSource("1.0.0");
      // The publish's own copy, which captured its contract.
      const published = await publish(env, location);
      expect(published.refusedInputCount()).toBe(0);
      const versionDir = (
         await env.getVersionService()!.getVersion(PKG, "1.0.0")
      ).dirName;
      fs.rmSync(path.join(envPath, PKG, versionDir, "data", "t.csv"));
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
      // The bind answers first; the check of what it installed follows it.
      await inputChecksSettled(env, PKG, "1.0.0");
      expect(bound.refusedInputCount()).toBe(1);
   });
});

describe("a manifest bind's check of a version with a refused model file", () => {
   it("keeps the file's load-model-refused finding beside the check's own", async () => {
      await publish(await newEnvironment(), csvSource("1.0.0"));
      const first = await newEnvironment();
      const dir = (await first.getVersionService()!.getVersion(PKG, "1.0.0"))
         .dirName;
      // The accepted version gains a file that no longer compiles (a
      // Malloy upgrade, say), then a restart loads it.
      fs.writeFileSync(
         path.join(envPath, PKG, dir, "broken.malloy"),
         "source: bad is duckdb.table('data/t.csv') extend { dimension: x is no_such_field }\n",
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
   it("reaches the copy a load accepted before it is cached", async () => {
      const { env, loaded, connectionName, handle } = await served();
      const versions = env.getVersionService()!;
      versions.cache.evict(PKG, "1.0.0");
      const creates = spyOn(Package, "create");
      let release!: () => void;
      const gate = new Promise<void>((resolve) => (release = resolve));
      let entered!: () => void;
      const reached = new Promise<void>((resolve) => (entered = resolve));
      const hooks = env as unknown as {
         rebindServeBindingsFromLocalStore(pkg: Package): Promise<void>;
      };
      const original = hooks.rebindServeBindingsFromLocalStore.bind(env);
      const rebind = spyOn(
         hooks,
         "rebindServeBindingsFromLocalStore",
      ).mockImplementation(async (pkg: Package) => {
         // The load's last await, after its generation check.
         entered();
         await gate;
         return original(pkg);
      });
      const loading = version(env, "1.0.0");
      try {
         await reachedOrSettled(reached, loading);
         try {
            await env.pushBindingRecord(
               PKG,
               "1.0.0",
               record(1, connectionName, handle, "refused"),
               loaded,
            );
         } finally {
            release();
         }
         const now = await loading;
         expect(creates).toHaveBeenCalledTimes(1);
         expect(now).not.toBe(loaded);
         expect(versions.cache.peek(PKG, "1.0.0")).toBe(now);
         expect(now.refusedInputCount()).toBe(1);
         expect(env.appliedGenerationOf(PKG, "1.0.0")).toBe(1);
      } finally {
         release();
         await loading.catch(() => {});
         rebind.mockRestore();
         creates.mockRestore();
      }
   });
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
         csvSource("1.1.0"),
         record(4, connectionName, handle, "refused"),
      );
      expect(placed.refusedInputCount()).toBe(1);
      expect(env.appliedGenerationOf(PKG, "1.1.0")).toBe(4);
      expect(env.degradedForStatus()).toEqual([
         expect.objectContaining({ versionId: "1.1.0", appliedGeneration: 4 }),
      ]);
   });

   it("applies on a placement of a version already published, and passes over an older one", async () => {
      const { connectionName, handle } = await served();
      // A restart: the placement loads the version from its row.
      const env = await newEnvironment();
      const source = path.join(root, "sources", "csv-1.0.0");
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
      expect(again).toBe(placed);
      expect(placed.refusedInputCount()).toBe(1);
      expect(env.appliedGenerationOf(PKG, "1.0.0")).toBe(2);
   });

   it("refuses a placement naming a handle the version does not read, publishing nothing", async () => {
      const { connectionName } = await served();
      const env = await newEnvironment();
      await expect(
         place(
            env,
            csvSource("1.2.0"),
            record(1, connectionName, "no_such_table", "refused"),
         ),
      ).rejects.toThrow(/reads no handle no_such_table/);
      await expect(
         env.getVersionService()!.getVersion(PKG, "1.2.0"),
      ).rejects.toThrow();
      expect(env.appliedGenerationOf(PKG, "1.2.0")).toBeNull();
   });

   it("applies again on a retry of a publish refused before its row was written", async () => {
      const { connectionName, handle } = await served();
      const env = await newEnvironment();
      const location = csvSource("1.3.0");
      const refused = record(1, connectionName, handle, "refused");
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
               bindingRecord: refused,
               validate: () => "refused by the publish checks",
            },
         ),
      ).rejects.toThrow(/refused by the publish checks/);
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
         await expect(
            versions.publish(
               PKG,
               async (stagingPath) => {
                  await fs.promises.cp(
                     path.join(root, "sources", "csv-1.0.0"),
                     stagingPath,
                     { recursive: true },
                  );
               },
               {
                  sourceLocation: path.join(root, "sources", "csv-1.0.0"),
                  promotion: "on-publish",
                  manifestLocation: manifest,
                  bindingRecord: unknown,
               },
            ),
         ).rejects.toThrow(/reads no handle no_such_table/);
         expect((await versions.getVersion(PKG, "1.0.0")).manifestPath).toBe(
            null,
         );
         // A manifest bind of a version not loaded.
         versions.cache.evict(PKG, "1.0.0");
         await expect(
            controllerFor(env).setManifest(ENV_NAME, PKG, "1.0.0", {
               manifestLocation: manifest,
               bindingRecord: unknown,
            }),
         ).rejects.toThrow(/reads no handle no_such_table/);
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
