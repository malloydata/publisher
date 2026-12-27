// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// A manifest bind or a placement naming a `contractLocation` other than the
// one the copy served loaded with (docs/inputs.md, §2): an equal contract is
// adopted in place, with no load; any other loads within the request, so the
// version is never left unloaded, and a load that fails leaves the copy
// served as it was.
import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import type { DuckDBConnection } from "../../storage/duckdb/DuckDBConnection";
import type {
   ResourceRepository,
   VersionContractStore,
} from "../../storage/DatabaseInterface";
import {
   disposeTempStorage,
   openTempStorage,
} from "../../test_helpers/temp_storage";
import { writePackageFiles } from "../../test_helpers/temp_package";
import { Environment } from "../environment/environment";
import { MANIFEST_HTTPS_FOR_TESTS } from "../materialization/run/manifest_loader";
import { Package } from "../package/package";
import type { BindingRecord } from "./binding_record";
import {
   CONTRACT_FORMAT_VERSION,
   sameContractInputs,
   type VersionContract,
} from "./contract";
import { inputChecksSettled } from "../../test_helpers/input_checks";
import {
   peekVersionSlot,
   versionSlotOf,
} from "../../test_helpers/version_slot_state";

const ENV_ID = "env-1";
const PKG = "sales";
const V = "1.0.0";

let root: string;
let envPath: string;
let db: DuckDBConnection;
let repo: ResourceRepository;
let store: VersionContractStore;
const opened: Environment[] = [];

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

async function newEnvironment({
   storeless = false,
}: { storeless?: boolean } = {}): Promise<Environment> {
   const env = await Environment.create("testEnv", envPath, []);
   env.bindVersions(repo, ENV_ID, {
      downloaderFor: (_packageName, location) => async (stagingPath) => {
         await fs.promises.cp(location, stagingPath, { recursive: true });
      },
      ...(storeless ? {} : { contracts: store }),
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
   await inputChecksSettled(env, PKG, V);
   return loaded;
}

/** The host's copy of `copy`'s contract at a new location, changed by `change`. */
function hostContract(
   copy: Package,
   name: string,
   change: (schema: VersionContract) => VersionContract = (s) => s,
): string {
   const forms = copy.inputsAnswer().contract!;
   const at = path.join(envPath, name);
   fs.writeFileSync(
      at,
      JSON.stringify({
         ...forms,
         schema: change({
            ...(forms.schema as unknown as VersionContract),
            capturedAt: "2001-01-01T00:00:00.000Z",
         }),
      }),
   );
   return at;
}

/** A contract whose first input's first column has another native type. */
function otherInputs(schema: VersionContract): VersionContract {
   const [first, ...rest] = schema.inputs;
   const [column, ...columns] = first.columns;
   return {
      ...schema,
      inputs: [
         {
            ...first,
            columns: [{ ...column, nativeType: "SMALLINT" }, ...columns],
         },
         ...rest,
      ],
   };
}

/** The copy's inputs, plus one from a later release this one cannot read. */
function withLaterInput(schema: VersionContract): VersionContract {
   return {
      ...schema,
      inputs: [
         ...schema.inputs,
         { ...schema.inputs[0], handle: "later", kind: "a-later-kind" },
      ] as VersionContract["inputs"],
   };
}

/** The codes of a copy's input findings. */
function codes(copy: Package): string[] {
   return copy.getInputFindings().map((f) => f.code);
}

beforeEach(async () => {
   ({ root, envPath, db, repo } = await openTempStorage("bind-adopts-", {
      id: ENV_ID,
      name: "testEnv",
   }));
   store = repo as VersionContractStore;
});

afterEach(async () => {
   for (const env of opened.splice(0)) await env.closeAllConnections();
   await disposeTempStorage({ db, root });
});

describe("sameContractInputs", () => {
   const contract: VersionContract = {
      formatVersion: CONTRACT_FORMAT_VERSION,
      capturedAt: "2026-01-01T00:00:00.000Z",
      inputs: [
         {
            connectionName: "duckdb",
            handle: "t",
            kind: "table",
            origin: "inferred",
            columns: [{ name: "id", type: "number", numberKind: "integer" }],
         },
      ],
   };

   it("ignores when each was captured and the format it was written in", () => {
      const recaptured: VersionContract = {
         ...contract,
         capturedAt: "2001-01-01T00:00:00.000Z",
         formatVersion: 2 as typeof CONTRACT_FORMAT_VERSION,
      };
      expect(sameContractInputs(contract, recaptured)).toBe(true);
   });

   it("compares object keys in any order", () => {
      const [input] = contract.inputs;
      const reordered = Object.fromEntries(
         Object.entries(input).reverse(),
      ) as typeof input;
      expect(sameContractInputs(contract, { inputs: [reordered] })).toBe(true);
   });

   it("tells inputs that differ apart", () => {
      const [input] = contract.inputs;
      expect(
         sameContractInputs(contract, {
            inputs: [
               {
                  ...input,
                  columns: [
                     { name: "id", type: "number", numberKind: "float" },
                  ],
               },
            ],
         }),
      ).toBe(false);
   });
});

describe("a manifest bind naming a contract location", () => {
   it("adopts an equal contract in place: the same copy serves on, with no load", async () => {
      const env = await newEnvironment();
      const first = await publish(env, source());
      expect(first.getLoadedContractLocation()).toBeUndefined();
      const hosted = hostContract(first, "equal.json");
      const creates = spyOn(Package, "create");
      try {
         const bound = await env
            .getVersionService()!
            .setManifest(PKG, V, null, hosted);
         expect(bound).toBe(first);
         expect(env.getVersionService()!.cache.peek(PKG, V)).toBe(first);
         expect(first.getLoadedContractLocation()).toBe(hosted);
         expect(creates).not.toHaveBeenCalled();
      } finally {
         creates.mockRestore();
      }
      expect(
         (await store.getVersionContract(ENV_ID, PKG, V))?.contractLocation,
      ).toBe(hosted);
   });

   it("loads a contract that leaves an input out, even when the inputs it reads equal the copy's own", async () => {
      const env = await newEnvironment();
      const first = await publish(env, source());
      // The copy's inputs, plus one from a later release this one cannot
      // read: what decodes equals the copy's contract, but the copy's check
      // never covered the input left out, so the bind loads.
      const hosted = hostContract(first, "skips.json", (schema) => ({
         ...schema,
         inputs: [
            ...schema.inputs,
            { ...schema.inputs[0], handle: "later", kind: "a-later-kind" },
         ] as VersionContract["inputs"],
      }));
      const creates = spyOn(Package, "create");
      try {
         const bound = await env
            .getVersionService()!
            .setManifest(PKG, V, null, hosted);
         expect(creates).toHaveBeenCalledTimes(1);
         expect(bound).not.toBe(first);
         expect(bound.getLoadedContractLocation()).toBe(hosted);
      } finally {
         creates.mockRestore();
      }
   });

   it("loads a contract read whole over a copy that left an input out, and drops that copy's warning", async () => {
      const env = await newEnvironment();
      const first = await publish(env, source());
      const whole = hostContract(first, "whole.json");
      const skips = hostContract(first, "skips2.json", withLaterInput);
      const partial = await env
         .getVersionService()!
         .setManifest(PKG, V, null, skips);
      expect(codes(partial)).toContain("load-contract-unreadable");
      const creates = spyOn(Package, "create");
      try {
         // What the copy read equals the whole contract, but the copy's
         // check never covered the input it left out.
         const bound = await env
            .getVersionService()!
            .setManifest(PKG, V, null, whole);
         expect(creates).toHaveBeenCalledTimes(1);
         expect(bound).not.toBe(partial);
         expect(codes(bound)).not.toContain("load-contract-unreadable");
      } finally {
         creates.mockRestore();
      }
   });

   it("keeps the warning for an input left out across a manifest bind that recompiles the copy", async () => {
      const env = await newEnvironment();
      const first = await publish(env, source());
      const skips = hostContract(first, "skips3.json", withLaterInput);
      const partial = await env
         .getVersionService()!
         .setManifest(PKG, V, null, skips);
      expect(codes(partial)).toContain("load-contract-unreadable");
      const manifest = path.join(envPath, "manifest.json");
      fs.writeFileSync(
         manifest,
         JSON.stringify({
            builtAt: new Date().toISOString(),
            strict: false,
            // A database entry: the bind recompiles the package's models,
            // and checks its inputs again.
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
         .setManifest(PKG, V, manifest, skips);
      expect(bound).toBe(partial);
      expect(codes(bound)).toContain("load-contract-unreadable");
   });

   it("loads a different contract within the bind, leaving the version loaded", async () => {
      const env = await newEnvironment();
      const first = await publish(env, source());
      const hosted = hostContract(first, "other.json", otherInputs);
      const creates = spyOn(Package, "create");
      try {
         const bound = await env
            .getVersionService()!
            .setManifest(PKG, V, null, hosted);
         expect(creates).toHaveBeenCalledTimes(1);
         expect(bound).not.toBe(first);
         expect(env.getVersionService()!.cache.peek(PKG, V)).toBe(bound);
         expect(bound.getLoadedContractLocation()).toBe(hosted);
         expect(bound.getInputContract()?.capturedAt).toBe(
            "2001-01-01T00:00:00.000Z",
         );
      } finally {
         creates.mockRestore();
      }
   });

   it("reads the bare location of a credentialed manifest when a bind names it with another contract, once", async () => {
      const env = await newEnvironment();
      const location = "https://h.example.test/m.json";
      let reads = 0;
      const dir = source();
      const first = (
         await env.getVersionService()!.publish(
            PKG,
            async (stagingPath) => {
               await fs.promises.cp(dir, stagingPath, { recursive: true });
            },
            {
               sourceLocation: dir,
               promotion: "on-publish",
               manifestLocation: location,
               manifestPreread: {
                  location,
                  read: async () => {
                     reads++;
                     return {
                        tableNameManifest: {},
                        extractEntries: {},
                        digest: "d1",
                     };
                  },
               },
            },
         )
      ).loaded;
      expect(reads).toBe(1);
      // A host's version holds no capture of its own, so the contract comes from a plain copy.
      const plain = (
         await env.getVersionService()!.publish(
            "plain",
            async (stagingPath) => {
               await fs.promises.cp(dir, stagingPath, { recursive: true });
            },
            { sourceLocation: dir, promotion: "on-publish" },
         )
      ).loaded;
      const hosted = hostContract(
         plain,
         "other-with-manifest.json",
         otherInputs,
      );
      // The same recorded location, no credential, and a contract that makes
      // the version load again: the PUT reads the bare location, as it does
      // alone, and binds what it holds now, not the kept copy of the signed read.
      let bareReads = 0;
      const originalFetch = MANIFEST_HTTPS_FOR_TESTS.fetch;
      MANIFEST_HTTPS_FOR_TESTS.fetch = (async () => {
         bareReads++;
         return Response.json({ entries: {} });
      }) as never;
      try {
         const bound = await env
            .getVersionService()!
            .setManifest(PKG, V, location, hosted);
         expect(bound).not.toBe(first);
         expect(env.boundManifestSnapshot(bound)).toBeDefined();
         expect(env.boundManifestSnapshot(bound)?.digest).not.toBe("d1");
         expect(bareReads).toBe(1);
         expect(reads).toBe(1);
      } finally {
         MANIFEST_HTTPS_FOR_TESTS.fetch = originalFetch;
      }
   });

   it("clears the manifest on the copy it loads, though the manifest it cleared failed to bind there", async () => {
      const env = await newEnvironment();
      const first = await publish(env, source());
      const manifest = path.join(envPath, "host-manifest.json");
      fs.writeFileSync(
         manifest,
         JSON.stringify({
            builtAt: new Date().toISOString(),
            strict: false,
            entries: {},
         }),
      );
      await env.getVersionService()!.setManifest(PKG, V, manifest);
      // Gone: the copy the clear loads under it fails to bind it.
      fs.rmSync(manifest);
      const hosted = hostContract(first, "other-for-clear.json", otherInputs);
      const bound = await env
         .getVersionService()!
         .setManifest(PKG, V, null, hosted);
      expect(bound).not.toBe(first);
      expect(bound.getManifestLocation()).toBeNull();
      expect(bound.getOperationalFields()).toMatchObject({
         boundManifestUri: null,
      });
      expect(
         bound.materialization().binding.bindingState().manifestBindingStatus,
      ).not.toBe("bind_failed");
   });

   it("loads a copy with no contract within the bind", async () => {
      const env = await newEnvironment();
      const first = await publish(env, source());
      const hosted = hostContract(first, "for-live.json");
      // A copy compiled live (a host's version with no contract, or one
      // whose contract could not be read) has none to compare.
      const none = spyOn(first, "getInputContract").mockReturnValue(undefined);
      const creates = spyOn(Package, "create");
      try {
         const bound = await env
            .getVersionService()!
            .setManifest(PKG, V, null, hosted);
         expect(creates).toHaveBeenCalledTimes(1);
         expect(bound).not.toBe(first);
         expect(env.getVersionService()!.cache.peek(PKG, V)).toBe(bound);
         expect(bound.getLoadedContractLocation()).toBe(hosted);
      } finally {
         creates.mockRestore();
         none.mockRestore();
      }
   });

   it("keeps the copy served when the load within the bind fails", async () => {
      const env = await newEnvironment();
      const first = await publish(env, source());
      const hosted = hostContract(first, "fails.json", otherInputs);
      const creates = spyOn(Package, "create").mockRejectedValue(
         new Error("the load failed"),
      );
      try {
         await expect(
            env.getVersionService()!.setManifest(PKG, V, null, hosted),
         ).rejects.toThrow(/the load failed/);
      } finally {
         creates.mockRestore();
      }
      expect(env.getVersionService()!.cache.peek(PKG, V)).toBe(first);
      expect(first.getLoadedContractLocation()).toBeUndefined();
      expect(
         (await store.getVersionContract(ENV_ID, PKG, V))?.contractLocation,
      ).toBeNull();
   });
   it("keeps the copy served, and checks a later push against it, when the bind refuses the manifest after its load", async () => {
      const env = await newEnvironment();
      const first = await publish(env, source());
      const hosted = hostContract(first, "refused.json", otherInputs);
      const creates = spyOn(Package, "create");
      try {
         await expect(
            env
               .getVersionService()!
               .setManifest(
                  PKG,
                  V,
                  path.join(envPath, "absent-manifest.json"),
                  hosted,
               ),
         ).rejects.toThrow();
         // The new copy loaded, then its manifest was refused.
         expect(creates).toHaveBeenCalledTimes(1);
      } finally {
         creates.mockRestore();
      }
      expect(env.getVersionService()!.cache.peek(PKG, V)).toBe(first);
      // The copy that never served is not the one a push is checked against.
      const pending = peekVersionSlot(env, PKG, V)?.copies.accepted?.deref();
      expect(pending === undefined || pending === first).toBe(true);
   });
});

describe("a bind that fails after loading a copy in place of the one served", () => {
   /** What the environment keeps of the version's binding record and verdicts. */
   function held(env: Environment) {
      const slot = peekVersionSlot(env, PKG, V);
      return {
         applied: slot?.inputs.appliedGeneration,
         lastVerdicts: slot?.inputs.lastVerdicts as unknown,
         setLastVerdicts: (v: unknown) => {
            versionSlotOf(env, PKG, V).inputs.lastVerdicts = v as never;
         },
      };
   }

   /** A record refusing the copy's one input. */
   function refusing(copy: Package): BindingRecord {
      const [input] = copy.getInputContract()!.inputs;
      return {
         generation: 7,
         handles: [
            {
               connectionName: input.connectionName,
               handle: input.handle,
               verdict: "refused",
               reason: "refused",
               findings: [
                  {
                     id: "0123456789abcdef",
                     scope: "source",
                     cause: "origin",
                     code: "load-table-missing",
                     severity: "error",
                     message: "gone",
                     why: "",
                     phase: "load",
                     detectedAt: "2026-12-12T00:00:00.000Z",
                  },
               ],
            },
         ],
      } as BindingRecord;
   }

   for (const storeless of [false, true]) {
      it(`leaves the copy served, its verdicts and the applied generation as they were${storeless ? ", with no contract store" : ""}`, async () => {
         const env = await newEnvironment({ storeless });
         const first = await publish(env, source());
         const hosted = hostContract(first, "after-load.json", otherInputs);
         const sentinel = { contentHash: "sentinel", verdicts: new Map() };
         held(env).setLastVerdicts(sentinel);
         const verdictsBefore = first.getInputVerdicts();
         const creates = spyOn(Package, "create");
         try {
            await expect(
               env
                  .getVersionService()!
                  .setManifest(
                     PKG,
                     V,
                     path.join(envPath, "absent-manifest.json"),
                     hosted,
                     refusing(first),
                  ),
            ).rejects.toThrow();
            expect(creates).toHaveBeenCalledTimes(1);
         } finally {
            creates.mockRestore();
         }
         expect(env.getVersionService()!.cache.peek(PKG, V)).toBe(first);
         expect(first.getInputVerdicts()).toBe(verdictsBefore);
         expect(first.refusedInputCount()).toBe(0);
         expect(held(env).applied).toBeUndefined();
         expect(held(env).lastVerdicts).toBe(sentinel);
      });
   }
});

describe("a placement naming a contract location", () => {
   it("adopts an equal contract in place: the same copy serves on, with no load", async () => {
      const env = await newEnvironment();
      const first = await publish(env, source());
      const hosted = hostContract(first, "placed.json");
      const creates = spyOn(Package, "create");
      try {
         const placed = await publish(env, source(), hosted);
         expect(placed).toBe(first);
         expect(first.getLoadedContractLocation()).toBe(hosted);
         expect(creates).not.toHaveBeenCalled();
      } finally {
         creates.mockRestore();
      }
   });
});
