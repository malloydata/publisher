// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import * as fs from "fs";
import * as fsp from "fs/promises";
import * as os from "os";
import * as path from "path";
import { createMocks } from "../../../test_helpers/materialization_service_harness";
import type { ManifestEntry } from "../domain/types";
import { MANIFEST_HTTPS_FOR_TESTS } from "./manifest_loader";
import {
   ManifestCommitter,
   movedReferences,
   referenceManifestToEntries,
} from "./manifest_committer";
import * as manifestLoader from "./manifest_loader";
import { applyObservedColumns } from "../serve/bind";

describe("referenceManifestToEntries", () => {
   it("seeds a reference as a table on its warehouse connection", () => {
      const entries = referenceManifestToEntries([
         {
            sourceEntityId: "co",
            physicalTableName: "analytics.co_v1",
            connectionName: "warehouse",
         },
      ]);
      expect(entries.co).toEqual({
         sourceEntityId: "co",
         physicalTableName: "analytics.co_v1",
         connectionName: "warehouse",
      });
   });

   it("carries a reference's nativeSchema onto the seeded entry, for the altered-upstream check", () => {
      const nativeSchema = [{ name: "amt", type: "DECIMAL(10,1)" }];
      const entries = referenceManifestToEntries([
         { sourceEntityId: "up", physicalTableName: "up_t", nativeSchema },
      ]);
      expect(entries.up.nativeSchema).toEqual(nativeSchema);
   });

   it("carries a reference's dataAsOf, builtAt and contract onto the seeded entry", () => {
      const ref = {
         sourceEntityId: "up",
         physicalTableName: "up_t",
         connectionName: "warehouse",
         dataAsOf: "2026-11-20T00:00:00.000Z",
         builtAt: "2026-11-20T00:05:00.000Z",
         contract: { v: 1, dialect: "duckdb", columns: [] },
      };
      const { up } = referenceManifestToEntries([ref]);
      expect(up).toEqual(ref);
   });

   it("carries a reference's ledger entry whole, for an incremental extension over it", () => {
      const ledger = {
         connectionName: "warehouse",
         physicalTableName: "up_t",
         coveredThrough: "2026-11-20 00:00:00",
         coveredThroughType: "timestamp",
         watermark: "ts",
         strategy: "merge" as const,
         sourceEntityId: "up",
         advancedBy: "run-2",
         seededBy: "run-1",
         advances: [{ from: "run-1", advancedBy: "run-2" }],
         later: { x: 1 },
      };
      const { up } = referenceManifestToEntries([
         {
            sourceEntityId: "up",
            physicalTableName: "up_t",
            connectionName: "warehouse",
            ledger,
         },
      ]);
      expect(up.ledger).toEqual(ledger);
   });
});

describe("a reference's ledger over this worker's own entry", () => {
   /** A committer whose newest local manifest holds `local`. */
   const committerWith = (local: Record<string, ManifestEntry>) => {
      const committer = new ManifestCommitter({} as never);
      committer.mostRecentEntries = async () => local;
      return committer;
   };
   const ledgerOf = (advancedBy: string) => ({
      connectionName: "warehouse",
      physicalTableName: "up_t",
      coveredThrough: "2026-11-20 00:00:00",
      coveredThroughType: "timestamp",
      watermark: "ts",
      strategy: "merge" as const,
      sourceEntityId: "up",
      advancedBy,
   });
   const local: ManifestEntry = {
      sourceEntityId: "up",
      physicalTableName: "up_t",
      connectionName: "warehouse",
      builtAt: "2026-11-19T00:00:00.000Z",
      ledger: ledgerOf("run-1"),
   };

   it("wins, and keeps no local builtAt of another build beside it", async () => {
      const carried = referenceManifestToEntries([
         {
            sourceEntityId: "up",
            physicalTableName: "up_t",
            connectionName: "warehouse",
            ledger: ledgerOf("run-2"),
         },
      ]);
      await committerWith({ up: local }).resolveReferencesFromStore(
         carried,
         "env-1",
         "pkg",
         "this-run",
      );
      expect(carried.up.ledger?.advancedBy).toBe("run-2");
      expect(carried.up.builtAt).toBeUndefined();
   });

   it("keeps the local builtAt when the reference's ledger names the same build", async () => {
      const carried = referenceManifestToEntries([
         {
            sourceEntityId: "up",
            physicalTableName: "up_t",
            connectionName: "warehouse",
            ledger: ledgerOf("run-1"),
         },
      ]);
      await committerWith({ up: local }).resolveReferencesFromStore(
         carried,
         "env-1",
         "pkg",
         "this-run",
      );
      expect(carried.up.builtAt).toBe(local.builtAt);
   });
});

describe("a reference naming a generation over this worker's own entry", () => {
   const committerWith = (local: Record<string, ManifestEntry>) => {
      const committer = new ManifestCommitter({} as never);
      committer.mostRecentEntries = async () => local;
      return committer;
   };
   const ledger = (advancedBy: string) => ({
      connectionName: "warehouse",
      physicalTableName: "up_t",
      coveredThrough: "2026-11-20 00:00:00",
      coveredThroughType: "timestamp",
      watermark: "ts",
      strategy: "merge" as const,
      sourceEntityId: "up",
      advancedBy,
   });
   const local: ManifestEntry = {
      sourceEntityId: "up",
      physicalTableName: "up_t",
      connectionName: "warehouse",
      builtAt: "2026-11-19T00:00:00.000Z",
      builtAddress: "up",
      generation: 4,
      ledger: ledger("run-1"),
      mergeKeyNotUnique: { mergeKeys: ["id"] },
   };
   async function resolved(ref: Partial<ManifestEntry>) {
      const carried = referenceManifestToEntries([
         {
            sourceEntityId: "up",
            physicalTableName: "up_t",
            connectionName: "warehouse",
            ...ref,
         } as never,
      ]);
      await committerWith({ up: local }).resolveReferencesFromStore(
         carried,
         "env-1",
         "pkg",
         "this-run",
      );
      return carried.up;
   }

   it("keeps the local build's facts when it names that build", async () => {
      const up = await resolved({
         builtAddress: "up",
         generation: 4,
         builtAt: local.builtAt,
      });
      expect(up.ledger?.advancedBy).toBe("run-1");
      expect(up.mergeKeyNotUnique).toEqual({ mergeKeys: ["id"] });
      expect(up.generation).toBe(4);
   });

   it("keeps the local build's facts when it names that build finished again (a refresh that wrote nothing)", async () => {
      const up = await resolved({
         builtAddress: "up",
         generation: 4,
         builtAt: "2026-11-21T00:00:00.000Z",
      });
      expect(up.ledger?.advancedBy).toBe("run-1");
      expect(up.mergeKeyNotUnique).toEqual({ mergeKeys: ["id"] });
      expect(up.builtAt).toBe("2026-11-21T00:00:00.000Z");
   });

   it("drops the local build's facts when it names another generation, whatever its builtAt", async () => {
      const up = await resolved({
         builtAddress: "up",
         generation: 5,
         builtAt: local.builtAt,
      });
      expect(up.ledger).toBeUndefined();
      expect(up.mergeKeyNotUnique).toBeUndefined();
   });

   it("drops the local build's facts when it names another build", async () => {
      const up = await resolved({
         builtAddress: "up",
         generation: 5,
         builtAt: "2026-11-21T00:00:00.000Z",
      });
      expect(up.ledger).toBeUndefined();
      expect(up.mergeKeyNotUnique).toBeUndefined();
      expect(up.generation).toBe(5);
      expect(up.builtAt).toBe("2026-11-21T00:00:00.000Z");
   });
});

/** A package bound to a manifest read from a signed link, recorded without its signature. */
const signedHttps = {
   getReadableManifestLocation: () =>
      "https://signed.example.test/manifest.json",
};

describe("a bound manifest's repeated merge key on an entry a run carries", () => {
   /** `carried` after seeding from a bound manifest holding `up`. */
   async function seeded(
      carried: Record<string, ManifestEntry>,
      building: string[] = [],
   ): Promise<Record<string, ManifestEntry>> {
      await new ManifestCommitter({} as never).seedFromBoundManifest(
         carried,
         signedHttps,
         {
            tableNameManifest: {
               up: {
                  tableName: "up_t",
                  connectionName: "warehouse",
                  builtAt: "2026-11-19T00:00:00.000Z",
                  ledger: {
                     connectionName: "warehouse",
                     physicalTableName: "up_t",
                     coveredThrough: "2026-11-19 00:00:00",
                     coveredThroughType: "timestamp",
                     watermark: "ts",
                     strategy: "merge",
                     sourceEntityId: "up",
                     advancedBy: "run-1",
                  },
                  mergeKeyNotUnique: { mergeKeys: ["id"] },
                  schema: [{ name: "id", type: "number" }],
               },
            },
            extractEntries: {},
            credentialed: true,
         },
         building.map((sourceEntityId) => ({ sourceEntityId }) as never),
      );
      return carried;
   }

   it("keeps it on a source the run does not build, so every replica still warns", async () => {
      const carried = await seeded({}, ["other"]);
      expect(carried.up?.mergeKeyNotUnique).toEqual({ mergeKeys: ["id"] });
   });

   it.each([
      ["names the bound build's run", "run-1", true],
      ["names another run", "run-2", false],
      ["names no run", undefined, false],
   ] as const)(
      "keeps it under a reference whose ledger %s only when that is the bound build",
      async (_label, advancedBy, kept) => {
         const carried = await seeded(
            referenceManifestToEntries([
               {
                  sourceEntityId: "up",
                  physicalTableName: "up_t",
                  connectionName: "warehouse",
                  ledger: {
                     connectionName: "warehouse",
                     physicalTableName: "up_t",
                     coveredThrough: "2026-11-20 00:00:00",
                     coveredThroughType: "timestamp",
                     watermark: "ts",
                     strategy: "merge",
                     sourceEntityId: "up",
                     ...(advancedBy ? { advancedBy } : {}),
                  },
               },
            ]),
         );
         expect(carried.up?.mergeKeyNotUnique).toEqual(
            kept ? { mergeKeys: ["id"] } : undefined,
         );
      },
   );

   it("drops it when the host's reference names another table or connection", async () => {
      for (const ref of [
         { physicalTableName: "up_t2", connectionName: "warehouse" },
         { physicalTableName: "up_t", connectionName: "other" },
      ]) {
         const carried = await seeded(
            referenceManifestToEntries([{ sourceEntityId: "up", ...ref }]),
         );
         expect(carried.up?.mergeKeyNotUnique).toBeUndefined();
      }
      // The same table and connection, no build named: kept.
      const same = await seeded(
         referenceManifestToEntries([
            {
               sourceEntityId: "up",
               physicalTableName: "up_t",
               connectionName: "warehouse",
            },
         ]),
      );
      expect(same.up?.mergeKeyNotUnique).toEqual({ mergeKeys: ["id"] });
   });

   it("never pairs another table a reference names with the bound table's columns", async () => {
      for (const ref of [
         { physicalTableName: "up_t2", connectionName: "warehouse" },
         { physicalTableName: "up_t", connectionName: "other" },
      ]) {
         const carried = await seeded(
            referenceManifestToEntries([{ sourceEntityId: "up", ...ref }]),
         );
         expect(carried.up?.schema).toBeUndefined();
      }
      const same = await seeded(
         referenceManifestToEntries([
            {
               sourceEntityId: "up",
               physicalTableName: "up_t",
               connectionName: "warehouse",
            },
         ]),
      );
      expect(same.up?.schema?.map((c) => c.name)).toEqual(["id"]);
   });

   it("drops it when the host's reference names another build of the table", async () => {
      const carried = await seeded(
         referenceManifestToEntries([
            {
               sourceEntityId: "up",
               physicalTableName: "up_t",
               connectionName: "warehouse",
               builtAt: "2026-11-20T00:00:00.000Z",
            },
         ]),
      );
      expect(carried.up?.builtAt).toBe("2026-11-20T00:00:00.000Z");
      expect(carried.up?.mergeKeyNotUnique).toBeUndefined();
   });
});

describe("a bound table's column contract on an entry a run carries", () => {
   const contract = {
      v: 1,
      dialect: "duckdb",
      columns: [
         {
            name: "id",
            nativeType: "BIGINT",
            collation: null,
            compare: "exact" as const,
            gateExact: true,
         },
      ],
      keys: {
         "leaf:items.item_id": { unique: true, level: "leaf" as const },
         "leaf:notes.note_id": { unique: false, level: "leaf" as const },
      },
   };
   /** The contract with no key check that passed. */
   const unproven = {
      ...contract,
      keys: { "leaf:notes.note_id": contract.keys["leaf:notes.note_id"] },
   };
   const up: ManifestEntry = {
      sourceEntityId: "up",
      physicalTableName: "up_t",
      connectionName: "warehouse",
      builtAddress: "up",
      generation: 4,
      contract,
   };

   /** `carried` after an orchestrated run seeds from a manifest binding `up`. */
   async function seeded(
      references: Parameters<typeof referenceManifestToEntries>[0] = [],
      local: Record<string, ManifestEntry> = {},
      bound: Record<string, ManifestEntry> = { up },
      plan: object[] = [],
   ): Promise<Record<string, ManifestEntry>> {
      const committer = new ManifestCommitter({} as never);
      committer.mostRecentEntries = async () => local;
      return committer.seedFromReferences(
         references,
         { ...signedHttps, getExtractPlan: () => plan as never },
         {
            ...manifestLoader.splitManifestEntries(bound, "bound"),
            credentialed: true,
         },
         [],
         { environmentId: "e", packageName: "p", excludeId: "r" },
      );
   }

   describe("with an extract's entry whose target the plan has", () => {
      const OLD = `t__x${"a".repeat(16)}`;
      const NEW = `t__x${"b".repeat(16)}`;
      const old: ManifestEntry = {
         sourceEntityId: OLD,
         physicalTableName: `${OLD}__g1`,
         connectionName: "credible",
         storageDestinationName: "credible",
         extract: { address: OLD, generation: 1, snapshot: 1 } as never,
      };
      const { extract: _, storageDestinationName: __, ...reference } = old;
      const planned = (address: string, more = {}) => ({
         table: "T",
         address,
         ...more,
      });
      for (const [what, plan, kept] of [
         ["at another address", [planned(NEW)], false],
         ["at its own", [planned(OLD)], true],
         [
            "undecided",
            [planned(NEW, { refusal: { code: "x", message: "" } })],
            true,
         ],
         [
            "under no such name",
            [{ table: "u", address: `u__x${"c".repeat(16)}` }],
            true,
         ],
         [
            "at its own, beside one of its name on another connection",
            [planned(NEW), planned(OLD)],
            true,
         ],
      ] as [string, object[], boolean][]) {
         const ids = kept ? [OLD, "up"] : ["up"];
         it(`${what}: ${kept ? "carries it" : "leaves it out"}, bound or referenced`, async () => {
            const bound = await seeded([], {}, { up, [OLD]: old }, plan);
            expect(Object.keys(bound).sort()).toEqual(ids);
            // This worker's own last manifest knows it for an extract's.
            const named = await seeded(
               [reference],
               { [OLD]: old },
               { up },
               plan,
            );
            expect(Object.keys(named).sort()).toEqual(ids);
         });
      }
   });

   /** What a later bind makes of `carried`, `up` holding `id` as `nativeType`. */
   const boundAgain = (
      carried: Record<string, ManifestEntry>,
      nativeType: string,
   ) =>
      applyObservedColumns({
         entries: manifestLoader.splitManifestEntries(carried, "next")
            .tableNameManifest,
         bindings: [],
         observed: new Map([
            [
               "up",
               {
                  columns: [{ name: "id", type: "bigint", nativeType }],
                  dialect: "duckdb",
               },
            ],
         ]),
      });

   it("is carried without the key checks that passed, so a later bind keeps the table", async () => {
      const carried = await seeded();
      expect(carried.up.contract).toEqual(unproven);
      const bind = boundAgain(carried, "BIGINT");
      expect(bind.contractMissing).toEqual([]);
      expect(Object.keys(bind.entries)).toEqual(["up"]);
   });

   it("leaves the table out of a later bind as incompatible once the table no longer matches it", async () => {
      const bind = boundAgain(await seeded(), "VARCHAR");
      expect(bind.contractMissing).toEqual([]);
      expect(bind.incompatible.map((t) => t.code)).toEqual(["column_retyped"]);
      expect(bind.entries).toEqual({});
   });

   it("is seeded for an extract's entry without the key checks that passed", async () => {
      const extract = {
         ...up,
         destination: "lake",
         extract: { destination: "lake", target: "up_t", address: "up" },
      } as unknown as ManifestEntry;
      const carried = await seeded([], {}, { up: extract });
      expect(carried.up.extract).toBeDefined();
      expect(carried.up.contract).toEqual(unproven);
   });

   const ref = {
      sourceEntityId: "up",
      physicalTableName: "up_t",
      connectionName: "warehouse",
   };

   it.each([
      ["names no build", {}],
      ["names the bound build", { builtAddress: "up", generation: 4 }],
      ["names another build", { builtAddress: "up", generation: 5 }],
      ["names another table", { physicalTableName: "up_t2" }],
   ])(
      "fills a reference that %s without the key checks that passed",
      async (_label, named) => {
         const carried = await seeded([{ ...ref, ...named }]);
         expect(carried.up.contract).toEqual(unproven);
      },
   );

   /** What this worker's own build of `up` recorded. */
   const own = (generation: number, unique: boolean): ManifestEntry => ({
      ...up,
      generation,
      contract: {
         ...contract,
         keys: { "leaf:items.item_id": { unique, level: "leaf" as const } },
      },
   });

   it.each([
      ["no reference", undefined, 5, false],
      ["no reference", undefined, 5, true],
      ["a reference that names no build", {}, 5, false],
      ["a reference that names no build", {}, 5, true],
      [
         "a reference that names its build",
         { builtAddress: "up", generation: 5 },
         5,
         false,
      ],
      [
         "a reference that names its build",
         { builtAddress: "up", generation: 5 },
         5,
         true,
      ],
   ])(
      "never replaces the one this worker's store holds, under %s (%#)",
      async (_label, named, generation, unique) => {
         const local = own(generation, unique);
         const carried = await seeded(named ? [{ ...ref, ...named }] : [], {
            up: local,
         });
         expect(carried.up.contract).toEqual(local.contract);
      },
   );

   it("comes with the builds the table was built from, never in place of those this worker's store holds", async () => {
      const from = (generation: number) => [
         { sourceEntityId: "base", physicalTableName: "base_t", generation },
      ];
      const reader = { up: { ...up, builtFrom: from(1) } };
      expect((await seeded([], {}, reader)).up.builtFrom).toEqual(from(1));
      expect((await seeded([ref], {}, reader)).up.builtFrom).toEqual(from(1));
      const local = { up: { ...own(5, true), builtFrom: from(2) } };
      expect((await seeded([], local, reader)).up.builtFrom).toEqual(from(2));
      expect((await seeded([ref], local, reader)).up.builtFrom).toEqual(
         from(2),
      );
   });

   it("never replaces the one the caller's reference gives", async () => {
      const given = own(5, true).contract;
      const carried = await seeded([
         { ...ref, builtAddress: "up", generation: 5, contract: given },
      ]);
      expect(carried.up.contract).toEqual(given);
   });
});

describe("seedFromBoundManifest", () => {
   const bound = {
      tableNameManifest: {
         up: { tableName: "up_t", connectionName: "warehouse" },
      },
      extractEntries: {},
      digest: "d",
   };
   const signed = { ...bound, credentialed: true as const };
   const seededUp = {
      sourceEntityId: "up",
      physicalTableName: "up_t",
      connectionName: "warehouse",
   };
   const packageAt = (manifestLocation: string | null) => ({
      getReadableManifestLocation: () => manifestLocation,
   });

   it("seeds a signed https manifest from the snapshot the bind fetched, reading no location", async () => {
      const carried: Record<string, ManifestEntry> = {};
      // The location is unreachable here: only the snapshot can seed it.
      await new ManifestCommitter({} as never).seedFromBoundManifest(
         carried,
         signedHttps,
         signed,
         [],
      );
      expect(carried.up).toEqual(seededUp);
   });

   it("reads a bound manifest at any other location again, as the base did, whatever the snapshot holds", async () => {
      const dir = fs.mkdtempSync(path.join(os.tmpdir(), "seed-bound-"));
      try {
         const file = path.join(dir, "manifest.json");
         fs.writeFileSync(
            file,
            JSON.stringify({
               entries: {
                  up: {
                     physicalTableName: "up_now",
                     connectionName: "warehouse",
                  },
               },
            }),
         );
         for (const location of [file, `file://${file}`]) {
            const carried: Record<string, ManifestEntry> = {};
            await new ManifestCommitter({} as never).seedFromBoundManifest(
               carried,
               packageAt(location),
               bound,
               [],
            );
            expect(carried.up?.physicalTableName, location).toBe("up_now");
         }
      } finally {
         fs.rmSync(dir, { recursive: true, force: true });
      }
   });

   it("drops a re-read holding an entry the bind refuses, and seeds from the snapshot instead", async () => {
      const dir = fs.mkdtempSync(path.join(os.tmpdir(), "seed-bound-"));
      try {
         const file = path.join(dir, "manifest.json");
         // Rewritten after the bind: one usable entry and one the bind refuses.
         fs.writeFileSync(
            file,
            JSON.stringify({
               entries: {
                  up: { physicalTableName: "up_now", connectionName: "w" },
                  evil: { physicalTableName: "a\\b", connectionName: "w" },
               },
            }),
         );
         const carried: Record<string, ManifestEntry> = {};
         await new ManifestCommitter({} as never).seedFromBoundManifest(
            carried,
            packageAt(file),
            bound,
            [],
         );
         expect(carried).toEqual({ up: seededUp });
      } finally {
         fs.rmSync(dir, { recursive: true, force: true });
      }
   });

   it("drops a re-read that leaves an entry out for want of a table name, and seeds from the snapshot instead", async () => {
      const dir = fs.mkdtempSync(path.join(os.tmpdir(), "seed-bound-"));
      try {
         const file = path.join(dir, "manifest.json");
         fs.writeFileSync(
            file,
            JSON.stringify({
               entries: {
                  up: { physicalTableName: "up_now", connectionName: "w" },
                  failed: { connectionName: "w" },
               },
            }),
         );
         const carried: Record<string, ManifestEntry> = {};
         await new ManifestCommitter({} as never).seedFromBoundManifest(
            carried,
            packageAt(file),
            bound,
            [],
         );
         expect(carried).toEqual({ up: seededUp });
      } finally {
         fs.rmSync(dir, { recursive: true, force: true });
      }
   });

   it("reads the scheme of a signed https location in any case", async () => {
      const carried: Record<string, ManifestEntry> = {};
      await new ManifestCommitter({} as never).seedFromBoundManifest(
         carried,
         packageAt("HTTPS://signed.example.test/manifest.json"),
         signed,
         [],
      );
      expect(carried.up).toEqual(seededUp);
   });

   it("falls back to reading the location when the https manifest has no snapshot", async () => {
      const carried: Record<string, ManifestEntry> = {};
      // The stripped location answers nothing here; the failure is ignored.
      await new ManifestCommitter({} as never).seedFromBoundManifest(
         carried,
         packageAt("/nonexistent/manifest.json"),
         undefined,
         [],
      );
      expect(carried).toEqual({});
   });

   it("reads an https manifest with no snapshot again, through the same fetch the bind uses", async () => {
      const real = MANIFEST_HTTPS_FOR_TESTS.fetch;
      MANIFEST_HTTPS_FOR_TESTS.fetch = async () =>
         Response.json({
            entries: {
               up: { physicalTableName: "up_https", connectionName: "w" },
            },
         });
      try {
         const carried: Record<string, ManifestEntry> = {};
         await new ManifestCommitter({} as never).seedFromBoundManifest(
            carried,
            signedHttps,
            undefined,
            [],
         );
         expect(carried.up?.physicalTableName).toBe("up_https");
      } finally {
         MANIFEST_HTTPS_FOR_TESTS.fetch = real;
      }
   });

   it("reads an ordinary https manifest again, whatever the snapshot holds, as it does any other location", async () => {
      const real = MANIFEST_HTTPS_FOR_TESTS.fetch;
      MANIFEST_HTTPS_FOR_TESTS.fetch = async () =>
         Response.json({
            entries: {
               up: { physicalTableName: "up_now", connectionName: "warehouse" },
            },
         });
      try {
         const carried: Record<string, ManifestEntry> = {};
         await new ManifestCommitter({} as never).seedFromBoundManifest(
            carried,
            signedHttps,
            bound,
            [],
         );
         expect(carried.up?.physicalTableName).toBe("up_now");
      } finally {
         MANIFEST_HTTPS_FOR_TESTS.fetch = real;
      }
   });

   it("seeds nothing when the package has no bound manifest", async () => {
      const carried: Record<string, ManifestEntry> = {};
      await new ManifestCommitter({} as never).seedFromBoundManifest(
         carried,
         packageAt(null),
         bound,
         [],
      );
      expect(carried).toEqual({});
   });
});

describe("a reference built at another address than its own", () => {
   let dir: string;
   beforeEach(async () => {
      dir = await fsp.mkdtemp(path.join(os.tmpdir(), "ref-built-address-"));
   });
   afterEach(async () => {
      await fsp.rm(dir, { recursive: true, force: true }).catch(() => {});
   });

   // `moved`: the pre-edit table of a source whose filter edit moved its
   // address, sent under the new one. `legacy` predates the field; `own`
   // was built at its key.
   const refs = [
      {
         sourceEntityId: "moved",
         physicalTableName: "t_old",
         builtAddress: "before",
      },
      { sourceEntityId: "legacy", physicalTableName: "t_legacy" },
      {
         sourceEntityId: "own",
         physicalTableName: "t_own",
         builtAddress: "own",
      },
   ];

   it("seeds no build and is not carried; one with no builtAddress or its own is", () => {
      const entries = referenceManifestToEntries(refs);
      expect(Object.keys(entries).sort()).toEqual(["legacy", "own"]);
      // Carried onto the run's manifest with the entry.
      expect(entries.own.builtAddress).toBe("own");
      expect([...movedReferences(refs)]).toEqual(["moved"]);
   });

   it("reads a null builtAddress, which the schema allows, as absent: it seeds, and carries no address", () => {
      const nulled = [
         {
            sourceEntityId: "nulled",
            physicalTableName: "t_n",
            builtAddress: null,
         },
      ];
      const entries = referenceManifestToEntries(nulled);
      expect(Object.keys(entries)).toEqual(["nulled"]);
      expect(entries.nulled).not.toHaveProperty("builtAddress");
      expect([...movedReferences(nulled)]).toEqual([]);
   });

   it("is not stood in for by the bound manifest, which never seeds a moved entry either", async () => {
      const file = path.join(dir, "manifest.json");
      await fsp.writeFile(
         file,
         JSON.stringify({
            entries: {
               // A bound entry at the declined reference's address.
               moved: {
                  sourceEntityId: "moved",
                  physicalTableName: "t_bound",
                  connectionName: "warehouse",
               },
               // A bound entry itself filed under another address.
               stale: {
                  sourceEntityId: "stale",
                  physicalTableName: "t_stale",
                  connectionName: "warehouse",
                  builtAddress: "elsewhere",
               },
               // A bound entry built at its own.
               up: {
                  sourceEntityId: "up",
                  physicalTableName: "t_up",
                  connectionName: "warehouse",
                  builtAddress: "up",
               },
            },
         }),
         "utf8",
      );
      // As an orchestrated run seeds; this worker's store holds nothing.
      const committer = new ManifestCommitter({} as never);
      (
         committer as unknown as { mostRecentEntries: () => Promise<object> }
      ).mostRecentEntries = async () => ({});
      const carried = await committer.seedFromReferences(
         refs,
         { getReadableManifestLocation: () => file },
         undefined,
         [],
         { environmentId: "e", packageName: "p", excludeId: "r" },
      );
      expect(Object.keys(carried).sort()).toEqual(["legacy", "own", "up"]);
      expect(carried.up.builtAddress).toBe("up");
   });
});

describe("seedFromBoundManifest's fetch", () => {
   it("is bounded by the manifest fetch deadline, so a blackholed store cannot hold the run", async () => {
      const fetch = spyOn(
         manifestLoader,
         "fetchManifestEntries",
      ).mockImplementation(async () => {
         throw new manifestLoader.ManifestFetchTimeoutError(
            "gs://bucket/m.json",
            manifestLoader.MANIFEST_FETCH_TIMEOUT_MS,
         );
      });
      try {
         const carried: Record<string, ManifestEntry> = {};
         // Best-effort: the timeout is logged and the run goes on unseeded.
         await new ManifestCommitter({} as never).seedFromBoundManifest(
            carried,
            {
               getReadableManifestLocation: () => "gs://bucket/m.json",
            },
            undefined,
            [],
         );
         expect(carried).toEqual({});
         expect(fetch).toHaveBeenCalledWith("gs://bucket/m.json", {
            timeoutMs: manifestLoader.MANIFEST_FETCH_TIMEOUT_MS,
         });
      } finally {
         fetch.mockRestore();
      }
   });
});

describe("an orchestrated run's seed from the bound manifest", () => {
   const ADDRESS = "orders__x0123456789abcdef";

   it("leaves out an extract the run rebuilds, as it does a source it builds, and keeps the upstream it does not build", async () => {
      const mocks = createMocks();
      const extract = {
         sourceEntityId: ADDRESS,
         sourceID: "orders_extract@a.malloy",
         target: "credible.orders",
         connection: "credible",
         table: "orders",
         address: ADDRESS,
         queryName: "orders_extract",
         modelPath: "a.malloy",
         line: 0,
         destination: { name: "lake", schema: "main" },
         originConnection: "pg",
         originDialect: "postgres",
         sql: "SELECT 1",
         columns: [],
         upstreams: [],
         upstreamAddresses: {},
         exactCompare: [],
      };
      const snapshot = {
         tableNameManifest: {
            up: { tableName: "up_t", connectionName: "warehouse" },
         },
         extractEntries: {
            [ADDRESS]: {
               sourceEntityId: ADDRESS,
               physicalTableName: `${ADDRESS}__g1`,
               generation: 1,
            },
         },
         digest: "d",
         credentialed: true as const,
      };
      const derive = (
         mocks.service as unknown as {
            deriveRunInstructions(
               run: unknown,
               target: unknown,
               incremental: undefined,
            ): Promise<{ carried: Record<string, ManifestEntry> }>;
         }
      ).deriveRunInstructions.bind(mocks.service);
      const derived = await derive(
         {
            id: "run-1",
            environmentName: "my-env",
            packageName: "pkg",
            orchestrated: true,
            opts: {
               buildInstructions: [
                  {
                     sourceEntityId: ADDRESS,
                     materializedTableId: "m-2",
                     physicalTableName: `${ADDRESS}__g2`,
                     destination: "lake",
                     generation: 2,
                     extract: {},
                  },
               ],
            },
         },
         {
            environmentId: "env-1",
            environment: { boundManifestSnapshot: () => snapshot },
            pkg: {
               getExtractPlan: () => [extract],
               getReadableManifestLocation: () => "https://h.test/m.json",
            },
            reader: undefined,
         },
         undefined,
      );
      expect(Object.keys(derived.carried)).toEqual(["up"]);
   });
});

describe("builtAddress over a reference that names another table or build", () => {
   let dir: string;
   beforeEach(async () => {
      dir = await fsp.mkdtemp(path.join(os.tmpdir(), "built-address-merge-"));
   });
   afterEach(async () => {
      await fsp.rm(dir, { recursive: true, force: true });
   });

   /** `carried` after seeding from a bound manifest whose `up` was built at `up`. */
   async function seededOverBuilt(
      carried: Record<string, ManifestEntry>,
   ): Promise<Record<string, ManifestEntry>> {
      const file = path.join(dir, "manifest.json");
      await fsp.writeFile(
         file,
         JSON.stringify({
            entries: {
               up: {
                  sourceEntityId: "up",
                  physicalTableName: "up_t",
                  connectionName: "warehouse",
                  builtAt: "2026-11-19T00:00:00.000Z",
                  builtAddress: "up",
               },
            },
         }),
         "utf8",
      );
      await new ManifestCommitter({} as never).seedFromBoundManifest(
         carried,
         { getReadableManifestLocation: () => file },
         undefined,
         [],
      );
      return carried;
   }

   it("is not taken from the bound manifest onto another table, or another build", async () => {
      for (const ref of [
         { physicalTableName: "up_t2", connectionName: "warehouse" },
         { physicalTableName: "up_t", connectionName: "other" },
         {
            physicalTableName: "up_t",
            connectionName: "warehouse",
            builtAt: "2026-11-20T00:00:00.000Z",
         },
      ]) {
         const carried = await seededOverBuilt(
            referenceManifestToEntries([{ sourceEntityId: "up", ...ref }]),
         );
         expect(carried.up?.builtAddress).toBeUndefined();
      }
      // The same table and build: its address stands.
      const same = await seededOverBuilt(
         referenceManifestToEntries([
            {
               sourceEntityId: "up",
               physicalTableName: "up_t",
               connectionName: "warehouse",
            },
         ]),
      );
      expect(same.up?.builtAddress).toBe("up");
   });

   it("is not taken from this worker's newest run onto another table", async () => {
      const committer = new ManifestCommitter({} as never);
      committer.mostRecentEntries = async () => ({
         up: {
            sourceEntityId: "up",
            physicalTableName: "up_t",
            connectionName: "warehouse",
            builtAddress: "up",
         },
      });
      const carried = referenceManifestToEntries([
         {
            sourceEntityId: "up",
            physicalTableName: "up_t2",
            connectionName: "warehouse",
         },
      ]);
      await committer.resolveReferencesFromStore(
         carried,
         "env-1",
         "pkg",
         "this-run",
      );
      expect(carried.up.physicalTableName).toBe("up_t2");
      expect(carried.up.builtAddress).toBeUndefined();
   });
});

describe("a reference's generation", () => {
   const ref = {
      sourceEntityId: "up",
      physicalTableName: "up_t",
      connectionName: "warehouse",
      builtAt: "2026-11-20T00:05:00.000Z",
   };

   it("is carried onto the seeded entry as it came, and changes nothing else", () => {
      const without = referenceManifestToEntries([ref]);
      const withIt = referenceManifestToEntries([{ ...ref, generation: 7 }]);
      expect(withIt.up).toEqual({ ...without.up, generation: 7 });
      expect(without.up.generation).toBeUndefined();
   });

   /** A committer whose newest local manifest holds `local`. */
   const committerWith = (local: Record<string, ManifestEntry>) => {
      const committer = new ManifestCommitter({} as never);
      committer.mostRecentEntries = async () => local;
      return committer;
   };

   it("is never taken from this worker's own entry onto another build of the table", async () => {
      const local: ManifestEntry = {
         ...ref,
         builtAt: "2026-11-19T00:00:00.000Z",
         generation: 3,
      };
      const carried = referenceManifestToEntries([ref]);
      await committerWith({ up: local }).resolveReferencesFromStore(
         carried,
         "env-1",
         "pkg",
         "this-run",
      );
      expect(carried.up.builtAt).toBe(ref.builtAt);
      expect(carried.up.generation).toBeUndefined();
   });

   it("keeps this worker's own for the same build, and the reference's over it", async () => {
      const local: ManifestEntry = { ...ref, generation: 3 };
      const same = referenceManifestToEntries([ref]);
      await committerWith({ up: local }).resolveReferencesFromStore(
         same,
         "env-1",
         "pkg",
         "this-run",
      );
      expect(same.up.generation).toBe(3);
      const named = referenceManifestToEntries([{ ...ref, generation: 4 }]);
      await committerWith({ up: local }).resolveReferencesFromStore(
         named,
         "env-1",
         "pkg",
         "this-run",
      );
      expect(named.up.generation).toBe(4);
   });

   it("names another build when it differs from this worker's own: none of that build's builtAt or ledger is kept beside it", async () => {
      const thin = {
         sourceEntityId: "up",
         physicalTableName: "up_t",
         connectionName: "warehouse",
         generation: 5,
      };
      const local: ManifestEntry = {
         ...thin,
         builtAt: "2026-11-19T00:00:00.000Z",
         generation: 4,
         ledger: { advancedBy: "run-4" } as never,
      };
      const carried = referenceManifestToEntries([thin]);
      await committerWith({ up: local }).resolveReferencesFromStore(
         carried,
         "env-1",
         "pkg",
         "this-run",
      );
      expect(carried.up.generation).toBe(5);
      expect(carried.up.builtAt).toBeUndefined();
      expect(carried.up.ledger).toBeUndefined();
   });
});
