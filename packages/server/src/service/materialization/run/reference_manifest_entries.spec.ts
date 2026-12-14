// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import * as fs from "fs/promises";
import * as os from "os";
import * as path from "path";
import type { ManifestEntry } from "../domain/types";
import {
   ManifestCommitter,
   referenceManifestToEntries,
} from "./manifest_committer";
import * as manifestLoader from "./manifest_loader";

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

describe("a bound manifest's repeated merge key on an entry a run carries", () => {
   let dir: string;
   beforeEach(async () => {
      dir = await fs.mkdtemp(path.join(os.tmpdir(), "bound-carry-"));
   });
   afterEach(async () => {
      await fs.rm(dir, { recursive: true, force: true }).catch(() => {});
   });

   /** `carried` after seeding from a bound manifest holding `up`. */
   async function seeded(
      carried: Record<string, ManifestEntry>,
      building: string[] = [],
   ): Promise<Record<string, ManifestEntry>> {
      const file = path.join(dir, "manifest.json");
      await fs.writeFile(
         file,
         JSON.stringify({
            entries: {
               up: {
                  sourceEntityId: "up",
                  physicalTableName: "up_t",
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
         }),
         "utf8",
      );
      await new ManifestCommitter({} as never).seedFromBoundManifest(
         carried,
         { getPackageMetadata: () => ({ manifestLocation: file }) },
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
               getPackageMetadata: () => ({
                  manifestLocation: "gs://bucket/m.json",
               }),
            },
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
