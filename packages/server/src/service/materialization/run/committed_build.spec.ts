// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Reclaimer.committedBuildOf: whether a committed manifest names a build a
// cut-short swap left at its name (cut_swap.ts). A committed run of this
// store, or a manifest a host registered, its stored entries included; and,
// when the query names the attempt, only that attempt's commit in this store counts (a host's manifest names
// no attempt).

import { describe, expect, it } from "bun:test";
import type { Materialization } from "../../../storage/DatabaseInterface";
import { Reclaimer } from "./reclaimer";

const ADDRESS = "7e489f685eb7638f1e68b1dedb919b61";
const BUILD = { physicalTableName: "orders", address: ADDRESS, generation: 2 };

const reclaimer = new Reclaimer({
   repository: () => ({}) as never,
   host: {} as never,
   lifecycle: {} as never,
   dropManifestEntries: async () => [],
});

/** An environment whose one registered manifest holds `tableNameManifest`. */
function registering(tableNameManifest: Record<string, unknown>) {
   return {
      registeredManifests: async () => [
         {
            packageName: "pkg",
            versionId: "1.0.0",
            manifestLocation: "gs://host/m.json",
            archived: false,
            loaded: false,
         },
      ],
      readRegisteredManifest: async () => ({
         tableNameManifest,
         extractEntries: {},
      }),
   } as never;
}

const committedRun = (id: string): Materialization =>
   ({
      id,
      status: "MANIFEST_FILE_READY",
      manifest: {
         entries: {
            [ADDRESS]: {
               sourceEntityId: ADDRESS,
               physicalTableName: "orders",
               generation: 2,
            },
         },
      },
   }) as unknown as Materialization;

describe("whether a committed manifest names a build", () => {
   it("finds a stored table a host's registered manifest names", async () => {
      const committed = reclaimer.committedBuildOf(
         registering({ [ADDRESS]: { tableName: "orders", generation: 2 } }),
         [],
      );
      expect(await committed(BUILD)).toBe(true);
      expect(await committed({ ...BUILD, generation: 3 })).toBe(false);
   });

   it("reads a registered entry's build at its builtAddress", async () => {
      const committed = reclaimer.committedBuildOf(
         registering({
            other: {
               tableName: "orders",
               generation: 2,
               builtAddress: ADDRESS,
            },
         }),
         [],
      );
      expect(await committed(BUILD)).toBe(true);
   });

   it("counts only the named attempt's own commit in this store", async () => {
      const committed = reclaimer.committedBuildOf(registering({}), [
         committedRun("run-a"),
      ]);
      expect(await committed({ ...BUILD, run: "run-a" })).toBe(true);
      expect(await committed({ ...BUILD, run: "run-b" })).toBe(false);
      expect(await committed(BUILD)).toBe(true);
   });

   it("takes a host's registered manifest naming the build as committing it, whichever attempt", async () => {
      const committed = reclaimer.committedBuildOf(
         registering({ [ADDRESS]: { tableName: "orders", generation: 2 } }),
         [],
      );
      expect(await committed({ ...BUILD, run: "run-a" })).toBe(true);
   });
});
