// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A stand-in `StorageManager` to inject through
 * `new EnvironmentStore(root, { storageManager })`. `initialize` defaults to a
 * no-op and `catalogIsEmbedded` to true; anything the stub omits is absent, so an unexpected call fails loudly.
 */

import type { StorageManager } from "../storage/StorageManager";

/** A derived store with nothing in it, which keeps nothing. */
const EMPTY_DERIVED_STORE = {
   rows: async () => [],
   save: async () => {},
   deleteUnwanted: async () => 0,
   deleteOwned: async () => {},
   deleteUnnamed: async () => {},
   close: async () => {},
};

interface StorageManagerStub {
   initialize?: (reInit?: boolean) => Promise<void>;
   getRepository?: () => Record<string, unknown>;
   getDuckDbConnection?: () => unknown;
   /** Defaults to one that keeps nothing. */
   getDerivedStore?: () => unknown;
   /** Defaults to true: the catalog in publisher.db. */
   catalogIsEmbedded?: () => boolean;
}

export function stubStorageManager(stub: StorageManagerStub): StorageManager {
   return {
      initialize: async () => {},
      catalogIsEmbedded: () => true,
      getDerivedStore: () => EMPTY_DERIVED_STORE,
      usesRemoteCatalog: () => false,
      ...stub,
   } as unknown as StorageManager;
}

/**
 * A repository with nothing stored: lists are empty, lookups miss, and
 * creates echo what they were given. `overrides` replaces any method.
 */
export function emptyRepository(
   overrides: Record<string, unknown> = {},
): Record<string, unknown> {
   return {
      listEnvironments: async () => [],
      getEnvironmentByName: async () => null,
      createEnvironment: async (data: Record<string, unknown>) => ({
         id: "env-id",
         name: data.name,
         path: data.path,
      }),
      listPackages: async () => [],
      listPackageEntries: async () => [],
      recordVersionCompile: async () => {},
      recordPackageCompile: async () => {},
      recordFailedFirstPublish: async () => {},
      deleteFailedFirstPublish: async () => {},
      ensurePackage: async () => {},
      applyEnvironmentChange: async () => {},
      getPackageByName: async () => null,
      createPackage: async (data: Record<string, unknown>) => ({
         id: "pkg-id",
         name: data.name,
      }),
      listConnections: async () => [],
      listStorageDestinations: async () => [],
      // The version registry: no package here has published versions.
      listVersions: async () => [],
      listVersionsByEnvironment: async () => [],
      hasVersions: async () => false,
      getVersion: async () => null,
      listInputObservations: async () => [],
      putInputObservations: async () => {},
      ...overrides,
   };
}
