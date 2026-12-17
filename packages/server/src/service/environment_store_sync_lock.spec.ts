// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Writing one package's row (`addPackageToDatabase`, after a POST with no
 * location or an unversioned PATCH) is one call: a row for the package if it
 * has none (`ensurePackage`, which never writes over a row, so a package a
 * first versioned publish took over keeps the registry's), keyed by the
 * loaded environment's id and run under the package's lock. The real method
 * runs over a fake environment whose package lock is a real one.
 */
import { describe, expect, it } from "bun:test";
import { EnvironmentStore } from "./environment_store";

/** The store's own lookup of an environment's row id, for a fake store. */
const realCatalogIdOf = (
   EnvironmentStore.prototype as unknown as { catalogIdOf: unknown }
).catalogIdOf;

/** One lock per package name, as Environment.withPackageLock serializes; records who holds it. */
function packageLocks(held: Set<string>) {
   const tails = new Map<string, Promise<unknown>>();
   return <T>(name: string, fn: () => Promise<T>): Promise<T> => {
      const locked = async () => {
         held.add(name);
         try {
            return await fn();
         } finally {
            held.delete(name);
         }
      };
      const run = (tails.get(name) ?? Promise.resolve()).then(locked, locked);
      tails.set(
         name,
         run.catch(() => undefined),
      );
      return run;
   };
}

describe("addPackageToDatabase", () => {
   it("writes the package's row if it has none, under its lock, and reads no other row", async () => {
      const held = new Set<string>();
      const environment = {
         catalogId: () => "env-1",
         loadListedPackage: async () => ({ name: "sales" }),
         withPackageLock: packageLocks(held),
      };
      const calls: unknown[][] = [];
      const repository = new Proxy(
         {},
         {
            get:
               (_t, method: string) =>
               async (...args: unknown[]) => {
                  calls.push([method, ...args, held.has("sales")]);
               },
         },
      );
      const store = {
         catalogIdOf: realCatalogIdOf,
         getEnvironment: async () => environment,
         storageManager: { getRepository: () => repository },
      };
      await EnvironmentStore.prototype.addPackageToDatabase.call(
         store as unknown as EnvironmentStore,
         "env",
         "sales",
      );
      // One call, keyed by the loaded environment, made holding the lock.
      expect(calls).toEqual([["ensurePackage", "env-1", "sales", true]]);
   });

   it("logs a package row that does not save rather than failing the package change that applied", async () => {
      const store = {
         catalogIdOf: realCatalogIdOf,
         getEnvironment: async () => ({
            catalogId: () => "env-1",
            loadListedPackage: async () => ({ name: "sales" }),
            withPackageLock: packageLocks(new Set()),
         }),
         storageManager: {
            getRepository: () => ({
               ensurePackage: async () => {
                  throw new Error("disk full");
               },
            }),
         },
      };
      await expect(
         EnvironmentStore.prototype.addPackageToDatabase.call(
            store as unknown as EnvironmentStore,
            "env",
            "sales",
         ),
      ).resolves.toBeUndefined();
   });

   it("writes nothing for a package the environment does not list", async () => {
      const calls: unknown[] = [];
      const store = {
         catalogIdOf: realCatalogIdOf,
         getEnvironment: async () => ({
            catalogId: () => "env-1",
            loadListedPackage: async () => undefined,
            withPackageLock: packageLocks(new Set()),
         }),
         storageManager: {
            getRepository: () =>
               new Proxy(
                  {},
                  { get: (_t, method) => async () => calls.push(method) },
               ),
         },
      };
      await EnvironmentStore.prototype.addPackageToDatabase.call(
         store as unknown as EnvironmentStore,
         "env",
         "missing",
      );
      expect(calls).toEqual([]);
   });
});
