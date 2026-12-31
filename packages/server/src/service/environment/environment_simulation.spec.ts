// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What an environment does differently under simulated materialization
 * (`materialize.simulate`): it binds no host manifest (and never fetches one)
 * and rebinds no run-store table, refuses a manifest PATCH and the delete of
 * a package with versions, skips a `publisher` destination entry on every
 * lookup by name, and lets the core mark a package `simulated`. Each case
 * also runs with the setting off, so the difference is the setting's.
 */

import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import fs from "fs/promises";
import os from "os";
import path from "path";
import * as sinon from "sinon";
import { DestinationNotFoundError, SimulationActiveError } from "../../errors";
import { installSettings } from "../../test_helpers/settings_env";
import { testFileURL } from "../../test_helpers/test_file_url";
import { writePackageFiles } from "../../test_helpers/temp_package";
import { Environment } from "./environment";
import { parsePackageName } from "../core/identity";
import type { Package } from "../package/package";

const SIMULATE = { PUBLISHER_MATERIALIZE_SIMULATE: "true" };

const MODEL = `##! experimental.persistence
source: base is duckdb.sql("select 1 as id")
#(materialize) name="events_t"
source: events is duckdb.sql("select 1 as id") -> { select: id }
`;

/** An environment with one unversioned package, under the variables `env`. */
function useEnvironment(
   env: Record<string, string>,
   manifest?: Record<string, unknown>,
) {
   const context = {} as { root: string; env: Environment; pkg: Package };
   let restore: (() => void) | undefined;
   beforeEach(async () => {
      restore = installSettings({ env }).restore;
      context.root = await fs.mkdtemp(
         path.join(os.tmpdir(), "publisher-simulation-"),
      );
      const envPath = path.join(context.root, "env");
      await fs.mkdir(envPath, { recursive: true });
      context.env = await Environment.create("testEnv", envPath, []);
      await context.env.installPackage("pkg", async (stagingPath) =>
         writePackageFiles(
            stagingPath,
            { "model.malloy": MODEL },
            manifest ? { manifest } : {},
         ),
      );
      context.pkg = await context.env.getPackage(parsePackageName("pkg"));
   });
   afterEach(async () => {
      restore?.();
      restore = undefined;
      await fs
         .rm(context.root, { recursive: true, force: true })
         .catch(() => {});
   });
   return context;
}

/** The environment's private members these cases reach. */
type Internals = {
   fetchManifestEntriesWithTimeout(location: string): Promise<unknown>;
   statusEntry(
      packageName: string,
      loaded: Package | undefined,
   ): { materializationDigest?: { mode: string } };
   versionService: unknown;
};
const internals = (env: Environment) => env as unknown as Internals;

/** A package whose publisher.json names a manifest nothing serves. */
const WITH_MANIFEST = {
   name: "pkg",
   manifestLocation: testFileURL("nonexistent", "simulation", "manifest.json"),
};

describe("a package with a manifestLocation, simulation on", () => {
   const ctx = useEnvironment(SIMULATE, WITH_MANIFEST);

   it("loads serving live with a warning, its manifest never fetched", async () => {
      const fetch = sinon.spy(
         internals(ctx.env),
         "fetchManifestEntriesWithTimeout",
      );
      const reloaded = await ctx.env.getPackage(parsePackageName("pkg"), true);
      expect(fetch.called).toBe(false);
      expect(reloaded.getOperationalFields().manifestBindingStatus).toBe(
         "unbound",
      );
      expect(reloaded.materialization().isHostOwned()).toBe(false);
      const warnings = reloaded.getPackageMetadata().warnings ?? [];
      expect(
         warnings.filter((w) => w.code === "simulation-manifest-bound"),
      ).toEqual([
         expect.objectContaining({
            severity: "warn",
            message: expect.stringContaining("serves live"),
         }),
      ]);
      // The location can carry a signed URL's secrets: never quoted.
      expect(JSON.stringify(warnings)).not.toContain("nonexistent");
   });
});

describe("a package with a manifestLocation, simulation off", () => {
   const ctx = useEnvironment({}, WITH_MANIFEST);

   it("fetches it, and reports a bind that fails", async () => {
      expect(ctx.pkg.getOperationalFields().manifestBindingStatus).toBe(
         "bind_failed",
      );
      const warnings = ctx.pkg.getPackageMetadata().warnings ?? [];
      expect(warnings.some((w) => w.code === "simulation-manifest-bound")).toBe(
         false,
      );
   });
});

describe("package writes, simulation on", () => {
   const ctx = useEnvironment(SIMULATE);

   it("refuses a PATCH that binds a manifest, and applies nothing", async () => {
      await expect(
         ctx.env.updatePackage("pkg", {
            name: "pkg",
            description: "changed",
            manifestLocation: "gs://bucket/manifest.json",
         }),
      ).rejects.toBeInstanceOf(SimulationActiveError);
      const after = await ctx.env.getPackage(parsePackageName("pkg"));
      expect(after.getPackageMetadata().description).not.toBe("changed");
   });

   it("still applies a PATCH that binds nothing", async () => {
      await ctx.env.updatePackage("pkg", {
         name: "pkg",
         description: "changed",
      });
      const after = await ctx.env.getPackage(parsePackageName("pkg"));
      expect(after.getPackageMetadata().description).toBe("changed");
   });

   it("refuses the delete of a package that has versions, and keeps it", async () => {
      internals(ctx.env).versionService = {
         isVersioned: async () => true,
         hasVersionRecords: async () => true,
         cache: { loadedVersionsOf: () => [] },
      };
      await expect(ctx.env.deletePackage("pkg")).rejects.toBeInstanceOf(
         SimulationActiveError,
      );
      expect(ctx.env.getPackageStatus("pkg")).toBeDefined();
   });

   it("deletes a package with no versions, which owes the reclaimer nothing", async () => {
      await ctx.env.deletePackage("pkg");
      expect(ctx.env.getPackageStatus("pkg")).toBeUndefined();
   });
});

const LAKE = {
   name: "lake",
   type: "publisher",
   publisherConnection: {
      connectionUri: "https://host.invalid/api/v0/projects/p/connections/lake",
   },
} as const;

describe("a publisher destination entry, simulation on", () => {
   const ctx = useEnvironment({
      ...SIMULATE,
      PUBLISHER_ALLOW_PROXY_CONNECTIONS: "true",
   });

   it("is accepted, and skipped by every lookup by name", () => {
      ctx.env.setStorageDestinations([{ ...LAKE }]);
      expect(ctx.env.listStorageDestinations().map((d) => d.name)).toEqual([
         "lake",
      ]);
      expect(ctx.env.hasStorageDestination("lake")).toBe(false);
      expect(() => ctx.env.getStorageDestination("lake")).toThrow(
         DestinationNotFoundError,
      );
   });

   it("is never a connection a serve shape or attach can query through", async () => {
      ctx.env.setStorageDestinations([{ ...LAKE }]);
      await expect(
         ctx.env
            .getStorageDestinationMalloyConfig()
            .connections.lookupConnection("lake"),
      ).rejects.toThrow();
   });
});

describe("a publisher destination entry, simulation off", () => {
   const ctx = useEnvironment({ PUBLISHER_ALLOW_PROXY_CONNECTIONS: "true" });

   it("is rejected, as it always was", () => {
      ctx.env.setStorageDestinations([{ ...LAKE }]);
      expect(ctx.env.listStorageDestinations()).toEqual([]);
   });
});

describe("the mode a package's materialization reports", () => {
   const ctx = useEnvironment(SIMULATE);

   it("is local until the simulation marks it, then simulated on the summary, the digest and /status", () => {
      const mz = ctx.pkg.materialization();
      expect(mz.materializationSummary()?.mode).toBe("local");
      mz.markSimulated();
      const summary = mz.materializationSummary();
      expect(summary?.mode).toBe("simulated");
      expect(summary?.items.length).toBeGreaterThan(0);
      for (const item of summary?.items ?? []) {
         expect(item.mode).toBe("simulated");
      }
      expect(mz.materializationDigest()?.mode).toBe("simulated");
      expect(
         internals(ctx.env).statusEntry("pkg", ctx.pkg).materializationDigest
            ?.mode,
      ).toBe("simulated");
   });

   it("stays published for a package a host owns", () => {
      const mz = ctx.pkg.materialization();
      mz.markSimulated();
      mz.markHostOwned();
      expect(mz.materializationMode()).toBe("published");
   });
});
