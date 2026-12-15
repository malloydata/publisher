// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Environment.unversionedManifestLocations, on a real environment: the host
 * manifest each unversioned slot binds, loaded or not, which the
 * superseded-generation reclaim keeps every table of
 * (Reclaimer.reclaimSupersededGenerations). A loaded slot answers from its
 * copy, an unloaded one from its publisher.json on disk, and a
 * publisher.json that cannot be read rejects, so the reclaim keeps
 * everything rather than reading "no manifest".
 */

import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import { logger } from "../logger";
import fs from "fs/promises";
import os from "os";
import path from "path";
import type { Materialization } from "../storage/DatabaseInterface";
import { writePackageFiles } from "../test_helpers/temp_package";
import { Environment } from "./environment";
import { Reclaimer } from "./materialization/run/reclaimer";
import type { ManifestEntry } from "./materialization/domain/types";

const MODEL = 'source: s is duckdb.sql("SELECT 1 AS one")\n';

let rootDir: string;
let envPath: string;
let env: Environment;

beforeEach(async () => {
   rootDir = await fs.mkdtemp(path.join(os.tmpdir(), "unversioned-manifests-"));
   envPath = path.join(rootDir, "env");
   await fs.mkdir(envPath, { recursive: true });
   env = await Environment.create("env", envPath, []);
});

afterEach(async () => {
   await env.closeAllConnections().catch(() => undefined);
   await fs.rm(rootDir, { recursive: true, force: true }).catch(() => {});
});

/** A loaded slot whose copy binds `location`. */
async function loadedSlot(name: string, location: string): Promise<void> {
   await env.installPackage(name, async (stagingPath) =>
      writePackageFiles(
         stagingPath,
         { "m.malloy": MODEL },
         { manifest: { name } },
      ),
   );
   const loaded = env
      .getLoadedPackages()
      .find((p) => p.getPackageName() === name)!;
   loaded.updateStoredMetadata({ manifestLocation: location });
}

/** A slot registered from the config, not loaded, its publisher.json on disk. */
function unloadedSlot(name: string, manifest: Record<string, unknown>): void {
   writePackageFiles(
      path.join(envPath, name),
      { "m.malloy": MODEL },
      {
         manifest: { name, ...manifest },
      },
   );
   env.registerConfiguredPackage(name);
}

describe("Environment.unversionedManifestLocations", () => {
   it("names a loaded slot's manifest from its copy, and an unloaded slot's from its publisher.json", async () => {
      await loadedSlot("live", "s3://m/live.json");
      // On disk the loaded slot names another: its copy is what binds.
      await fs.writeFile(
         path.join(envPath, "live", "publisher.json"),
         JSON.stringify({
            name: "live",
            manifestLocation: "s3://m/stale.json",
         }),
      );
      unloadedSlot("idle", { manifestLocation: "s3://m/idle.json" });
      unloadedSlot("plain", {});
      expect(env.getLoadedPackages().map((p) => p.getPackageName())).toEqual([
         "live",
      ]);
      const located = await env.unversionedManifestLocations();
      expect(
         located.sort((a, b) => a.packageName.localeCompare(b.packageName)),
      ).toEqual([
         { packageName: "idle", location: "s3://m/idle.json" },
         { packageName: "live", location: "s3://m/live.json" },
      ]);
   });

   it("rejects on a publisher.json it cannot read, and the reclaim then keeps everything", async () => {
      unloadedSlot("broken", { manifestLocation: "s3://m/broken.json" });
      // A read error any runner sees, root included (mode bits are not):
      // publisher.json is a directory, so reading it fails EISDIR.
      const manifestFile = path.join(envPath, "broken", "publisher.json");
      await fs.rm(manifestFile);
      await fs.mkdir(manifestFile);
      await expect(env.unversionedManifestLocations()).rejects.toThrow();

      // The reclaim over this environment: generation 1 is superseded, but
      // nothing is dropped, and the pass does not throw.
      const A = "orders__x0123456789abcdef";
      const gen = (g: number): ManifestEntry =>
         ({
            sourceEntityId: A,
            physicalTableName: `${A}__g${g}`,
            connectionName: "credible",
            destination: "lake",
            generation: g,
            extract: {
               target: "m.orders",
               address: A,
               generation: g,
               snapshot: g,
            },
         }) as ManifestEntry;
      const runs = [1, 2, 3].map(
         (g) =>
            ({
               id: String(g),
               environmentId: "env-1",
               packageName: "pa",
               version: null,
               status: "MANIFEST_FILE_READY",
               manifest: { entries: { [A]: gen(g) } },
               metadata: { mode: "auto" },
               createdAt: new Date(g * 3_600_000),
               completedAt: new Date(g * 3_600_000),
            }) as unknown as Materialization,
      );
      const drops: unknown[] = [];
      const reclaimer = new Reclaimer({
         repository: () =>
            ({
               getEnvironmentByName: async () => ({ id: "env-1" }),
               listMaterializations: async () => runs,
               listVersionsByEnvironment: async () => [],
               getVersion: async () => null,
            }) as never,
         host: { getEnvironment: async () => env } as never,
         lifecycle: {} as never,
         dropManifestEntries: async (...args) => {
            drops.push(args);
            return [];
         },
         supersededGraceMs: 0,
      });
      const warn = spyOn(logger, "warn");
      try {
         await reclaimer.reclaimSupersededGenerations(
            "env",
            "pa",
            "3",
            {},
            true,
         );
         expect(drops).toEqual([]);
         expect((warn.mock.calls as unknown[][]).map(([m]) => m)).toContain(
            "Not reclaiming superseded extract generations: a registered manifest could not be read, so it may name them",
         );
      } finally {
         warn.mockRestore();
      }
   });
});
