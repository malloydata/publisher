// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Each bind site's guard set is its row of BIND_POLICY, and the coordinator
 * applies exactly that row: a site named in the table is a method of the
 * environment that asks the coordinator under its own name, and every
 * coordinator call in the environment names a site the table has.
 */
import { describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import type { BindableCopy } from "./bindable";
import { BIND_POLICY, type BindPolicy, type BindSite } from "./bind_policy";
import { BindingCoordinator } from "./binding_coordinator";
import { BindingSources } from "./binding_sources";

const ENVIRONMENT = fs.readFileSync(
   path.resolve(__dirname, "../environment.ts"),
   "utf8",
);

function copy(options: {
   versionId?: string;
   manifestLocation?: string;
}): BindableCopy {
   return {
      getVersionId: () => options.versionId,
      getManifestLocation: () => options.manifestLocation,
   } as unknown as BindableCopy;
}

function coordinator(hostOwned: boolean): BindingCoordinator {
   return new BindingCoordinator({
      ownerExcludesRunStore: () => hostOwned,
      replan: async () => undefined,
      recompiled: async () => undefined,
      simulationActive: () => false,
      logError: () => undefined,
      strictSourceKinds: true,
   });
}

describe("BIND_POLICY", () => {
   it("has a row for each site the environment binds from, and only those", () => {
      for (const site of Object.keys(BIND_POLICY)) {
         expect(ENVIRONMENT).toMatch(
            new RegExp(`(private|public) async ${site}\\(`),
         );
      }
      const named = new Set<string>();
      for (const m of ENVIRONMENT.matchAll(
         /bindingCoordinator\.(?:skip|prepare|apply)\(\s*[\w.]+,\s*"(\w+)"/g,
      )) {
         named.add(m[1]);
      }
      for (const m of ENVIRONMENT.matchAll(/const site = "(\w+)"/g)) {
         named.add(m[1]);
      }
      for (const site of named) {
         expect(Object.keys(BIND_POLICY)).toContain(site);
      }
   });

   it("guards every bind of this server's own tables alike", () => {
      // The exception, and why: bindLocalStoreOrLive's restore of a
      // refused manifest on a package with no versions reads the store
      // with that manifest still named.
      const exceptions: Partial<Record<BindSite, Partial<BindPolicy>>> = {
         bindLocalStoreOrLive: { hostManifestSkip: "versioned" },
      };
      for (const [site, row] of Object.entries(BIND_POLICY) as [
         BindSite,
         BindPolicy,
      ][]) {
         if (row.source !== "run" && row.source !== "run_store") continue;
         expect({
            site,
            simulationSkip: row.simulationSkip,
            hostManifestSkip: row.hostManifestSkip,
            ownerCheck: row.ownerCheck,
         }).toEqual({
            site,
            simulationSkip: true,
            hostManifestSkip: true,
            ownerCheck: true,
            ...exceptions[site],
         });
      }
   });

   it("is a leaf: its modules import nothing outside service/binding", () => {
      for (const file of fs.readdirSync(__dirname)) {
         if (!file.endsWith(".ts") || file.endsWith(".spec.ts")) continue;
         const text = fs.readFileSync(path.join(__dirname, file), "utf8");
         for (const m of text.matchAll(/from\s+"([^"]+)"/g)) {
            expect({ file, from: m[1] }).toEqual({
               file,
               from: expect.stringMatching(/^\.\/[\w]+$/),
            });
         }
      }
   });

   it("skips in the order simulation, host manifest, owner", () => {
      const owned = coordinator(true);
      const manifest = copy({ versionId: "1.0.0", manifestLocation: "m" });
      // rebindServeBindingsFromLocalStore checks all three.
      expect(owned.skip(manifest, "rebindServeBindingsFromLocalStore")).toBe(
         "host_manifest",
      );
      expect(
         owned.skip(
            copy({ versionId: "1.0.0" }),
            "rebindServeBindingsFromLocalStore",
         ),
      ).toBe("host_owned");
      expect(
         coordinator(false).skip(
            copy({ versionId: "1.0.0" }),
            "rebindServeBindingsFromLocalStore",
         ),
      ).toBeUndefined();
   });

   it("skips a host manifest only for a published version where the row says so", () => {
      const c = coordinator(false);
      expect(
         c.skip(copy({ manifestLocation: "m" }), "bindLocalStoreOrLive"),
      ).toBeUndefined();
      expect(
         c.skip(
            copy({ versionId: "1.0.0", manifestLocation: "m" }),
            "bindLocalStoreOrLive",
         ),
      ).toBe("host_manifest");
   });

   it("applies no guard a row leaves off", () => {
      const c = coordinator(true);
      const site: BindSite = "simulateAndBind";
      expect(BIND_POLICY[site].ownerCheck).toBe(false);
      expect(c.skip(copy({ versionId: "1.0.0" }), site)).toBeUndefined();
   });

   it("applies nothing a row's guard skips, however the site reached it", async () => {
      // A copy with no materialization: applying anything would throw.
      const result = await coordinator(false).apply(
         copy({ manifestLocation: "m" }),
         "loadRunManifest",
         BindingSources.run({}, {}),
      );
      expect(result).toEqual({
         skipped: "host_manifest",
         databaseApplied: false,
         recompiled: false,
      });
   });

   it("refuses a source of another kind than the row's, under test", async () => {
      await expect(
         coordinator(false).apply(
            copy({}),
            "loadRunManifest",
            BindingSources.store({}, {}),
         ),
      ).rejects.toThrow(/applies run entries, not run_store/);
   });
});
