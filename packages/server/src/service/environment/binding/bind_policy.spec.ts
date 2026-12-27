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
import { BIND_POLICY, type BindSite } from "./bind_policy";
import { BindingCoordinator } from "./binding_coordinator";

const ENVIRONMENT = fs.readFileSync(
   path.resolve(__dirname, "../environment.ts"),
   "utf8",
);

function copy(options: { manifestLocation?: string } = {}): BindableCopy {
   return {
      getManifestLocation: () => options.manifestLocation,
   } as unknown as BindableCopy;
}

function coordinator(hostOwned: boolean): BindingCoordinator {
   return new BindingCoordinator({
      ownerExcludesRunStore: () => hostOwned,
      simulationActive: () => false,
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
         /bindingCoordinator\.skip\(\s*[\w.]+,\s*"(\w+)"/g,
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
      for (const site of ["loadRunManifest", "rebindPackageFromStore"] as const)
         expect(BIND_POLICY[site]).toEqual({
            simulationSkip: true,
            hostManifestSkip: true,
            ownerCheck: true,
         });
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
      const manifest = copy({ manifestLocation: "m" });
      // rebindPackageFromStore checks all three.
      expect(owned.skip(manifest, "rebindPackageFromStore")).toBe(
         "host_manifest",
      );
      expect(owned.skip(copy(), "rebindPackageFromStore")).toBe("host_owned");
      expect(
         coordinator(false).skip(copy(), "rebindPackageFromStore"),
      ).toBeUndefined();
   });

   it("applies no guard a row leaves off", () => {
      const c = coordinator(true);
      const site: BindSite = "simulateAndBind";
      expect(BIND_POLICY[site].ownerCheck).toBe(false);
      expect(c.skip(copy(), site)).toBeUndefined();
   });
});
