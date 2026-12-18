// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * SD-K-D5 (docs/design/server-domain.md §1.3, SD-I8): `scope` is one package
 * attribute, the scope of the package's `latest` version, held on its node.
 * A publish of a version that declares another scope is refused with 409
 * `PACKAGE_SCOPE_CONFLICT` while the package has a `latest`, and so is
 * putting an archived version of another scope back in service. A version
 * with no `materialization` block declares `package`.
 */

import fs from "fs";
import path from "path";
import { afterEach, describe, expect, it } from "bun:test";
import {
   errorDetailFields,
   PackageScopeConflictError,
   PackageVersionError,
} from "../errors";
import {
   bootDomainServer,
   GOOD_MODEL,
   type DomainServer,
} from "../test_helpers/domain_harness";
import { writePackageFiles } from "../test_helpers/temp_package";

let server: DomainServer | undefined;
afterEach(async () => {
   await server?.close();
   server = undefined;
});

/** A source tree of `name` at `version`, declaring `scope` (none when undefined). */
function scoped(
   s: DomainServer,
   name: string,
   version: string,
   scope: "package" | "version" | undefined,
): string {
   const dir = path.join(s.root, "scoped", `${name}-${version}-${scope}`);
   fs.rmSync(dir, { recursive: true, force: true });
   writePackageFiles(
      dir,
      { "model.malloy": GOOD_MODEL },
      {
         manifest: {
            name,
            version,
            ...(scope ? { materialization: { scope } } : {}),
         },
      },
   );
   return dir;
}

async function refusal(promise: Promise<unknown>): Promise<unknown> {
   try {
      await promise;
   } catch (error) {
      return error;
   }
   throw new Error("expected a refusal");
}

/** Rewrite a published version's declared scope in place, as a store from before 0.27.0 could hold. */
async function rewriteScope(
   s: DomainServer,
   pkg: string,
   version: string,
   scope: "package" | "version",
): Promise<void> {
   const row = await (await s.versionService("org")).getVersion(pkg, version);
   const file = path.join(
      (await s.environment("org")).getEnvironmentPath(),
      pkg,
      row.dirName,
      "publisher.json",
   );
   const manifest = JSON.parse(fs.readFileSync(file, "utf8"));
   manifest.materialization = { scope };
   fs.writeFileSync(file, JSON.stringify(manifest));
}

describe("a publish whose scope differs from the package's latest", () => {
   it("is refused with both scopes, and leaves the package as it was", async () => {
      server = await bootDomainServer([{ name: "org", packages: ["sales"] }]);
      await server.settle();
      const org = await server.environment("org");
      // 1.0.0 declares no materialization block: `package`.
      expect(org.packageNode("sales")?.scope).toBe("package");

      const error = await refusal(
         server.packages.addPackage("org", {
            name: "sales",
            location: scoped(server, "sales", "2.0.0", "version"),
         }),
      );
      expect(error).toBeInstanceOf(PackageScopeConflictError);
      expect(errorDetailFields(error)).toEqual({
         packageScope: "package",
         requestedScope: "version",
      });
      expect((error as Error).message).toContain("latest version 1.0.0");

      const versions = await server.versionService("org");
      expect(await versions.latestOf("sales")).toBe("1.0.0");
      expect(
         (await server.versions.listVersions("org", "sales")).map((v) => v.id),
      ).toEqual(["1.0.0"]);
      expect(org.packageNode("sales")?.scope).toBe("package");
   });

   it("is accepted when it declares the package's scope, with or without the block", async () => {
      server = await bootDomainServer([{ name: "org", packages: ["sales"] }]);
      await server.packages.addPackage("org", {
         name: "sales",
         location: scoped(server, "sales", "1.1.0", "package"),
      });
      await server.packages.addPackage("org", {
         name: "sales",
         location: scoped(server, "sales", "1.2.0", undefined),
      });
      const versions = await server.versionService("org");
      expect(await versions.latestOf("sales")).toBe("1.2.0");
   });

   it("sets the first version's scope as the package's, and holds later ones to it", async () => {
      server = await bootDomainServer([{ name: "org", packages: ["anchor"] }]);
      const org = await server.environment("org");
      await server.packages.addPackage("org", {
         name: "inventory",
         location: scoped(server, "inventory", "1.0.0", "version"),
      });
      await server.settle();
      expect(org.packageNode("inventory")?.scope).toBe("version");

      const error = await refusal(
         server.packages.addPackage("org", {
            name: "inventory",
            location: scoped(server, "inventory", "1.1.0", undefined),
         }),
      );
      expect(errorDetailFields(error)).toEqual({
         packageScope: "version",
         requestedScope: "package",
      });
   });

   it("answers a twin of a published version as the twin, not as a scope change", async () => {
      server = await bootDomainServer([{ name: "org", packages: ["sales"] }]);
      const error = await refusal(
         server.packages.addPackage("org", {
            name: "sales",
            location: scoped(server, "sales", "01.0.0", "version"),
         }),
      );
      expect(error).toBeInstanceOf(PackageVersionError);
      expect((error as PackageVersionError).reason).toBe("VERSION_CONFLICT");
   });

   it("is accepted again for the same version, which is the latest", async () => {
      server = await bootDomainServer([{ name: "org", packages: ["anchor"] }]);
      const location = scoped(server, "inventory", "1.0.0", "version");
      await server.packages.addPackage("org", { name: "inventory", location });
      await server.packages.addPackage("org", { name: "inventory", location });
      const versions = await server.versionService("org");
      expect(await versions.latestOf("inventory")).toBe("1.0.0");
   });
});

describe("unarchiving a version whose scope differs from the package's latest", () => {
   it("is refused, and the version stays archived", async () => {
      server = await bootDomainServer([{ name: "org", packages: ["sales"] }]);
      await server.packages.addPackage("org", {
         name: "sales",
         location: scoped(server, "sales", "1.1.0", undefined),
      });
      await server.versions.setLatest("org", "sales", { version: "1.0.0" });
      await server.versions.updateVersion("org", "sales", "1.1.0", {
         archived: true,
      });
      // A store from before 0.27.0 could hold versions of both scopes.
      await rewriteScope(server, "sales", "1.1.0", "version");

      const error = await refusal(
         server.versions.updateVersion("org", "sales", "1.1.0", {
            archived: false,
         }),
      );
      expect(errorDetailFields(error)).toEqual({
         packageScope: "package",
         requestedScope: "version",
      });
      const row = await (
         await server.versionService("org")
      ).getVersion("sales", "1.1.0");
      expect(row.archived).toBe(true);
   });

   it("is accepted when its scope matches", async () => {
      server = await bootDomainServer([{ name: "org", packages: ["sales"] }]);
      await server.packages.addPackage("org", {
         name: "sales",
         location: scoped(server, "sales", "1.1.0", "package"),
      });
      await server.versions.setLatest("org", "sales", { version: "1.0.0" });
      await server.versions.updateVersion("org", "sales", "1.1.0", {
         archived: true,
      });
      const row = await server.versions.updateVersion("org", "sales", "1.1.0", {
         archived: false,
      });
      expect(row.archived).toBe(false);
   });
});

describe("moving latest to a version of another scope", () => {
   it("is refused, and latest stays where it was", async () => {
      server = await bootDomainServer([{ name: "org", packages: ["sales"] }]);
      await server.packages.addPackage("org", {
         name: "sales",
         location: scoped(server, "sales", "1.1.0", undefined),
      });
      // A store from before 0.27.0 could hold versions of both scopes.
      await rewriteScope(server, "sales", "1.0.0", "version");
      const error = await refusal(
         server.versions.setLatest("org", "sales", { version: "1.0.0" }),
      );
      expect(error).toBeInstanceOf(PackageScopeConflictError);
      expect(errorDetailFields(error)).toEqual({
         packageScope: "package",
         requestedScope: "version",
      });
      const versions = await server.versionService("org");
      expect(await versions.latestOf("sales")).toBe("1.1.0");
      expect(
         (await server.environment("org")).packageNode("sales")?.scope,
      ).toBe("package");
   });
});

describe("under versionPromotion: explicit, before the first promotion", () => {
   const explicit = { PUBLISHER_VERSION_PROMOTION: "explicit" };

   it("refuses a publish whose scope differs from an unarchived version's", async () => {
      server = await bootDomainServer(
         [{ name: "org", packages: ["anchor"] }],
         explicit,
      );
      await server.packages.addPackage("org", {
         name: "inventory",
         location: scoped(server, "inventory", "1.0.0", "package"),
      });
      const versions = await server.versionService("org");
      expect(await versions.latestOf("inventory")).toBeNull();

      const error = await refusal(
         server.packages.addPackage("org", {
            name: "inventory",
            location: scoped(server, "inventory", "2.0.0", "version"),
         }),
      );
      expect(error).toBeInstanceOf(PackageScopeConflictError);
      expect(errorDetailFields(error)).toEqual({
         packageScope: "package",
         requestedScope: "version",
      });
      expect((error as Error).message).toContain("its version 1.0.0");
      expect(
         (await server.versions.listVersions("org", "inventory")).map(
            (v) => v.id,
         ),
      ).toEqual(["1.0.0"]);
   });

   it("refuses one of two racing publishes of different scopes", async () => {
      server = await bootDomainServer(
         [{ name: "org", packages: ["anchor"] }],
         explicit,
      );
      const s = server;
      await s.packages.addPackage("org", {
         name: "inventory",
         location: scoped(s, "inventory", "1.0.0", "package"),
      });
      // A peer whose scope cannot be read holds the package to none, so
      // only the two racing publishes can refuse each other.
      const row = await (
         await s.versionService("org")
      ).getVersion("inventory", "1.0.0");
      fs.rmSync(
         path.join(
            (await s.environment("org")).getEnvironmentPath(),
            "inventory",
            row.dirName,
            "publisher.json",
         ),
      );
      const outcomes = await Promise.allSettled([
         s.packages.addPackage("org", {
            name: "inventory",
            location: scoped(s, "inventory", "2.0.0", "package"),
         }),
         s.packages.addPackage("org", {
            name: "inventory",
            location: scoped(s, "inventory", "3.0.0", "version"),
         }),
      ]);
      const refused = outcomes.filter((o) => o.status === "rejected");
      expect(refused).toHaveLength(1);
      expect((refused[0] as PromiseRejectedResult).reason).toBeInstanceOf(
         PackageScopeConflictError,
      );
      expect(await s.versions.listVersions("org", "inventory")).toHaveLength(2);
   });

   it("refuses one of two racing unarchives of different scopes, and one racing a publish", async () => {
      server = await bootDomainServer(
         [{ name: "org", packages: ["anchor"] }],
         explicit,
      );
      const s = server;
      for (const version of ["1.0.0", "2.0.0", "3.0.0"]) {
         await s.packages.addPackage("org", {
            name: "inventory",
            location: scoped(s, "inventory", version, "package"),
         });
      }
      const versions = await s.versionService("org");
      expect(await versions.latestOf("inventory")).toBeNull();
      // A peer in service whose scope cannot be read holds the package to
      // none, so only the racing requests can refuse each other.
      const peer = await versions.getVersion("inventory", "3.0.0");
      fs.rmSync(
         path.join(
            (await s.environment("org")).getEnvironmentPath(),
            "inventory",
            peer.dirName,
            "publisher.json",
         ),
      );
      for (const version of ["1.0.0", "2.0.0"]) {
         await s.versions.updateVersion("org", "inventory", version, {
            archived: true,
         });
      }
      await rewriteScope(s, "inventory", "2.0.0", "version");
      const unarchived = async () =>
         (await s.versions.listVersions("org", "inventory"))
            .filter((v) => !v.archived)
            .map((v) => v.id)
            .sort();

      const unarchives = await Promise.allSettled(
         ["1.0.0", "2.0.0"].map((version) =>
            s.versions.updateVersion("org", "inventory", version, {
               archived: false,
            }),
         ),
      );
      const refused = unarchives.filter((o) => o.status === "rejected");
      expect(refused).toHaveLength(1);
      expect((refused[0] as PromiseRejectedResult).reason).toBeInstanceOf(
         PackageScopeConflictError,
      );
      expect(await unarchived()).toHaveLength(2);

      // Back to both archived: an unarchive racing a publish of the other
      // scope.
      for (const version of ["1.0.0", "2.0.0"]) {
         await s.versions.updateVersion("org", "inventory", version, {
            archived: true,
         });
      }
      const raced = await Promise.allSettled([
         s.versions.updateVersion("org", "inventory", "2.0.0", {
            archived: false,
         }),
         s.packages.addPackage("org", {
            name: "inventory",
            location: scoped(s, "inventory", "4.0.0", "package"),
         }),
      ]);
      const refusedRace = raced.filter((o) => o.status === "rejected");
      expect(refusedRace).toHaveLength(1);
      expect((refusedRace[0] as PromiseRejectedResult).reason).toBeInstanceOf(
         PackageScopeConflictError,
      );
   });

   it("accepts versions of one scope, and the first promotion sets it", async () => {
      server = await bootDomainServer(
         [{ name: "org", packages: ["anchor"] }],
         explicit,
      );
      for (const version of ["1.0.0", "2.0.0"]) {
         await server.packages.addPackage("org", {
            name: "inventory",
            location: scoped(server, "inventory", version, "version"),
         });
      }
      await server.versions.setLatest("org", "inventory", { version: "2.0.0" });
      expect(
         (await server.environment("org")).packageNode("inventory")?.scope,
      ).toBe("version");
   });

   it("ignores an archived version of another scope", async () => {
      server = await bootDomainServer(
         [{ name: "org", packages: ["anchor"] }],
         explicit,
      );
      for (const version of ["1.0.0", "1.1.0"]) {
         await server.packages.addPackage("org", {
            name: "inventory",
            location: scoped(server, "inventory", version, "package"),
         });
      }
      await server.versions.updateVersion("org", "inventory", "1.0.0", {
         archived: true,
      });
      // A store from before 0.27.0 could hold an archived version of the
      // other scope; out of service, it holds the package to nothing.
      await rewriteScope(server, "inventory", "1.0.0", "version");
      await server.packages.addPackage("org", {
         name: "inventory",
         location: scoped(server, "inventory", "2.0.0", "package"),
      });
      expect(
         (await server.versions.listVersions("org", "inventory")).map(
            (v) => v.id,
         ),
      ).toContain("2.0.0");
   });
});

describe("the package's scope attribute", () => {
   it("follows latest when it moves", async () => {
      server = await bootDomainServer([{ name: "org", packages: ["sales"] }]);
      await server.packages.addPackage("org", {
         name: "sales",
         location: scoped(server, "sales", "1.1.0", undefined),
      });
      const org = await server.environment("org");
      expect(org.packageNode("sales")?.scope).toBe("package");
      // A store from before 0.27.0, rewritten whole: both versions now
      // declare `version`, which the node learns when latest moves.
      await rewriteScope(server, "sales", "1.0.0", "version");
      await rewriteScope(server, "sales", "1.1.0", "version");
      await server.versions.setLatest("org", "sales", { version: "1.0.0" });
      expect(org.packageNode("sales")?.scope).toBe("version");
   });
});
