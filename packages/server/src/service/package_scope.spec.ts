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

describe("the package's scope attribute", () => {
   it("follows latest when it moves", async () => {
      server = await bootDomainServer([{ name: "org", packages: ["sales"] }]);
      await server.packages.addPackage("org", {
         name: "sales",
         location: scoped(server, "sales", "1.1.0", undefined),
      });
      // A store from before 0.27.0 could hold versions of both scopes.
      await rewriteScope(server, "sales", "1.0.0", "version");
      await server.restart();
      const restarted = await server.environment("org");
      await server.versions.setLatest("org", "sales", { version: "1.0.0" });
      expect(restarted.packageNode("sales")?.scope).toBe("version");
      await server.versions.setLatest("org", "sales", { version: "1.1.0" });
      expect(restarted.packageNode("sales")?.scope).toBe("package");
   });
});
