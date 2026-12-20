// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * SD-A6 (docs/design/server-domain.md §1.2): a package is identified by its
 * folded name, and display keeps the case. A package's folder is named after
 * it, and on macOS and Windows `Sales` and `sales` are one folder, so:
 *
 *  - a publish of a name that differs only in case from a package the
 *    environment holds, or from a folder in it, is refused with 409
 *    `PACKAGE_NAME_CASE_CONFLICT`, on every OS;
 *  - a request naming a package in another case answers 404, naming the
 *    registered spelling;
 *  - a config or a store holding such a pair fails the boot, changing nothing.
 */

import fs from "fs";
import path from "path";
import { afterEach, describe, expect, it, spyOn } from "bun:test";
import {
   BadRequestError,
   internalErrorToHttpError,
   PackageNotFoundError,
   PackageVersionError,
} from "../../errors";
import {
   bootDomainServer,
   type DomainServer,
} from "../../test_helpers/domain_harness";
import type { ResourceRepository } from "../../storage/DatabaseInterface";
import type { EnvironmentStore } from "../server_root/environment_store";
import { CompileController } from "../../controller/compile.controller";
import { registerCompileTool } from "../../mcp/tools/compile_tool";
import { QuerySlots } from "../query/query_concurrency";
import { packageKeyOf } from "./registry_keys";

let server: DomainServer | undefined;
afterEach(async () => {
   await server?.close();
   server = undefined;
});

async function refusal(promise: Promise<unknown>): Promise<unknown> {
   try {
      await promise;
   } catch (error) {
      return error;
   }
   throw new Error("expected a refusal");
}

function repositoryOf(store: EnvironmentStore): ResourceRepository {
   return (
      store as unknown as {
         storageManager: { getRepository(): ResourceRepository };
      }
   ).storageManager.getRepository();
}

describe("a publish whose name differs only in case", () => {
   it("is refused beside a versioned package, and leaves it serving", async () => {
      server = await bootDomainServer([{ name: "org", packages: ["sales"] }]);
      await server.settle();
      const error = await refusal(
         server.packages.addPackage("org", {
            name: "Sales",
            location: server.source("Sales", "2.0.0"),
         }),
      );
      expect(error).toBeInstanceOf(PackageVersionError);
      expect((error as PackageVersionError).reason).toBe(
         "PACKAGE_NAME_CASE_CONFLICT",
      );
      expect((error as PackageVersionError).status).toBe(409);
      expect((error as Error).message).toContain("sales");

      const versions = await server.versionService("org");
      expect(await versions.isVersioned("Sales")).toBe(false);
      expect(
         (await server.versions.listVersions("org", "sales")).map((v) => v.id),
      ).toEqual(["1.0.0"]);
   });

   it("is refused beside an unregistered folder of another spelling", async () => {
      server = await bootDomainServer([{ name: "org", packages: ["anchor"] }]);
      const org = await server.environment("org");
      fs.mkdirSync(path.join(org.getEnvironmentPath(), "Orders"));
      const error = await refusal(
         server.packages.addPackage("org", {
            name: "orders",
            location: server.source("orders", "1.0.0"),
         }),
      );
      expect((error as PackageVersionError).reason).toBe(
         "PACKAGE_NAME_CASE_CONFLICT",
      );
      expect((error as Error).message).toContain("Orders");
   });

   it("is refused under the package lock, where two first publishes meet", async () => {
      server = await bootDomainServer([{ name: "org", packages: ["anchor"] }]);
      const org = await server.environment("org");
      await server.packages.addPackage("org", {
         name: "sales",
         location: server.source("sales", "1.0.0"),
      });
      // Past the request's early check, as a publish that passed it before
      // the other committed would be.
      const versions = await server.versionService("org");
      const error = await refusal(
         versions.publish(
            "Sales",
            async (staging) => {
               fs.cpSync(server!.source("Sales", "1.0.0"), staging, {
                  recursive: true,
               });
            },
            { sourceLocation: "test", promotion: "on-publish" },
         ),
      );
      expect((error as PackageVersionError).reason).toBe(
         "PACKAGE_NAME_CASE_CONFLICT",
      );
      expect(org.packageNode("sales")?.life).toBe("live");
   });

   it("is refused in an environment body's package list", async () => {
      server = await bootDomainServer([{ name: "org", packages: ["anchor"] }]);
      const error = await refusal(
         server.store.addEnvironment({
            name: "other",
            packages: [
               { name: "Sales", location: server.source("x", "1.0.0") },
               { name: "sales", location: server.source("y", "1.0.0") },
            ],
            connections: [],
         } as Parameters<EnvironmentStore["addEnvironment"]>[0]),
      );
      expect((error as PackageVersionError).reason).toBe(
         "PACKAGE_NAME_CASE_CONFLICT",
      );
   });
});

describe("a publish's name check", () => {
   it("answers 400 for a name that is not a string, before the case check folds it", async () => {
      server = await bootDomainServer([{ name: "org", packages: ["anchor"] }]);
      for (const name of [123, ["sales"], { a: 1 }]) {
         const error = await refusal(
            server.packages.addPackage("org", {
               name: name as never,
               location: server.source("anchor", "2.0.0"),
            }),
         );
         expect(error).toBeInstanceOf(BadRequestError);
      }
   });

   it("refuses when the environment's folder cannot be listed, rather than finding no conflict", async () => {
      server = await bootDomainServer([{ name: "org", packages: ["anchor"] }]);
      const org = await server.environment("org");
      const denied = Object.assign(new Error("permission denied"), {
         code: "EACCES",
      });
      const readdir = spyOn(fs.promises, "readdir").mockImplementation(
         (async () => {
            throw denied;
         }) as never,
      );
      try {
         expect(await refusal(org.assertNoPackageCaseConflict("orders"))).toBe(
            denied,
         );
      } finally {
         readdir.mockRestore();
      }
   });
});

describe("a PATCH naming another package", () => {
   it("is refused with 400 for a versioned package too, before the versioned checks", async () => {
      server = await bootDomainServer([{ name: "org", packages: ["sales"] }]);
      await server.settle();
      for (const name of ["Sales", "orders"]) {
         const error = await refusal(
            server.packages.updatePackage("org", "sales", { name }),
         );
         expect(error).toBeInstanceOf(BadRequestError);
         expect(
            internalErrorToHttpError(error as Error, { log: false }).status,
         ).toBe(400);
         expect((error as Error).message).toContain("cannot rename");
      }
      expect(
         (await server.versions.listVersions("org", "sales")).map((v) => v.id),
      ).toEqual(["1.0.0"]);
   });

   it("is refused, so the copy stays found under its registered spelling", async () => {
      server = await bootDomainServer([{ name: "dev", packages: ["Sales"] }], {
         PUBLISHER_WATCH: "dev",
      });
      await server.packages.reloadPackage("dev", "Sales");
      await server.settle();
      for (const name of ["sales", "orders"]) {
         const error = await refusal(
            server.packages.updatePackage("dev", "Sales", {
               name,
               description: "renamed?",
            }),
         );
         expect(error).toBeInstanceOf(BadRequestError);
         expect((error as Error).message).toContain("cannot rename");
      }
      const dev = await server.environment("dev");
      expect(dev.peekPackage("Sales")?.getPackageName()).toBe("Sales");
      expect(
         (await server.packages.getPackage("dev", "Sales", false)).name,
      ).toBe("Sales");
      // The name it already has is no rename.
      await server.packages.updatePackage("dev", "Sales", {
         name: "Sales",
         description: "kept",
      });
      expect(dev.peekPackage("Sales")?.getPackageName()).toBe("Sales");
   });
});

describe("a request naming a package in another case", () => {
   it("answers 404 naming the registered spelling, and touches nothing", async () => {
      server = await bootDomainServer([{ name: "org", packages: ["sales"] }]);
      await server.settle();
      const org = await server.environment("org");
      const node = org.packageNode("sales")!;

      for (const attempt of [
         () => server!.packages.getPackage("org", "SALES", false),
         () => server!.versions.listVersions("org", "SALES"),
         () => server!.versions.getVersion("org", "SALES", "1.0.0"),
         () => server!.packages.deletePackage("org", "SALES"),
         () => org.unloadPackage("SALES"),
      ]) {
         const error = await refusal(attempt());
         expect(error).toBeInstanceOf(PackageNotFoundError);
         expect((error as Error).message).toContain("named sales");
      }
      expect(org.packageNode("SALES")).toBeUndefined();
      expect(org.packageNode("sales")).toBe(node);
      expect(node.life).toBe("live");
      expect(
         (await server.packages.getPackage("org", "sales", false)).name,
      ).toBe("sales");
   });

   it("finds a mixed-case package only as spelled, under its own name", async () => {
      server = await bootDomainServer([{ name: "dev", packages: ["Sales"] }], {
         PUBLISHER_WATCH: "dev",
      });
      const dev = await server.environment("dev");
      await server.packages.reloadPackage("dev", "Sales");
      await server.settle();
      expect((await dev.getPackage("Sales" as never)).getPackageName()).toBe(
         "Sales",
      );
      expect(await refusal(dev.getPackage("sales" as never))).toBeInstanceOf(
         PackageNotFoundError,
      );
      // Reported under its own spelling, never the folded key.
      expect(
         (await dev.registeredManifests()).map((m) => m.packageName),
      ).not.toContain("sales");
      expect(dev.peekPackage("sales")).toBeUndefined();
      expect(dev.peekPackage("Sales")?.getPackageName()).toBe("Sales");
   });
});

describe("a compile naming a package in another case", () => {
   const text = "query: q is numbers -> { select: answer }";

   async function bootSales(): Promise<DomainServer> {
      const s = await bootDomainServer([{ name: "dev", packages: ["Sales"] }], {
         PUBLISHER_WATCH: "dev",
      });
      await s.packages.reloadPackage("dev", "Sales");
      await s.settle();
      return s;
   }

   /** The served copies, by folded key: `Sales` alone, as it was. */
   async function servedCopies(s: DomainServer) {
      const dev = await s.environment("dev");
      const copies = (
         dev as unknown as {
            packages: Map<string, { getPackageName(): string }>;
         }
      ).packages;
      return [...copies.entries()].map(
         ([k, v]) => `${k}=${v.getPackageName()}`,
      );
   }

   it("answers 404 over REST, and loads no second copy", async () => {
      server = await bootSales();
      const dev = await server.environment("dev");
      const before = dev.peekPackage("Sales");
      const compile = new CompileController(server.store);
      const error = await refusal(
         compile.compile("dev", "SALES", "model.malloy", text),
      );
      expect(error).toBeInstanceOf(PackageNotFoundError);
      expect((error as Error).message).toContain("named Sales");
      expect(dev.peekPackage("Sales")).toBe(before);
      expect(await servedCopies(server)).toEqual([
         `${packageKeyOf("Sales")}=Sales`,
      ]);
      expect(dev.packageNode("Sales")?.life).toBe("live");
   });

   // compileSource's own check: the name is refused before any load starts,
   // so the commit guard below is never what answers a compile.
   it("refuses the name before it starts a load", async () => {
      server = await bootSales();
      const dev = await server.environment("dev");
      const loads = spyOn(
         dev as unknown as { _loadOrGetPackageLocked: () => unknown },
         "_loadOrGetPackageLocked",
      );
      const error = await refusal(
         new CompileController(server.store).compile(
            "dev",
            "SALES",
            "model.malloy",
            text,
         ),
      );
      expect(error).toBeInstanceOf(PackageNotFoundError);
      expect(loads).not.toHaveBeenCalled();
      loads.mockRestore();
   });

   // The commit guard: a load reached by a path that skipped every name
   // check still cannot serve over another spelling's copy.
   it("refuses to serve a loaded copy over another spelling's", async () => {
      server = await bootSales();
      const dev = await server.environment("dev");
      const before = dev.peekPackage("Sales");
      // On a case-sensitive disk, give the other spelling a folder of its
      // own, so its load reaches the commit there too.
      const other = path.join(dev.getEnvironmentPath(), "SALES");
      if (!fs.existsSync(other)) {
         fs.cpSync(dev.packageRoot("Sales"), other, {
            recursive: true,
            dereference: true,
         });
      }
      const internal = dev as unknown as {
         withPackageLock<T>(name: string, fn: () => Promise<T>): Promise<T>;
         _loadOrGetPackageLocked(name: string): Promise<unknown>;
      };
      const error = await refusal(
         internal.withPackageLock("SALES", () =>
            internal._loadOrGetPackageLocked("SALES"),
         ),
      );
      expect(error).toBeInstanceOf(PackageNotFoundError);
      expect((error as Error).message).toContain("named Sales");
      expect(dev.peekPackage("Sales")).toBe(before);
      expect(await servedCopies(server)).toEqual([
         `${packageKeyOf("Sales")}=Sales`,
      ]);
   });

   it("answers 404 over MCP's compile_model, and loads no second copy", async () => {
      server = await bootSales();
      const dev = await server.environment("dev");
      const before = dev.peekPackage("Sales");
      let handler:
         | ((p: Record<string, unknown>) => Promise<{
              isError?: boolean;
              content: { text?: string }[];
           }>)
         | undefined;
      registerCompileTool(
         {
            registerTool: (_n: string, _c: unknown, h: never) => (handler = h),
         } as never,
         new CompileController(server.store),
         new QuerySlots(),
      );
      const result = await handler!({
         environmentName: "dev",
         packageName: "SALES",
         modelPath: "model.malloy",
         source: text,
      });
      expect(result.isError).toBe(true);
      // MCP answers a missing package in its own words.
      expect(JSON.stringify(result.content)).toContain("Resource not found");
      expect(dev.peekPackage("Sales")).toBe(before);
      expect(await servedCopies(server)).toEqual([
         `${packageKeyOf("Sales")}=Sales`,
      ]);
   });
});

describe("a boot holding two packages whose names differ only in case", () => {
   it("fails from the config, naming both spellings", async () => {
      server = await bootDomainServer([
         { name: "org", packages: ["Sales", "sales"] },
      ]);
      const initError = server.store.getInitError();
      expect(initError).toContain("Sales and sales");
      expect(initError).toContain("Remove or rename one");
      expect(server.store.getLoadedEnvironments()).toEqual([]);
   });

   it("fails from two config entries for one environment, checked together", async () => {
      server = await bootDomainServer([
         { name: "org", packages: ["Sales"] },
         { name: "org", packages: ["sales"] },
      ]);
      expect(server.store.getInitError()).toContain("Sales and sales");
      expect(server.store.getLoadedEnvironments()).toEqual([]);
   });

   it("fails from the store, and leaves the rows and folders as they were", async () => {
      server = await bootDomainServer([{ name: "org", packages: ["sales"] }]);
      await server.settle();
      const repository = repositoryOf(server.store);
      const [row] = await repository.listEnvironments();
      // A pair a release before 0.27.0 could keep on a case-sensitive disk.
      await repository.createPackage({
         environmentId: row.id,
         name: "Sales",
         description: undefined,
         manifestPath: "",
      } as Parameters<ResourceRepository["createPackage"]>[0]);
      const folder = (await server.environment("org")).getEnvironmentPath();
      const before = fs.readdirSync(folder).sort();

      await server.restart();
      expect(server.store.getInitError()).toContain("Sales and sales");
      expect(server.store.getInitError()).toContain("publisher.db");
      const names = (await repositoryOf(server.store).listPackages(row.id)).map(
         (p) => p.name,
      );
      expect(names.sort()).toEqual(["Sales", "sales"]);
      expect(fs.readdirSync(folder).sort()).toEqual(before);
   });
});
