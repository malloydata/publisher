// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import {
   registerReloadPackageTool,
   VERSION_RELOAD_UNCHANGED,
} from "./reload_package_tool";
import type { EnvironmentStore } from "../../service/server_root/environment_store";
import {
   EnvironmentNotFoundError,
   PackageNotFoundError,
   AdmissionRefusedError,
} from "../../errors";
import { PackageController } from "../../controller/package.controller";
import { testRetrieval } from "../../test_helpers/test_retrieval";

// Capture the handler registerReloadPackageTool passes to McpServer.registerTool, so it
// can be exercised against a mocked EnvironmentStore. The tool calls the
// PackageController it is handed, which calls environment.getPackage(pkg, reload),
// so the mock only needs getEnvironment -> { getPackage }.
type Handler = (params: Record<string, unknown>) => Promise<{
   isError?: boolean;
   content: Array<{ resource: { text: string } }>;
}>;

function captureHandler(store: Partial<EnvironmentStore>): Handler {
   let handler: Handler | undefined;
   const fakeServer = {
      registerTool: (_name: string, _config: unknown, h: Handler) => {
         handler = h;
      },
   };
   registerReloadPackageTool(
      fakeServer as never,
      new PackageController(
         store as EnvironmentStore,
         testRetrieval(store as EnvironmentStore),
      ),
   );
   if (!handler) throw new Error("handler was not registered");
   return handler;
}

function parse(result: { content: Array<{ resource: { text: string } }> }) {
   return JSON.parse(result.content[0].resource.text);
}

// A store whose package reload returns `metadata`. `location` is left undefined
// so PackageController takes the recompile branch (no re-download). The
// optional `calls` array records the `reload` flag of every getPackage call.
// The reload receipt (`servedRevision`, `sourceContentSha`) is the package's
// serving state, so the stub serves it from the same record.
/** The facade a reloaded copy answers its materialization summary from. */
function materializationOf(summary?: unknown) {
   return () => ({ materializationSummary: () => summary });
}

function operationalOf(metadata: Record<string, unknown>) {
   return {
      servedRevision: metadata.servedRevision,
      sourceContentSha: metadata.sourceContentSha,
   };
}

function storeReturning(
   metadata: Record<string, unknown>,
   calls?: boolean[],
   summary?: unknown,
): Partial<EnvironmentStore> {
   return {
      getEnvironment: async () =>
         ({
            // No registry: this package has no published versions.
            getVersionService: () => null,
            metadataForRead: (pkg: { getPackageMetadata(): unknown }) =>
               pkg.getPackageMetadata(),
            getPackage: async (_pkg: string, reload: boolean) => {
               calls?.push(reload);
               return {
                  getPackageMetadata: () => metadata,
                  getOperationalFields: () => operationalOf(metadata),
                  materialization: materializationOf(summary),
               } as never;
            },
         }) as never,
   };
}

// A store whose cached package metadata carries `location`, so PackageController
// takes the re-fetch branch: installPackage instead of a recompile.
// This is the only remaining path that overwrites on-disk edits, so it is worth
// pinning that the routing and the reported mode both match.
function storeWithInstallLocation(installed: Record<string, unknown>): {
   store: Partial<EnvironmentStore>;
   installCalls: string[];
} {
   const installCalls: string[] = [];
   return {
      installCalls,
      store: {
         getEnvironment: async () =>
            ({
               getVersionService: () => null,
               metadataForRead: (pkg: { getPackageMetadata(): unknown }) =>
                  pkg.getPackageMetadata(),
               // The copy the reload reads its location from.
               getPackage: async () =>
                  ({
                     getPackageMetadata: () => ({
                        name: "ecommerce",
                        location: "https://github.com/example/pkg",
                     }),
                  }) as never,
               installPackage: async (pkg: string) => {
                  installCalls.push(pkg);
                  return {
                     getPackageMetadata: () => installed,
                     getOperationalFields: () => operationalOf(installed),
                     materialization: materializationOf(),
                  } as never;
               },
            }) as never,
      },
   };
}

const args = { environmentName: "malloy-samples", packageName: "ecommerce" };

describe("reload_package tool", () => {
   it("returns the mode and the package name", async () => {
      const handler = captureHandler(storeReturning({ name: "ecommerce" }));
      const result = await handler(args);
      expect(result.isError).toBe(false);
      expect(parse(result)).toEqual({
         mode: "recompiled",
         name: "ecommerce",
      });
   });

   it("reports sourceContentSha and servedRevision, the reload receipt", async () => {
      const handler = captureHandler(
         storeReturning({
            name: "ecommerce",
            sourceContentSha: "a".repeat(64),
            servedRevision: "rev-1",
         }),
      );
      expect(parse(await handler(args))).toEqual({
         mode: "recompiled",
         name: "ecommerce",
         sourceContentSha: "a".repeat(64),
         servedRevision: "rev-1",
      });
   });

   it("includes description and non-empty warnings", async () => {
      const warnings = [
         {
            model: "ecommerce.malloy",
            subject: "top_categories",
            severity: "error",
         },
      ];
      const handler = captureHandler(
         storeReturning({ name: "ecommerce", description: "shop", warnings }),
      );
      const parsed = parse(await handler(args));
      expect(parsed).toEqual({
         mode: "recompiled",
         name: "ecommerce",
         description: "shop",
         warnings,
      });
   });

   it("omits warnings when the reloaded package has none", async () => {
      const handler = captureHandler(
         storeReturning({ name: "ecommerce", warnings: [] }),
      );
      const parsed = parse(await handler(args));
      expect(parsed.warnings).toBeUndefined();
      expect(parsed.mode).toBe("recompiled");
   });

   it("forwards reload=true (recompiles, not just reads)", async () => {
      const calls: boolean[] = [];
      const handler = captureHandler(
         storeReturning({ name: "ecommerce" }, calls),
      );
      await handler(args);
      // The controller probes cached metadata (reload=false) then reloads
      // (reload=true); the tool must trigger the recompile.
      expect(calls).toContain(true);
   });

   it("surfaces a thrown error as a tool error, not a transport fault", async () => {
      const handler = captureHandler({
         getEnvironment: async () => {
            throw new Error("Environment 'nope' could not be resolved");
         },
      });
      const result = await handler({ ...args, environmentName: "nope" });
      expect(result.isError).toBe(true);
      expect(parse(result).error).toBeDefined();
   });

   it("names an unknown environment and the ones that exist", async () => {
      const handler = captureHandler({
         getEnvironment: async () => {
            throw new EnvironmentNotFoundError(
               'Environment "analytics" could not be resolved to a path.',
               {
                  environmentName: "analytics",
                  availableEnvironments: ["default"],
               },
            );
         },
      });
      const parsed = parse(
         await handler({ ...args, environmentName: "analytics" }),
      );
      expect(parsed.error).toBe(
         "Environment 'analytics' not found. Available environments: default. Use a name from list_packages.",
      );
   });

   it("reports a missing package as not-found, not as a Malloy syntax problem", async () => {
      // Pin the remediation text, not just that an error came back. Asserting
      // only that `error` is defined is what let every error class funnel
      // through the Malloy helper unnoticed: a typo'd package name told the
      // caller to go check its Malloy syntax.
      const handler = captureHandler({
         getEnvironment: async () => {
            throw new PackageNotFoundError("Package 'nope' not found");
         },
      });
      const parsed = parse(await handler({ ...args, packageName: "nope" }));
      expect(parsed.error).toContain("Resource not found");
      expect(JSON.stringify(parsed.suggestions)).not.toContain("Malloy file");
   });

   it("reports back-pressure as retryable, not as a Malloy syntax problem", async () => {
      const handler = captureHandler({
         getEnvironment: async () => {
            throw new AdmissionRefusedError("Memory limit reached");
         },
      });
      const parsed = parse(await handler(args));
      expect(parsed.error).toContain("Memory limit reached");
      expect(JSON.stringify(parsed.suggestions)).toContain("Retry");
      expect(JSON.stringify(parsed.suggestions)).not.toContain("Malloy file");
   });

   it("surfaces a hard compile failure on reload as a tool error", async () => {
      // A Package.create compile failure propagates out of environment.getPackage
      // (the reload site), not out of getEnvironment. The controller swallows the
      // first probe call and re-throws on the reload call.
      const handler = captureHandler({
         getEnvironment: async () =>
            ({
               getPackage: async () => {
                  throw new Error("'nonexistent_status_field' is not defined");
               },
            }) as never,
      });
      const result = await handler(args);
      expect(result.isError).toBe(true);
      expect(parse(result).error).toBeDefined();
   });

   it("reports mode recompiled for a package with no install location", async () => {
      const handler = captureHandler(storeReturning({ name: "ecommerce" }));
      expect(parse(await handler(args)).mode).toBe("recompiled");
   });

   it("re-fetches and reports mode reinstalled when the package carries an install location", async () => {
      // The one path that still overwrites on-disk edits. It must route through
      // installPackage, and the payload must say so, since an agent cannot
      // otherwise tell that its saved edit was just re-fetched over.
      const { store, installCalls } = storeWithInstallLocation({
         name: "ecommerce",
         location: "https://github.com/example/pkg",
      });
      const handler = captureHandler(store);
      const result = await handler(args);
      expect(result.isError).toBe(false);
      expect(installCalls).toEqual(["ecommerce"]);
      expect(parse(result).mode).toBe("reinstalled");
   });

   it("tells the caller a published version took no edit", async () => {
      // A version is immutable, so a reload answers it as it is, and still as
      // a success: the message is the only thing that tells an agent its
      // saved edit went nowhere. (The recompiled cases above pin its absence.)
      const version = {
         getVersionId: () => "1.0.0",
         getOperationalFields: () => ({}),
         materialization: materializationOf(),
      } as never;
      const handler = captureHandler({
         getEnvironment: async () =>
            ({
               getVersionService: () => ({
                  resolve: async () => ({ versionId: "1.0.0" }),
               }),
               holdsVersions: () => true,
               recheckVersion: async () => version,
               describePackage: async () => ({
                  name: "ecommerce",
                  versionId: "1.0.0",
               }),
            }) as never,
      });
      const result = await handler(args);
      expect(result.isError).toBe(false);
      expect(parse(result)).toEqual({
         mode: "unchanged",
         message: VERSION_RELOAD_UNCHANGED,
         name: "ecommerce",
      });
   });

   it("carries the materialization summary when the package materializes anything", async () => {
      const summary = {
         mode: "local",
         counts: { bound: 0, awaiting_build: 1, refused: 0, failed: 0 },
         items: [
            {
               name: "orders",
               kind: "materialize",
               sourceID: "orders@orders.malloy",
               tier: "database",
               mode: "local",
               state: "awaiting_build",
               serves: "serves",
            },
         ],
      };
      const handler = captureHandler(
         storeReturning({ name: "ecommerce" }, undefined, summary),
      );
      expect(parse(await handler(args)).materializationSummary).toEqual(
         summary,
      );
   });

   it("never echoes the package location back to the caller", async () => {
      // The payload hand-picks fields; REST spreads the whole ApiPackage. Pin
      // that the allowlist holds, since location is the one field here that is
      // deployment detail rather than something an agent needs.
      const { store } = storeWithInstallLocation({
         name: "ecommerce",
         location: "https://github.com/example/pkg",
      });
      const parsed = parse(await captureHandler(store)(args));
      expect(parsed.location).toBeUndefined();
   });

   // DEPRECATED FEATURE COVERAGE — delete together with `explores` (see
   // RELEASE_NOTES deprecations).
   describe("deprecated: explores", () => {
      it("surfaces exploresWarnings (a mistyped explores entry is not swallowed)", async () => {
         const exploresWarnings = [
            "explore 'ordrs' does not resolve to a model in this package",
         ];
         const handler = captureHandler(
            storeReturning({ name: "ecommerce", exploresWarnings }),
         );
         const parsed = parse(await handler(args));
         expect(parsed.mode).toBe("recompiled");
         expect(parsed.exploresWarnings).toEqual(exploresWarnings);
      });
   });
});
