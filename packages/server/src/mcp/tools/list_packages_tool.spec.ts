// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import type { EnvironmentStore } from "../../service/server_root/environment_store";
import { registerListPackagesTool } from "./list_packages_tool";
import type { PackageUrlScope } from "../package_scope";

type Result = {
   isError?: boolean;
   content: Array<{
      type: string;
      text?: string;
      resource?: { uri: string; text: string };
   }>;
};

function listPackages(
   store: unknown,
   scope?: PackageUrlScope,
): Promise<Result> {
   let handler: (() => Promise<Result>) | undefined;
   registerListPackagesTool(
      {
         registerTool: (_n: string, _config: unknown, h: typeof handler) => {
            handler = h;
         },
      } as never,
      store as EnvironmentStore,
      scope,
   );
   return handler!();
}

const parse = (r: Result) => JSON.parse(r.content[0]!.resource!.text);

describe("list_packages", () => {
   it("lists packages with their health, and an environment whose listing failed", async () => {
      const store = {
         listEnvironments: async () => [{ name: "ok" }, { name: "down" }],
         getEnvironment: async (name: string) => {
            if (name === "down") throw new Error("bucket unreachable");
            return {
               getStaleCompileErrors: () =>
                  new Map([["stale", { message: "parse error" }]]),
               listPackages: async () => [
                  { name: "sales", description: "orders" },
                  { name: "stale" },
                  { name: "Analytics" },
               ],
               getFailedPackages: () => new Map([["broken", "bad manifest"]]),
            };
         },
      };
      const result = await listPackages(store);
      expect(result.isError).toBe(false);
      expect(result.content[0]!.resource!.uri).toBe(
         "malloy://environment/home#list-environments",
      );
      // Alphabetical, ignoring case, as get_context lists: a failed package
      // among the rest, not after them.
      expect(parse(result)).toEqual({
         environments: [
            { name: "down", error: "bucket unreachable", packages: [] },
            {
               name: "ok",
               packages: [
                  { name: "Analytics" },
                  { name: "broken", error: "bad manifest" },
                  { name: "sales", description: "orders" },
                  { name: "stale", error: "parse error", stale: true },
               ],
            },
         ],
      });
   });

   it("answers a failed catalog read with an error that keeps the success shape", async () => {
      const result = await listPackages({
         listEnvironments: async () => {
            throw new Error("store offline");
         },
      });
      expect(result.isError).toBe(true);
      const payload = parse(result);
      expect(payload.environments).toEqual([]);
      expect(payload.error).toBe(
         "An unexpected internal error occurred during listPackages.: Internal server error.",
      );
      expect(result.content[1]).toMatchObject({ type: "text" });
   });

   describe("on a package URL", () => {
      const store = {
         listEnvironments: async () => [{ name: "ok" }, { name: "down" }],
         getEnvironment: async (name: string) => {
            if (name === "down") throw new Error("bucket unreachable");
            return {
               getStaleCompileErrors: () => new Map(),
               listPackages: async () => [{ name: "sales" }, { name: "other" }],
               getFailedPackages: () => new Map([["broken", "bad manifest"]]),
            };
         },
         getStatus: async () => ({
            initialized: true,
            environments: [
               { name: "ok", packages: [{ name: "sales" }, { name: "other" }] },
            ],
         }),
      };

      it("lists only that package", async () => {
         const result = await listPackages(store, {
            environment: "ok",
            package: "sales",
         });
         expect(parse(result)).toEqual({
            environments: [{ name: "ok", packages: [{ name: "sales" }] }],
         });
      });

      it("lists a package that failed to load rather than answering not found", async () => {
         const result = await listPackages(store, {
            environment: "ok",
            package: "broken",
         });
         expect(result.isError).toBe(false);
         expect(parse(result).environments[0].packages).toEqual([
            { name: "broken", error: "bad manifest" },
         ]);
      });

      it("answers PACKAGE_NOT_FOUND for a package the environment does not list, and ENVIRONMENT_NOT_FOUND for an environment not served", async () => {
         for (const [scope, error, reason] of [
            [
               { environment: "ok", package: "nope" },
               "Resource not found: package 'nope' in environment 'ok'",
               "PACKAGE_NOT_FOUND",
            ],
            [
               { environment: "elsewhere", package: "sales" },
               "Resource not found: environment 'elsewhere'",
               "ENVIRONMENT_NOT_FOUND",
            ],
         ] as const) {
            const result = await listPackages(store, scope);
            expect(result.isError).toBe(true);
            expect(parse(result).error).toBe(error);
            expect(parse(result).reason).toBe(reason);
         }
      });

      it("lists the package on its first load as loading, not as an empty environment", async () => {
         const loadingStore = {
            ...store,
            getEnvironment: async () => ({
               getStaleCompileErrors: () => new Map(),
               listPackages: async ({ includeLoading = false } = {}) =>
                  includeLoading
                     ? [
                          {
                             name: "sales",
                             status: { loading: true, serving: false },
                          },
                       ]
                     : [],
               getFailedPackages: () => new Map(),
            }),
         };
         const result = await listPackages(loadingStore, {
            environment: "ok",
            package: "sales",
         });
         expect(parse(result)).toEqual({
            environments: [
               { name: "ok", packages: [{ name: "sales", loading: true }] },
            ],
         });
      });

      // The same check get_status makes, so the two answer not found alike.
      it("does not answer not found before the server has initialized", async () => {
         const result = await listPackages(
            {
               ...store,
               getStatus: async () => ({
                  initialized: false,
                  environments: [],
               }),
            },
            { environment: "ok", package: "nope" },
         );
         expect(result.isError).toBe(false);
      });

      it("keeps an environment whose listing failed, since it cannot say", async () => {
         const result = await listPackages(store, {
            environment: "down",
            package: "sales",
         });
         expect(result.isError).toBe(false);
         expect(parse(result).environments).toEqual([
            { name: "down", error: "bucket unreachable", packages: [] },
         ]);
      });
   });
});
