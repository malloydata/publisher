// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { registerGetStatusTool } from "./get_status_tool";
import type { EnvironmentStore } from "../../service/environment_store";
import type { PackageUrlScope } from "../package_scope";

type Content = Array<{
   type?: string;
   text?: string;
   resource?: { text: string };
}>;

type Handler = () => Promise<{ isError?: boolean; content: Content }>;

function captureHandler(
   store: Partial<EnvironmentStore>,
   scope?: PackageUrlScope,
): Handler {
   let handler: Handler | undefined;
   const fakeServer = {
      registerTool: (_name: string, _config: unknown, h: Handler) => {
         handler = h;
      },
   };
   registerGetStatusTool(fakeServer as never, store as EnvironmentStore, scope);
   if (!handler) throw new Error("handler was not registered");
   return handler;
}

function parse(result: { content: Content }) {
   return JSON.parse(result.content[0].resource!.text);
}

describe("get_status", () => {
   it("reduces status to state, package names, and load errors", async () => {
      const handler = captureHandler({
         getStatus: async () =>
            ({
               timestamp: 123,
               initialized: true,
               frozenConfig: false,
               operationalState: "serving",
               version: "9.9.9",
               environments: [
                  {
                     name: "local",
                     packages: [{ name: "spotify", description: "music" }],
                     connections: [{ name: "secret-conn" }],
                  },
               ],
               loadErrors: [
                  {
                     environment: "local",
                     package: "spotify",
                     message: "broken.malloy: parse error",
                     stale: true,
                     failedAt: "2026-08-13T00:00:00.000Z",
                  },
               ],
            }) as never,
      });
      const payload = parse(await handler());
      expect(payload).toEqual({
         operationalState: "serving",
         initialized: true,
         version: "9.9.9",
         environments: [{ name: "local", packages: ["spotify"] }],
         loadErrors: [
            {
               environment: "local",
               package: "spotify",
               message: "broken.malloy: parse error",
               stale: true,
               failedAt: "2026-08-13T00:00:00.000Z",
            },
         ],
      });
      // Reduction is the security property: no connections, no locations,
      // no theme, no package descriptions.
      expect(JSON.stringify(payload)).not.toContain("secret-conn");
   });

   it("carries degraded, the versions serving with refused parts", async () => {
      const degraded = [
         {
            environment: "local",
            package: "sales",
            versionId: "1.0.0",
            message:
               "1 part of sales 1.0.0 is refused: source orders (orders.malloy)",
            codes: ["load-table-missing"],
            findings: [{ id: "0123456789abcdef", code: "load-table-missing" }],
         },
      ];
      const handler = captureHandler({
         getStatus: async () =>
            ({
               timestamp: 1,
               initialized: true,
               frozenConfig: false,
               operationalState: "serving",
               environments: [{ name: "local", packages: [{ name: "sales" }] }],
               degraded,
            }) as never,
      });
      const payload = parse(await handler());
      expect(payload.degraded).toEqual(degraded);
      expect("loadErrors" in payload).toBe(false);
   });

   it("omits loadErrors when the status has none", async () => {
      const handler = captureHandler({
         getStatus: async () =>
            ({
               timestamp: 1,
               initialized: true,
               frozenConfig: false,
               operationalState: "serving",
               environments: [],
            }) as never,
      });
      const payload = parse(await handler());
      expect("loadErrors" in payload).toBe(false);
      expect("emptyReason" in payload).toBe(false);
      expect("unrecoverable" in payload).toBe(false);
      expect("degraded" in payload).toBe(false);
   });

   it("passes unrecoverable through, since a connection held down reads as serving", async () => {
      const unrecoverable = [
         { environment: "local", kind: "connection", name: "lake" },
         { environment: "local", kind: "destination", name: "warehouse" },
         { environment: "local", kind: "package", name: "orders" },
      ];
      const handler = captureHandler({
         getStatus: async () =>
            ({
               initialized: true,
               operationalState: "serving",
               version: "9.9.9",
               environments: [],
               unrecoverable,
            }) as never,
      });
      expect(parse(await handler()).unrecoverable).toEqual(unrecoverable);
   });

   it("on a package URL, keeps its environment's connections held down but no other package's sandbox", async () => {
      const handler = captureHandler(
         {
            getStatus: async () =>
               ({
                  initialized: true,
                  operationalState: "serving",
                  version: "9.9.9",
                  environments: [
                     { name: "local", packages: [{ name: "orders" }] },
                  ],
                  unrecoverable: [
                     { environment: "local", kind: "connection", name: "lake" },
                     { environment: "local", kind: "package", name: "orders" },
                     { environment: "local", kind: "package", name: "other" },
                     {
                        environment: "elsewhere",
                        kind: "connection",
                        name: "x",
                     },
                  ],
               }) as never,
         },
         { environment: "local", package: "orders" },
      );
      expect(parse(await handler()).unrecoverable).toEqual([
         { environment: "local", kind: "connection", name: "lake" },
         { environment: "local", kind: "package", name: "orders" },
      ]);
   });

   it("on a package URL for a package the server does not know, answers not found", async () => {
      const handler = captureHandler(
         {
            getStatus: async () =>
               ({
                  initialized: true,
                  operationalState: "serving",
                  version: "9.9.9",
                  environments: [
                     { name: "local", packages: [{ name: "orders" }] },
                  ],
               }) as never,
         },
         { environment: "local", package: "nope" },
      );
      const result = await handler();
      expect(result.isError).toBe(true);
      expect(parse(result).error).toBe(
         "Resource not found: package 'nope' in environment 'local'",
      );
   });

   it("on a package URL, names a package on its first load in `loading`, from the snapshot it checked", async () => {
      const handler = captureHandler(
         {
            getStatus: async (options) =>
               ({
                  initialized: true,
                  operationalState: "serving",
                  version: "9.9.9",
                  environments: [
                     {
                        name: "local",
                        packages: options?.includeLoading
                           ? [
                                {
                                   name: "orders",
                                   status: { loading: true, serving: false },
                                },
                             ]
                           : [],
                     },
                  ],
               }) as never,
         },
         { environment: "local", package: "orders" },
      );
      const result = await handler();
      expect(result.isError).not.toBe(true);
      expect(parse(result).environments).toEqual([
         { name: "local", packages: [], loading: ["orders"] },
      ]);
   });

   it("on a package URL, does not answer not found for a package that failed to load", async () => {
      const handler = captureHandler(
         {
            getStatus: async () =>
               ({
                  initialized: true,
                  operationalState: "serving",
                  version: "9.9.9",
                  environments: [{ name: "local", packages: [] }],
                  loadErrors: [
                     { environment: "local", package: "broken", message: "x" },
                  ],
               }) as never,
         },
         { environment: "local", package: "broken" },
      );
      const result = await handler();
      expect(result.isError).not.toBe(true);
      expect(parse(result).loadErrors).toEqual([
         { environment: "local", package: "broken", message: "x" },
      ]);
   });

   it("passes emptyReason through, since serving alone reads as healthy", async () => {
      const reason =
         "Serving with no environments: no publisher.config.json was found at /srv/publisher.config.json.";
      const handler = captureHandler({
         getStatus: async () =>
            ({
               timestamp: 1,
               initialized: true,
               frozenConfig: false,
               operationalState: "serving",
               version: "9.9.9",
               environments: [],
               emptyReason: reason,
            }) as never,
      });
      const payload = parse(await handler());
      expect(payload.emptyReason).toBe(reason);
      expect(payload.environments).toEqual([]);
   });

   it("surfaces a store failure as a tool error payload", async () => {
      const handler = captureHandler({
         getStatus: async () => {
            throw new Error("store not initialized");
         },
      });
      const result = await handler();
      expect(result.isError).toBe(true);
      const payload = parse(result);
      expect(payload.error).toContain("store not initialized");
   });

   it("carries each materializing package's counts, and how many items are not served", async () => {
      const counts = {
         built: 1,
         awaiting_build: 0,
         not_buildable: 1,
         refused: 0,
         failed: 1,
      };
      const handler = captureHandler({
         getStatus: async () =>
            ({
               initialized: true,
               operationalState: "serving",
               version: "9.9.9",
               environments: [
                  {
                     name: "local",
                     packages: [
                        { name: "plain" },
                        {
                           name: "sales",
                           versionId: "1.0.0",
                           materializationDigest: {
                              mode: "published",
                              counts,
                              hiddenNotServed: 1,
                              notServed: [
                                 {
                                    name: "orders",
                                    kind: "persist",
                                    sourceID: "orders@orders.malloy",
                                    state: "failed",
                                    serves: "live",
                                    reason: "build_failed",
                                 },
                              ],
                           },
                        },
                     ],
                  },
               ],
            }) as never,
      });
      expect(parse(await handler()).environments).toEqual([
         {
            name: "local",
            packages: ["plain", "sales"],
            materialization: [
               {
                  package: "sales",
                  versionId: "1.0.0",
                  mode: "published",
                  counts,
                  notServed: 2,
               },
            ],
         },
      ]);
   });
});
