// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * `publisher_deprecated_usage_total`, through each seam that counts it: the
 * Console alias, the `#(filter)` request fields, the
 * deprecated publisher.json keys and the deprecated formats. Each is driven
 * through the seam's own entry point, so a seam that stops counting fails
 * here rather than reading as "nobody uses it" on the day it is deleted.
 * A package load's counts are pinned on a real package in
 * `service/report_discovery_telemetry.spec.ts`.
 */
import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import express from "express";
import request from "supertest";
import { PackageController } from "./controller/package.controller";
import { resetDeprecatedUsageMetricsForTest } from "./deprecated_usage_metrics";
import {
   markDeprecated,
   noteDeprecated,
   recordDeprecatedFindings,
} from "./deprecations/notes";
import { EnvironmentNotFoundError, PackageNotFoundError } from "./errors";
import { recoverVersionFromName } from "./legacy_package_name";
import { assertNoDropTables } from "./route_params";
import {
   recordDeprecatedFilterUsage,
   setFilterDeprecationHeaders,
} from "./filter_deprecation";
import { logger } from "./logger";
import { recordDeprecatedFormatUsage } from "./service/deprecated/lints";
import {
   declaredDeprecatedManifestKeys,
   recordDeprecatedManifestKeys,
   recordSkillsDirNotRead,
} from "./service/deprecated/manifest_keys";
import {
   isLegacyReportAlias,
   recordConsoleAliasUse,
} from "./service/legacy_report_views";
import type { Model } from "./service/model";
import type { Package } from "./service/package";
import { linesMentioning } from "./test_helpers/log_lines";
import { buildRouteApp } from "./test_helpers/route_app";
import {
   startMetricsHarness,
   type MetricsHarness,
} from "./test_helpers/metrics_harness";
import { fakeOf } from "./test_helpers/store_fakes";
import type {
   EnvironmentAdmin,
   PackageAdmin,
} from "./service/environment_ports";
import { testRetrieval } from "./test_helpers/test_retrieval";

describe("publisher_deprecated_usage_total", () => {
   let harness: MetricsHarness;
   const used = (feature: string) =>
      harness.collectCounter("publisher_deprecated_usage_total", { feature });

   beforeEach(async () => {
      harness = await startMetricsHarness();
      resetDeprecatedUsageMetricsForTest();
   });

   afterEach(async () => {
      resetDeprecatedUsageMetricsForTest();
      await harness.shutdown();
   });

   describe("the Console alias", () => {
      const paths = [
         "deep/sales.malloy",
         "dashboards/q3.malloy",
         "a/my q.malloy",
      ];
      const pkg = {
         servedReportPaths: () => paths.values(),
         isServedReport: (path: string) => paths.includes(path),
      } as unknown as Package;
      const packageOf = (environmentName: string, packageName: string) =>
         environmentName === "env" && packageName === "pkg" ? pkg : undefined;

      it("counts each app route that is the alias of a report, once", async () => {
         for (const route of [
            "/env/pkg/dashboards/sales",
            "/env/pkg/notebooks/sales",
            "/env/pkg/dashboards/my%20q",
         ])
            recordConsoleAliasUse(route, packageOf);
         expect(await used("console_alias")).toBe(3);
      });

      it("does not count a route that is no alias in use", async () => {
         for (const route of [
            // No report has the name.
            "/env/pkg/dashboards/missing",
            // A report's own route, not an alias of it.
            "/env/pkg/dashboards/q3",
            // Not the alias shape.
            "/env/pkg/sales",
            "/env/pkg/dashboards/deep/sales",
            "/env/pkg",
            // A package that is not loaded.
            "/env/other/dashboards/sales",
         ])
            recordConsoleAliasUse(route, packageOf);
         expect(await used("console_alias")).toBe(0);
      });

      it("leaves the counting to the route: asking whether a path is an alias counts nothing", async () => {
         expect(isLegacyReportAlias(pkg, "dashboards/sales")).toBe(true);
         expect(isLegacyReportAlias(pkg, "dashboards/q3")).toBe(false);
         expect(await used("console_alias")).toBe(0);
      });
   });

   describe("the package PATCH", () => {
      /** Both PATCH paths over a real PackageController; every environment is missing. */
      const app = () => {
         const store = fakeOf<EnvironmentAdmin & PackageAdmin>({
            publisherConfigIsFrozen: false,
            getEnvironment: async (name: string) => {
               throw new EnvironmentNotFoundError(
                  `Environment ${name} does not exist`,
               );
            },
         });
         return buildRouteApp({
            environmentStore: store,
            packageController: new PackageController(
               store,
               testRetrieval(store),
            ),
         });
      };

      it("counts each request on both paths, whatever it answers, and marks it deprecated", async () => {
         const server = app();
         const answers = [
            await request(server)
               .patch("/api/v0/environments/env/packages/pkg")
               .send({ description: "d" }),
            await request(server)
               .patch("/api/v0/projects/env/packages/pkg")
               .send({ description: "d" }),
         ];

         for (const res of answers) {
            expect(res.status).toBe(404);
            expect(res.headers["deprecation"]).toBe("true");
            expect(res.headers["link"]).toContain(
               'docs/package-versions.md>; rel="deprecation"',
            );
         }
         expect(await used("package_patch")).toBe(2);
      });

      it("warns once per package with published versions, naming the route that replaces it, and never for a name that is not one", async () => {
         const probe = "package-patch-probe";
         // `versioned` has published versions (and no latest, so the PATCH is
         // refused after the warning); `plain` has none.
         const environment = {
            getVersionService: () => ({
               isVersioned: async (name: string) => name === "versioned",
               latestOf: async () => null,
            }),
            awaitPackageLoads: async () => undefined,
            peekPackage: () => undefined,
            updatePackage: async (name: string) => {
               throw new PackageNotFoundError(`Package ${name} not found`);
            },
         };
         const store = fakeOf<EnvironmentAdmin & PackageAdmin>({
            publisherConfigIsFrozen: false,
            getEnvironment: async (name: string) => {
               if (name === probe) return environment;
               throw new EnvironmentNotFoundError(
                  `Environment ${name} does not exist`,
               );
            },
         });
         const server = buildRouteApp({
            environmentStore: store,
            packageController: new PackageController(
               store,
               testRetrieval(store),
            ),
         });
         const warn = spyOn(logger, "warn");
         try {
            for (const [env, name] of [
               [probe, "versioned"],
               [probe, "versioned"],
               [probe, "plain"],
               // Names that resolve to no package must not be remembered.
               [probe, "missing-1"],
               [`${probe}-gone`, "versioned"],
            ]) {
               await request(server)
                  .patch(`/api/v0/environments/${env}/packages/${name}`)
                  .send({});
            }
            const deprecations = linesMentioning(warn, probe).filter(
               ([message]) => String(message).includes("is deprecated"),
            );
            expect(deprecations.map(([, fields]) => fields)).toEqual([
               { environmentName: probe, packageName: "versioned" },
            ]);
            expect(String(deprecations[0][0])).toContain(
               "PUT .../packages/versioned/versions/{version}/manifest",
            );
         } finally {
            warn.mockRestore();
         }
         // Every request is counted, whatever it answered.
         expect(await used("package_patch")).toBe(5);
      });
   });

   describe("GET /environments/{env}?reload=true", () => {
      it("is refused since 0.27.0 removed it; reload=false and a plain read answer", async () => {
         let reads = 0;
         const app = buildRouteApp({
            environmentStore: {
               getEnvironment: async () => {
                  reads++;
                  return { serialize: () => ({ name: "env" }) } as never;
               },
            } as never,
         });
         const reload = await request(app).get(
            "/api/v0/environments/env?reload=true",
         );
         expect(reload.status).toBe(400);
         expect(reload.body.message).toContain(
            "Environment reload was removed in 0.27.0",
         );
         expect(reload.headers["deprecation"]).toBeUndefined();

         for (const path of [
            "/api/v0/environments/env?reload=false",
            "/api/v0/environments/env",
         ]) {
            const read = await request(app).get(path);
            expect(read.status).toBe(200);
            expect(read.headers["deprecation"]).toBeUndefined();
         }
         expect(reads).toBe(2);
      });
   });

   describe("the #(filter) request fields", () => {
      const res = () => ({ setHeader: () => undefined });

      it("counts filter values and a bypass, on REST and MCP alike", async () => {
         setFilterDeprecationHeaders(res(), { filterParams: { region: "EU" } });
         setFilterDeprecationHeaders(res(), { bypassFilters: false });
         recordDeprecatedFilterUsage({ filterParams: { region: ["EU"] } });

         expect(await used("filter_params")).toBe(2);
         expect(await used("bypass_filters")).toBe(1);
      });

      it("does not count an empty or absent value, which is no use", async () => {
         setFilterDeprecationHeaders(res(), { filterParams: {} });
         setFilterDeprecationHeaders(res(), {});
         recordDeprecatedFilterUsage({ filterParams: undefined });

         expect(await used("filter_params")).toBe(0);
         expect(await used("bypass_filters")).toBe(0);
      });
   });

   it("counts each deprecated publisher.json key a package declares, at any value", async () => {
      expect(
         declaredDeprecatedManifestKeys({
            explores: [],
            queryableSources: "all",
            agents: {},
         }),
      ).toEqual(["explores", "queryableSources", "agents"]);
      expect(declaredDeprecatedManifestKeys({})).toEqual([]);

      recordDeprecatedManifestKeys(["explores", "queryableSources", "agents"]);
      recordDeprecatedManifestKeys(["explores"]);
      recordDeprecatedManifestKeys(undefined);
      expect(await used("explores")).toBe(2);
      expect(await used("queryable_sources")).toBe(1);
      expect(await used("agents")).toBe(1);
   });

   it("counts a package whose root skills/ directory no declared skill set is at or under, once per call", async () => {
      recordSkillsDirNotRead();
      recordSkillsDirNotRead();
      expect(await used("skills_dir")).toBe(2);
   });

   it("counts each .malloynb file and each source declaring #(filter)", async () => {
      const model = (filtered: string[]) =>
         ({
            declaredFilterSourceNames: () => filtered,
         }) as unknown as Model;
      recordDeprecatedFormatUsage(
         new Map([
            ["a.malloynb", model([])],
            ["b.malloynb", model([])],
            ["base.malloy", model(["orders", "items"])],
            ["other.malloy", model([])],
         ]),
      );
      expect(await used("malloynb")).toBe(2);
      expect(await used("filter_annotation")).toBe(2);
   });

   describe("the uses the register added counters for", () => {
      it("counts and marks each request to a deprecated route", async () => {
         const app = express();
         app.get("/watch", markDeprecated("watch_mode_routes"), (_req, res) =>
            res.json({}),
         );
         app.get(
            "/tables",
            markDeprecated("storage_destination_routes"),
            (_req, res) => res.json({}),
         );
         for (const path of ["/watch", "/watch", "/tables"]) {
            const res = await request(app).get(path);
            expect(res.headers["deprecation"]).toBe("true");
         }
         expect(await used("watch_mode_routes")).toBe(2);
         expect(await used("storage_destination_routes")).toBe(1);
      });

      it("counts dropTables=false, and not an absent dropTables", async () => {
         const req = (query: Record<string, string>) => ({
            query,
            path: "/x",
            method: "DELETE",
         });
         assertNoDropTables(req({ dropTables: "false" }) as never);
         assertNoDropTables(req({}) as never);
         expect(await used("drop_tables_false")).toBe(1);
      });

      it("counts a combined package name read as a package and version", async () => {
         recoverVersionFromName("sales___1.2.0", undefined);
         recoverVersionFromName("sales", undefined);
         expect(await used("legacy_package_name")).toBe(1);
      });

      it("counts the deprecated forms a loaded package's warnings name", async () => {
         recordDeprecatedFindings([
            { code: "storage-rewritten" },
            { code: "storage-rewritten" },
            { code: "freshness-stale-ok-retired" },
            { code: "storage-rewritten-key" },
            { code: "deprecated-persist" },
            { code: "deprecated-persist-keys" },
            {},
         ]);
         recordDeprecatedFindings(undefined);
         expect(await used("storage_rewrite")).toBe(2);
         expect(await used("stale_ok")).toBe(1);
         // A bare `#@ persist` and a keyed one: both the directive.
         expect(await used("persist_directive")).toBe(2);
      });
   });

   describe("the warnings the register logs", () => {
      it("keeps each warning's text and code, and logs a lineage once", async () => {
         const warn = spyOn(logger, "warn");
         try {
            const lineage = ["register-probe", "pkg", "src"];
            for (let i = 0; i < 2; i++) {
               noteDeprecated("build_instruction_destination", {
                  lineage,
                  fields: { packageName: "pkg", sourceEntityId: "src" },
               });
            }
            noteDeprecated("strict_upstreams", {
               fields: { options: ["strictUpstreams"] },
            });
            const lines = (warn.mock.calls as unknown[][]).map(
               ([message, fields]) => [String(message), fields],
            );
            expect(lines).toEqual([
               [
                  "A build instruction names a destination for a stored table of a managed connection, which is ignored: the table is built in the connection. Deprecated in 0.26.0, refusal (400) planned for 0.27.0: omit destination for a stored table",
                  {
                     code: "deprecated-build-instruction-destination",
                     packageName: "pkg",
                     sourceEntityId: "src",
                  },
               ],
               [
                  "buildInstructions options are deprecated and ignored: every build is strict",
                  { options: ["strictUpstreams"] },
               ],
            ]);
         } finally {
            warn.mockRestore();
         }
         expect(await used("build_instruction_destination")).toBe(2);
         expect(await used("strict_upstreams")).toBe(1);
      });

      it("logs the projects key's own warning, and none for another old setting name", () => {
         const warn = spyOn(logger, "warn");
         try {
            noteDeprecated("config:MCP_PORT", { count: 0 });
            noteDeprecated("config:projects", {
               count: 0,
               vars: { file: "publisher.config.json" },
            });
            expect(warn.mock.calls.map(([message]) => String(message))).toEqual(
               [
                  'publisher.config.json uses deprecated "projects" key; rename to "environments".',
               ],
            );
         } finally {
            warn.mockRestore();
         }
      });

      it("fills a warning's placeholders, and leaves a route's own braces", () => {
         const warn = spyOn(logger, "warn");
         try {
            noteDeprecated("package_patch", {
               count: 0,
               fields: { packageName: "sales" },
               vars: { packageName: "sales" },
            });
            expect(String(warn.mock.calls[0][0])).toBe(
               "PATCH .../packages/sales is deprecated and will be removed. To rebind a published version to a build manifest, use PUT .../packages/sales/versions/{version}/manifest; to change a package's content, publish it again, as a new version when versioning is on.",
            );
         } finally {
            warn.mockRestore();
         }
      });
   });
});
