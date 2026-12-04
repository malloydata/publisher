// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A `storage=` build never reads a connection its package binds extracts
 * into: the passthrough reads the source's connection as the environment
 * configures it, not through the binding, so it would read the database's
 * own `main.<target>` with none of the binding's checks. The build refuses
 * such a source alone (a run records the refusal and goes on), before any
 * connection is resolved; a run's environment carries the package's targets.
 */

import { describe, expect, it } from "bun:test";
import { MaterializationEligibilityError } from "../../errors";
import {
   withChainBuildText,
   type BuildEnvironment,
} from "../materialization/run/build_upstreams";
import {
   refuseStorageOverExtractBinding,
   StorageBuildStrategy,
} from "../materialization/run/storage_build_strategy";

const SOURCE = { connectionName: "credible", name: "orders_daily" };

describe("a storage= build over an extract binding", () => {
   it("is refused on a connection the package extracts into", async () => {
      const refusal = await refuseStorageOverExtractBinding(
         { extractTargetsOf: async () => new Set(["orders"]) },
         SOURCE,
      ).catch((e: unknown) => e);
      expect(refusal).toBeInstanceOf(MaterializationEligibilityError);
      expect((refusal as MaterializationEligibilityError).reason).toBe(
         "storage_source_unsupported",
      );
      expect(String((refusal as Error).message)).toBe(
         "'orders_daily' cannot be built into a storage destination from 'credible': it is one its package extracts into (credible.orders), and a storage= build reads it through the environment's connection, not the package's binding. It answers from the package's model.",
      );
   });

   it("is refused when the package's declarations cannot be read", async () => {
      const refusal = await refuseStorageOverExtractBinding(
         { extractTargetsOf: async () => "every" as const },
         SOURCE,
      ).catch((e: unknown) => e);
      expect(refusal).toBeInstanceOf(MaterializationEligibilityError);
      expect(String((refusal as Error).message)).toContain(
         "#(extract) declarations cannot be read",
      );
   });

   it("builds on any other connection, and where the environment carries no targets", async () => {
      await refuseStorageOverExtractBinding(
         { extractTargetsOf: async () => new Set() },
         SOURCE,
      );
      await refuseStorageOverExtractBinding({}, SOURCE);
   });

   it("is told the package's targets by the run's environment", async () => {
      const asked: string[] = [];
      const scoped: BuildEnvironment = withChainBuildText<BuildEnvironment>(
         {
            getApiConnection: () => {
               throw new Error("unused");
            },
            getStorageDestination: () => {
               throw new Error("unused");
            },
            getEnvironmentPath: () => "/",
            getEnvironmentName: () => "e",
         },
         {
            chainBuildText: () => ({ declined: "unused", code: "unused" }),
            getPackagePath: () => "/pkg",
            extractTargetsOf: async (name: string) => {
               asked.push(name);
               return new Set(name === "credible" ? ["orders"] : []);
            },
         } as unknown as Parameters<typeof withChainBuildText>[1],
      );
      expect(
         await refuseStorageOverExtractBinding(scoped, SOURCE).catch(
            (e: unknown) => e,
         ),
      ).toBeInstanceOf(MaterializationEligibilityError);
      await refuseStorageOverExtractBinding(scoped, {
         connectionName: "pg",
         name: "x",
      });
      expect(asked).toEqual(["credible", "pg"]);
   });

   it("refuses the build itself, through a run's environment, before it resolves the source connection", async () => {
      let resolved = false;
      const environment = withChainBuildText<BuildEnvironment>(
         {
            getApiConnection: () => {
               resolved = true;
               throw new Error("the source connection is never resolved");
            },
            getStorageDestination: () =>
               ({ name: "credible", type: "ducklake" }) as never,
            getEnvironmentPath: () => "/",
            getEnvironmentName: () => "e",
         },
         {
            chainBuildText: () => ({ declined: "unused", code: "unused" }),
            getPackagePath: () => "/pkg",
            extractTargetsOf: async (name: string) =>
               new Set(name === "credible" ? ["orders"] : []),
         } as unknown as Parameters<typeof withChainBuildText>[1],
      );
      const refusal = await new StorageBuildStrategy()
         .build({
            persistSource: SOURCE,
            instruction: {
               sourceEntityId: "e1",
               physicalTableName: "t",
               destination: "credible",
            },
            environment,
            lift: {},
            manifest: {},
            storedBuildSQL: "SELECT 1",
            buildSQL: "SELECT 1",
            builtEntries: {},
            dependsOnStorageUpstream: false,
         } as unknown as Parameters<StorageBuildStrategy["build"]>[0])
         .catch((e: unknown) => e);
      expect(refusal).toBeInstanceOf(MaterializationEligibilityError);
      expect(resolved).toBe(false);
   });
});
