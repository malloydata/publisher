// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A `storage=` manifest entry named after a source that has left the plan.
 * Before 0.18.7 an extension that only inherited `#@ persist` was planned at
 * its base's content address, so a manifest written then can record the
 * base's table under the extension's name. The bind reads an entry only
 * under the name it records, so such an entry is not served under the base:
 *
 * - the bind neither throws nor fails the package, and declines nothing (no
 *   warning): the entry is logged at info as another definition's table, and
 *   the base answers live;
 * - a later auto-run carries that entry as it is while its table is current,
 *   so the base keeps answering live until the table is rebuilt (a forced
 *   refresh, or anything else that rebuilds it), which records it under the
 *   base's own name, and the bind then serves it.
 *
 * Nothing in this path can serve a table under a source whose plan did not
 * record it.
 */

import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import * as sinon from "sinon";
import { logger } from "../../logger";
import { contractFor } from "../../test_helpers/contract_fixture";
import {
   compiledWith,
   fakeSource,
   makeBuildPlan,
   makePlanOutcome,
   okWorkerPlan,
} from "../../test_helpers/materialization_test_fixtures";
import { installSettings } from "../../test_helpers/settings_env";
import type { BuildPlan, ManifestEntry } from "./domain/types";
import { PackageMaterialization } from "./package_materialization";
import { deriveSelfInstructions } from "./run/run_instructions";

const ADDRESS = "aa11aa11aa11aa11aa11";

/** The base's table, recorded under `sourceName`. */
const entry = (sourceName: string): ManifestEntry =>
   ({
      sourceName,
      sourceEntityId: ADDRESS,
      connectionName: "duckdb",
      storageDestinationName: "lake",
      physicalTableName: "deals_base",
      schema: [{ name: "x", type: "INTEGER" }],
      contract: contractFor(),
   }) as unknown as ManifestEntry;

describe("a manifest entry named after a source that left the plan", () => {
   describe("the bind", () => {
      let warn: sinon.SinonStub;
      let info: sinon.SinonStub;
      beforeEach(() => {
         warn = sinon.stub(logger, "warn");
         info = sinon.stub(logger, "info");
      });
      afterEach(() => {
         warn.restore();
         info.restore();
      });

      const plan: BuildPlan = makeBuildPlan({
         graphs: [
            {
               connectionName: "duckdb",
               nodes: [[{ sourceID: "deals_base@m.malloy", dependsOn: [] }]],
            },
         ],
         sources: {
            "deals_base@m.malloy": {
               name: "deals_base",
               sourceID: "deals_base@m.malloy",
               connectionName: "duckdb",
               dialect: "duckdb",
               sourceEntityId: ADDRESS,
               origin: "persist",
               sql: "SELECT 1",
               columns: [],
            },
         } as BuildPlan["sources"],
      });

      async function bound(sourceName: string) {
         const m = new PackageMaterialization({
            packageName: () => "pkg",
            versionId: () => undefined,
            metadata: () => ({}) as never,
            models: () => new Map(),
            modelPolicy: () => ({ setServingResolvers: () => {} }) as never,
            packagePath: () => "/pkg",
            malloyConfig: () => ({}) as never,
            connection: async () => ({}) as never,
            buildPlanPackage: {} as never,
            publishedSurface: () => undefined,
         });
         await m.applyLoadBuildPlan(
            okWorkerPlan(
               makePlanOutcome({
                  plan,
                  sourceEligibility: {
                     eligible: ["deals_base@m.malloy"],
                     refused: {},
                  },
               }),
            ),
         );
         m.bind({ storage: { [ADDRESS]: entry(sourceName) } });
         return m.bindingState().storageServeBindings;
      }

      it("does not serve it under the #@ persist source at its address: that source answers live, with no error or warning", async () => {
         expect(await bound("deals")).toEqual([]);
         expect(warn.called).toBe(false);
         const live = info
            .getCalls()
            .filter(
               (c) =>
                  c.args[0] ===
                  "Serving a source live: its stored table was built from another definition",
            );
         expect(live.map((c) => c.args[1].sourceName)).toEqual(["deals"]);
      });

      it("serves the same table once it is recorded under that source's own name", async () => {
         expect((await bound("deals_base")).map((b) => b.sourceName)).toEqual([
            "deals_base",
         ]);
      });
   });

   describe("the next auto-run", () => {
      let restore: () => void;
      beforeEach(() => {
         ({ restore } = installSettings({ env: {} }));
      });
      afterEach(() => restore());

      const compiled = () =>
         compiledWith(
            {
               deals_base: fakeSource({
                  name: "deals_base",
                  sourceEntityId: ADDRESS,
                  annotationFields: { storage: "lake" },
               }),
            },
            [["deals_base"]],
         );

      it("carries the entry as it is recorded while its table is current, so the source keeps answering live", () => {
         const r = deriveSelfInstructions(compiled(), undefined, {
            [ADDRESS]: entry("deals"),
         });
         expect(r.instructions).toEqual([]);
         expect(r.carried[ADDRESS]?.sourceName).toBe("deals");
      });

      it("rebuilds it under the source's own address on a forced refresh, which the bind then serves", () => {
         const r = deriveSelfInstructions(
            compiled(),
            undefined,
            { [ADDRESS]: entry("deals") },
            undefined,
            undefined,
            { forceRefresh: true },
         );
         expect(r.carried).toEqual({});
         expect(r.instructions.map((i) => i.sourceEntityId)).toEqual([ADDRESS]);
      });
   });
});
