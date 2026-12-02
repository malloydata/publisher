// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A `storage=` manifest entry named after a source that has left the plan.
 * A content address does not include its source's name, so an entry can hold
 * a current source's table under a name the plan no longer has: a source
 * renamed with its SQL unchanged, one of two sources sharing an address
 * deleted, or (before 0.18.7) an extension that only inherited `#@ persist`
 * planned at its base's address.
 *
 * - The bind reads an entry only under the name it records. It neither
 *   throws nor fails the package, and declines nothing (no warning): the
 *   entry is logged at info as another definition's table, and the source at
 *   its address answers live.
 * - The next auto-run that carries the table records it under the source the
 *   plan holds at its address (`underHolder` in run/run_instructions.ts): the first there in
 *   build order, the one a rebuild would record. Only the name moves, and the
 *   bind then serves it. An entry where anything else could differ is
 *   carried as it is, and its source answers live until a rebuild.
 *
 * tests/component/carried_entry_restamp.component.spec.ts runs the rename and
 * the deleted twin through a real build, reload and rebind.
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
import { deriveSelfInstructions, underHolder } from "./run/run_instructions";

const ADDRESS = "aa11aa11aa11aa11aa11";

/** The base's table, recorded under `sourceName`. */
const entry = (sourceName: string): ManifestEntry =>
   ({
      sourceName,
      sourceEntityId: ADDRESS,
      connectionName: "duckdb",
      storageDestinationName: "lake",
      physicalTableName: "pa__m__deals__p0123abcd",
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

      /** `#@ persist storage="lake"` sources at ADDRESS, in this build order. */
      const compiled = (...names: string[]) =>
         compiledWith(
            Object.fromEntries(
               names.map((name) => [
                  name,
                  fakeSource({
                     name,
                     sourceEntityId: ADDRESS,
                     annotationFields: { storage: "lake" },
                  }),
               ]),
            ),
            [names],
         );
      /** The entry a run carries for ADDRESS, having built nothing. */
      const carry = (
         plan: ReturnType<typeof compiled>,
         prior: ManifestEntry,
      ) => {
         // A run names its tables as a server's does: a readable name an
         // earlier run gave the address is kept, whichever source holds it.
         const r = deriveSelfInstructions(
            plan,
            undefined,
            { [ADDRESS]: prior },
            undefined,
            { environmentName: "e1", packageName: "pa" },
         );
         expect(r.instructions).toEqual([]);
         return r.carried[ADDRESS];
      };

      it("carries the table under the #@ persist source at its address: only the name moves", () => {
         const prior = entry("deals");
         expect(carry(compiled("deals_base"), prior)).toEqual({
            ...prior,
            sourceName: "deals_base",
         });
      });

      it("several sources at the address: the first in build order, the one a rebuild would record", () => {
         expect(carry(compiled("deals_b", "deals_a"), entry("deals"))).toEqual({
            ...entry("deals"),
            sourceName: "deals_b",
         });
         expect(carry(compiled("deals_a", "deals_b"), entry("deals"))).toEqual({
            ...entry("deals"),
            sourceName: "deals_a",
         });
      });

      it("keeps the name of an entry naming a source the plan holds, wherever it is planned", () => {
         const plan = compiled("deals_base");
         plan.tables.deals = {
            kind: "persist",
            source: fakeSource({
               name: "deals",
               sourceEntityId: "elsewhere",
               annotationFields: { storage: "lake" },
            }),
         };
         expect(carry(plan, entry("deals"))?.sourceName).toBe("deals");
      });

      describe("carries an entry as it is where more than its name could differ", () => {
         it("a database entry, which the bind reads by its address whatever it names", () => {
            const plan = compiledWith(
               {
                  deals_base: fakeSource({
                     name: "deals_base",
                     sourceEntityId: ADDRESS,
                  }),
               },
               [["deals_base"]],
            );
            const { storageDestinationName: _destination, ...prior } =
               entry("deals");
            expect(carry(plan, prior as ManifestEntry)).toEqual(prior);
         });

         it("an entry that is not a #@ persist table's", () => {
            for (const origin of ["materialize", "rollup", "view", "query"]) {
               const prior = { ...entry("deals"), origin } as ManifestEntry;
               expect(carry(compiled("deals_base"), prior)).toEqual(prior);
            }
         });

         it("a holder that is not a #@ persist source", () => {
            const plan = compiled("deals_base");
            plan.tables.deals_base = {
               ...plan.tables.deals_base,
               kind: "materialize",
            } as (typeof plan.tables)[string];
            const prior = entry("deals");
            expect(carry(plan, prior)).toEqual(prior);
         });

         it("an entry on another connection", () => {
            const prior = { ...entry("deals"), connectionName: "other" };
            expect(carry(compiled("deals_base"), prior)).toEqual(prior);
         });

         it("an incremental table's entry, whose state is its source's", () => {
            const prior = { ...entry("deals"), refresh: "none" as const };
            expect(carry(compiled("deals_base"), prior)).toEqual(prior);
         });

         it("an entry carrying an incremental ledger without a refresh, as a host may write one", () => {
            const prior = {
               ...entry("deals"),
               ledger: { coveredThrough: "2026-01-01" },
            } as ManifestEntry;
            expect(carry(compiled("deals_base"), prior)).toEqual(prior);
         });

         // Unreachable through a run: `TablePlan` gives a `persist` table no
         // `rollup`, so the helper's kind check already excludes one. Its
         // rollup guard is defence in depth, held here directly.
         it("a holder whose table plan carries a rollup, whatever its kind says", () => {
            const plan = compiled("deals_base");
            plan.tables.deals_base = {
               ...plan.tables.deals_base,
               rollup: {},
            } as unknown as (typeof plan.tables)[string];
            const prior = entry("deals");
            expect(
               underHolder(prior, plan.tables.deals_base.source, plan),
            ).toEqual(prior);
            // The same holder without it is re-stamped.
            expect(
               underHolder(
                  prior,
                  compiled("deals_base").tables.deals_base.source,
                  compiled("deals_base"),
               ).sourceName,
            ).toBe("deals_base");
         });
      });

      it("rebuilds it under the source's own address on a forced refresh", () => {
         const r = deriveSelfInstructions(
            compiled("deals_base"),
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
