// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A serve verdict never reads `serves` from a served copy that has not
 * judged. Several things drop a model's compiled served copy without
 * compiling it again: a storage-destination list change and a DuckLake
 * destination reopened (the environment invalidates every compiled leg),
 * the destinations attached again (a version load or reload), and a rebind
 * of the same bindings, whose commit skips the compile. Before, the verdict
 * of a source the dropped copy declined fell through to `serves`, its
 * `served-copy-not-served` warning vanished, and only a query (which
 * compiles its own copy) brought them back, while every query on it still
 * answered live.
 *
 * Through a real package, on DuckDB with a DuckDB `lake` destination:
 * `d_stored` joins a source the served copy moves to `lake`, so the copy
 * declines it (`cross_connection_join`); `crm_current` and `carriers_copy`
 * serve. After each invalidation, at once and again once the copy compiled
 * again (on its own, with no query), the verdicts (as `/status` reads them),
 * the materialization summary and the package warnings (as the package GET
 * reads them) still say `d_stored` is live for `served_copy`, and its query
 * is still answered live.
 */

import { afterAll, beforeAll, describe, expect, it, spyOn } from "bun:test";
import { Model } from "../../src/service/model";
import {
   freshLoadPool,
   LAKE,
   type LoadedFixture,
   loadFixture,
} from "../../src/test_helpers/conformance/package_runner";
import { installSettings } from "../../src/test_helpers/settings_env";

const DATA = {
   "accounts.csv":
      "id,account_name,region\n1,acme,east\n2,globex,west\n3,initech,east\n",
   "deals.csv":
      "deal_id,account_id,amount\n10,1,100.0\n11,1,5.0\n12,2,300.0\n13,3,50.0\n14,9,75.0\n",
   "carriers.csv": "code,region\nAA,east\nUA,west\nDL,east\n",
};

const MODEL = `##! experimental { persistence }
#@ persist name="crm_current" storage="${LAKE}"
source: crm_current is duckdb.table('accounts.csv') -> { select: * } extend {
  primary_key: id
}

#@ persist name="d_stored"
source: d_stored is duckdb.table('deals.csv') -> { select: * } extend {
  primary_key: deal_id
  join_one: cur is crm_current with account_id
  dimension: cur_name is cur.account_name
  rename: account_name is cur_name
  measure: deal_total is amount.sum()
}

#@ persist name="carriers_copy" storage="${LAKE}"
source: carriers_copy is duckdb.table('carriers.csv') -> { select: * } extend {
  measure: carrier_count is count()
}
`;

const D_STORED =
   "run: d_stored -> { group_by: account_id; aggregate: deal_total; order_by: account_id }";
const CRM =
   "run: crm_current -> { group_by: region; aggregate: n is count(); order_by: region }";

describe("serve verdicts after a served copy is dropped", () => {
   let restore: () => void;
   let loader: Awaited<ReturnType<typeof loadFixture>> | undefined;
   let fixture: LoadedFixture | undefined;

   beforeAll(async () => {
      restore = installSettings({ env: {} }).restore;
      await freshLoadPool();
      loader = await loadFixture({ "m.malloy": MODEL, ...DATA });
      fixture = await loader.bind();
   }, 600_000);
   afterAll(async () => {
      await fixture?.dispose();
      await loader?.dispose().catch(() => {});
      restore?.();
      await freshLoadPool();
   });

   const mz = () => fixture!.pkg.materialization();

   /** What `/status`, the package GET and a query say of each source now. */
   function expectDeclinedStill(stage: string) {
      const verdicts = mz().serveVerdicts();
      const of = (name: string) => verdicts.find((v) => v.sourceName === name);
      expect([stage, of("d_stored")?.verdict, of("d_stored")?.reason]).toEqual([
         stage,
         "live",
         "served_copy",
      ]);
      expect([stage, of("d_stored")?.notServedIn?.[0]?.reasons[0]]).toEqual([
         stage,
         "cross_connection_join",
      ]);
      for (const name of ["crm_current", "carriers_copy"]) {
         expect([stage, name, of(name)?.verdict]).toEqual([
            stage,
            name,
            "serves",
         ]);
      }
      const summary = mz().servingSummary(verdicts);
      expect([
         stage,
         summary?.items.find((i) => i.name === "d_stored")?.serves,
      ]).toEqual([stage, "live"]);
      const warned = (fixture!.pkg.getPackageMetadata().warnings ?? [])
         .filter(
            (w) =>
               w.code === "served-copy-not-served" && w.subject === "d_stored",
         )
         .map((w) => w.reason);
      expect([stage, warned]).toContainEqual(
         expect.arrayContaining(["cross_connection_join"]),
      );
   }

   /** Every model's served copy compiled again on its own, with no query. */
   async function settled(stage: string) {
      const deadline = Date.now() + 30_000;
      const models = fixture!.pkg
         .getModelPaths()
         .map((p) => fixture!.pkg.getModel(p)!);
      while (models.some((m) => m.servedCopyStale())) {
         if (Date.now() > deadline) {
            throw new Error(`${stage}: the served copy never compiled again`);
         }
         await new Promise((r) => setTimeout(r, 20));
      }
   }

   async function expectAnswers(stage: string) {
      const d = await fixture!.run("m.malloy", D_STORED);
      const c = await fixture!.run("m.malloy", CRM);
      expect([stage, "answer" in d && d.answer.servedBy]).toEqual([
         stage,
         "live",
      ]);
      // Answered, and not live: a destination that failed to reopen fails
      // here, at its own stage, rather than as a later verdict.
      expect([
         stage,
         "answer" in c ? c.answer.servedBy !== "live" : c.error,
      ]).toEqual([stage, true]);
   }

   async function afterInvalidation(stage: string, drop: () => unknown) {
      await drop();
      expectDeclinedStill(`${stage}, at once`);
      await settled(stage);
      expectDeclinedStill(`${stage}, compiled again`);
      await expectAnswers(stage);
      expectDeclinedStill(`${stage}, after its queries`);
   }

   it("declines d_stored after the bind", () => {
      expect(fixture?.buildErrors).toEqual({});
      expectDeclinedStill("bound");
   });

   it("after a storage-destination list change or a DuckLake reopen (every compiled leg invalidated)", async () => {
      await afterInvalidation("invalidated", () =>
         mz().invalidateCompiledLegs(),
      );
   }, 120_000);

   it("after the destinations are attached again (a version load or reload)", async () => {
      const current = (
         mz() as unknown as {
            serveDestinationConfig: () => ReturnType<
               Parameters<ReturnType<typeof mz>["setServeDestinationConfig"]>[0]
            >;
         }
      ).serveDestinationConfig;
      await afterInvalidation("re-attached", () =>
         mz().setServeDestinationConfig(() => current()),
      );
   }, 120_000);

   it("after the destination is reopened in place", async () => {
      await afterInvalidation("reopened", () =>
         loader!.reconfigureLake(undefined),
      );
   }, 120_000);

   it("recompiles after an invalidation without reading the warehouse's string capabilities again", async () => {
      const refresh = spyOn(Model.prototype, "refreshStringCapabilities");
      try {
         await afterInvalidation("no capability read", () =>
            mz().invalidateCompiledLegs(),
         );
         expect(refresh).not.toHaveBeenCalled();
      } finally {
         refresh.mockRestore();
      }
   }, 120_000);

   it("after a rebind of the same tables, whose commit skips the compile", async () => {
      await afterInvalidation("rebound", async () => {
         mz().invalidateCompiledLegs();
         await fixture!.rebind();
      });
   }, 120_000);
});
