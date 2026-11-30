// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A served-copy answer whose entry point carries a row-level gate is run as
 * the runnable `govern()` recompiles with the gate grafted on, reloaded
 * through the served copy's own runtime (`buildGraftedMaterializer`). Its
 * usage record must still name the destination generation that runtime runs
 * on, captured at prepare: a cutover between prepare and execute does not
 * move it (query_execution.ts `boundSource`).
 */
import { afterEach, describe, expect, it, spyOn } from "bun:test";
import * as path from "path";
import type { ModelMaterializer } from "@malloydata/malloy";
import { logger } from "../../logger";
import {
   loadAuthorizeModel,
   seededDuckdb,
} from "../../test_helpers/authorize_fixture";
import { governorOf } from "../../test_helpers/governor";
import type { GraftRuntime } from "../gate_classification";
import {
   servedCopyAlias,
   servedCopyConfig,
} from "../materialization/serve/served_copy_config";
import { registerDestinationGeneration } from "../served_copy_metering";
import { packageFiles } from "../materialization/text/package_files";
import { toMalloyConfig } from "../model_runtime";
import { overlayKeyOfPath } from "../overlay_key";
import { prepareAndRun } from "../query_execution";

const GIVENS = `##! experimental.givens
#(secure)
given: ORG :: string
`;
const gated = (table: string) => `${GIVENS}
#(access_filter) org_id = $ORG
source: gated is ${table} extend {}
`;
const QUERY = "\nrun: gated -> { select: id; order_by: id }";

describe("a grafted served-copy answer is metered with the generation it was prepared on", () => {
   const cleanups: (() => Promise<void>)[] = [];
   afterEach(async () => {
      for (const c of cleanups.splice(0)) await c();
   });

   it("keeps the prepare-time catalog through a cutover before execute", async () => {
      const alias = servedCopyAlias("credible");
      const live = await loadAuthorizeModel(gated("duckdb.table('accounts')"));
      cleanups.push(live.cleanup);
      expect(live.error).toBeUndefined();

      // The served copy: the same gated source, re-rooted on the destination
      // generation's copy of the table, read through its alias.
      const destination = await seededDuckdb();
      cleanups.push(() => destination.close());
      const generation = toMalloyConfig(new Map([["credible", destination]]));
      registerDestinationGeneration(
         generation,
         new Map([["credible", { connection: "credible", catalog: "legacy" }]]),
      );
      // Loaded as the serve path loads a served copy (passLoader): the
      // author's file, rewritten, at its own URL.
      const { runtime: servedRuntime, materializer: servedMM } =
         await packageFiles(
            live.dir,
            "m.malloy",
            servedCopyConfig(
               new Map([["duckdb", live.duckdb]]),
               generation,
               new Set(["credible"]),
               new Set(["credible"]),
            ),
         ).loadModel(
            new Map([
               [
                  overlayKeyOfPath(path.join(live.dir, "m.malloy")),
                  gated(`${alias}.table('accounts')`),
               ],
            ]),
         );
      const servedModel = await servedMM.getModel();
      const routed = servedMM.loadRestrictedQuery(QUERY);

      const governor = governorOf(live.model);
      const liveMM = (
         live.model as unknown as { modelMaterializer: ModelMaterializer }
      ).modelMaterializer;
      const givens = { ORG: "org1" };
      const { runnable: governed } = await governor.govern(
         {
            givens,
            recompile: (mm: ModelMaterializer) => mm.loadRestrictedQuery(QUERY),
            graftScope: {
               modelDef: servedModel._modelDef,
               materializer: servedMM,
               cacheScope: "served-test",
               runtime: servedRuntime as unknown as GraftRuntime,
            },
            routedPastEntryPointGate: true,
         },
         { runnable: routed, live: liveMM.loadRestrictedQuery(QUERY) },
      );
      // The gate was grafted: what runs is a recompile, not the routed compile.
      expect(governed === (routed as unknown)).toBe(false);

      let current: string | undefined = "legacy";
      const prepare = governed.getPreparedResult.bind(governed);
      governed.getPreparedResult = async (options) => {
         const prepared = await prepare(options);
         current = "cutover";
         return prepared;
      };
      const spy = spyOn(logger, "info");
      try {
         const run = await prepareAndRun(
            governed,
            { givens },
            {
               abortSignal: undefined,
               maxRows: 100,
               queryMetadata: () => undefined,
               usage: {
                  source: (n: string) =>
                     n === alias && current !== undefined
                        ? { connection: "credible", catalog: current }
                        : undefined,
                  environment: "e",
                  package: "p",
               },
            },
         );
         // The gate filtered: org1's three rows only.
         expect(run.result.data.rowCount).toBe(3);
         run.usage?.emit(1);
         const records = (
            spy.mock.calls as unknown as [unknown, Record<string, unknown>][]
         )
            .filter((c) => c[0] === "statement_usage")
            .map((c) => c[1]);
         expect(records).toHaveLength(1);
         expect(records[0]).toMatchObject({
            connection: "credible",
            catalog: "legacy",
            surface: "serve",
            rows: 3,
            status: "ok",
         });
      } finally {
         spy.mockRestore();
      }
   });
});
