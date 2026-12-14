// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A simulated build predicts the key checks a real build of the same rollup
 * records on its contract, no more and no fewer: a check on another
 * connection, or over the base's rows when the build stacks on a stored
 * upstream, is skipped by both.
 */

import { describe, expect, it } from "bun:test";
import { testFilePath, testSourceID } from "../../test_helpers/test_file_url";
import { checkRollupKeys } from "./run/instructed_build";
import type { RunPlan } from "./run/run_plan";
import { SimulationCache } from "./simulated_build";
import { predictKeys, ReadBudget } from "./simulation_facts";
import { packageRelativeSourceID } from "./text/read_text";

const PACKAGE = testFilePath("pkg");
const ROLLUP = testSourceID("by_region", "pkg", "model.malloy");
const BASE = testSourceID("orders", "pkg", "model.malloy");
const OTHER_SOURCE = testSourceID("regions", "pkg", "model.malloy");

const TABLE = {
   address: "addr-1",
   sourceID: ROLLUP,
   sourceName: "by_region",
   connectionName: "warehouse",
   dialect: "postgres",
   buildSQL: "SELECT region FROM orders GROUP BY 1",
   readSQL: "SELECT region FROM orders GROUP BY 1",
   columns: [],
   method: "described" as const,
};

/** A Postgres connection whose every key check finds nothing. */
const connection = {
   dialectName: "postgres",
   runSQL: async (sql: string) => ({
      rows: /AS "row"/.test(sql) ? [{ found: 0 }] : [],
      totalRows: 1,
   }),
};

const check = (keyColumn: string, connectionName: string | undefined) => ({
   keyColumn,
   connectionName,
   sql: `SELECT ${keyColumn} FROM t GROUP BY 1 HAVING count(*) > 1`,
});

/** A rollup with a check of each kind on its own connection, another, and none. */
function plan(overStoredBase: boolean): RunPlan {
   return {
      builds: [],
      connectionDigests: {},
      connections: new Map([
         ["warehouse", connection],
         ["other", connection],
      ]) as never,
      tables: {
         [ROLLUP]: {
            kind: "rollup",
            ...(overStoredBase
               ? { overStoredBase: { upstreamSourceIDs: [BASE] } }
               : {}),
            rollup: {
               baseSourceID: BASE,
               keyCheck: check("region", undefined),
               grainJoinKeyChecks: [
                  {
                     join: "here",
                     sourceID: OTHER_SOURCE,
                     ...check("a", "warehouse"),
                  },
                  {
                     join: "away",
                     sourceID: OTHER_SOURCE,
                     ...check("b", "other"),
                  },
                  {
                     join: "nowhere",
                     sourceID: OTHER_SOURCE,
                     ...check("c", undefined),
                  },
               ],
               parentKeyChecks: [
                  { sourceID: BASE, ...check("id", "warehouse") },
                  { sourceID: OTHER_SOURCE, ...check("rid", "warehouse") },
                  { sourceID: OTHER_SOURCE, ...check("xid", "other") },
                  { sourceID: OTHER_SOURCE, ...check("nid", undefined) },
               ],
            },
         },
      } as never,
   };
}

async function realKeys(
   runPlan: RunPlan,
   upstreamReuse?: "reused",
): Promise<string[]> {
   const keys = await checkRollupKeys(
      runPlan,
      { sourceID: ROLLUP, name: "by_region" },
      upstreamReuse ? { upstreamReuse } : {},
      connection as never,
      "warehouse",
      (sourceID) => packageRelativeSourceID(PACKAGE, sourceID),
   );
   return Object.keys(keys).sort();
}

async function simulatedKeys(runPlan: RunPlan): Promise<string[]> {
   const keys = await predictKeys(TABLE, runPlan, {
      packagePath: PACKAGE,
      cache: new SimulationCache(),
      note: () => {},
      budget: new ReadBudget(60_000, 15_000),
   });
   return keys.map((k) => k.contractKey).sort();
}

describe("a simulated build records the key checks the real build records", () => {
   it("only the checks on the rollup's own connection", async () => {
      const runPlan = plan(false);
      const real = await realKeys(runPlan);
      const relative = (id: string) => packageRelativeSourceID(PACKAGE, id);
      expect(real).toEqual(
         [
            "rollup:region",
            "grain_join:here.a",
            `parent:${relative(BASE)}.id`,
            `parent:${relative(OTHER_SOURCE)}.rid`,
         ].sort(),
      );
      expect(await simulatedKeys(runPlan)).toEqual(real);
   });

   it("none over the base's rows when the build stacks on its stored table", async () => {
      const runPlan = plan(true);
      const real = await realKeys(runPlan, "reused");
      const relative = (id: string) => packageRelativeSourceID(PACKAGE, id);
      expect(real).toEqual([`parent:${relative(OTHER_SOURCE)}.rid`]);
      expect(await simulatedKeys(runPlan)).toEqual(real);
   });
});
