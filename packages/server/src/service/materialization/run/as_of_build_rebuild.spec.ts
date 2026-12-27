// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A table stored as of its build (a v1 `#(materialize)`, or a `#(materialize)`
 * source whose query reads the current time) is rebuilt on every run: a run without `forceRefresh` that
 * finds its table unchanged since the last run still builds it, while a
 * neighbour that reads no clock (or reads it only in its own extend block)
 * is carried forward as before. Compiled from a real package, so the plan's
 * own `asOfBuild` decides it.
 */

import { contractFor } from "../../../test_helpers/contract_fixture";
import { afterEach, describe, expect, it } from "bun:test";
import { tempBuildPlanPackages } from "../../../test_helpers/incremental_test_harness";
import type { ManifestEntry } from "../domain/types";
import { deriveSelfInstructions } from "./run_instructions";
import { compileRunPlan } from "./run_plan";

const packages = tempBuildPlanPackages();
afterEach(async () => {
   await packages.cleanup();
});

const MODEL = `##! experimental.persistence
source: ev is duckdb.sql("SELECT 1 AS id, TIMESTAMP '2001-01-01' AS ts")

#(materialize) name="last7"
source: last7 is ev -> { where: ts ~ f'last 7 days'; select: * }

#(materialize) name="past"
source: past is ev -> { where: ts < now; select: * }

#(materialize) name="own"
source: own is ev -> { select: * } extend { where: ts < now }

#(materialize) name="plain"
source: plain is ev -> { select: * }
`;

const MATERIALIZE_MODEL = `source: ev is duckdb.sql("SELECT 1 AS id, TIMESTAMP '2001-01-01' AS ts")

#(materialize) name="last7"
source: last7 is ev -> { where: ts ~ f'last 7 days'; select: * }

#(materialize) name="past"
source: past is ev -> { where: ts < now; select: * }

#(materialize) name="own"
source: own is ev extend { where: ts >= now - 7 days }

#(materialize) name="plain"
source: plain is ev -> { select: * }
`;

describe("a run over a table stored as of its build", () => {
   it.each([
      ["#(materialize)", MODEL],
      ["#(materialize)", MATERIALIZE_MODEL],
   ])(
      "rebuilds it on every run and carries the rest forward (%s)",
      async (_, model) => {
         const pkg = await packages.create({ "m.malloy": model });
         const { runPlan: compiled, packagePlan } = await compileRunPlan(pkg);
         const byName = Object.fromEntries(
            Object.entries(compiled.tables).map(([sourceID, t]) => [
               t.source.name,
               sourceID,
            ]),
         );
         expect(Object.keys(compiled.asOfBuild ?? {}).sort()).toEqual(
            [byName.last7, byName.past].sort(),
         );
         // A host that reuses a ready table by its address reads the flag.
         const flagged = Object.entries(packagePlan.plan?.sources ?? {})
            .filter(([, entry]) => entry.asOfBuild === true)
            .map(([sourceID]) => sourceID)
            .sort();
         expect(flagged).toEqual([byName.last7, byName.past].sort());
         // The first run: everything builds.
         const first = deriveSelfInstructions(compiled, undefined, {});
         expect(first.instructions.length).toBe(4);
         const prior: Record<string, ManifestEntry> = Object.fromEntries(
            first.instructions.map((i) => [
               i.sourceEntityId,
               {
                  sourceEntityId: i.sourceEntityId,
                  physicalTableName: i.physicalTableName,
                  contract: contractFor(),
                  connectionName: "duckdb",
               } as ManifestEntry,
            ]),
         );
         // The next run, nothing changed: only the as-of-build tables rebuild.
         const next = deriveSelfInstructions(compiled, undefined, prior);
         const rebuilt = next.instructions
            .map((i) => i.physicalTableName)
            .sort();
         const carried = Object.values(next.carried)
            .map((e) => e.physicalTableName)
            .sort();
         expect(rebuilt).toEqual(["last7", "past"]);
         expect(carried).toEqual(["own", "plain"]);
      },
   );
});
