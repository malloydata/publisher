// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * An extract over a stored source builds from its query routed over the
 * stored tables (`Package.storedReadOf` → `Model.routeOverStoredTables` →
 * `ModelServing.compileStoredRoute`). A build has no caller, so that route
 * is governed in the build context (`QueryGovernor.governBuild`), which
 * fails closed: a query that carries a gate or reads a given is refused as
 * `extract-caller-dependent`, never routed to SQL that would fill a table
 * with rows some caller may not read (rule K-1, decision K-6:
 * docs/materialization-architecture.md, "Policy over data").
 *
 * The extract scan refuses such a query at load, before any build; these
 * cases call the route directly, so the scan never sees them: governance is
 * the only thing between a gated query and its build SQL here. The gated
 * source's stored table serves it (its own gate kept, G3), so with the
 * governance removed the route answers SQL over that table, unfiltered,
 * and the gated case fails.
 */

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { installSettings } from "../../../src/test_helpers/settings_env";
import {
   freshLoadPool,
   type LoadedFixture,
   loadFixture,
} from "../../../src/test_helpers/conformance/package_runner";
import type { PlannedExtract } from "../../../src/service/materialization/domain/extract_generation";
import type { ManifestEntry } from "../../../src/service/materialization/domain/types";
import { DATA_FILES, RAW_MODEL } from "./conformance/data";

const MODEL = `##! experimental { givens }
import "raw.malloy"

given: REGIONS :: string[]
given: ROLE :: string
given: STATUS :: string is 'placed'

#(access_filter) region in $REGIONS
#(materialize) name="k1_gated"
source: gated is orders_raw -> {
  select: id, region, status, amount
} extend {
  measure: n is count()
}

#(authorize) $ROLE = 'admin'
#(materialize) name="k1_locked"
source: locked is orders_raw -> { select: id, region } extend {
  measure: n is count()
}

#(materialize) name="k1_plain"
source: plain is orders_raw -> {
  select: id, region, status, amount
} extend {
  measure: n is count()
}
`;

describe("an extract's route over stored tables is governed as a build", () => {
   let restore: () => void = () => {};
   let loader: Awaited<ReturnType<typeof loadFixture>>;
   let fixture: LoadedFixture;

   beforeAll(async () => {
      restore = installSettings({ env: {} }).restore;
      await freshLoadPool();
      loader = await loadFixture({
         ...DATA_FILES,
         "raw.malloy": RAW_MODEL,
         "m.malloy": MODEL,
      });
      fixture = await loader.bind();
   }, 180_000);
   afterAll(async () => {
      await loader?.dispose();
      restore();
   });

   /** The bound tables as a run's manifest records them. */
   const runEntries = (): Record<string, ManifestEntry> =>
      Object.fromEntries(
         Object.entries(fixture.database).map(([id, entry]) => [
            id,
            {
               ...entry,
               physicalTableName: entry.tableName,
               builtAt: entry.dataAsOf,
            } as unknown as ManifestEntry,
         ]),
      );

   /** The route an extract declared as `query` would build from. */
   const routed = (query: string) =>
      fixture.pkg.storedReadOf(
         {
            modelPath: "m.malloy",
            queryExpression: query,
         } as unknown as PlannedExtract,
         runEntries(),
      );

   it("serves every table it reads (the fixture's own check)", () => {
      expect(fixture.verdicts).toEqual(
         expect.arrayContaining([
            "gated:serves",
            "locked:serves",
            "plain:serves",
         ]),
      );
   });

   it("routes an ungated query to SQL over its stored table", async () => {
      const answered = await routed(
         "plain -> { group_by: region; aggregate: n }",
      );
      expect("sql" in answered).toBe(true);
      if ("sql" in answered) {
         expect(answered.sql).toContain("k1_plain");
         expect(answered.reads.size).toBe(1);
      }
   });

   for (const [name, query, says] of [
      [
         "a row filter on its source",
         "gated -> { group_by: region; aggregate: n }",
         /carries a gate/,
      ],
      [
         "a lock on its source",
         "locked -> { group_by: region; aggregate: n }",
         /carries a gate/,
      ],
      [
         "a given its own text reads",
         "plain -> { where: status = $STATUS; group_by: region; aggregate: n }",
         /reads a given/,
      ],
   ] as const) {
      it(`refuses, never routes, a query with ${name}`, async () => {
         const answered = await routed(query);
         expect(answered).toEqual({
            notAnswered: expect.stringMatching(says),
            code: "extract-caller-dependent",
         });
      });
   }
});
