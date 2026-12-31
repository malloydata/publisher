// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * R4 for a `#(materialize)` table holding record (struct) columns: every
 * struct column is stored, and a query selecting, grouping, filtering or
 * unnesting through one is served from the table, equal to live.
 *
 * Gates and givens over struct fields hold on the table as live: a source
 * whose `#(access_filter)` reads a stored struct's field scopes each caller
 * to its own rows from the table, a view whose given filters a struct field
 * is served per caller, and a caller with no given is refused.
 */

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { AccessDeniedError } from "../../../src/errors";
import { installSettings } from "../../../src/test_helpers/settings_env";
import {
   buildScenario,
   disposeScenarios,
   rowDifference,
   type R4Fixture,
} from "./harness";

const SEED = [
   `CREATE TABLE ex AS SELECT * FROM (VALUES
      (1, 'acme', 1.5, {'category': 'mobile', 'os': 'ios'}, {'country': 'US', 'loc': {'city': 'nyc'}}, {'tags': ['x', 'y'], 'src': 'ads'}, {'org': 'acme', 'tier': 'gold'}),
      (2, 'acme', 2.5, {'category': 'desktop', 'os': 'mac'}, {'country': 'US', 'loc': {'city': 'sf'}}, {'tags': ['y'], 'src': 'mail'}, {'org': 'acme', 'tier': 'silver'}),
      (3, 'globex', 3.5, {'category': 'mobile', 'os': 'android'}, {'country': 'FR', 'loc': {'city': 'paris'}}, {'tags': ['x', 'z'], 'src': 'ads'}, {'org': 'globex', 'tier': 'gold'}),
      (4, 'globex', 4.5, NULL, {'country': 'FR', 'loc': NULL}, {'tags': []::VARCHAR[], 'src': NULL}, {'org': 'globex', 'tier': NULL})) AS t(id, org, amount, device, geo, params, acct)`,
];

async function failure(run: () => Promise<unknown>): Promise<unknown> {
   try {
      await run();
   } catch (error) {
      return error;
   }
   return undefined;
}

const GATED_MODEL = `##! experimental { givens }
given: ORG :: string
given: OS :: string

#(access_filter) acct.org = $ORG
#(materialize)
source: gated is duckdb.table('ex') extend {
  primary_key: id
  measure: n is count()
}

#(materialize)
source: by_os is duckdb.table('ex') extend {
  primary_key: id
  measure: n is count()
  view: for_os is { where: device.os = $OS; aggregate: n }
}
`;

describe("struct gates: a gate over a struct field live, and a view's given over one from the table", () => {
   let fixture: R4Fixture;
   let restore: () => void;
   beforeAll(async () => {
      restore = installSettings({
         env: {},
      }).restore;
      fixture = await buildScenario({
         files: { "m.malloy": GATED_MODEL },
         seedSql: SEED,
         materialize: true,
      });
   }, 120_000);
   afterAll(async () => {
      restore();
      await disposeScenarios();
   });

   it("re-roots both sources", async () => {
      expect(await fixture.servedCopyProblems()).toEqual([]);
   });

   it("scopes each caller to its own rows by a struct field, live: a rule reads whole columns only", async () => {
      for (const [org, n] of [
         ["acme", 2],
         ["globex", 2],
      ] as const) {
         const run = await fixture.run({
            name: org,
            malloy:
               "run: gated -> { group_by: device.os; aggregate: n, total is amount.sum(); order_by: os }",
            givens: { ORG: org },
         });
         expect(rowDifference(run.live, run.served)).toBeUndefined();
         expect(run.served.reduce((t, r) => t + Number(r.n), 0)).toBe(n);
         expect(run.servedFrom).toBeNull();
      }
   });

   it("serves a view whose given filters a struct field from the table, equal to live", async () => {
      for (const [os, n] of [
         ["ios", 1],
         ["android", 1],
         ["mac", 1],
      ] as const) {
         const run = await fixture.run({
            name: os,
            malloy: "run: by_os -> for_os",
            givens: { OS: os },
         });
         expect(rowDifference(run.live, run.served)).toBeUndefined();
         expect(run.served).toEqual([{ n }]);
         expect(run.servedFrom).toBe("database");
      }
   });

   it.each([
      "run: gated -> { aggregate: n }",
      "run: gated -> { select: id, acct }",
      "run: gated -> { select: id, params }",
   ])(
      "refuses a caller with no given, from the table as live: %s",
      async (malloy) => {
         fixture.setBindings([]);
         const live = await failure(() => fixture.runAsIs(malloy));
         expect(live).toBeInstanceOf(AccessDeniedError);
         fixture.setBindings(fixture.bindings);
         const served = await failure(() => fixture.runAsIs(malloy));
         expect(served).toBeInstanceOf(AccessDeniedError);
      },
   );
});

const DATABASE_MODEL = `#(materialize)
source: db_s is duckdb.table('ex') extend {
  primary_key: id
  measure: n is count()
}
`;

describe("a #(materialize) table with its struct columns", () => {
   let fixture: R4Fixture;
   beforeAll(async () => {
      fixture = await buildScenario({
         files: { "m.malloy": DATABASE_MODEL },
         seedSql: SEED,
         materialize: true,
      });
   }, 120_000);
   afterAll(async () => {
      await disposeScenarios();
   });

   it("re-roots the source", async () => {
      expect(await fixture.servedCopyProblems()).toEqual([]);
   });

   it.each([
      "run: db_s -> { aggregate: n }",
      "run: db_s -> { select: id, device, geo, params; order_by: id }",
      "run: db_s -> { group_by: device.os; aggregate: n; order_by: os }",
      "run: db_s -> { group_by: geo.loc.city; aggregate: n; order_by: city }",
      "run: db_s -> { where: acct.org = 'acme'; group_by: t is params.tags.each; aggregate: c is count(); order_by: t }",
   ])("serves from the table, equal to live: %s", async (malloy) => {
      const run = await fixture.run({ name: malloy, malloy });
      expect(run.live.length).toBeGreaterThan(0);
      expect(rowDifference(run.live, run.served)).toBeUndefined();
      expect(run.servedVia).toBe("served_copy");
   });
});
