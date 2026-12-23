// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A stored table whose source inherits a `where:` from a base the queried
 * `index.malloy` does not import, or one in the source's own file, through the real package path: plan,
 * build, bind, route, govern, run.
 *
 * The inherited-filter check cannot find the filter's declaration from the
 * stored answer's compile. That says nothing against the caller, whom live admits,
 * so the query goes on to its next stored table, then to live, each governed in
 * full, and says so.
 * Before, building the rollup turned the query's answer into a 403.
 */

import { afterAll, beforeAll, describe, expect, it, spyOn } from "bun:test";
import type { GivenValue } from "@malloydata/malloy";
import {
   AccessDeniedError,
   IndexSourceUnbuiltError,
} from "../../../src/errors";
import { logger } from "../../../src/logger";
import { resetMaterializationTelemetryForTesting } from "../../../src/materialization_metrics";
import { unrecordedAudit } from "../../../src/service/governance/access_record";
import { resetAuthorizeGuardTelemetryForTesting } from "../../../src/service/governance/authorize_metrics";
import { QueryPrivileges } from "../../../src/service/query/model_query_request";
import {
   freshLoadPool,
   type LoadedFixture,
   loadFixture,
} from "../../../src/test_helpers/conformance/package_runner";
import { startMetricsHarness } from "../../../src/test_helpers/metrics_harness";
import { installSettings } from "../../../src/test_helpers/settings_env";

const BASE = {
   "base.malloy": `source: base is duckdb.table('obs.csv') extend {
  where: valid = 1
}
`,
   "obs.csv":
      "id,valid,region,how_many\n1,1,NY,3\n2,1,NY,4\n3,0,NY,100\n4,1,ON,5\n5,1,ON,6\n",
};

const OPEN = {
   ...BASE,
   "counts.malloy": `import "base.malloy"
source: counts is base extend {
  measure:
    #(rollup) grain=["region"]
    birds is how_many.sum()
}
`,
   "index.malloy": `import "counts.malloy"
export { counts }
`,
};

const GATED = {
   ...BASE,
   "counts.malloy": `##! experimental.givens
import "base.malloy"
given: REGIONS :: string[]
#(access_filter) region in $REGIONS
source: counts is base extend {
  measure:
    #(rollup) grain=["region"]
    birds is how_many.sum()
}
`,
   "index.malloy": `##! experimental.givens
import "counts.malloy"
export { counts }
`,
};

/** The base and the source extending it in one file, only the latter exported. */
const sameFile = (body: string) => ({
   "obs.csv": BASE["obs.csv"],
   "main.malloy": `source: base is duckdb.table('obs.csv') extend {
  where: valid = 1
}
source: counts is base extend {
${body}}
`,
   "index.malloy": `import "main.malloy"
export { counts }
`,
});

const QUERY =
   "run: counts -> { group_by: region; aggregate: birds; order_by: region }";

type Givens = Record<string, GivenValue>;

/** The package loaded, then built and bound, with each caller's query run on both. */
function scenario(files: Record<string, string>, query = QUERY) {
   let restore: () => void;
   let loader: Awaited<ReturnType<typeof loadFixture>>;
   let fixture: LoadedFixture | undefined;
   const model = () =>
      (fixture?.pkg ?? loader.pkg).getModel("index.malloy") as NonNullable<
         ReturnType<LoadedFixture["pkg"]["getModel"]>
      >;
   const run = async (givens?: Givens, queryClass?: "index") => {
      const result = await model().runQuery(
         unrecordedAudit(),
         {
            query,
            ...(givens ? { givens } : {}),
            ...(queryClass ? { queryMetadataInput: { queryClass } } : {}),
         },
         QueryPrivileges.of({}),
      );
      return {
         rows: JSON.parse(
            JSON.stringify(result.compactResult, (_key, value) =>
               typeof value === "bigint" ? Number(value) : value,
            ),
         ) as unknown,
         path: result.path,
      };
   };
   beforeAll(async () => {
      restore = installSettings({ env: {} }).restore;
      await freshLoadPool();
      loader = await loadFixture(files);
   }, 600_000);
   afterAll(async () => {
      await fixture?.dispose();
      restore?.();
      await freshLoadPool();
   });
   return {
      model,
      run,
      build: async (tables = 1) => {
         fixture = await loader.bind({ includeRollups: true });
         expect(fixture.buildErrors).toEqual({});
         expect(fixture.built).toHaveLength(tables);
      },
      /** Run `sql` on each built table `named`, and bind again if asked. */
      onTables: async (
         named: RegExp,
         sql: (table: string) => string,
         rebind = false,
      ) => {
         const bound = fixture as LoadedFixture;
         const connection = (await bound.pkg.getMalloyConnection(
            "duckdb",
         )) as unknown as { runSQL(sql: string): Promise<unknown> };
         const tables = Object.values(bound.tables).filter((t) =>
            named.test(t),
         );
         expect(tables).toHaveLength(1);
         for (const table of tables) await connection.runSQL(sql(table));
         if (rebind) await bound.rebind();
      },
      unproven: () =>
         (fixture?.pkg.getPackageMetadata().warnings ?? []).filter(
            (w) => w.code === "materialization-answer-unproven",
         ),
   };
}

/** The denials `queries` counted: the row-level metric's, and the inherited filter's. */
async function denialsOf(queries: () => Promise<unknown>) {
   const metrics = await startMetricsHarness();
   resetAuthorizeGuardTelemetryForTesting();
   try {
      await queries();
      return {
         rowLevel: await metrics.collectCounter(
            "publisher_authorize_row_level_total",
            { decision: "denied_by_gate" },
         ),
         inheritedFilter: await metrics.collectCounter(
            "publisher_inherited_filter_unverified_total",
         ),
      };
   } finally {
      resetAuthorizeGuardTelemetryForTesting();
      await metrics.shutdown();
   }
}

describe("a rollup whose inherited where: cannot be proven on its answer", () => {
   const { model, run, build, unproven } = scenario(OPEN);
   const ROWS = [
      { region: "NY", birds: 7 },
      { region: "ON", birds: 11 },
   ];

   it("is answered live, with live's rows, and the skip is reported", async () => {
      const before = await run();
      expect(before.rows).toEqual(ROWS);
      await build();

      const metrics = await startMetricsHarness();
      const warn = spyOn(logger, "warn");
      resetMaterializationTelemetryForTesting();
      try {
         // No stored SQL to preview, so /compile shows live's. No query was
         // answered, so nothing is reported.
         expect(await model().routedSql(QUERY, undefined)).toBeUndefined();
         expect(unproven()).toEqual([]);

         const after = await run();
         expect(after.rows).toEqual(ROWS);
         expect(after.path?.servedBy.kind).toBe("live");
         expect(after.path?.considered).toEqual([
            expect.objectContaining({
               kind: "rollup",
               outcome: "skipped",
               reason: "ACCESS_UNPROVEN",
               declineCode: "rollup_access_unproven",
            }),
         ]);
         // A second query is counted, and not logged again. An index query is
         // answered live too: the source declares no table of its own.
         expect((await run(undefined, "index")).rows).toEqual(ROWS);
         expect(
            await metrics.collectCounter(
               "publisher_query_answer_unproven_total",
               { leg: "rollup" },
            ),
         ).toBe(2);
         expect(
            warn.mock.calls.filter(([message]) =>
               String(message).includes("could not be proven"),
            ),
         ).toHaveLength(1);
      } finally {
         warn.mockRestore();
         resetMaterializationTelemetryForTesting();
         await metrics.shutdown();
      }
      expect(unproven()).toEqual([
         expect.objectContaining({
            model: "index.malloy",
            subject: "counts",
            reason: "rollup_access_unproven",
            severity: "warn",
         }),
      ]);
      // No caller was denied, so no denial is counted.
      expect(await denialsOf(() => run())).toEqual({
         rowLevel: 0,
         inheritedFilter: 0,
      });
   }, 600_000);
});

describe("the same rollup over a base whose filtered field the source redefines", () => {
   const { run, build, unproven } = scenario({
      ...BASE,
      "counts.malloy": `import "base.malloy"
source: counts is base extend {
  rename: was_valid is valid
  dimension: valid is 1
  measure:
    #(rollup) grain=["region"]
    birds is how_many.sum()
}
`,
      "index.malloy": OPEN["index.malloy"],
   });
   const reasonOf = () =>
      run().then(
         () => "answered",
         (error: AccessDeniedError) => error.inheritedFilter,
      );

   it("is refused as live refuses it, counted once", async () => {
      expect(await reasonOf()).toBe("redefined_field");
      await build();
      let reason: unknown;
      expect(
         await denialsOf(async () => {
            reason = await reasonOf();
         }),
      ).toEqual({ rowLevel: 1, inheritedFilter: 1 });
      expect(reason).toBe("redefined_field");
      expect(unproven()).toEqual([]);
   }, 600_000);
});

describe("a materialized source with a rollup, over a base only its own file imports", () => {
   const { run, build, unproven } = scenario({
      ...BASE,
      "counts.malloy": `import "base.malloy"
#(materialize)
source: counts is base extend {
  measure:
    #(rollup) grain=["region"]
    birds is how_many.sum()
}
`,
      "index.malloy": OPEN["index.malloy"],
   });
   it("is answered by the source's own table, not live, and says why the rollup was passed over", async () => {
      await build(2);
      for (const queryClass of [undefined, "index"] as const) {
         const { rows, path } = await run(undefined, queryClass);
         expect(rows).toEqual([
            { region: "NY", birds: 7 },
            { region: "ON", birds: 11 },
         ]);
         expect(path?.servedBy).toMatchObject({
            kind: "materialized",
            via: "served_copy",
         });
         expect(path?.considered).toEqual([
            expect.objectContaining({ kind: "materialized", outcome: "used" }),
            expect.objectContaining({
               kind: "rollup",
               outcome: "skipped",
               reason: "ACCESS_UNPROVEN",
            }),
         ]);
      }
      expect(unproven().map((w) => w.reason)).toEqual([
         "rollup_access_unproven",
      ]);
   }, 600_000);
});

describe.each([
   {
      kind: "view",
      declineCode: "view_access_unproven",
      body: `  #(materialize)
  view: by_region is {
    group_by: region; aggregate: birds is how_many.sum(); order_by: region
  }
`,
   },
   {
      kind: "rollup",
      declineCode: "rollup_access_unproven",
      body: `  measure:
    #(rollup) grain=["region"]
    birds is how_many.sum()
  view: by_region is { group_by: region; aggregate: birds; order_by: region }
`,
   },
   {
      kind: "query",
      declineCode: "query_access_unproven",
      files: {
         ...sameFile(""),
         "main.malloy": `source: base is duckdb.table('obs.csv') extend {
  where: valid = 1
}
source: counts is base extend {}
#(materialize)
query: by_region is counts -> {
  group_by: region; aggregate: birds is how_many.sum(); order_by: region
}
`,
         "index.malloy": `import "main.malloy"
export { counts, by_region }
`,
      },
      query: "run: by_region",
      subject: "by_region",
   },
])(
   "a stored $kind over a base in the same file",
   ({ kind, declineCode, body = "", files, query, subject = "counts" }) => {
      const { run, build, unproven } = scenario(
         files ?? sameFile(body),
         query ?? "run: counts -> by_region",
      );

      it("is answered live, with live's rows, and the skip is reported", async () => {
         await build();
         const { rows, path } = await run();
         expect(rows).toEqual([
            { region: "NY", birds: 7 },
            { region: "ON", birds: 11 },
         ]);
         expect(path?.servedBy.kind).toBe("live");
         expect(path?.considered).toEqual([
            expect.objectContaining({
               kind,
               outcome: "skipped",
               reason: "ACCESS_UNPROVEN",
               declineCode,
            }),
         ]);
         expect(unproven()).toEqual([
            expect.objectContaining({ subject, reason: declineCode }),
         ]);
      }, 600_000);
   },
);

describe("the same rollup behind an #(access_filter)", () => {
   const { run, build, unproven } = scenario(GATED);
   const refusalOf = (givens?: Givens) =>
      run(givens).then(
         (answered) => ({ answered }),
         (error: Error) => ({ name: error.name, message: error.message }),
      );

   it("answers an admitted caller only its rows, and refuses the rest as live does", async () => {
      const refused = await refusalOf();
      expect(refused).toEqual({
         name: "AccessDeniedError",
         message: 'Access denied for source "counts".',
      });
      await build();

      // Refused first: live never answered, so nothing says it did.
      // Its denial is the gate's, counted once.
      let again: unknown;
      expect(
         await denialsOf(async () => {
            again = await refusalOf();
         }),
      ).toEqual({ rowLevel: 1, inheritedFilter: 0 });
      expect(again).toEqual(refused);
      expect(unproven()).toEqual([]);

      const admitted = await run({ REGIONS: ["ON"] });
      expect(admitted.rows).toEqual([{ region: "ON", birds: 11 }]);
      expect(admitted.path?.servedBy.kind).toBe("live");
      expect(unproven().map((w) => w.subject)).toEqual(["counts"]);
   }, 600_000);
});

/** A materialized source with a view, over a base only its own file imports. */
const ownTable = (measure: string, view: string) => ({
   ...BASE,
   "counts.malloy": `import "base.malloy"
#(materialize)
source: counts is base extend {
  measure:
    ${measure}
    birds is how_many.sum()
  ${view}
  view: by_region is { group_by: region; aggregate: birds; order_by: region }
}
`,
   "index.malloy": OPEN["index.malloy"],
});

describe('a stored view that refuses live (freshness.fallback="refuse"), on a source with its own table', () => {
   const { run, build, onTables } = scenario(
      ownTable("", '#(materialize) freshness.fallback="refuse"'),
      "run: counts -> by_region",
   );

   it("is answered by the source's table, and never live when that table's read fails", async () => {
      await build(2);
      const { rows, path } = await run();
      expect(rows).toHaveLength(2);
      expect(path?.servedBy).toMatchObject({ via: "served_copy" });

      await onTables(/^(?!.*by_region)/, (t) => `DROP TABLE ${t}`);
      const failed = await run().then(
         ({ path }) => path?.servedBy,
         (error: unknown) => error,
      );
      expect(failed).toBeInstanceOf(Error);
   }, 600_000);
});

describe("an index query, where the source's own table is not ready and its rollup is unproven", () => {
   const { run, build, onTables } = scenario(
      ownTable('#(rollup) grain=["region"]', ""),
   );

   it("is refused as not ready, the refusal a caller can retry", async () => {
      await build(2);
      await onTables(
         /^(?!.*rollup)/,
         (t) => `ALTER TABLE ${t} DROP COLUMN how_many`,
         true,
      );
      await expect(run(undefined, "index")).rejects.toBeInstanceOf(
         IndexSourceUnbuiltError,
      );
      // Any other query is answered live.
      expect((await run()).path?.servedBy).toMatchObject({ kind: "live" });
   }, 600_000);
});

describe("the same rollup behind a lock", () => {
   const LOCKED = {
      ...GATED,
      "counts.malloy": GATED["counts.malloy"]
         .replace("REGIONS :: string[]", "ROLE :: string")
         .replace(
            "#(access_filter) region in $REGIONS",
            "#(authorize) $ROLE = 'analyst'",
         ),
   };
   const unproven = scenario(LOCKED);
   // The base's file imported: the rollup's answer is proven, and used.
   const proven = scenario({
      ...LOCKED,
      "index.malloy": `import "base.malloy"\n${LOCKED["index.malloy"]}`,
   });
   const admissionsOf = async ({ run }: typeof proven) => {
      const metrics = await startMetricsHarness();
      resetAuthorizeGuardTelemetryForTesting();
      try {
         const { rows, path } = await run({ ROLE: "analyst" });
         expect(rows).toHaveLength(2);
         return {
            servedBy: path?.servedBy.kind,
            admitted: await metrics.collectCounter(
               "publisher_authorize_lock_total",
               { decision: "admitted" },
            ),
         };
      } finally {
         resetAuthorizeGuardTelemetryForTesting();
         await metrics.shutdown();
      }
   };

   it("counts no more admissions than when the rollup answers", async () => {
      await proven.build();
      await unproven.build();
      const used = await admissionsOf(proven);
      expect(used.servedBy).toBe("rollup");
      expect(used.admitted).toBeGreaterThan(0);
      expect(await admissionsOf(unproven)).toEqual({
         servedBy: "live",
         admitted: used.admitted,
      });
   }, 600_000);
});
