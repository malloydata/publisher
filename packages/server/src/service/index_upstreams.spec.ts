// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * `BuildPlan.indexes` on real package loads: for each `#(index)` dimension,
 * the planned sources whose tables its value queries may be answered from,
 * by content address, or `null` when that is not known.
 *
 * One fixture per shape the design names: the motivating extension of a
 * persisted source, a persisted source itself, joins at depth 1 and 2,
 * query stages (#2187's inline extension under a stage among them), `%{}`
 * embeds, `#(materialize)` and `storage=` tables reached only through a
 * join, rollups, and every shape that must fail closed: a composite
 * anywhere, a given-reading persisted upstream, an upstream the plan
 * refuses.
 */
import { afterAll, afterEach, beforeAll, describe, expect, it } from "bun:test";
import { Malloy, Model as MalloyModel } from "@malloydata/malloy";
import type { components } from "../api";
import {
   loadTempPackage,
   usePackageLoadPool,
   type LoadedTempPackage,
} from "../test_helpers/temp_package";
import { recordConnectionsAsForTests } from "./connection_type";
import { indexReaches } from "./materialization/plan/index_upstreams";

type BuildPlan = components["schemas"]["BuildPlan"];
type IndexUpstreams = components["schemas"]["IndexUpstreams"];

// The package sandbox stands in for a warehouse, as in the other plan specs:
// a `storage=` build cannot read the sandbox, and the plan refuses one on it.
let restoreConnectionTypes: () => void;
beforeAll(() => {
   restoreConnectionTypes = recordConnectionsAsForTests({ duckdb: "postgres" });
});
afterAll(() => restoreConnectionTypes());

const ROWS = `duckdb.sql("select * from (values (1, 'east', 10, 7), (2, 'west', 20, 8)) as t(id, region, amount, account_id)")`;
const ACCOUNTS = `duckdb.sql("select * from (values (7, 'acme', 1), (8, 'globex', 2)) as t(account_id, account_name, tier_id)")`;
const TIERS = `duckdb.sql("select * from (values (1, 'gold'), (2, 'silver')) as t(tier_id, tier_name)")`;

let loaded: LoadedTempPackage | undefined;
afterEach(async () => {
   await loaded?.cleanup();
   loaded = undefined;
});

async function load(
   model: string | Record<string, string>,
): Promise<BuildPlan> {
   loaded = await loadTempPackage(
      typeof model === "string" ? { "model.malloy": model } : model,
   );
   return loaded.pkg.getServedBuildPlan();
}

/** The plan's `indexes` entry for `sourceName`.`fieldName`. */
function entry(
   plan: BuildPlan,
   sourceName: string,
   fieldName: string,
): IndexUpstreams {
   const found = (plan.indexes ?? []).find(
      (e) => e.sourceName === sourceName && e.fieldName === fieldName,
   );
   if (!found) {
      throw new Error(
         `no index entry for ${sourceName}.${fieldName}: ${JSON.stringify(plan.indexes)}`,
      );
   }
   return found;
}

/** What the loaded package's plan in force addresses by. */
function planState(): {
   compilerKeys: Record<string, string>;
   connectionDigests: Record<string, string>;
} {
   const lifecycle = loaded!.pkg["mz"]["plan"];
   return {
      compilerKeys: lifecycle.compilerKeys,
      connectionDigests: { ...lifecycle.connectionDigests },
   };
}

/** The `sourceEntityId` of the planned source named `name`. */
function idOf(plan: BuildPlan, name: string): string {
   const found = Object.entries(plan.sources ?? {}).find(([sourceID]) =>
      sourceID.startsWith(`${name}@`),
   );
   if (!found) {
      throw new Error(
         `${name} is not planned: ${Object.keys(plan.sources ?? {}).join(", ")}; refused ${Object.keys(plan.refusedSources ?? {}).join(", ")}`,
      );
   }
   return found[1].sourceEntityId;
}

const FLAG = "##! experimental.persistence";

describe("BuildPlan.indexes", () => {
   usePackageLoadPool();

   it("lists the persisted source an extension of it reads (the motivating case)", async () => {
      const plan = await load(`${FLAG}
#@ persist name="orders_t"
source: orders is ${ROWS} -> { select: * }

source: orders_live is orders extend {
   #(index)
   dimension: region_label is concat('r-', region)
}
`);
      const e = entry(plan, "orders_live", "region_label");
      expect(e.readsSourceEntityIds).toEqual([idOf(plan, "orders")]);
      expect(e.modelPath).toBe("model.malloy");
      expect(e.requiredFilterDimensions).toEqual([]);
      // The same fingerprint /entities reports.
      const fields = loaded!.pkg
         .getEntities()!
         .flatMap((m) => m.fields ?? [])
         .filter(
            (f) => f.source === "orders_live" && f.name === "region_label",
         );
      expect(fields[0]?.indexFingerprint?.sqlHash).toBe(e.sqlHash);
   });

   it("lists a persisted source's own table for an index on it", async () => {
      const plan = await load(`${FLAG}
#@ persist name="orders_t"
source: orders is ${ROWS} -> { select: * } extend {
   #(index)
   dimension: region_label is concat('r-', region)
}
`);
      expect(
         entry(plan, "orders", "region_label").readsSourceEntityIds,
      ).toEqual([idOf(plan, "orders")]);
   });

   it("lists every source on a reach that extends, an extension of an extension included; two entries sharing a fingerprint both appear", async () => {
      const plan = await load(`${FLAG}
#@ persist name="orders_t"
source: orders is ${ROWS} -> { select: * }

source: orders_live is orders extend {
   #(index)
   dimension: region_label is concat('r-', region)
}
source: orders_more is orders_live extend {
   measure: total is amount.sum()
}
`);
      const a = entry(plan, "orders_live", "region_label");
      const b = entry(plan, "orders_more", "region_label");
      expect(a.sqlHash).toBe(b.sqlHash);
      expect(b.readsSourceEntityIds).toEqual([idOf(plan, "orders")]);
      expect(a.readsSourceEntityIds).toEqual(b.readsSourceEntityIds);
   });

   it("lists a persisted source reached only through a join, at depth 1 and 2", async () => {
      const plan = await load(`${FLAG}
#@ persist name="accounts_t"
source: accounts is ${ACCOUNTS} -> { select: * }
#@ persist name="tiers_t"
source: tiers is ${TIERS} -> { select: * }

source: accounts_live is ${ACCOUNTS} extend {
   join_one: tiers on tier_id = tiers.tier_id
}
source: orders is ${ROWS} extend {
   join_one: accounts on account_id = accounts.account_id
   #(index)
   dimension: region_label is concat('r-', region)
}
source: orders_deep is ${ROWS} extend {
   join_one: accounts_live on account_id = accounts_live.account_id
   #(index)
   dimension: region_label is concat('r-', region)
}
`);
      expect(
         entry(plan, "orders", "region_label").readsSourceEntityIds,
      ).toEqual([idOf(plan, "accounts")]);
      expect(
         entry(plan, "orders_deep", "region_label").readsSourceEntityIds,
      ).toEqual([idOf(plan, "tiers")]);
   });

   it("lists a persisted source a query stage reads, and the one beneath it (a query over an inline extension, #2187)", async () => {
      const plan = await load(`${FLAG}
#@ persist name="daily_t"
source: daily is ${ROWS} -> { group_by: region, account_id; aggregate: total is amount.sum() }

source: summary is daily -> { select: * } extend {
   #(index)
   dimension: region_label is concat('r-', region)
}
source: staged is daily extend {
   dimension: tagged is concat('t-', region)
} -> { group_by: tagged, region } extend {
   #(index)
   dimension: tag_label is concat('x-', tagged)
}
`);
      const daily = idOf(plan, "daily");
      expect(
         entry(plan, "summary", "region_label").readsSourceEntityIds,
      ).toEqual([daily]);
      expect(entry(plan, "staged", "tag_label").readsSourceEntityIds).toEqual([
         daily,
      ]);
   });

   it("lists a persisted source a .sql() %{ } embed reads", async () => {
      const plan = await load(`${FLAG}
#@ persist name="orders_t"
source: orders is ${ROWS} -> { select: * }

source: embedded is duckdb.sql("""select region, amount from %{ orders }""") extend {
   #(index)
   dimension: region_label is concat('r-', region)
}
`);
      expect(
         entry(plan, "embedded", "region_label").readsSourceEntityIds,
      ).toEqual([idOf(plan, "orders")]);
   });

   it("lists a #(materialize) table reached only through a join, at depth 1 and 2", async () => {
      const plan = await load(`${FLAG}
#(materialize) name="accounts_t"
source: accounts is ${ACCOUNTS}
#(materialize) name="tiers_t"
source: tiers is ${TIERS}

source: accounts_live is ${ACCOUNTS} extend {
   join_one: tiers on tier_id = tiers.tier_id
}
source: orders is ${ROWS} extend {
   join_one: accounts on account_id = accounts.account_id
   #(index)
   dimension: region_label is concat('r-', region)
}
source: orders_deep is ${ROWS} extend {
   join_one: accounts_live on account_id = accounts_live.account_id
   #(index)
   dimension: region_label is concat('r-', region)
}
`);
      expect(
         entry(plan, "orders", "region_label").readsSourceEntityIds,
      ).toContain(idOf(plan, "accounts"));
      expect(
         entry(plan, "orders_deep", "region_label").readsSourceEntityIds,
      ).toContain(idOf(plan, "tiers"));
   });

   it("lists a storage= table reached only through a join, at depth 1 and 2", async () => {
      const plan = await load(`${FLAG}
#@ persist name="accounts_t" storage="lake"
source: accounts is ${ACCOUNTS} -> { select: * }
#@ persist name="tiers_t" storage="lake"
source: tiers is ${TIERS} -> { select: * }

source: accounts_live is ${ACCOUNTS} extend {
   join_one: tiers on tier_id = tiers.tier_id
}
source: orders is ${ROWS} extend {
   join_one: accounts on account_id = accounts.account_id
   #(index)
   dimension: region_label is concat('r-', region)
}
source: orders_deep is ${ROWS} extend {
   join_one: accounts_live on account_id = accounts_live.account_id
   #(index)
   dimension: region_label is concat('r-', region)
}
`);
      expect(
         entry(plan, "orders", "region_label").readsSourceEntityIds,
      ).toEqual([idOf(plan, "accounts")]);
      expect(
         entry(plan, "orders_deep", "region_label").readsSourceEntityIds,
      ).toEqual([idOf(plan, "tiers")]);
   });

   it("lists a rollup over the indexed source", async () => {
      const plan = await load(`${FLAG}
source: orders is ${ROWS} extend {
   #(rollup) grain=["region"]
   measure: total is amount.sum()
   #(index)
   dimension: region_label is concat('r-', region)
}
`);
      const rollup = Object.values(plan.sources ?? {}).find(
         (s) => s.origin === "rollup",
      );
      expect(rollup).toBeDefined();
      expect(
         entry(plan, "orders", "region_label").readsSourceEntityIds,
      ).toEqual([rollup!.sourceEntityId]);
   });

   it("lists a persisted join's table when the source's where: reads an optional given and that join", async () => {
      const plan = await load(`##! experimental { persistence givens }
given: REGION :: string is null
#@ persist name="accounts_t"
source: accounts is ${ACCOUNTS} -> { select: * }

source: orders is ${ROWS} extend {
   join_one: accounts on account_id = accounts.account_id
   where: $REGION is null or accounts.account_name = $REGION
   #(index)
   dimension: region_label is concat('r-', region)
}
`);
      expect(
         entry(plan, "orders", "region_label").readsSourceEntityIds,
      ).toEqual([idOf(plan, "accounts")]);
      // Today's compile keeps the join with the given unset, so A1 records
      // it too. Were it simplified away, the struct walk (A2) still lists
      // it: a reach computed with nothing recorded finds the same table.
      const [dimension] = loaded!.pkg["indexedDimensions"];
      expect(dimension.recorded).toEqual({
         buildIds: [idOf(plan, "accounts")],
      });
      const [walked] = indexReaches(
         [{ ...dimension, recorded: { buildIds: [] } }],
         {
            modelDefOf: (p) => loaded!.pkg.getModel(p)?.getModelDef(),
            plan: loaded!.pkg.getBuildPlan(),
            compilerKeys: planState().compilerKeys,
            connectionDigests: planState().connectionDigests,
            declaredSource: (id) => loaded!.pkg["mz"]["declaredSource"](id),
            storesNothing: false,
         },
      );
      expect(walked.reach).toMatchObject({
         bound: [{ sourceID: expect.stringMatching(/^accounts@/) }],
      });
   });

   it("is null for a compose() source on the reach, inside a join included", async () => {
      const plan =
         await load(`##! experimental { persistence composite_sources }
#@ persist name="orders_t"
source: orders is ${ROWS} -> { select: * }
source: a is ${ACCOUNTS}
source: b is ${ACCOUNTS}
source: either is compose(a, b)

source: composed is compose(orders, orders) extend {
   #(index)
   dimension: region_label is concat('r-', region)
}
source: joined is ${ROWS} extend {
   join_one: either on account_id = either.account_id
   #(index)
   dimension: region_label is concat('r-', region)
}
`);
      expect(
         entry(plan, "composed", "region_label").readsSourceEntityIds,
      ).toBeNull();
      expect(
         entry(plan, "joined", "region_label").readsSourceEntityIds,
      ).toBeNull();
   });

   it("is null for a persisted upstream whose relation reads a given (its build is refused)", async () => {
      const plan = await load(`##! experimental { persistence givens }
given: REGION :: string is 'east'
#@ persist name="scoped_t"
source: scoped is ${ROWS} -> { where: region = $REGION; select: * }

source: scoped_live is scoped extend {
   #(index)
   dimension: region_label is concat('r-', region)
}
`);
      expect(
         entry(plan, "scoped_live", "region_label").readsSourceEntityIds,
      ).toBeNull();
   });

   it("records, at load, the build ID the plan files each table under", async () => {
      const plan = await load(`${FLAG}
#@ persist name="orders_t"
source: orders is ${ROWS} -> { select: * }

source: orders_live is orders extend {
   #(index)
   dimension: region_label is concat('r-', region)
}
`);
      const recorded = loaded!.pkg["indexedDimensions"].map((d) => d.recorded);
      expect(recorded).toEqual([{ buildIds: [idOf(plan, "orders")] }]);
   });

   it("is [] for an index that reads no planned table", async () => {
      const plan = await load(`source: orders is ${ROWS} extend {
   #(index)
   dimension: region_label is concat('r-', region)
}
`);
      expect(
         entry(plan, "orders", "region_label").readsSourceEntityIds,
      ).toEqual([]);
      // A package that declares no persist source serves an empty, complete
      // plan, its indexes listed all the same.
      expect({ ...plan, indexes: undefined }).toEqual({
         graphs: [],
         sources: {},
         refusedSources: {},
         omittedSources: [],
         omittedFiles: [],
         indexes: undefined,
      });
   });

   it("is null when a persisted struct's connection has no digest the plan addressed by", async () => {
      const plan = await load(`${FLAG}
#@ persist name="orders_t"
source: orders is ${ROWS} -> { select: * }
source: orders_live is orders extend {
   #(index)
   dimension: region_label is concat('r-', region)
}
`);
      expect(
         entry(plan, "orders_live", "region_label").readsSourceEntityIds,
      ).toHaveLength(1);
      const [reach] = indexReaches(loaded!.pkg["indexedDimensions"], {
         modelDefOf: (p) => loaded!.pkg.getModel(p)?.getModelDef(),
         plan,
         compilerKeys: planState().compilerKeys,
         connectionDigests: {},
         declaredSource: (id) => loaded!.pkg["mz"]["declaredSource"](id),
         storesNothing: false,
      });
      expect(reach.reach).toEqual({ unknown: "digest_missing" });
   });
});

/**
 * The query-shape promise in `IndexUpstreams`' description: every query over
 * the indexed source that reads only the indexed dimension, the required
 * filter and gate dimensions and `count()`, under any givens, reads no
 * table outside `readsSourceEntityIds`. Each shape a host's indexer runs (a
 * count, a value scan partitioned by the gate, a probe filtered on the
 * value) is compiled with the given unset and set, Malloy's lookups
 * recorded, and every table it could be substituted from must be listed.
 * A host's own check pins its builders to these field sets.
 */
/**
 * A `#(materialize)` table reached through an import of an import: the
 * extension chain runs through files the indexed model only imports, so the
 * declared reach must follow each source in its own declaring file, and
 * Malloy's lookups never see a `#(materialize)` table (it is not
 * `persistent`). The served copy answers these sources' index reads from
 * `ord_m`'s table, so `ord_m` must be listed, on either tier.
 */
describe("BuildPlan.indexes through an import of an import", () => {
   usePackageLoadPool();

   const files = (ordTier: string, rollup?: string) => ({
      "orders.csv": "id,region,amount,account_id\n1,east,10,7\n2,west,20,8\n",
      "accounts.csv": "account_id,account_name,tier_id\n7,acme,1\n8,globex,2\n",
      "base.malloy": `${FLAG}
${ordTier}
source: ord_m is duckdb.table('orders.csv') extend {
   ${rollup ? `${rollup}\n   measure: total is amount.sum()` : ""}
}
#(materialize) storage="lake"
source: acc_ms is duckdb.table('accounts.csv')
`,
      "mid.malloy": `${FLAG}
import "base.malloy"
source: mid_j is ord_m extend {
   join_one: acc_ms on account_id = acc_ms.account_id
}
`,
      "top.malloy": `${FLAG}
import "mid.malloy"
source: i_top is mid_j extend {
   #(index)
   dimension: region_label is concat('r-', region)
}
source: i_top_stage is mid_j -> { group_by: region, account_id } extend {
   #(index)
   dimension: region_label is concat('r-', region)
}
source: i_join is ${ACCOUNTS} extend {
   join_one: mid_j on account_id = mid_j.account_id
   #(index)
   dimension: account_label is concat('a-', account_name)
}
`,
   });

   for (const [tier, annotation, rollupLine] of [
      ["database", "#(materialize)", '#(rollup) grain=["region"]'],
      [
         "storage=",
         '#(materialize) storage="lake"',
         '#(rollup) grain=["region"] storage="lake"',
      ],
   ] as const) {
      it(`lists ord_m (${tier}) for an extension, a query stage and a join in the importing file`, async () => {
         const plan = await load(files(annotation));
         const ordM = idOf(plan, "ord_m");
         for (const [source, field] of [
            ["i_top", "region_label"],
            ["i_top_stage", "region_label"],
            ["i_join", "account_label"],
         ]) {
            const e = entry(plan, source, field);
            expect(e.modelPath).toBe("top.malloy");
            expect({ source, reads: e.readsSourceEntityIds }).toEqual({
               source,
               reads: expect.arrayContaining([ordM]),
            });
         }
         // The served copy's own reach of the importing file (the stored
         // ancestors it re-roots its index reads on): each planned one
         // is listed for every index there.
         const ancestors = [
            ...loaded!.pkg.getModel("top.malloy")!.declaredAncestors().keys(),
         ];
         expect(ancestors.some((id) => id.startsWith("ord_m@"))).toBe(true);
         for (const sourceID of ancestors) {
            const planned = plan.sources?.[sourceID];
            if (!planned) continue;
            for (const e of plan.indexes ?? []) {
               expect(e.readsSourceEntityIds).toContain(planned.sourceEntityId);
            }
         }
      });

      it(`lists a rollup over ord_m (${tier}) reached the same way`, async () => {
         const plan = await load(files(annotation, rollupLine));
         const rollup = Object.values(plan.sources ?? {}).find(
            (s) => s.origin === "rollup",
         );
         expect(rollup).toBeDefined();
         expect(
            entry(plan, "i_top", "region_label").readsSourceEntityIds,
         ).toEqual(
            expect.arrayContaining([
               idOf(plan, "ord_m"),
               rollup!.sourceEntityId,
            ]),
         );
      });
   }
});

describe("the query-shape promise", () => {
   usePackageLoadPool();

   const MODEL = `##! experimental { persistence givens }
#(secure)
given: TENANT :: string

#@ persist name="orders_t"
source: orders_base is ${ROWS} -> { select: * }
#@ persist name="accounts_t"
source: accounts is ${ACCOUNTS} -> { select: * }

#(access_filter) region = $TENANT
source: orders is orders_base extend {
   join_one: accounts on account_id = accounts.account_id
   #(index)
   dimension: region_label is concat('r-', region)
}
`;

   const SHAPES = [
      "run: orders -> { aggregate: weight is count() }",
      "run: orders -> { group_by: __g0 is region, value is region_label; aggregate: weight is count() }",
      "run: orders -> { where: region_label = 'r-east'; group_by: value is region_label; aggregate: weight is count() }",
   ];

   it("each shape, with the gate's given unset or set, reads only listed tables", async () => {
      const plan = await load(MODEL);
      const e = entry(plan, "orders", "region_label");
      expect(e.requiredFilterDimensions).toEqual(["region"]);
      const listed = new Set(e.readsSourceEntityIds ?? []);
      expect(listed.size).toBeGreaterThan(0);
      const keys = planState().compilerKeys;
      const byBuildId = new Map<string, string>();
      for (const s of Object.values(plan.sources ?? {})) {
         byBuildId.set(s.sourceEntityId, s.sourceEntityId);
         const key = keys[s.sourceEntityId];
         if (key) byBuildId.set(key, s.sourceEntityId);
      }
      const modelDef = loaded!.pkg.getModel("model.malloy")!.getModelDef()!;
      const connections = loaded!.pkg.getMalloyConfig().connections;
      const digests = planState().connectionDigests;
      let checked = 0;
      for (const shape of SHAPES) {
         const compiled = await Malloy.compile({
            urlReader: { readURL: () => Promise.reject(new Error("none")) },
            connections,
            source: shape,
            model: new MalloyModel(modelDef, [], []),
         });
         for (const givens of [undefined, { TENANT: "east" }]) {
            const asked = new Set<string>();
            compiled.preparedQuery.getPreparedResult({
               buildManifest: {
                  entries: new Proxy({} as Record<string, never>, {
                     get(_t, key) {
                        if (typeof key === "string") asked.add(key);
                        return undefined;
                     },
                  }),
               },
               connectionDigests: digests,
               ...(givens && { givens }),
            });
            for (const id of asked) {
               expect(listed.has(byBuildId.get(id) ?? id)).toBe(true);
               checked++;
            }
         }
      }
      expect(checked).toBeGreaterThan(0);
   });
});
