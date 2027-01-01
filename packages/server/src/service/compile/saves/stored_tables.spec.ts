// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What a version's file holds of its stored tables is the plan a load makes of
 * them, less what settings decide, and gives each table the address that the
 * load gives it, with no compile: over the packages of the repository, as they
 * are and with everything they can store declared stored.
 */

import { Malloy } from "@malloydata/malloy";
import { afterEach, describe, expect, it, spyOn } from "bun:test";
import * as path from "path";
import {
   BESIDE_EVERY_KIND,
   EVERY_KIND,
   type StoredDialect,
   THROUGH_FILES,
   WAREHOUSES,
} from "../../../test_helpers/dialect_connection";
import {
   allStored,
   modelsIn,
   NAMES,
   type OpenedVersion as Opened,
   publishedVersions,
   settingsOf,
   unknownKeys,
} from "../../../test_helpers/published_versions";
import {
   lacksItsData,
   REPOSITORY,
   REPOSITORY_PACKAGES,
} from "../../../test_helpers/repository_packages";
import {
   withoutFolder,
   withSteadyNames,
} from "../../../test_helpers/steady_names";
import { storedAddressOfFacts } from "../../address/stored_facts";
import stated from "../../address/compiler_output.json";
import { digest } from "../../address/digest";
import { recordConnectionType } from "../../connections/connection_type";
import { COMPILE_ROOT } from "../../core/compile_root";
import type { PackagePlan } from "../../materialization/domain/package_plan";
import {
   compilePackageBuildPlan,
   computeLoadPlan,
} from "../../materialization/plan/build_plan_compile";
import * as accessClosure from "../../materialization/plan/access_closure";
import {
   containersToRead,
   containerWarnings,
} from "../../materialization/plan/container_warnings";
import {
   type TargetContainer,
   targetContainerKey,
} from "../../materialization/domain/target_containers";
import { planAtSettings } from "../../materialization/plan/plan_at_settings";
import type { StoredTables } from "../../materialization/plan/stored_tables";
import { connectionStoredIdentity } from "../../package/stored_address_port";

const { open, publishedOf, versionFileOf, cleanup } = publishedVersions();
afterEach(cleanup);

/** The plan that a load of the published version makes. */
async function loadPlanOf(opened: Opened): Promise<PackagePlan> {
   return (await computeLoadPlan(publishedOf(opened))).packagePlan;
}

const nameOf = (sourceID: string) => sourceID.split("@")[0]!;

type Planned = Pick<PackagePlan, "tables" | "plan">;

/** `held`, with each table's id in `plan` replaced by the first source it holds. */
function named<T>(held: T, plan: Planned): T {
   const sources: [string, { sourceEntityId?: string }][] = [
      plan.tables,
      plan.plan?.sources ?? {},
   ].flatMap((of) =>
      Object.entries(of as object).sort(([a], [b]) => (a < b ? -1 : 1)),
   );
   let text = JSON.stringify(held);
   for (const [sourceID, { sourceEntityId }] of sources) {
      if (sourceEntityId) {
         text = text.replaceAll(sourceEntityId, `table of ${sourceID}`);
      }
   }
   return JSON.parse(text) as T;
}

/** Each table's address, or that it has none, from the file alone. */
function addressesOf(
   { tables, plan }: StoredTables,
   { connections }: Opened,
   types: Readonly<Record<string, string>>,
) {
   const on = (name: string) => {
      const connection = connections.get(name)!;
      return {
         connectionIdentity: connectionStoredIdentity(
            name,
            connection,
            unknownKeys,
         ),
         dialect: types[name]!,
      };
   };
   return Object.fromEntries(
      Object.entries(tables).map(([sourceID, { address }]) => [
         sourceID,
         "untextable" in address
            ? undefined
            : storedAddressOfFacts(address, {
                 ...NAMES,
                 ...on(address.connectionName),
                 tableFold: plan.tableFolds[sourceID],
              }),
      ]),
   );
}

/** The plan the file gives under the settings of `opened`, less what only a load has. */
function atSettings<T = ReturnType<typeof comparable>>(
   tables: StoredTables,
   opened: Opened,
   as: (plan: ReturnType<typeof planAtSettings>) => T = (plan) =>
      comparable(plan) as T,
): T {
   const compiles = spyOn(Malloy, "compile");
   const plan = planAtSettings(tables, settingsOf(opened));
   expect(compiles).not.toHaveBeenCalled();
   compiles.mockRestore();
   return as(plan);
}

/**
 * `plan` as both give it: without its build ids and the digests of its
 * connections, of which the file's has none.
 */
function comparable({
   compilerKeys: _keys,
   connectionDigests,
   addresses,
   databaseSourceEligibility: { eligibleEntityIds, refused },
   ...plan
}: PackagePlan) {
   return {
      ...plan,
      // A load names the table of a refused source by its id here.
      ...(plan.freshnessFacts && {
         freshnessFacts: {
            ...plan.freshnessFacts,
            extensions: plan.freshnessFacts.extensions.map((one) => ({
               ...one,
               table: nameOf(one.table),
            })),
         },
      }),
      resolved: Object.keys(connectionDigests).sort(),
      addresses: Object.fromEntries(
         Object.entries(addresses).map(([id, address]) => [
            id,
            typeof address === "string" ? address : address.code,
         ]),
      ),
      eligible: [...eligibleEntityIds].sort(),
      refused,
   };
}

/** Hold the file to the load's plan. Answers the file's part and the addresses. */
async function proven(opened: Opened) {
   const loadPlan = await loadPlanOf(opened);
   const {
      connectionDigests: _digests,
      connectionTypes,
      proxiedConnections: _proxied,
      managedConnections: _managed,
      addresses,
      compilerKeys: _keys,
      missingContainers: _missing,
      databaseSourceEligibility: { eligibleEntityIds, refused },
      ...rest
   } = loadPlan;
   const { tables } = await versionFileOf(opened);
   expect(atSettings(tables, opened)).toEqual({
      ...comparable(loadPlan),
      ...(Object.keys(tables.tables).length === 0 && { accessReads: [] }),
   });
   const made = named(
      { plan: tables.plan, ...tables.eligibility },
      tables.plan as Planned,
   );
   // They are for a table's refusal, so a file with none does not look for them.
   if (Object.keys(tables.tables).length === 0) {
      expect(tables.plan.accessReads).toEqual([]);
      rest.accessReads = [];
   }
   const loaded = named(
      { plan: rest, eligible: [...eligibleEntityIds], refused },
      rest,
   );
   expect(made.plan as unknown).toEqual(loaded.plan);
   expect(made.eligible.sort()).toEqual(loaded.eligible.sort());
   // By a handle that nothing else in the plan names.
   expect(Object.values(made.refused).sort()).toEqual(
      Object.values(loaded.refused).sort(),
   );

   const compiles = spyOn(Malloy, "compile");
   const fromFile = addressesOf(tables, opened, connectionTypes);
   expect(compiles).not.toHaveBeenCalled();
   compiles.mockRestore();
   for (const [sourceID, address] of Object.entries(addresses)) {
      expect({ sourceID, address: fromFile[sourceID] }).toEqual({
         sourceID,
         address: typeof address === "string" ? address : undefined,
      });
   }
   return { tables, addresses: fromFile };
}

describe("a version's file holds the plan a load makes", () => {
   for (const dir of REPOSITORY_PACKAGES.filter((d) => !lacksItsData(d))) {
      it(`${path.relative(REPOSITORY, dir)}`, async () => {
         await proven(await open(modelsIn(dir), { from: dir }));
      }, 300_000);
   }
   for (const [example, atLeast] of [
      ["storefront", 10],
      ["governed-analytics", 1],
      ["clinical-records", 5],
      ["html-data-app", 1],
   ] as const) {
      it(`examples/${example}, everything stored`, async () => {
         const dir = path.join(REPOSITORY, "examples", example);
         const { addresses } = await proven(
            await open(modelsIn(dir, allStored), { from: dir }),
         );
         expect(Object.keys(addresses).length).toBeGreaterThanOrEqual(atLeast);
      }, 300_000);
   }
});

describe("what the settings decide of the plan, as a load decides it", () => {
   const MODELS = {
      "shop.malloy": `source: orders is wh.table('orders')
#(materialize)
source: by_hand is wh.sql("SELECT 1 AS id, 'x' AS category")
#(materialize)
source: over_it is by_hand -> { group_by: id; aggregate: n is count() }
#(materialize)
source: over_that is over_it -> { aggregate: m is n.sum() }
#(materialize)
source: beside_it is orders extend { join_one: by_hand on id = by_hand.id } -> {
  group_by: id
}
#(materialize)
source: alone is orders -> { group_by: category }
source: rolled is by_hand extend {
  #(rollup) grain=["id"]
  measure: total is id.sum()
}
`,
   };
   const reasonsOf = ({ plan }: Pick<PackagePlan, "plan">) =>
      Object.fromEntries(
         Object.entries(plan?.refusedSources ?? {}).map(([id, { reason }]) => [
            nameOf(id),
            reason,
         ]),
      );

   it("refuses SQL that its author wrote on a managed connection, and what is built over it", async () => {
      const opened = await open(MODELS, { dialect: "postgres" });
      const { tables } = await versionFileOf(opened);
      expect(reasonsOf(tables.plan)).toEqual({});
      const wh = opened.connections.get("wh")!;
      recordConnectionType(wh, "postgres", { managed: true });
      const made = atSettings(tables, opened);
      expect(made).toEqual(comparable(await loadPlanOf(opened)));
      expect(reasonsOf(made)).toMatchObject({
         by_hand: "managed_author_sql",
         over_it: "upstream_table_unusable",
         over_that: "upstream_table_unusable",
      });
      expect(Object.keys(made.plan!.sources!).map(nameOf)).toContain("alone");
   }, 60_000);

   it("warns of a schema that is not there, and of reads in two locations, as a load does", async () => {
      const opened = await open(
         {
            "m.malloy": `source: here is wh.table('us.orders')
source: there is wh.table('eu.items')
#(materialize) name="gone.across"
source: across is here extend { join_one: there on id = there.item_id } -> {
  group_by: id, there.price
}
#(materialize) name="us.fine"
source: fine is here -> { group_by: id }
`,
         },
         { dialect: "standardsql" },
      );
      const { tables } = await versionFileOf(opened);
      const asked: string[][] = [];
      const read = async (containers: TargetContainer[]) => {
         asked.push(containers.map(targetContainerKey).sort());
         return Object.fromEntries(
            containers.map((one) => [
               targetContainerKey(one),
               one.container === "gone"
                  ? { notFound: true as const }
                  : { found: true as const, location: one.container },
            ]),
         );
      };
      const { packagePlan } = await computeLoadPlan({
         ...publishedOf(opened),
         readTargetContainers: read,
      });
      const warned = containerWarnings(
         atSettings(tables, opened, (plan) => plan),
         tables,
         await read(containersToRead(tables)),
      );
      expect(asked[1]).toEqual(asked[0]!);
      expect(warned.map(({ reason }) => reason)).toEqual([
         "container_not_found",
         "cross_connection_location",
      ]);
      expect(warned).toEqual(
         packagePlan.annotationFindings.filter(({ reason }) => reason),
      );
   }, 60_000);

   // On a connection managed or not, with its tables' types read or not.
   describe("is the load's plan for models that refuse some tables and keep others", () => {
      const KINDS: Record<string, string> = {
         "every table of a connection": `source: orders is wh.table('orders')
#(materialize) name="s.same"
source: one is orders -> { group_by: category }
#(materialize) name="s.same"
source: two is orders -> { group_by: id }
source: here is duckdb.sql("SELECT 1 AS id")
#(materialize)
source: good is here -> { group_by: id }
`,
         "a table and its readers": `source: orders is wh.table('orders')
#(materialize)
source: by_hand is wh.sql("SELECT 1 AS id, 'x' AS category")
#(materialize) freshness.fallback=refuse
source: mixed is by_hand extend { join_one: orders on id = orders.id } -> { group_by: id, orders.amount }
#(materialize)
source: over_mixed is mixed -> { group_by: id }
`,
         "one of two of a name": `#(materialize) name="s.same"
source: one is wh.sql("SELECT 1 AS id, 'x' AS category")
#(materialize) name="s.same"
source: two is wh.sql("SELECT 2 AS id")
#(materialize)
source: twin is wh.sql("SELECT 1 AS id, 'x' AS category")
#(materialize)
source: over_twin is twin -> { group_by: id }
`,
         "a rollup that follows its base": `#(materialize) freshness.window="1h" freshness.fallback=refuse
source: by_hand is wh.sql("SELECT 1 AS id, 'x' AS category")
#(materialize) freshness.window="2h" freshness.fallback=refuse
source: over_it is by_hand -> { group_by: id; aggregate: n is count() } extend {
  primary_key: id
  #(rollup) grain=["id"]
  measure: s is n.sum()
}
source: joined is wh.table('orders') extend {
  join_one: over_it on id = over_it.id
  #(rollup) grain=["over_it.id"]
  measure: c is count()
  #(materialize)
  view: v is { group_by: over_it.id }
}
`,
      };
      for (const managed of [false, true])
         for (const withTypes of [true, false])
            for (const [kind, text] of Object.entries(KINDS)) {
               const how = `${managed ? "managed" : "not managed"}, types ${withTypes ? "read" : "not read"}`;
               it(`${kind}: ${how}`, async () => {
                  const opened = await open(
                     { "m.malloy": text },
                     { dialect: "postgres" },
                  );
                  const { tables } = await versionFileOf(opened, { withTypes });
                  recordConnectionType(
                     opened.connections.get("wh")!,
                     "postgres",
                     { managed },
                  );
                  const { packagePlan } = await computeLoadPlan({
                     ...publishedOf(opened),
                     // A reader that gives no types leaves the table out.
                     ...(!withTypes && {
                        readUpstreamSchemas: async () => ({}),
                     }),
                  });
                  expect(atSettings(tables, opened)).toEqual({
                     ...comparable(packagePlan),
                     // The file leaves out a table whose types it lacks.
                     ...(!withTypes && { upstreamSchemas: {} }),
                  });
               }, 60_000);
            }
   });

   it("keeps an access rule's own reason over author SQL on a managed connection, and is the load's plan otherwise", async () => {
      const opened = await open(
         {
            "m.malloy": `##! experimental.givens
given: TEAMS :: string[]
source: orders is wh.table('orders')
#(materialize)
source: by_hand is wh.sql("SELECT 1 AS id, 'x' AS category")
#(access_filter) category in $TEAMS
source: rows is by_hand extend { dimension: again is category }
#(materialize)
source: over_rows is rows -> { group_by: again }
#(authorize) 'a' in $TEAMS
source: gated is by_hand extend {
  dimension: twice is id * 2
  #(materialize)
  view: v is { group_by: twice }
}
#(materialize)
source: alone is orders -> { group_by: category }
`,
         },
         { dialect: "postgres" },
      );
      const { tables } = await versionFileOf(opened);
      const refusedByRule = Object.keys(tables.plan.plan!.refusedSources!);
      expect(refusedByRule).toHaveLength(2);
      recordConnectionType(opened.connections.get("wh")!, "postgres", {
         managed: true,
      });
      const made = atSettings(tables, opened);
      const loaded = comparable(await loadPlanOf(opened));
      expect(Object.keys(made.plan!.sources!).map(nameOf)).toEqual(["alone"]);
      const refusedOf = (plan: typeof made) => plan.plan!.refusedSources!;
      expect(refusedByRule.map((id) => refusedOf(made)[id])).toEqual(
         refusedByRule.map((id) => tables.plan.plan!.refusedSources![id]),
      );
      // A load names the SQL under it instead, which is no fault of its own.
      expect(refusedByRule.map((id) => refusedOf(loaded)[id]!.reason)).toEqual([
         "upstream_table_unusable",
         "upstream_table_unusable",
      ]);
      const others = (plan: typeof made) => ({
         ...plan,
         plan: {
            ...plan.plan,
            refusedSources: Object.fromEntries(
               Object.entries(refusedOf(plan)).filter(
                  ([id]) => !refusedByRule.includes(id),
               ),
            ),
         },
         eligibilityRefused: undefined,
         refusalNotices: undefined,
         refused: undefined,
      });
      expect(others(made)).toEqual(others(loaded));
   }, 60_000);

   it("leaves out the tables of a connection that does not resolve", async () => {
      const opened = await open(MODELS, { dialect: "postgres" });
      const { tables } = await versionFileOf(opened);
      const { duckdb } = opened;
      const made = atSettings(tables, {
         ...opened,
         connections: new Map([["duckdb", duckdb]]),
      });
      expect(made.plan!.sources).toEqual({});
      expect(made.eligible).toEqual([]);
      expect(made.plan!.omittedSources!.length).toBeGreaterThanOrEqual(5);
      expect(new Set(Object.values(made.addresses))).toEqual(
         new Set(["connection_unresolved"]),
      );
   }, 60_000);
});

const SHOP = `source: orders is duckdb.sql("SELECT 1 AS id, 'CA' AS state, 2.5 AS amount") extend {
  measure: n is count()
}
`;
const STORES = `import { orders } from "base.malloy"
#(materialize) name="one"
source: by_state is orders -> { group_by: state; aggregate: n }
#(materialize) name="two"
source: same_by_state is orders -> { group_by: state; aggregate: n }
source: sales is orders extend {
  #(rollup) grain=["state"]
  measure: total is amount.sum()
  #(materialize)
  view: totals is { group_by: state; aggregate: total }
}
#(materialize)
query: asked is orders -> { group_by: id }
source: more is sales extend { dimension: twice is amount * 2 }
source: joined is orders extend { join_one: sales on id = sales.id }
`;
const READS = `import "base.malloy"
import "stores.malloy"
source: plain is orders
export { sales, more, joined, plain }
`;
const MODELS = {
   "base.malloy": SHOP,
   "stores.malloy": STORES,
   "reads.malloy": READS,
};

describe("on each dialect that stores a table, the same", () => {
   for (const dialect of Object.keys(WAREHOUSES) as StoredDialect[]) {
      it(
         dialect,
         async () => {
            const opened = await open({ "m.malloy": EVERY_KIND }, { dialect });
            const { tables, addresses } = await proven(opened);
            expect(Object.values(addresses)).not.toContain(undefined);
            expect(Object.keys(addresses).length).toBeGreaterThanOrEqual(6);
            const placed = Object.values(tables.tables).filter((t) => t.target);
            expect(placed.length).toBeGreaterThan(0);
            expect(Object.values(tables.tables).some((t) => t.authorSql)).toBe(
               true,
            );
         },
         60_000,
      );
   }
});

it("the release's own part in a version's key says what is planned", async () => {
   const planned = await Promise.all(
      (Object.keys(WAREHOUSES) as StoredDialect[])
         .sort()
         .map(async (dialect) => {
            const opened = await open(
               {
                  "m.malloy": EVERY_KIND,
                  "beside.malloy": BESIDE_EVERY_KIND,
                  ...THROUGH_FILES,
               },
               { dialect },
            );
            const { tables, failed } = await versionFileOf(opened, {
               materialization: { schedule: "0 6 * * *" },
            });
            expect(failed).toEqual([]);
            const { plan, eligibility, indexes, entryPoints } = tables;
            const kinds = {
               inParts: Object.values(plan.plan?.sources ?? {}).some(
                  ({ name }) => name === "in_parts",
               ),
               indexes: indexes.length > 0,
               gated: entryPoints.some(({ gated }) => gated),
               refused:
                  Object.keys({
                     ...plan.plan?.refusedSources,
                     ...eligibility.refused,
                  }).length > 0,
            };
            expect({ dialect, ...kinds }).toEqual({
               dialect,
               indexes: true,
               gated: true,
               refused: true,
               // The others refuse it.
               inParts: /^(duckdb|postgres|snowflake|standardsql)$/.test(
                  dialect,
               ),
            });
            return withoutFolder(withSteadyNames(tables), COMPILE_ROOT);
         }),
   );
   expect(
      digest(["planned", ...planned]),
      "This change can give a version another plan of its stored tables, so servers must plan theirs again. " +
         "Write the received value into packages/server/src/service/address/compiler_output.json. " +
         'For a change of the plan that this value does not show, add a sentence to its "planChanges".',
   ).toBe(stated.storedTables);
}, 60_000);

describe("the facts of a version's stored tables", () => {
   it("say once of each source that reaches one how to learn of its strings", async () => {
      const models = {
         "base.malloy": `source: orders is wh.table('s.orders')
source: other is wh.table('s.other')
source: over is orders extend {
  dimension: loud is upper(category)
  #(rollup) grain=["category"]
  measure: n is count()
}
source: on_over is over extend { dimension: louder is upper(category) }`,
         "m.malloy": `import "base.malloy"
#(materialize) name="s.stored"
source: stored is orders -> { group_by: category }
source: on_stored is stored extend { dimension: again is category }`,
         "n.malloy": `import "m.malloy"`,
      };
      const { tables } = await versionFileOf(
         await open(models, { dialect: "postgres" }),
      );
      expect(
         tables.strings.map(({ sourceID, reached }) => [
            nameOf(sourceID),
            // Without the hash of a rollup's name.
            reached.map((id) => nameOf(id).split("__")[0]),
         ]),
      ).toEqual([
         ["on_over", ["over"]],
         ["on_stored", ["stored"]],
         ["over", ["over"]],
         ["stored", ["stored"]],
      ]);
      const none = {
         "base.malloy": models["base.malloy"].replace(/^ *#.*\n/m, ""),
      };
      const empty = await versionFileOf(
         await open(none, { dialect: "postgres" }),
      );
      expect(empty.tables.strings).toEqual([]);
   });

   it("walk the models for what access reads only where a table is planned", async () => {
      const walks = spyOn(accessClosure, "collectAccessReads");
      try {
         const plain = MODELS["stores.malloy"].replaceAll(/^ *#\(.*\n/gm, "");
         await versionFileOf(
            await open({ "base.malloy": SHOP, "stores.malloy": plain }),
         );
         expect(walks).not.toHaveBeenCalled();
         await versionFileOf(await open(MODELS));
         expect(walks).toHaveBeenCalledTimes(Object.keys(MODELS).length);
      } finally {
         walks.mockRestore();
      }
   });

   it("give two tables of one content with two names two addresses", async () => {
      const { tables, addresses } = await proven(await open(MODELS));
      expect(Object.keys(tables.plan.tableFolds).map(nameOf).sort()).toEqual([
         "by_state",
         "same_by_state",
      ]);
      const of = Object.fromEntries(
         Object.entries(addresses).map(([id, one]) => [nameOf(id), one]),
      );
      expect(of.by_state).toMatch(/^[0-9a-f]{64}$/);
      expect(of.same_by_state).toMatch(/^[0-9a-f]{64}$/);
      expect(of.same_by_state).not.toBe(of.by_state);
   });

   it("give the address of a table that the plan refuses once it is known", async () => {
      const opened = await open({
         "base.malloy": SHOP,
         "m.malloy": `import "base.malloy"
#(materialize) name="same"
source: one is orders -> { group_by: state }
#(materialize) name="same"
source: two is orders -> { group_by: id }
#(materialize)
source: over_one is one -> { aggregate: rows is count() }
#(materialize)
source: good is orders -> { aggregate: n }
`,
      });
      const { textAddresses, connectionTypes } = await compilePackageBuildPlan(
         publishedOf(opened),
      );
      const { tables } = await versionFileOf(opened);
      const names = (of: object) => Object.keys(of).map(nameOf).sort();
      expect(names(tables.plan.tables)).toEqual(["good"]);
      expect(names(tables.tables)).toEqual(["good", "one", "over_one", "two"]);
      const fromFile = addressesOf(tables, opened, connectionTypes!);
      expect(Object.values(fromFile)).not.toContain(undefined);
      expect(fromFile).toEqual(textAddresses as typeof fromFile);
   });

   it("name what each file reads of the tables", async () => {
      const { tables } = await versionFileOf(await open(MODELS));
      const readers = tables.readers.map(({ modelPath, name, tables }) => [
         modelPath,
         name,
         tables.map(nameOf).sort(),
      ]);
      const [, , ofSales] = readers.find(([, name]) => name === "sales")!;
      expect(ofSales).toHaveLength(2);
      expect(readers.map(([path, name]) => `${path} ${name}`).sort()).toEqual([
         "reads.malloy asked",
         "reads.malloy sales",
         "stores.malloy asked",
         "stores.malloy sales",
      ]);
      const reads = Object.fromEntries(
         tables.entryPoints
            .filter(({ modelPath }) => modelPath === "reads.malloy")
            .map(({ name, reads }) => [name, reads.map(nameOf)]),
      );
      expect(Object.keys(reads).sort()).toEqual([
         "joined",
         "more",
         "plain",
         "sales",
      ]);
      expect(reads.plain).toEqual([]);
      for (const name of ["joined", "more", "sales"]) {
         expect(reads[name]).toContain("sales");
      }
   });

   it("name what a file reads, exported or not, and the other names of a source with rollups", async () => {
      const { tables } = await versionFileOf(
         await open({
            "base.malloy": `source: raw is duckdb.sql("SELECT 'CA' AS state, 1 AS n")
#(materialize)
source: hidden is raw -> { group_by: state }
source: sold is raw extend {
   #(rollup) grain=["state"]
   measure: total is n.sum()
}
source: renamed is sold
source: longer is sold extend { dimension: twice is state }
`,
            "index.malloy": `import { hidden, first is sold } from "base.malloy"
source: other is first
source: joins is first extend { join_one: hidden on state = hidden.state }
export { other }
`,
            "plain.malloy": `source: raw is duckdb.sql("SELECT 'CA' AS state")`,
         }),
      );
      const readers = tables.readers.map(({ modelPath, name }) => [
         modelPath,
         name,
      ]);
      expect(readers.sort()).toEqual([
         ["base.malloy", "renamed"],
         ["base.malloy", "sold"],
         ["index.malloy", "first"],
         ["index.malloy", "other"],
      ]);
      const reached = Object.fromEntries(
         Object.entries(tables.reached).map(([path, ids]) => [
            path,
            ids.map(nameOf),
         ]),
      );
      expect(reached).toEqual({
         "base.malloy": ["hidden", "renamed", "sold"],
         "index.malloy": ["hidden", "other", "sold"],
      });
   });

   it("name the tables that a build reads, and not one that only a read joins", async () => {
      const { tables } = await versionFileOf(
         await open({
            "base.malloy": SHOP,
            "m.malloy": `import "base.malloy"
#(materialize)
source: base_of is orders -> { group_by: state; aggregate: n }
#(materialize)
source: over_it is base_of -> { group_by: state }
#(materialize)
source: beside is orders -> { group_by: state } extend { join_one: base_of on state = base_of.state }
`,
         }),
      );
      expect(
         Object.entries(tables.tables)
            .map(([id, { builtOver }]) => [nameOf(id), builtOver?.map(nameOf)])
            .sort(),
      ).toEqual([
         ["base_of", undefined],
         ["beside", undefined],
         ["over_it", ["base_of"]],
      ]);
   });

   it("name each source's primary key, and none where nothing is stored", async () => {
      const keysOf = async (declared: string) => {
         const { tables } = await versionFileOf(
            await open({
               "m.malloy": `source: orders is duckdb.sql("SELECT 1 AS id") extend { primary_key: id }
source: more is orders extend { join_one: orders on id = orders.id }
source: none is duckdb.sql("SELECT 2 AS id")
${declared}query: asked is orders -> { group_by: id }
`,
            }),
         );
         return Object.entries(tables.primaryKeys).map(([id, key]) => [
            nameOf(id),
            key,
         ]);
      };
      expect(await keysOf("#(materialize)\n")).toEqual([
         ["more", "id"],
         ["orders", "id"],
      ]);
      expect(await keysOf("")).toEqual([]);
   });

   it("move the version's key with what they were made from, and not the models'", async () => {
      const opened = await open(MODELS);
      const keys = [
         await versionFileOf(opened),
         await versionFileOf(opened),
         await versionFileOf(opened, { versionScoped: true }),
         await versionFileOf(opened, {
            materialization: { schedule: "@daily" },
         }),
         await versionFileOf(opened, { version: { id: "1.0.0" } }),
         await versionFileOf(opened, { version: { id: "1.0.1" } }),
      ].map(({ inputsHash }) => inputsHash);
      expect(keys[1]).toBe(keys[0]!);
      expect(new Set(keys).size).toBe(5);
   });

   it("hold an upstream's types, and the version where none were read of what may be a file", async () => {
      const at = async (type: string, withTypes: boolean) => {
         const opened = await open({
            "m.malloy": `#(materialize)
source: rows is duckdb.table('t') -> { group_by: id }
`,
         });
         await opened.duckdb.runSQL(`CREATE OR REPLACE TABLE t (id ${type})`);
         const { tables, inputsHash } = await versionFileOf(opened, {
            withTypes,
         });
         const [table] = Object.values(tables.tables);
         return { inputsHash, address: table!.address };
      };
      // Malloy reads one type of both.
      const one = await at("DECIMAL(12,4)", true);
      const two = await at("DECIMAL(12,2)", true);
      expect(one.address).toHaveProperty("upstream");
      expect(two.address).not.toEqual(one.address);
      expect(two.inputsHash).not.toBe(one.inputsHash);
      // Its name may be a file's of the package, so the version stands for it.
      expect((await at("DECIMAL(12,4)", false)).address).toMatchObject({
         packageFiles: [{ path: "t", versionId: "1.0.0" }],
      });
   });
});
