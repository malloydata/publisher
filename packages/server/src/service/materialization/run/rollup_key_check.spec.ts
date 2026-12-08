// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The rollup key check (known limitation 29): a `#(rollup)` rollup
 * whose grain is the key of a join_one is checked, after its build, for a
 * key value its base holds more than once. Through real builds run after run
 * as auto-run drives them: the verdict is written into the table's column
 * contract, rides on its entry while that table stands, and a rebuild checks
 * again. The contract is the one store of key verdicts a bind reads.
 */

import type { Connection as MalloyConnection } from "@malloydata/malloy";
import { afterEach, describe, expect, it } from "bun:test";
import { tempBuildPlanPackages } from "../../../test_helpers/incremental_test_harness";
import {
   rollupPlansIn,
   sourcesIn,
   targetsIn,
} from "../../../test_helpers/materialization_test_fixtures";
import { computeSourceEntityId } from "../plan/addressing";
import { compilePackageBuildPlan } from "../plan/build_plan_compile";
import type { MaterializePlan, RollupVariantPlan } from "../domain/table_plans";
import {
   PackageMaterialization,
   type PackageMaterializationOwner,
} from "../package_materialization";
import type {
   BuildInstruction,
   KeyUniqueness,
   ManifestEntry,
} from "../domain/types";
import {
   contractKeyName,
   joiningKeyName,
   keyUniquenessOfContract,
   parseContract,
} from "../domain/column_contract";
import {
   INLINE_UNIQUENESS_KEY,
   UniquenessLedger,
   withoutUniquenessPasses,
} from "./inline_uniqueness";
import { InstructedBuild } from "./instructed_build";
import { splitManifestEntries } from "./manifest_loader";
import { type BuildEnvironment } from "./build_upstreams";
import { buildSource } from "./source_build";
import { contractFor } from "../../../test_helpers/contract_fixture";
import { packageRelativeSourceID } from "../text/read_text";

const packages = tempBuildPlanPackages();
afterEach(async () => {
   await packages.cleanup();
});

const SEED = [
   "CREATE OR REPLACE TABLE crew_src AS SELECT * FROM (VALUES (1, 3), (3, 2), (5, 4)) AS t(flight_id, size)",
   "CREATE OR REPLACE TABLE flights_src AS SELECT * FROM (VALUES (1, 'AA'), (2, 'AA'), (3, 'BB')) AS t(id, carrier)",
   "CREATE OR REPLACE TABLE segs_src AS SELECT * FROM (VALUES (10, 1, 2.0), (11, 1, 3.0), (12, 3, 4.0)) AS t(seg_id, flight_id, miles)",
   "CREATE OR REPLACE TABLE accounts_src AS SELECT * FROM (VALUES (1, 'EU', true), (2, 'EU', true), (3, 'NA', true)) AS t(account_id, region, active)",
   "CREATE OR REPLACE TABLE subs_src AS SELECT * FROM (VALUES (10, 1, DATE '2026-01-01', 100.0), (11, 2, DATE '2026-02-01', 50.0)) AS t(sub_id, account_id, period, amount)",
   "CREATE OR REPLACE TABLE wide_flights_src AS SELECT * FROM (VALUES (9007199254740992::UHUGEINT, 'AA')) AS t(id, carrier)",
   "CREATE OR REPLACE TABLE narrow_segs_src AS SELECT * FROM (VALUES (1, 9007199254740992::BIGINT, 2.0)) AS t(seg_id, flight_id, miles)",
   "CREATE OR REPLACE TABLE wide_segs_src AS SELECT * FROM (VALUES (1, 9007199254740992::HUGEINT, 2.0)) AS t(seg_id, flight_id, miles)",
];

const CREW = `source: crew is duckdb.table('crew_src') extend {
  primary_key: flight_id
  #(rollup) grain=["flight_id"]
  measure: crew_size is size.sum()
}
`;

/** `flights` joins `crew` one-to-one on the rollup's grain. */
const JOINED = `${CREW}
source: flights is duckdb.table('flights_src') extend {
  primary_key: id
  join_one: crew with id
  measure: flight_count is count()
}
`;

/**
 * `flights` reads `crew` through a join_many on its primary key, so the leg
 * re-points it as a join_one at the key: the query source's key is checked.
 */
const MANY = `${CREW}
source: flights is duckdb.table('flights_src') extend {
  primary_key: id
  join_many: crew on crew.flight_id = id
  measure: flight_count is count()
}
`;

/**
 * The key check `entry`'s contract records under `level`, `subject` and
 * `keyColumn` ({@link contractKeyName}), as the key column and what it
 * found; undefined when it records none.
 */
function contractCheck(
   entry: ManifestEntry | undefined,
   level: "rollup" | "parent" | "grain_join",
   subject: string,
   keyColumn: string,
): { keyColumn: string; unique: boolean } | undefined {
   const check = parseContract(entry?.contract)?.keys?.[
      contractKeyName(level, subject, keyColumn)
   ];
   return check ? { keyColumn, unique: check.unique } : undefined;
}

async function scenario(model: string) {
   const pkg = await packages.create(model);
   const duckdb = (await pkg.getMalloyConnection(
      "duckdb",
   )) as unknown as MalloyConnection;
   for (const sql of SEED) await duckdb.runSQL(sql);
   const compiled = await compilePackageBuildPlan(pkg);
   const [rollupID] = Object.keys(rollupPlansIn(compiled) ?? {});
   const rollup = rollupPlansIn(compiled)?.[rollupID ?? ""] as
      | RollupVariantPlan
      | undefined;
   const source = sourcesIn(compiled)[rollupID ?? ""];
   const address = source
      ? computeSourceEntityId(
           source,
           compiled.connectionDigests,
           targetsIn(compiled)?.[rollupID ?? ""],
        )
      : "";
   const environment = {
      getApiConnection: () => ({ name: "duckdb", type: "duckdb" }),
      getEnvironmentName: () => "env",
      getEnvironmentPath: () => pkg.getPackagePath(),
      // Contract keys name a checked source by its package-relative sourceID.
      getPackagePath: () => pkg.getPackagePath(),
   } as unknown as BuildEnvironment;
   const build = new InstructedBuild({
      buildOneSource: buildSource,
      tableNotOwned: async () => undefined,
   });
   const instruction = {
      sourceEntityId: address,
      materializedTableId: "mt-rollup",
      physicalTableName: "crew_rollup_t",
      realization: "COPY",
   } as BuildInstruction;

   let previous: Record<string, ManifestEntry> = {};
   let runs = 0;
   /** One auto-run: the rollup is rebuilt when `rebuild`, else its entry is carried. */
   async function run(rebuild: boolean) {
      runs += 1;
      const ledger = new UniquenessLedger(undefined, `run-${runs}`);
      const result = await build.run({
         compiled,
         environment,
         instructions: rebuild ? [instruction] : [],
         seedEntries: rebuild ? {} : previous,
         signal: new AbortController().signal,
         priorRefusals: [],
         hostInstructed: false,
         uniqueness: ledger,
      });
      expect(result.failures).toEqual({});
      previous = result.entries;
      return result;
   }
   type Run = Awaited<ReturnType<typeof run>>;
   /** The rollup's own key check its table's contract records. */
   const record = (r: Run) =>
      rollup?.keyCheck
         ? contractCheck(
              r.entries[address],
              "rollup",
              "",
              rollup.keyCheck.keyColumn,
           )
         : undefined;
   /** A query source's primary key check (the first planned, else `sourceID`'s). */
   const parentRecord = (r: Run, sourceID?: string) => {
      const check = rollup?.parentKeyChecks?.find(
         (c) => sourceID === undefined || c.sourceID === sourceID,
      );
      return check
         ? contractCheck(
              r.entries[address],
              "parent",
              packageRelativeSourceID(pkg.getPackagePath(), check.sourceID),
              check.keyColumn,
           )
         : undefined;
   };
   /** The grain join key check of `join` its table's contract records. */
   const grainJoinRecord = (r: Run, join: string, keyColumn: string) =>
      contractCheck(r.entries[address], "grain_join", join, keyColumn);
   return {
      duckdb,
      compiled,
      rollup,
      address,
      packagePath: pkg.getPackagePath(),
      run,
      record,
      parentRecord,
      grainJoinRecord,
   };
}

/** #2048's repro: `subs`' rollup grain reads `account.region` through a join_one, `accounts` by `body`. */
function grainJoinModel(
   accounts = "",
   join = "join_one: account is accounts with account_id",
) {
   return `source: accounts is duckdb.table('accounts_src') extend {
  primary_key: account_id${accounts}
}
source: subs is duckdb.table('subs_src') extend {
  primary_key: sub_id
  ${join}
  dimension: period_month is period.month
  #(rollup) grain=["account.region", "period_month"]
  measure: mrr is amount.sum()
}
`;
}

describe("the rollup key check, on a build", () => {
   it("is planned for a rollup whose grain a join_one keys on, and only then", async () => {
      const joined = await scenario(JOINED);
      expect(joined.rollup?.keyCheck?.keyColumn).toBe("flight_id");
      expect(joined.rollup?.keyCheck?.sql).toMatch(/HAVING/i);
      // No join_one reads the rollup's key: no check, no scan.
      const alone = await scenario(CREW);
      expect(alone.rollup).toBeDefined();
      expect(alone.rollup?.keyCheck).toBeUndefined();
   });

   it(
      "records unique, carries it with the table, and checks again on a rebuild",
      async () => {
         const s = await scenario(JOINED);
         const first = await s.run(true);
         expect(s.record(first)).toEqual({
            keyColumn: "flight_id",
            unique: true,
         });

         // Carried, unchanged: the contract rides along on the entry.
         const second = await s.run(false);
         expect(s.record(second)).toEqual(s.record(first));

         // A duplicate in the warehouse does not reach the table until it
         // is rebuilt: the check still describes the rows the table holds.
         await s.duckdb.runSQL("INSERT INTO crew_src VALUES (1, 9)");
         const third = await s.run(false);
         expect(s.record(third)?.unique).toBe(true);

         // The rebuild holds the duplicate: the check runs again and says so.
         const fourth = await s.run(true);
         expect(s.record(fourth)?.unique).toBe(false);
         // And a duplicate is carried as faithfully as a pass.
         const fifth = await s.run(false);
         expect(s.record(fifth)?.unique).toBe(false);
      },
      { timeout: 60000 },
   );

   it(
      "records nothing when the check cannot run, and never fails the build",
      async () => {
         const s = await scenario(JOINED);
         if (s.rollup?.keyCheck)
            s.rollup.keyCheck.sql = "SELECT * FROM nowhere";
         const first = await s.run(true);
         expect(Object.keys(first.entries)).toContain(s.address);
         expect(s.record(first)).toBeUndefined();
      },
      { timeout: 60000 },
   );
});

describe("the grain join key check, on a build (#2048, option A)", () => {
   it("is planned for each join_one the grain reads, keyed on one column of a named source", async () => {
      const s = await scenario(grainJoinModel());
      expect(
         s.rollup?.grainJoinKeyChecks?.map(({ join, keyColumn }) => ({
            join,
            keyColumn,
         })),
      ).toEqual([{ join: "account", keyColumn: "account_id" }]);
      expect(s.rollup?.grainJoinKeyChecks?.[0]?.sql).toMatch(/HAVING/i);
      // An inline extend is no source a query can name: no check, and a
      // query that reads nothing through the join answers live.
      const inline = await scenario(
         grainJoinModel(
            "",
            "join_one: account is accounts extend { where: active } with account_id",
         ),
      );
      expect(inline.rollup?.joinOneGrain).toBeDefined();
      expect(inline.rollup?.grainJoinKeyChecks).toBeUndefined();
   });

   it("is not planned for a grain whose joined field reads a join of the joined source", async () => {
      // `owner_region` reads `accounts`' own join_one `owner`: the build joins
      // past `account`, which a check of `account_id` alone does not cover.
      const s =
         await scenario(`source: owners is duckdb.sql("select 100 as owner_id, 'X' as oregion") extend {
  primary_key: owner_id
}
source: accounts is duckdb.table('accounts_src') extend {
  primary_key: account_id
  dimension: owner_id is 100
  join_one: owner is owners with owner_id
  dimension: owner_region is owner.oregion
}
source: subs is duckdb.table('subs_src') extend {
  primary_key: sub_id
  join_one: account is accounts with account_id
  dimension:
    period_month is period.month
    owner_r is account.owner_region
  #(rollup) grain=["account.owner_region", "period_month"]
  measure: mrr is amount.sum()
  #(rollup) grain=["owner_r", "period_month"]
  measure: n is count()
}
`);
      const plans = Object.values(
         rollupPlansIn(s.compiled) ?? {},
      ) as RollupVariantPlan[];
      expect(plans).toHaveLength(2);
      for (const plan of plans) {
         expect(plan.joinOneGrain).toEqual([
            expect.objectContaining({ join: "account", uncovered: true }),
         ]);
         expect(plan.grainJoinKeyChecks).toBeUndefined();
      }
   });

   it(
      "records unique, carries it with the table, and checks again on a rebuild",
      async () => {
         const s = await scenario(grainJoinModel());
         const first = await s.run(true);
         expect(s.grainJoinRecord(first, "account", "account_id")).toEqual({
            keyColumn: "account_id",
            unique: true,
         });
         // Carried with the table, unchanged.
         const second = await s.run(false);
         expect(s.grainJoinRecord(second, "account", "account_id")).toEqual(
            s.grainJoinRecord(first, "account", "account_id"),
         );
         // A repeat in the joined source reaches the verdict at the rebuild,
         // the table its partials inflate; a NULL key is not one.
         await s.duckdb.runSQL(
            "INSERT INTO accounts_src VALUES (NULL, 'EU', true), (NULL, 'NA', true)",
         );
         expect(
            s.grainJoinRecord(await s.run(true), "account", "account_id")
               ?.unique,
         ).toBe(true);
         await s.duckdb.runSQL(
            "INSERT INTO accounts_src VALUES (1, 'EU', true)",
         );
         const third = await s.run(false);
         expect(s.grainJoinRecord(third, "account", "account_id")?.unique).toBe(
            true,
         );
         const fourth = await s.run(true);
         expect(
            s.grainJoinRecord(fourth, "account", "account_id")?.unique,
         ).toBe(false);
         expect(
            s.grainJoinRecord(await s.run(false), "account", "account_id")
               ?.unique,
         ).toBe(false);
      },
      { timeout: 60000 },
   );

   it(
      "reads the joined source as a query of it does, its own where: included",
      async () => {
         const s = await scenario(grainJoinModel("\n  where: active"));
         await s.duckdb.runSQL(
            "INSERT INTO accounts_src VALUES (1, 'EU', false)",
         );
         const first = await s.run(true);
         expect(s.grainJoinRecord(first, "account", "account_id")?.unique).toBe(
            true,
         );
      },
      { timeout: 60000 },
   );

   it(
      "records nothing when the check cannot run, and never fails the build",
      async () => {
         const s = await scenario(grainJoinModel());
         for (const check of s.rollup?.grainJoinKeyChecks ?? []) {
            check.sql = "SELECT * FROM nowhere";
         }
         const first = await s.run(true);
         expect(Object.keys(first.entries)).toContain(s.address);
         expect(
            s.grainJoinRecord(first, "account", "account_id"),
         ).toBeUndefined();
      },
      { timeout: 60000 },
   );
});

describe("the query source's primary key check, on a build", () => {
   it("is planned for a rollup a source reads through a join_many on its key, and only then", async () => {
      const many = await scenario(MANY);
      expect(many.rollup?.parentKeyChecks?.map((c) => c.keyColumn)).toEqual([
         "id",
      ]);
      expect(many.rollup?.parentKeyChecks?.[0]?.connectionName).toBe("duckdb");
      // A join_one read at its key needs none.
      const one = await scenario(JOINED);
      expect(one.rollup?.parentKeyChecks).toBeUndefined();
   });

   it("is not planned for a source whose rows depend on a given, with or without a default", async () => {
      // Compiled once at plan time, the check would read the default
      // caller's rows (or not compile), not the rows another caller reads.
      for (const given of [
         "given: CARRIER :: string is 'AA'",
         "given: CARRIER :: string",
      ]) {
         const scoped = await scenario(`##! experimental.givens
${given}
${MANY.replace(
   "primary_key: id\n",
   "primary_key: id\n  where: carrier = $CARRIER\n",
)}`);
         expect(scoped.rollup).toBeDefined();
         expect(scoped.rollup?.parentKeyChecks).toBeUndefined();
      }
   });

   it(
      "records unique, carries it with the rollup's table, and checks again on a rebuild",
      async () => {
         const s = await scenario(MANY);
         const first = await s.run(true);
         expect(s.parentRecord(first)).toEqual({
            keyColumn: "id",
            unique: true,
         });
         const second = await s.run(false);
         expect(s.parentRecord(second)).toEqual(s.parentRecord(first));
         // A repeated key, and a NULL one, each found on the next build.
         await s.duckdb.runSQL("INSERT INTO flights_src VALUES (1, 'BB')");
         const third = await s.run(true);
         expect(s.parentRecord(third)?.unique).toBe(false);
         await s.duckdb.runSQL("DELETE FROM flights_src WHERE carrier = 'BB'");
         await s.duckdb.runSQL("INSERT INTO flights_src VALUES (NULL, 'CC')");
         const fourth = await s.run(true);
         expect(s.parentRecord(fourth)?.unique).toBe(false);
      },
      { timeout: 60000 },
   );
});

/**
 * `flights` joins `segments` on `flight_id`, not on `segments`' own primary
 * key: since malloydata/malloy#3208 live counts and sums `segments` through
 * the join over the rows whose `seg_id` is not NULL, and its rollup over
 * every row, so the rollup's build checks `seg_id` unique and never NULL.
 */
const SEGS = `source: segments is duckdb.table('segs_src') extend {
  primary_key: seg_id
  #(rollup) grain=["flight_id"]
  measure: seg_miles is miles.sum()
}
source: flights is duckdb.table('flights_src') extend {
  primary_key: id
  join_many: segments on segments.flight_id = id
}
`;

describe("the joined source's own primary key check, on a build", () => {
   it("is planned for a rollup whose base a join reaches on another column, and only then", async () => {
      const segs = await scenario(SEGS);
      expect(
         segs.rollup?.parentKeyChecks?.map((c) => [
            c.sourceID.split("@")[0],
            c.keyColumn,
         ]),
      ).toEqual(
         expect.arrayContaining([
            ["flights", "id"],
            ["segments", "seg_id"],
         ]),
      );
      // A join keyed on the joined source's primary key needs none.
      const many = await scenario(MANY);
      expect(many.rollup?.parentKeyChecks?.map((c) => c.keyColumn)).toEqual([
         "id",
      ]);
   });

   it(
      "records a NULL key as not unique on the next build",
      async () => {
         const s = await scenario(SEGS);
         const base = s.rollup?.parentKeyChecks?.find((c) =>
            c.sourceID.startsWith("segments@"),
         );
         expect(base).toBeDefined();
         const first = await s.run(true);
         expect(s.parentRecord(first, base!.sourceID)).toEqual({
            keyColumn: "seg_id",
            unique: true,
         });
         await s.duckdb.runSQL("INSERT INTO segs_src VALUES (NULL, 1, 9.0)");
         const second = await s.run(true);
         expect(s.parentRecord(second, base!.sourceID)?.unique).toBe(false);
      },
      { timeout: 60000 },
   );
});

/** `crew`'s rows are a persisted source's: the rollup's build reads its table. */
const STACKED = `##! experimental { persistence }
#@ persist name="crew_p"
source: crew_base is duckdb.table('crew_src') -> { select: * }

source: crew is crew_base extend {
  primary_key: flight_id
  #(rollup) grain=["flight_id"]
  measure: crew_size is size.sum()
}

source: flights is duckdb.table('flights_src') extend {
  primary_key: id
  join_one: crew with id
  measure: flight_count is count()
}
`;

describe("a database rollup over a base that is itself stored", () => {
   it(
      "records no verdict for its key: its build grouped the stored table's rows, not the base's",
      async () => {
         const pkg = await packages.create(STACKED);
         const duckdb = (await pkg.getMalloyConnection(
            "duckdb",
         )) as unknown as MalloyConnection;
         for (const sql of SEED) await duckdb.runSQL(sql);
         const compiled = await compilePackageBuildPlan(pkg);
         const [rollupID] = Object.keys(compiled.tables).filter(
            (id) => compiled.tables[id]?.rollup,
         );
         const rollup = compiled.tables[rollupID ?? ""]
            ?.rollup as RollupVariantPlan;
         // A join_one is keyed on its grain, so a check is planned.
         expect(rollup.keyCheck?.keyColumn).toBe("flight_id");
         const addressOf = (id: string) =>
            computeSourceEntityId(
               compiled.tables[id]!.source,
               compiled.connectionDigests,
               compiled.tables[id]?.target,
            );
         const baseID = Object.keys(compiled.tables).find((id) =>
            id.startsWith("crew_base@"),
         )!;
         const instruction = (id: string, table: string) =>
            ({
               sourceEntityId: addressOf(id),
               materializedTableId: `mt-${table}`,
               physicalTableName: table,
               realization: "COPY",
            }) as BuildInstruction;
         const environment = {
            getApiConnection: () => ({ name: "duckdb", type: "duckdb" }),
            getEnvironmentName: () => "env",
            getEnvironmentPath: () => pkg.getPackagePath(),
         } as unknown as BuildEnvironment;
         const build = new InstructedBuild({
            buildOneSource: buildSource,
            tableNotOwned: async () => undefined,
         });
         const run = (
            instructions: BuildInstruction[],
            seed: Record<string, ManifestEntry>,
            id: string,
         ) =>
            build.run({
               compiled,
               environment,
               instructions,
               seedEntries: seed,
               signal: new AbortController().signal,
               priorRefusals: [],
               hostInstructed: false,
               uniqueness: new UniquenessLedger(undefined, id),
            });
         // The stored base holds a duplicate the warehouse no longer has.
         await duckdb.runSQL("INSERT INTO crew_src VALUES (1, 9)");
         const first = await run(
            [instruction(baseID, "crew_p"), instruction(rollupID!, "crew_r")],
            {},
            "run-1",
         );
         expect(first.failures).toEqual({});
         await duckdb.runSQL("DELETE FROM crew_src WHERE size = 9");
         // The rollup alone, over the base's table carried from run 1.
         const second = await run(
            [instruction(rollupID!, "crew_r")],
            first.entries,
            "run-2",
         );
         expect(second.failures).toEqual({});
         const rollupAddress = addressOf(rollupID!);
         expect(second.entries[rollupAddress]?.upstreamReuse).toBe("reused");
         // The base's own rows are unique now; the rows the rollup grouped
         // are not. No verdict: the join leg reads the key as unknown.
         expect(
            parseContract(second.entries[rollupAddress]?.contract)?.keys?.[
               contractKeyName("rollup", "", "flight_id")
            ],
         ).toBeUndefined();
      },
      { timeout: 60000 },
   );
});

describe("a run's ledger, beside the key checks", () => {
   // The table's contract is the one store of key verdicts: a run's ledger
   // keeps only the inlined join passes a later run may skip a check on.
   it("records no key verdict, and a record an earlier release wrote is not read", () => {
      const ledger = new UniquenessLedger(undefined, "run-1");
      ledger.markWritten("a", "t");
      expect(ledger.toMetadata()).toBeUndefined();
      // An earlier release's run record: its `rollupKeys` hold no pass, so
      // deleting a run leaves the record as it is.
      expect(
         withoutUniquenessPasses({
            mode: "auto",
            [INLINE_UNIQUENESS_KEY]: {
               passes: {},
               checks: [],
               rollupKeys: { a: { table: "t", keyColumn: "k", unique: true } },
            },
         }),
      ).toBeUndefined();
   });
});

/**
 * A package's materialization whose one model declares `contents`' sources,
 * with their primary keys, as a bind reads them.
 */
function declaring(
   contents: Record<string, { sourceID: string; primaryKey: string }>,
): PackageMaterialization {
   const model = {
      setServedCopyContext: () => {},
      setStringCapabilityReader: () => {},
      setScopeFactsRecorder: () => {},
      prepareServedCopy: async () => {},
      prepareServedCopyOver: async () => {},
      refreshStringCapabilities: async () => {},
      servedCopyStale: () => false,
      recordScopeFactsOver: async () => {},
      persistedViewBuilds: () => [],
      servedCopyProblems: () => [],
      gateLoadWarnings: () => [],
      storedColumnTypeMismatches: () => [],
      getModelDef: () => ({ contents }),
   };
   return new PackageMaterialization({
      models: () => new Map([["m.malloy", model]]),
      packageName: () => "pkg",
      packagePath: () => "/nowhere",
      malloyConfig: () => undefined,
   } as unknown as PackageMaterializationOwner);
}

/** A table's contract recording its rollup's own key check over `keyColumn`. */
const rollupChecked = (keyColumn: string, unique: boolean) => ({
   ...contractFor(),
   keys: {
      [contractKeyName("rollup", "", keyColumn)]: { unique, level: "rollup" },
   },
});

describe("a key check, bound for serving", () => {
   it("never reaches a binding through a manifest split, from the store or a host", () => {
      const database = {
         sourceEntityId: "a",
         physicalTableName: "r_t",
         connectionName: "duckdb",
         keyUniqueness: { keyColumn: "k", unique: true },
      } as unknown as ManifestEntry;
      // The contract is the one store of key verdicts: one an entry carries
      // is stripped, whoever sent it.
      for (const source of ["store", "host"]) {
         const split = splitManifestEntries({ a: database }, source);
         expect(split.tableNameManifest.a).toBeDefined();
         expect(split.tableNameManifest.a?.keyUniqueness).toBeUndefined();
      }
   });

   it("forgets a bound record when a run is about to write its table", async () => {
      const materialization = new PackageMaterialization({
         models: () => new Map(),
         packageName: () => "pkg",
         packagePath: () => "/nowhere",
      } as unknown as PackageMaterializationOwner);
      await materialization.bindCompiled({
         databaseAsGiven: true,
         database: {
            a: { tableName: "r_t", contract: rollupChecked("k", true) },
            b: { tableName: "s_t", contract: rollupChecked("k", false) },
         },
      });
      expect(
         materialization.verdicts.tableCatalog().bound.a?.keyUniqueness,
      ).toEqual({ keyColumn: "k", unique: true });
      materialization.forgetKeyUniqueness(["a", "b"]);
      const forgotten = () => {
         const bound = materialization.verdicts.tableCatalog().bound;
         // The passed check leaves the contract too, so no bind reads it back.
         expect(bound.a).toEqual({ tableName: "r_t", contract: contractFor() });
         // A repeat stays: it only declines.
         expect(bound.b?.keyUniqueness).toEqual({
            keyColumn: "k",
            unique: false,
         });
      };
      forgotten();
      await materialization.bindCompiled({ models: "installed" });
      forgotten();
   });

   it("warns the package of a rollup whose build found its join_one key repeated, while that is bound", async () => {
      const materialization = new PackageMaterialization({
         models: () => new Map(),
         packageName: () => "pkg",
         packagePath: () => "/nowhere",
      } as unknown as PackageMaterializationOwner);
      const rollup = (id: string, base: string) => ({
         name: `${base}__rollup`,
         sourceEntityId: id,
         modelPath: "m.malloy",
         preaggregate: {
            baseSourceName: base,
            grainDimensions: ["flight_id"],
            measures: ["crew_size"],
         },
      });
      materialization.plan.buildPlan = {
         sources: {
            "r1@m": rollup("a", "crew"),
            "r2@m": rollup("b", "crew_ok"),
            "p@m": { name: "plain", sourceEntityId: "c", preaggregate: null },
         },
      } as never;
      const repeated = rollupChecked("flight_id", false);
      await materialization.bindCompiled({
         databaseAsGiven: true,
         database: {
            a: { tableName: "r_t", contract: repeated },
            b: { tableName: "s_t", contract: rollupChecked("flight_id", true) },
            // Not a rollup: no warning, whatever it carries.
            c: { tableName: "p_t", contract: repeated },
         },
      });
      const warnings = materialization.repeatedJoinOneKeyWarnings();
      expect(warnings.map((w) => [w.subject, w.code, w.model])).toEqual([
         ["crew", "rollup-join-one-key-repeated", "m.malloy"],
      ]);
      expect(warnings[0].message).toContain("`flight_id` more than once");
      // A run about to rewrite the table keeps the repeat, and the warning:
      // only a passed check is forgotten.
      materialization.forgetKeyUniqueness(["a"]);
      expect(
         materialization.repeatedJoinOneKeyWarnings().map((w) => w.subject),
      ).toEqual(["crew"]);
   });

   it("warns, under the same code, of a join_one the grain reads whose key the build found repeated", async () => {
      const materialization = new PackageMaterialization({
         models: () => new Map(),
         packageName: () => "pkg",
         packagePath: () => "/nowhere",
      } as unknown as PackageMaterializationOwner);
      const rollup = (id: string) => ({
         name: `subs__rollup_${id}`,
         sourceEntityId: id,
         modelPath: "m.malloy",
         preaggregate: {
            baseSourceName: "subs",
            grainDimensions: ["account.region", "period_month"],
            measures: ["mrr"],
         },
      });
      materialization.plan.buildPlan = {
         sources: { "r1@m": rollup("a"), "r2@m": rollup("b") },
      } as never;
      const grainJoin = (unique: boolean) => ({
         ...contractFor(),
         keys: {
            [contractKeyName("grain_join", "account", "account_id")]: {
               unique,
               level: "grain_join",
            },
         },
      });
      await materialization.bindCompiled({
         databaseAsGiven: true,
         database: {
            a: { tableName: "r_t", contract: grainJoin(false) },
            b: { tableName: "s_t", contract: grainJoin(true) },
         },
      });
      const warnings = materialization.repeatedJoinOneKeyWarnings();
      expect(warnings.map((w) => [w.subject, w.code, w.model])).toEqual([
         ["subs", "rollup-join-one-key-repeated", "m.malloy"],
      ]);
      expect(warnings[0].message).toContain(
         "joins `account` on `account_id`, which the joined source holds more than once",
      );
      expect(warnings[0].message).toContain(
         "Queries that read nothing through `account` are answered live",
      );
   });

   it("does not warn of a join_one key for a rollup whose build ran only query source key checks", async () => {
      const materialization = declaring({
         flights: { sourceID: "flights@m", primaryKey: "id" },
      });
      materialization.plan.buildPlan = {
         sources: {
            "r1@m": {
               name: "segments__rollup",
               sourceEntityId: "a",
               modelPath: "m.malloy",
               preaggregate: {
                  baseSourceName: "segments",
                  grainDimensions: ["flight_id"],
                  measures: ["seg_miles"],
               },
            },
         },
      } as never;
      // No own key check (no join_one reads the rollup through its key):
      // only what each query source's primary key check found.
      for (const unique of [true, false]) {
         await materialization.bindCompiled({
            databaseAsGiven: true,
            database: {
               a: {
                  tableName: "r_t",
                  contract: {
                     ...contractFor(),
                     keys: {
                        "parent:flights@m.id": { unique, level: "parent" },
                     },
                  },
               },
            },
         });
         // Bound, and no warning.
         expect(
            materialization.verdicts.tableCatalog().bound.a?.keyUniqueness
               ?.parentKeys,
         ).toEqual({ "flights@m": unique });
         expect(materialization.repeatedJoinOneKeyWarnings()).toEqual([]);
      }
   });
});

// Q8, frozen: the table's contract is the one store of key verdicts. A bind
// reads every check off it, under the primary key each source declares now,
// for a table this server built and one a host's worker built alike; a
// verdict an entry brings any other way (a local run's record) is dropped,
// and a check that could not run, or ran under another key, is not passed.
describe("a bind's key checks, read only off the table's contract", () => {
   // `flights` keyed on `id`, and `segs` on `seg_id`, now; `a` is a rollup's
   // table, `p` a pair table that inlines `flights`' join_many `segs`.
   const contract = (
      keys: Record<string, boolean | "unverified">,
      producer?: string,
   ) => ({
      ...contractFor(),
      ...(producer ? { producer } : {}),
      keys: Object.fromEntries(
         Object.entries(keys).map(([name, found]) => [
            name,
            {
               unique: found === true,
               level: name.slice(0, name.indexOf(":")),
               ...(found === "unverified" ? { unverified: true } : {}),
            },
         ]),
      ),
   });
   const rows: {
      name: string;
      table: "a" | "p";
      entry: Record<string, unknown>;
      bound: KeyUniqueness | undefined;
   }[] = [
      {
         name: "a local run's verdict on the entry yields to the contract's",
         table: "a",
         entry: {
            keyUniqueness: {
               keyColumn: "flight_id",
               unique: true,
               parentKeys: { "flights@m": true },
               parentKeyColumns: { "flights@m": "id" },
            },
            contract: contract({
               "rollup:flight_id": false,
               "parent:flights@m.id": false,
            }),
         },
         bound: {
            keyColumn: "flight_id",
            unique: false,
            parentKeys: { "flights@m": false },
            parentKeyColumns: { "flights@m": "id" },
         },
      },
      {
         name: "a grain join key check binds by its join and key, a check that could not run as not passed",
         table: "a",
         entry: {
            contract: contract({
               "grain_join:account.account_id": true,
               "grain_join:owner.user_id": "unverified",
            }),
         },
         bound: {
            grainJoinKeys: {
               "account.account_id": true,
               "owner.user_id": false,
            },
         },
      },
      {
         name: "a local run's verdict with no contract to back it binds nothing",
         table: "a",
         entry: { keyUniqueness: { keyColumn: "flight_id", unique: true } },
         bound: undefined,
      },
      {
         name: "a check under a primary key the model has since moved binds nothing",
         table: "a",
         entry: {
            keyUniqueness: { parentKeys: { "flights@m": true } },
            contract: contract({ "parent:flights@m.old_id": true }),
         },
         bound: undefined,
      },
      {
         name: "a host-built contract's verdict binds as a local build's does",
         table: "a",
         entry: {
            contract: contract(
               { "rollup:flight_id": true, "parent:flights@m.id": true },
               "a host's worker",
            ),
         },
         bound: {
            keyColumn: "flight_id",
            unique: true,
            parentKeys: { "flights@m": true },
            parentKeyColumns: { "flights@m": "id" },
         },
      },
      {
         name: "a pair table's leaf check binds as the leaf source's, through the plan",
         table: "p",
         entry: { contract: contract({ "leaf:segs.seg_id": true }) },
         bound: {
            parentKeys: { "segs@m": true },
            parentKeyColumns: { "segs@m": "seg_id" },
         },
      },
      {
         name: "a host-built pair table's leaf check binds too",
         table: "p",
         entry: {
            contract: contract({ "leaf:segs.seg_id": true }, "a host's worker"),
         },
         bound: {
            parentKeys: { "segs@m": true },
            parentKeyColumns: { "segs@m": "seg_id" },
         },
      },
      {
         name: "a leaf check under a key the leaf has since moved binds nothing",
         table: "p",
         entry: { contract: contract({ "leaf:segs.flight_id": true }) },
         bound: undefined,
      },
      {
         name: "a leaf check that could not run binds as not passed",
         table: "p",
         entry: { contract: contract({ "leaf:segs.seg_id": "unverified" }) },
         bound: {
            parentKeys: { "segs@m": false },
            parentKeyColumns: { "segs@m": "seg_id" },
         },
      },
   ];
   for (const row of rows) {
      it(row.name, async () => {
         const materialization = declaring({
            flights: { sourceID: "flights@m", primaryKey: "id" },
            segs: { sourceID: "segs@m", primaryKey: "seg_id" },
         });
         // `flights_pairs` stores `flights` with its join_many `segs` inlined.
         materialization.plan.buildPlan = {
            sources: {
               "flights_pairs@m": {
                  name: "flights_pairs",
                  sourceEntityId: "p",
               },
            },
         } as never;
         materialization.plan.materializePlans = {
            "flights_pairs@m": {
               persist: {},
               pair: {
                  join: "segs",
                  parentKey: "id",
                  childKey: "seg_id",
                  childSourceID: "segs@m",
                  parentRowColumn: "__parent_row",
               },
            } as unknown as MaterializePlan,
         };
         await materialization.bindCompiled({
            databaseAsGiven: true,
            database: { [row.table]: { tableName: "t", ...row.entry } },
         });
         expect(
            materialization.verdicts.tableCatalog().bound[row.table]
               ?.keyUniqueness,
         ).toEqual(row.bound);
      });
   }
});

/** `flights` (UHUGEINT `id`) joins `segments` (HUGEINT `flight_id`, rolled up at it). */
const WIDE = `source: segments is duckdb.table('wide_segs_src') extend {
  primary_key: seg_id
  #(rollup) grain=["flight_id"]
  measure: seg_miles is miles.sum()
}
source: flights is duckdb.table('wide_flights_src') extend {
  primary_key: id
  join_many: segments on segments.flight_id = id
}
`;

describe("a join to a rollup's key type probe, on a build", () => {
   it("is planned for a join keyed bigint to bigint on DuckDB, and not for an integer key", async () => {
      const wide = await scenario(WIDE);
      expect(
         wide.rollup?.joinKeyTypeProbes?.map((p) => [
            p.sourceID.split("@")[0],
            p.join,
            p.connectionName,
         ]),
      ).toEqual([["flights", "segments", "duckdb"]]);
      expect((await scenario(SEGS)).rollup?.joinKeyTypeProbes).toBeUndefined();
   });

   it("is not planned for a joining source with no primary key", async () => {
      const keyless = await scenario(
         WIDE.replace("  primary_key: id\n  join_many", "  join_many"),
      );
      expect(keyless.rollup).toBeDefined();
      expect(keyless.rollup?.joinKeyTypeProbes).toBeUndefined();
   });

   it(
      "describes no probe for a rollup whose key column is not a 128-bit integer",
      async () => {
         // `flights.id` stays UHUGEINT; the rollup's key becomes BIGINT.
         const s = await scenario(
            WIDE.replace("wide_segs_src", "narrow_segs_src"),
         );
         const built = await s.run(true);
         const keys = parseContract(built.entries[s.address]?.contract)?.keys;
         expect(
            Object.keys(keys ?? {}).filter((k) =>
               k.startsWith("join_key_type:"),
            ),
         ).toEqual([]);
      },
      { timeout: 60000 },
   );

   it(
      "records the joining key's native type in the rollup's contract, which a bind reads by source, join and joining field",
      async () => {
         const s = await scenario(WIDE);
         const built = await s.run(true);
         const probe = s.rollup!.joinKeyTypeProbes![0];
         const relative = packageRelativeSourceID(
            s.packagePath,
            probe.sourceID,
         );
         const contract = parseContract(built.entries[s.address]?.contract);
         expect(
            contract?.keys?.[
               contractKeyName(
                  "join_key_type",
                  relative,
                  `segments.${probe.joiningIdentity}`,
               )
            ],
         ).toEqual({
            unique: true,
            level: "join_key_type",
            nativeType: "UHUGEINT",
         });
         expect(
            keyUniquenessOfContract(contract, [
               {
                  sourceID: probe.sourceID,
                  relativeID: relative,
                  primaryKey: "id",
               },
            ])?.joinKeyTypes,
         ).toEqual({
            [joiningKeyName(probe.sourceID, "segments", probe.joiningIdentity)]:
               "UHUGEINT",
         });
      },
      { timeout: 60000 },
   );
});
