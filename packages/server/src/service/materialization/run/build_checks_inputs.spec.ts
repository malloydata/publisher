// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A run checks what its builds read before it claims a table, and each build again before the table it
 * built replaces the one served (docs/inputs.md, §6). Each run is a real one
 * on DuckDB, over the real checker: only the package's answer is made here,
 * from the permit, as no package asks for one yet.
 */

import {
   afterEach,
   beforeEach,
   describe,
   expect,
   it,
   type Mock,
   spyOn,
} from "bun:test";
import * as path from "path";
import { InputCheckPendingError, SourceRefusedError } from "../../../errors";
import type { ResourceRepository } from "../../../storage/DatabaseInterface";
import type { DuckDBConnection } from "../../../storage/duckdb/DuckDBConnection";
import {
   runToSettled,
   serviceOverEnvironment,
} from "../../../test_helpers/materialization_service_harness";
import { installSettings } from "../../../test_helpers/settings_env";
import { writePackageFiles } from "../../../test_helpers/temp_package";
import {
   disposeTempStorage,
   openTempStorage,
} from "../../../test_helpers/temp_storage";
import { parsePackageName } from "../../core/identity";
import { Environment } from "../../environment/environment";
import { describeOutputTypes } from "../../extracts/describe_extract";
import type { LoadFinding } from "../../inputs/binding_check";
import { checksForBuild } from "../../inputs/build_checks";
import { InputChecker } from "../../inputs/checker";
import type { InputContract, VersionContract } from "../../inputs/contract";
import { InputObservations } from "../../inputs/observations";
import { askPermit } from "../../inputs/permit";
import { liveReads } from "../../inputs/query_reads";
import { __setPackageLoadPoolForTests } from "../../package/load/package_load_pool";
import { Package } from "../../package/package";
import { inputRefusalsOf } from "./input_refusals";
import type { MaterializationService } from "./materialization_service";
import { compileRunPlan, plannedAddressOf } from "./run_plan";

const ENV = "e1";
const PKG = parsePackageName("pa");
const TABLES = ["raw_a", "raw_c", "raw_i"];
const WAREHOUSE = {
   name: "warehouse",
   type: "duckdb",
   duckdbConnection: {
      setupSQL: TABLES.map(
         (t) =>
            `CREATE TABLE IF NOT EXISTS ${t} AS SELECT 1::INTEGER AS k, DATE '2026-01-01' AS d`,
      ).join("; "),
   },
} as const;

const MODEL = `##! experimental { persistence }
#(materialize) name="t_a"
source: a is warehouse.table('raw_a') -> { group_by: k; aggregate: n is count() }
#(materialize) name="t_other"
source: other is warehouse.table('raw_c') -> { group_by: k; aggregate: n is count() }
#(materialize) name="t_over"
source: over is a -> { aggregate: t is n.sum() }
#(materialize) name="t_joins"
source: joins is a extend {
  join_one: c is warehouse.table('raw_c') on k = c.k
} -> { group_by: k; aggregate: t is n.sum(), m is c.k.max() }
#(materialize) name="t_named"
query: named is a -> { aggregate: named_t is n.sum() }
source: x is a extend {
  #(rollup) grain=["k"] name="t_rollup"
  measure: total is n.sum()
}
#(materialize) name="t_inc" refresh="incremental" watermark="d"
source: inc is warehouse.table('raw_i') -> { select: * }
`;

/** A path with a made-up signature in it. */
const SIGNED =
   "https://files.example.com/t.parquet?X-Amz-Signature=madeupsignature";

const contract = {
   inputs: TABLES.map(
      (handle): InputContract => ({
         connectionName: "warehouse",
         handle,
         kind: "table",
         origin: "inferred",
         columns: [
            {
               name: "k",
               type: "number",
               numberKind: "integer",
               nativeType: "INTEGER",
            },
         ],
         schema: { dialect: "duckdb" },
      }),
   ),
} as VersionContract;

let root: string;
let db: DuckDBConnection;
let repo: ResourceRepository;
let env: Environment;
let service: MaterializationService;
let restoreSettings: () => void;
let hook: Mock<Package["buildRefusal"]>;
/** Each ask of the run, as `<source>: <the inputs it reads>`. */
let asked: string[];
/** Runs before the ask it is named for (`a#2`: the second one of `a`). */
let before: Record<string, () => Promise<void>>;
/** The table whose schema the database does not answer. */
let unreachable: string | undefined;
/** The broken input, as the package names it. */
let brokenHandle: string;

const warehouse = async (sql: string) =>
   (await (await env.getMalloyConnection("warehouse")).runSQL(sql)).rows;

beforeEach(async () => {
   restoreSettings = installSettings({
      env: { PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "true" },
   }).restore;
   await __setPackageLoadPoolForTests(null);
   let envPath: string;
   ({ root, envPath, db, repo } = await openTempStorage("bci-", {
      id: "env-1",
      name: ENV,
   }));
   writePackageFiles(
      path.join(envPath, PKG),
      { "model.malloy": MODEL },
      { manifest: { name: PKG, description: "fixture" } },
   );
   env = await Environment.create(ENV, envPath, [WAREHOUSE as never]);
   await env.addPackage(PKG);
   service = serviceOverEnvironment(
      () => repo,
      () => env,
   );
   asked = [];
   before = {};
   unreachable = undefined;
   brokenHandle = "raw_a";
   const checker = new InputChecker({
      observations: await InputObservations.open({
         listInputObservations: async () => [],
         putInputObservations: async () => {},
      }),
      facts: () => ({
         identity: { value: "one", lasting: true },
         dialect: "duckdb",
         editedAt: new Date(0),
         measured: true,
         needsCompute: false,
      }),
      open: () => env.getMalloyConnection("warehouse"),
      describe: async (...args) =>
         unreachable && args[1].includes(unreachable)
            ? { failed: "connect ETIMEDOUT" }
            : describeOutputTypes(...args),
      broken: () => [],
      columns: () => [],
      intervalMs: () => 0,
      clock: { now: () => new Date(), after: () => () => {} },
   });
   hook = spyOn(Package.prototype, "buildRefusal").mockImplementation((async (
      name: string,
      query: unknown,
      modelDef: { contents?: Record<string, unknown> } | undefined,
   ) => {
      const reads = liveReads(
         { query, contents: modelDef?.contents, build: true },
         contract,
         { tableOf: (_, handle) => handle, isStored: () => true },
      );
      asked.push(`${name}: ${reads.inputs.map((i) => i.name.asked).join()}`);
      const nth = asked.filter((a) => a.startsWith(`${name}:`)).length;
      await before[`${name}#${nth}`]?.();
      const answer = await askPermit(checksForBuild(checker, new Date()), {
         environmentId: "e",
         loadedAt: new Date(0),
         reads,
         sql: [],
         facts: [],
         scopes: () => new Map(),
         runs: true,
      });
      if ("permit" in answer) return undefined;
      return "waiting" in answer
         ? new InputCheckPendingError(name)
         : new SourceRefusedError(
              name,
              {
                 code: "load-type-field-mismatch",
                 message: "Its type changed.",
                 why: "Publish the package again.",
              } as LoadFinding,
              undefined,
              false,
              { connectionName: "warehouse", handle: brokenHandle },
           );
   }) as never) as never;
});

afterEach(async () => {
   hook.mockRestore();
   await env.closeAllConnections().catch(() => undefined);
   await disposeTempStorage({ db, root });
   restoreSettings();
   await __setPackageLoadPoolForTests(null);
});

/** A run of `sourceNames`, or of everything: what it built, and what failed. */
async function run(...sourceNames: string[]) {
   asked = [];
   const m = await runToSettled(service, repo, ENV, PKG, 60_000, {
      forceRefresh: true,
      ...(sourceNames.length > 0 ? { sourceNames } : {}),
   });
   const entries = Object.values(m.manifest?.entries ?? {});
   return {
      builtAt: Object.fromEntries(
         entries.map((e) => [e.sourceName, e.builtAt]),
      ),
      dataAsOf: Object.fromEntries(
         entries.map((e) => [e.sourceName, e.dataAsOf]),
      ),
      failures: Object.fromEntries(
         Object.values(m.manifest?.failures ?? {}).map((f) => [
            f.sourceName,
            f,
         ]),
      ),
   };
}

const ofType = (table: string, type: string) =>
   warehouse(`ALTER TABLE ${table} ALTER k TYPE ${type}`);

/** The warehouse's tables, and what `t_a` holds. */
const tableNames = async () =>
   (await warehouse("SHOW TABLES")).map((r) => r.name);
const tables = async () => ({
   names: await tableNames(),
   a: await warehouse("SELECT * FROM t_a"),
});

const REFUSED = { code: "source_refused", retryable: false };
const UNFINISHED = { code: "source_refused", retryable: true };

describe("a run's check before it claims a table", () => {
   it("stops the tables that read the broken input, and no other", async () => {
      expect((await run()).failures).toEqual({});
      const built = await tables();
      await ofType("raw_c", "VARCHAR");
      const { failures } = await run();
      expect(Object.keys(failures).sort()).toEqual(["joins", "other"]);
      expect(failures.joins).toMatchObject(REFUSED);
      expect(failures.other).toMatchObject(REFUSED);
      // Neither read anything, so neither was asked again.
      expect(asked.filter((a) => a.startsWith("joins:"))).toEqual([
         "joins: raw_c",
      ]);
      expect((await tables()).names).toEqual(built.names);
   }, 60_000);

   it("stops a table that a host's run with instructions names, and builds none in its place", async () => {
      const pkg = await env.getPackage(PKG, false);
      const plan = Object.values(pkg.getBuildPlan()?.sources ?? {});
      await ofType("raw_c", "VARCHAR");
      const { manifest } = await runToSettled(service, repo, ENV, PKG, 60_000, {
         buildInstructions: ["a", "other"].map((name) => ({
            sourceEntityId: plan.find((p) => p.name === name)!.sourceEntityId,
            physicalTableName: `t_${name}__g2`,
            materializedTableId: `mt-${name}-g2`,
            generation: 2,
            realization: "COPY",
         })),
      } as never);
      const failures = Object.values(manifest?.failures ?? {});
      expect(failures).toMatchObject([{ sourceName: "other", ...REFUSED }]);
      const names = await tableNames();
      expect(names).toContain("t_a__g2");
      expect(names).not.toContain("t_other__g2");
   }, 60_000);

   it("lets a table over the last good table of a broken source go on, as old as that table", async () => {
      const first = await run();
      await ofType("raw_a", "VARCHAR");
      expect((await run("a")).failures.a).toMatchObject(REFUSED);
      const next = await run("over");
      expect(asked).toEqual(["over: ", "over: "]);
      expect(next.failures).toEqual({});
      expect(next.builtAt.over! > first.builtAt.over!).toBe(true);
      expect(next.dataAsOf.over).toBe(first.dataAsOf.a!);
   }, 60_000);

   it("fails what reads the table of a source that the same run refuses, and keeps its table", async () => {
      const first = await run();
      const built = await tables();
      await ofType("raw_a", "VARCHAR");
      const { failures, builtAt } = await run();
      expect(Object.keys(failures).sort()).toEqual([
         "a",
         "joins",
         "named__query",
         "over",
         "x__rollup__k__dd8b405b",
      ]);
      // Each is still answered from the table it had.
      for (const [name, failure] of Object.entries(failures)) {
         expect(failure).toMatchObject(REFUSED);
         expect(builtAt[name]).toBe(first.builtAt[name]!);
      }
      // One look at it says which input broke, and what to do.
      for (const told of [
         "Source a is refused",
         "Publish the package again.",
         "The input is 'raw_a' on connection 'warehouse'.",
      ]) {
         expect(failures.over!.reason).toContain(told);
         expect(failures.x__rollup__k__dd8b405b!.reason).toContain(told);
      }
      expect(await tables()).toEqual(built);
   }, 60_000);

   it("masks a credential in the name of the broken input, for what reads its table too", async () => {
      brokenHandle = SIGNED;
      await ofType("raw_a", "VARCHAR");
      const { failures } = await run();
      for (const name of ["a", "over"]) {
         expect(failures[name]!.reason).toContain("The input is");
         expect(failures[name]!.reason).not.toContain("madeupsignature");
      }
   }, 60_000);

   it("lets a widened input go on", async () => {
      await ofType("raw_a", "BIGINT");
      expect((await run("a")).failures).toEqual({});
   }, 60_000);

   it("fails a build to be tried again while the database does not answer", async () => {
      unreachable = "raw_a";
      const { failures, builtAt } = await run("a");
      expect(failures.a).toMatchObject(UNFINISHED);
      expect(builtAt).toEqual({});
      expect(failures.a!.reason).toContain("its check did not finish");
      expect((await tables().catch(() => undefined))?.names).toBeUndefined();
      unreachable = undefined;
      expect((await run("a")).failures).toEqual({});
   }, 60_000);
});

describe("a build's last check", () => {
   const CASES: [string, () => Promise<void>, object][] = [
      [
         "whose input changed during its SELECT",
         async () => void (await ofType("raw_a", "VARCHAR")),
         REFUSED,
      ],
      [
         "whose last check cannot finish",
         async () => void (unreachable = "raw_a"),
         UNFINISHED,
      ],
   ];
   for (const [which, change, failure] of CASES) {
      it(`keeps the old table of a build ${which}`, async () => {
         const first = await run("a", "other");
         const old = await tables();
         await warehouse("INSERT INTO raw_a VALUES (2, DATE '2026-01-02')");
         before["a#2"] = change;
         const next = await run("other", "a");
         expect(next.failures.a).toMatchObject(failure);
         expect(asked.filter((a) => a.startsWith("a:"))).toHaveLength(2);
         expect(next.builtAt.a).toBe(first.builtAt.a!);
         // The old rows, and no staging table left.
         expect(await tables()).toEqual(old);
      }, 60_000);
   }

   it("stops what reads the table of the build it stopped, with the same code", async () => {
      const first = await run();
      const old = await tables();
      before["a#2"] = async () => void (await ofType("raw_a", "VARCHAR"));
      const { failures, builtAt } = await run();
      expect(failures.a).toMatchObject(REFUSED);
      expect(failures.over).toMatchObject(REFUSED);
      expect(failures.other).toBeUndefined();
      expect([builtAt.a, builtAt.over]).toEqual([
         first.builtAt.a,
         first.builtAt.over,
      ]);
      expect(await tables()).toEqual(old);
   }, 60_000);

   it("is not made of a refresh in place: the next run's check refuses", async () => {
      await run("inc");
      await warehouse("INSERT INTO raw_i VALUES (2, DATE '2026-01-02')");
      expect((await run("inc")).failures).toEqual({});
      expect(asked).toEqual(["inc: raw_i"]);
      await ofType("raw_i", "VARCHAR");
      expect((await run("inc")).failures.inc).toMatchObject(REFUSED);
   }, 60_000);
});

it("refuses an extract over the table of a source that the run refuses, unless a rollup is left to read", async () => {
   const { runPlan } = await compileRunPlan(await env.getPackage(PKG, false));
   const planned = Object.entries(runPlan.tables).map(
      ([sourceID, { source, target }]) => ({
         sourceID,
         sourceEntityId: plannedAddressOf(runPlan, sourceID, source, target),
         label: source.name,
      }),
   );
   const refusal = new InputCheckPendingError("a");
   const upstream = (label: string, origin: string) => ({
      ...planned.find((p) => p.label === label)!,
      origin,
   });
   const refusedOver = async (...storedUpstreams: unknown[]) => {
      const { extracts, addresses } = await inputRefusalsOf(
         {
            buildRefusal: (name) => (name === "a" ? refusal : undefined),
         },
         runPlan,
         planned as never,
         [
            {
               planned: {
                  target: "e",
                  sourceEntityId: "e@1",
                  upstreams: [],
                  storedUpstreams,
               },
            } as never,
         ],
      );
      expect(addresses.has("e@1")).toBe(extracts.has("e"));
      return extracts.get("e");
   };
   expect(await refusedOver(upstream("a", "materialize"))).toBe(refusal);
   expect(await refusedOver(upstream("over", "materialize"))).toBe(refusal);
   expect(await refusedOver(upstream("other", "materialize"))).toBeUndefined();
   expect(await refusedOver(upstream("a", "rollup"))).toBe(refusal);
   expect(
      await refusedOver(upstream("a", "rollup"), upstream("other", "rollup")),
   ).toBeUndefined();
}, 60_000);
