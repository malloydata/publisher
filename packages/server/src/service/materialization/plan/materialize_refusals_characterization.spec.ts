// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Characterization of the `#(materialize)` refusals a gate walk or a key
 * decides, as the plan reports them today: a gate the table cannot keep at
 * read (joined, inherited, not row-level), a source Malloy cannot key (a
 * bound invocation, an unbound parameter), and the fail-closed branches the
 * plan reaches only defensively. Each case is driven from model text through
 * `compilePackageBuildPlan` and `derivePackagePlan`, so a refactor of the
 * walks has to keep these plan outcomes, not these functions.
 */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import type { PersistSource } from "@malloydata/malloy";
import {
   FixedConnectionMap,
   InMemoryURLReader,
   Runtime,
} from "@malloydata/malloy";
import { afterEach, describe, expect, it, spyOn } from "bun:test";
import { MaterializationEligibilityError } from "../../../errors";
import { planPackages } from "../../../test_helpers/materialization_fixture";
import { testFileURL } from "../../../test_helpers/test_file_url";
import * as gatePolicy from "../domain/gate_policy";
import { forceUnkeyableForTests, plannedSources } from "./addressing";
import { derivePackagePlan } from "./build_plan";
import {
   assertKeyable,
   assertNoUnboundParameter,
   assertTierEligible,
   unkeyableRefusal,
} from "./materialization_eligibility";

const HEAD = `##! experimental { persistence givens parameters }
given: C :: string is 'a'
source: raw is duckdb.sql("""
  select * from (values ('a', 'x', 1.5), ('b', 'y', 2.5)) as t(cat, region, amt)
""")
source: cats is duckdb.sql("""select 'a' as cat, 'Alpha' as label""") extend {
  primary_key: cat
}
`;

const packages = planPackages();

type Refused = {
   name: string;
   reason: string;
   message: string;
   tier: string;
   origin: string;
};

async function planOf(body: string): Promise<{
   refused: Refused[];
   tables: { name: string; kind: string }[];
}> {
   const { c } = await packages.plan({ "m.malloy": HEAD + body });
   const plan = derivePackagePlan(c, null).plan!;
   return {
      refused: Object.values(plan.refusedSources ?? {}) as Refused[],
      tables: Object.values(c.tables).map((t) => ({
         name: t.source.name,
         kind: t.kind,
      })),
   };
}

describe("#(materialize) over a gate", () => {
   it("plans a table for the entry point's own row-level gate (control)", async () => {
      const { refused, tables } = await planOf(`
#(access_filter) cat = $C
#(materialize) name="g_own"
source: own is raw -> { select: cat, amt }
`);
      expect(refused).toEqual([]);
      expect(tables).toEqual([{ name: "own", kind: "materialize" }]);
   });

   it("plans a table for the entry point's own #(authorize) lock", async () => {
      const { refused, tables } = await planOf(`
#(authorize) $C = 'a'
#(materialize) name="g_lock"
source: lock is raw -> { select: cat, amt }
`);
      expect(refused).toEqual([]);
      expect(tables).toEqual([{ name: "lock", kind: "materialize" }]);
   });

   it("refuses a gate reached through a join as access_filter", async () => {
      const { refused } = await planOf(`
#(access_filter) cat = $C
source: gcats is cats
#(materialize) name="g_join"
source: joined is raw -> { select: cat, amt } extend {
  join_one: k is gcats on cat = k.cat
}
`);
      expect(refused.map((r) => [r.name, r.reason, r.tier, r.origin])).toEqual([
         ["joined", "access_filter", "database", "materialize"],
      ]);
      expect(refused[0].message).toStartWith(
         "Source 'joined' cannot be materialized (database): it is protected by an #(access_filter) gate (its own, a joined source's, or inherited from a source it derives from).",
      );
      expect(refused[0].message).toContain(
         "express the condition as this entry point's own row-level gate",
      );
   });

   it("refuses a row filter inherited from a source it extends as access_filter", async () => {
      const { refused } = await planOf(`
#(access_filter) cat = $C
source: base is raw -> { select: cat, amt }
#(materialize) name="g_inh"
source: inh is base extend { dimension: k2 is 1 }
`);
      expect(refused.map((r) => [r.name, r.reason, r.origin])).toEqual([
         ["inh", "access_filter", "materialize"],
      ]);
      expect(refused[0].message).toStartWith(
         "Source 'inh' cannot be materialized (database): it reads an #(access_filter) row-level gate from a source it derives from or extends, not one it declares itself.",
      );
   });

   it("refuses an own gate that is not row-level as access_filter", async () => {
      const { refused } = await planOf(`
#(access_filter) total > 0
#(materialize) name="g_rej"
source: rej is raw -> { select: cat, amt } extend { measure: total is amt.sum() }
`);
      expect(refused.map((r) => [r.name, r.reason, r.origin])).toEqual([
         ["rej", "access_filter", "materialize"],
      ]);
      expect(refused[0].message).toContain(
         "without a proven row-level, fully-attributed classification",
      );
   });
});

describe("#(materialize) on a source Malloy cannot key", () => {
   it("refuses an unbound parameter as free_parameter, planning no table", async () => {
      const { refused, tables } = await planOf(`
#(materialize) name="g_free"
source: free(x::number) is raw extend { where: amt > x }
`);
      expect(tables).toEqual([]);
      expect(refused.map((r) => [r.name, r.reason, r.origin])).toEqual([
         ["free", "free_parameter", "materialize"],
      ]);
      expect(refused[0].message).toBe(
         `#(materialize) on source "free" is not built, so the source is served live: it declares unbound parameter(s) 'x'; a source with an unbound parameter is not stored. Bind it (\`free(x is …)\`) to store it.`,
      );
   });

   it("refuses an extension of a bound invocation that reads the parameter as bound_invocation_unkeyable", async () => {
      const { refused, tables } = await planOf(`
source: reads_x(x::number) is raw extend { where: amt > x }
#(materialize) name="g_bound"
source: bound is reads_x(x is 2) extend { dimension: kk is 1 }
`);
      expect(tables).toEqual([]);
      expect(refused.map((r) => [r.name, r.reason, r.origin])).toEqual([
         ["bound", "bound_invocation_unkeyable", "materialize"],
      ]);
      expect(refused[0].message).toStartWith(
         `#(materialize) on source "bound" is not built, so the source is served live: it extends a bound invocation of a source that reads the parameter it binds, which cannot be keyed as a stored relation`,
      );
   });

   it("plans a table for a bound extension of a source that reads no parameter (control)", async () => {
      const { refused, tables } = await planOf(`
source: ignores_x(x::number) is raw extend { dimension: k0 is 0 }
#(materialize) name="g_ign"
source: over is ignores_x(x is 2) extend { dimension: kk is 1 }
`);
      expect(refused).toEqual([]);
      expect(tables).toEqual([{ name: "over", kind: "materialize" }]);
   });
});

/**
 * The defensive branches: reached by the run and the instructed build for a
 * source Malloy's walk returned unkeyable, and when a compiled surface cannot
 * be read. Driven over Malloy's own build targets, which list the
 * `#@ persist` spelling: the source's shape, not its annotation, decides.
 * Malloy keys both `free` and `bound` here, so each is marked unkeyable the
 * way a compile Malloy could not key reports one (`forceUnkeyableForTests`).
 */
describe("the fail-closed keying and parameter branches", () => {
   async function compiledSources(
      body: string,
   ): Promise<Record<string, PersistSource>> {
      const root = testFileURL("refusals") + "/";
      const connections = new FixedConnectionMap(
         new Map([["duckdb", new DuckDBConnection("duckdb", ":memory:")]]),
         "duckdb",
      );
      const runtime = new Runtime({
         urlReader: new InMemoryURLReader(
            new Map([[`${root}m.malloy`, HEAD + body]]),
         ),
         connections,
      });
      const model = await runtime
         .loadModel(new URL(`${root}m.malloy`), {
            importBaseURL: new URL(root),
         })
         .getModel();
      const byName: Record<string, PersistSource> = {};
      const targets = await runtime.getBuildTargets(model);
      forceUnkeyableForTests((source) =>
         ["free", "bound"].includes(source.name) ? "not keyed" : undefined,
      );
      try {
         for (const s of plannedSources(targets)) byName[s.name] = s;
      } finally {
         forceUnkeyableForTests(undefined);
      }
      return byName;
   }

   const BODY = `
source: reads_x(x::number) is raw extend { where: amt > x }
#@ persist name="k_free"
source: free(x::number) is raw extend { where: amt > x }
#@ persist name="k_bound"
source: bound is reads_x(x is 2) extend { dimension: kk is 1 }
#@ persist name="k_plain"
source: plain is raw -> { select: cat, amt }
`;

   it("names an unkeyable bound invocation bound_invocation_unkeyable, anything else address_unresolved, and a keyable source nothing", async () => {
      const s = await compiledSources(BODY);
      const bound = unkeyableRefusal(s.bound, new Error("boom"))!;
      expect(bound).toBeInstanceOf(MaterializationEligibilityError);
      expect(bound.reason).toBe("bound_invocation_unkeyable");
      expect(bound.message).toStartWith("'bound' cannot be materialized: ");
      expect(bound.message).toEndWith(
         ". It is not built and serves live; the package's other sources are built.",
      );

      const free = unkeyableRefusal(s.free, new Error("boom"))!;
      expect(free.reason).toBe("address_unresolved");
      expect(free.message).toBe(
         "'free' cannot be materialized: its build cannot be keyed as a stored relation (boom). It is not built and serves live; the package's other sources are built.",
      );
      expect(unkeyableRefusal(s.free, "text")!.message).toContain("(text)");

      expect(unkeyableRefusal(s.plain, new Error("boom"))).toBeUndefined();
   });

   it("assertKeyable throws the same refusal with Malloy's generic cause", async () => {
      const s = await compiledSources(BODY);
      expect(() => assertKeyable(s.plain)).not.toThrow();
      let thrown: unknown;
      try {
         assertKeyable(s.free);
      } catch (err) {
         thrown = err;
      }
      expect(thrown).toBeInstanceOf(MaterializationEligibilityError);
      expect((thrown as MaterializationEligibilityError).reason).toBe(
         "address_unresolved",
      );
      expect((thrown as Error).message).toContain(
         "(Malloy could not key its build)",
      );
      expect(() => assertKeyable(s.bound)).toThrow(
         expect.objectContaining({ reason: "bound_invocation_unkeyable" }),
      );
   });

   it("refuses free_parameter when the parameter surface cannot be read", async () => {
      const s = await compiledSources(BODY);
      expect(() => assertNoUnboundParameter(s.plain)).not.toThrow();
      expect(() => assertNoUnboundParameter(s.free)).toThrow(
         expect.objectContaining({ reason: "free_parameter" }),
      );
      for (const [def, cause] of [
         [null, "compiled source definition is not readable"],
         [
            { parameters: [] },
            "compiled source 'parameters' has an unexpected shape (array)",
         ],
      ] as const) {
         const unreadable = {
            name: "u",
            _sourceDef: def,
         } as unknown as PersistSource;
         let thrown: MaterializationEligibilityError | undefined;
         try {
            assertNoUnboundParameter(unreadable);
         } catch (err) {
            thrown = err as MaterializationEligibilityError;
         }
         expect(thrown?.reason).toBe("free_parameter");
         expect(thrown?.message).toBe(
            `'u' cannot be materialized: its parameter surface could not be determined (${cause}), so it cannot be proven to have no unbound parameter. It serves live.`,
         );
      }
   });
});

/**
 * The database `#(materialize)` gate check after the shared tier gate: with
 * today's policy it decides nothing the shared gate has not (both keep only
 * the entry point's own row-level gate), so it is reached only when the two
 * rows disagree, which this forces. The compiled source is a `#@ persist`
 * one (Malloy's build targets list that spelling); the plan names its table
 * `#(materialize)`.
 */
describe("the #(materialize) gate-not-kept backstop", () => {
   let spy: { mockRestore(): void } | undefined;
   afterEach(() => spy?.mockRestore());

   it("refuses with the gate's reason when the materialize row does not keep a gate the persist row keeps", async () => {
      const root = testFileURL("backstop") + "/";
      const runtime = new Runtime({
         urlReader: new InMemoryURLReader(
            new Map([
               [
                  `${root}m.malloy`,
                  `${HEAD}
#(access_filter) cat = $C
#@ persist name="b_own"
source: own is raw -> { select: cat, amt }
`,
               ],
            ]),
         ),
         connections: new FixedConnectionMap(
            new Map([["duckdb", new DuckDBConnection("duckdb", ":memory:")]]),
            "duckdb",
         ),
      });
      const model = await runtime
         .loadModel(new URL(`${root}m.malloy`), {
            importBaseURL: new URL(root),
         })
         .getModel();
      const own = plannedSources(await runtime.getBuildTargets(model)).find(
         (s) => s.name === "own",
      )!;
      const plan = {
         tables: {
            [own.sourceID]: {
               kind: "materialize" as const,
               materialize: {} as never,
               gate: { classification: "row_level" as const, attributed: true },
            },
         },
      };
      expect(() => assertTierEligible(own, plan)).not.toThrow();

      const real = gatePolicy.tableKeepsGates;
      spy = spyOn(gatePolicy, "tableKeepsGates").mockImplementation((t) =>
         t.kind === "materialize" ? false : real(t),
      );
      let thrown: MaterializationEligibilityError | undefined;
      try {
         assertTierEligible(own, plan);
      } catch (err) {
         thrown = err as MaterializationEligibilityError;
      }
      expect(thrown).toBeInstanceOf(MaterializationEligibilityError);
      expect(thrown!.reason).toBe("access_filter");
      expect(thrown!.message).toBe(
         "Source 'own' cannot be materialized (database '#(materialize)'): it is protected by an #(access_filter) gate, and its table is read only through the served copy, which keeps only the entry point's own row-level gate. The source serves live.",
      );
   });
});
