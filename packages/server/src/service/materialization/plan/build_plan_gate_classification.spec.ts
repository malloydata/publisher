// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Compile-time `#(authorize)` gate classification for persist sources:
// `classifyPersistSourceGate` (`./build_plan`) calls `gate_classification.ts`'s
// standalone functions directly against a real compiled
// `{modelDef, materializer}` pair — no `Model` instance, no network/warehouse
// access. Pinned against the real compiler (like `materialization_eligibility.spec.ts`)
// rather than hand-built stubs, since the classification reads compiled IR
// shapes (annotations, given surface, join embedding) a stub would drift from.
import { DuckDBConnection } from "@malloydata/db-duckdb";
import type {
   ModelDef,
   ModelMaterializer,
   PersistSource,
} from "@malloydata/malloy";
import {
   FixedConnectionMap,
   InMemoryURLReader,
   Runtime,
} from "@malloydata/malloy";
import { beforeAll, describe, expect, it } from "bun:test";
import { classifyPersistSourceGate, gateEntryPointOf } from "./build_plan";
import { plannedSources } from "./addressing";
import {
   createGateClassificationDeps,
   type GateClassificationDeps,
} from "../../governance/gate_classification";
import { malloyGivenToApi, type MalloyGiven } from "../../governance/given";
import { assertDatabasePersistNotAuthorizeGated } from "./materialization_eligibility";

const ROOT = "file:///gate-classify/";
let connections: FixedConnectionMap;

beforeAll(() => {
   const duckdb = new DuckDBConnection("duckdb", ":memory:");
   connections = new FixedConnectionMap(
      new Map([["duckdb", duckdb]]),
      "duckdb",
   );
});

/** Compile a model, returning its persist sources plus the classification
 *  inputs `compilePackageBuildPlan` builds around each model. */
async function compileModel(model: string): Promise<{
   modelDef: ModelDef;
   materializer: ModelMaterializer;
   deps: GateClassificationDeps;
   sources: Record<string, PersistSource>;
}> {
   const urlReader = new InMemoryURLReader(
      new Map([[`${ROOT}m.malloy`, model]]),
   );
   const runtime = new Runtime({ urlReader, connections });
   const materializer = runtime.loadModel(new URL(`${ROOT}m.malloy`), {
      importBaseURL: new URL(ROOT),
   });
   const compiled = await materializer.getModel();
   const sources: Record<string, PersistSource> = {};
   for (const source of plannedSources(
      await runtime.getBuildTargets(compiled),
   )) {
      sources[source.name] = source;
   }
   const givens = Array.from(
      compiled.givens.values(),
   ) as unknown as MalloyGiven[];
   const deps = createGateClassificationDeps(
      givens.map(malloyGivenToApi),
      "m.malloy",
   );
   return { modelDef: compiled._modelDef, materializer, deps, sources };
}

describe("classifyPersistSourceGate", () => {
   it("classifies a plain row-level gate as row_level and attributed", async () => {
      const { modelDef, materializer, deps, sources } = await compileModel(
         `##! experimental.persistence
##! experimental.givens

given:
  ORG :: number

source: base is duckdb.sql("select 1 as org_id")

#(access_filter) org_id = $ORG
#@ persist name="gated"
source: gated is base -> { select: org_id } extend {}
`,
      );
      const outcome = await classifyPersistSourceGate(
         gateEntryPointOf(sources.gated),
         modelDef,
         materializer,
         deps,
         "m.malloy",
      );
      expect(outcome).toEqual({
         classification: "row_level",
         attributed: true,
      });
   });

   it("classifies TWO AND'd groups on one entry point — own gate plus the query-source base's — rejecting when EITHER can't express", async () => {
      // Restores the two-groups-on-one-source case the neighbor test below
      // used to say was inexpressible under the old string form's
      // at-most-one-gate refusal. `derived` both declares its own
      // `#(authorize)` and, via the query-source derivation, inherits
      // `base`'s — two separate (AND'd) `GateEntry` results from
      // `collectEntryPointGates`, not one flattened list (see `AuthorizeMap`'s
      // doc). `classifyPersistSourceGate` must reject the whole entry point
      // when EITHER group can't be classified against this deps surface, not
      // just the one it happens to walk into first.
      const { modelDef, materializer, sources } = await compileModel(
         `##! experimental.persistence
##! experimental.givens

given:
  ORG :: number
  REGION :: string

#(access_filter) org_id = $ORG
source: base is duckdb.sql("select 1 as org_id, 'x' as region") extend {}

#(access_filter) region = $REGION
#@ persist name="derived"
source: derived is base -> { select: org_id, region } extend {}
`,
      );
      const restrictedDeps = createGateClassificationDeps([]);
      const outcome = await classifyPersistSourceGate(
         gateEntryPointOf(sources.derived),
         modelDef,
         materializer,
         restrictedDeps,
         "m.malloy",
      );
      expect(outcome.classification).toBe("rejected");
   });

   it("records rejected when a query-source derivation inherits an ancestor's gate whose given is off THIS deps surface", async () => {
      // `derived`'s inherited copy of `base`'s gate (carried in via the
      // query-source derivation, same mechanism `collectEntryPointGates`
      // uses for every other inheritance case in this file) is re-checked
      // against THIS CALL's own given surface, not the compiling model's,
      // and is rejected rather than silently admitted when the given the
      // inherited gate references isn't on it (`unreachable_given` — see
      // `resolveGateShape`'s doc for why the deps struct, not the compiled
      // model, is the actual given surface used at classification time).
      const { modelDef, materializer, sources } = await compileModel(
         `##! experimental.persistence
##! experimental.givens

given:
  ORG :: number

#(access_filter) org_id = $ORG
source: base is duckdb.sql("select 1 as org_id") extend {}

#@ persist name="derived"
source: derived is base extend {}
`,
      );
      const restrictedDeps = createGateClassificationDeps([]);
      const outcome = await classifyPersistSourceGate(
         gateEntryPointOf(sources.derived),
         modelDef,
         materializer,
         restrictedDeps,
         "m.malloy",
      );
      expect(outcome.classification).toBe("rejected");
   });

   it("leaves attributed:false for a gate reachable only through a join (no own entry-point gate)", async () => {
      // `joiner` declares no gate of its own; `collectEntryPointGates` does
      // not trace joins, so its classification is vacuously `row_level` (no
      // group to reject) — `attributed` is what still catches `locked`'s
      // gate, which `referencesAuthorize`'s deep walk finds through the join.
      const { modelDef, materializer, deps, sources } = await compileModel(
         `##! experimental.persistence
##! experimental.givens

given:
  ORG :: number

#(access_filter) org_id = $ORG
source: locked is duckdb.sql("select 1 as org_id")

#@ persist name="joiner"
source: joiner is duckdb.sql("select 1 as x") extend {
   join_one: locked on x = locked.org_id
}
`,
      );
      const outcome = await classifyPersistSourceGate(
         gateEntryPointOf(sources.joiner),
         modelDef,
         materializer,
         deps,
         "m.malloy",
      );
      expect(outcome).toEqual({
         classification: "row_level",
         attributed: false,
      });
   });

   it("leaves attributed:false when the entry point's own gate is accompanied by a join-only gate", async () => {
      // Distinct from the join-only case above: `joiner` HAS its own valid
      // entry-point gate (classifies `row_level` on its own), but the deep
      // walk ALSO finds `locked`'s gate through the join — a note the
      // entry-point walk never sees, so `attributed` must still be false.
      const { modelDef, materializer, deps, sources } = await compileModel(
         `##! experimental.persistence
##! experimental.givens

given:
  ORG :: number
  DEPT :: number

#(access_filter) dept_id = $DEPT
source: locked is duckdb.sql("select 1 as dept_id") extend {}

#(access_filter) org_id = $ORG
#@ persist name="joiner"
source: joiner is duckdb.sql("select 1 as x, 1 as org_id") extend {
   join_one: locked on x = locked.dept_id
}
`,
      );
      const outcome = await classifyPersistSourceGate(
         gateEntryPointOf(sources.joiner),
         modelDef,
         materializer,
         deps,
         "m.malloy",
      );
      expect(outcome).toEqual({
         classification: "row_level",
         attributed: false,
      });
   });

   it("marks an extend-inherited row filter as inherited, so a joined copy of it cannot be admitted either", async () => {
      // `derived` writes no gate of its own: it reads `locked`'s
      // `#(access_filter)` by extending it, and joins a second copy of
      // `locked` carrying the same note object, so note identity cannot see
      // the join and `attributed` reads true. The database relaxation used
      // to admit it on that alone. The served copy re-roots `derived` on its
      // table, replacing `locked`, so it cannot graft the gate and declines
      // every query: the table, holding every caller's rows, would never be
      // read. `inheritedRowFilter` refuses it at plan instead.
      const { modelDef, materializer, deps, sources } = await compileModel(
         `##! experimental.persistence
##! experimental.givens

given:
  ORG :: number

#(access_filter) org_id = $ORG
source: locked is duckdb.sql("select 1 as org_id, 1 as x") extend {}

#@ persist name="derived"
source: derived is locked extend {
   join_one: other is locked on x = other.x
}
`,
      );
      const outcome = await classifyPersistSourceGate(
         gateEntryPointOf(sources.derived),
         modelDef,
         materializer,
         deps,
         "m.malloy",
      );
      expect(outcome).toEqual({
         classification: "row_level",
         attributed: true,
         inheritedRowFilter: true,
      });
      expect(() =>
         assertDatabasePersistNotAuthorizeGated(
            sources.derived,
            sources.derived.name,
            "persist",
            outcome,
         ),
      ).toThrow("reads an #(access_filter) row-level gate");
   });

   it("records the fail-closed outcome when classification throws", async () => {
      const { modelDef, materializer, deps, sources } = await compileModel(
         `##! experimental.persistence
##! experimental.givens

given:
  ORG :: number

source: base is duckdb.sql("select 1 as org_id")

#(access_filter) org_id = $ORG
#@ persist name="gated"
source: gated is base -> { select: org_id } extend {}
`,
      );
      const source = sources.gated;
      // Simulate an introspection failure — `_sourceDef` is the first thing
      // `classifyPersistSourceGate` reads.
      Object.defineProperty(source, "_sourceDef", {
         get(): never {
            throw new Error("simulated introspection failure");
         },
      });
      const outcome = await classifyPersistSourceGate(
         gateEntryPointOf(source),
         modelDef,
         materializer,
         deps,
         "m.malloy",
      );
      expect(outcome).toEqual({
         classification: "rejected",
         attributed: false,
      });
   });
});
