// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The annotation facts the API reports so a host need not parse annotation
 * text: a dimension's `#(index)` on the compile response and on
 * `…/entities`, each source's stored tier and each measure's rollups (read
 * from the build plan, and checked against it), and the `into=` target on
 * every extract finding that has one.
 */

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import type { components } from "../api";
import {
   loadTempPackage,
   usePackageLoadPool,
} from "../test_helpers/temp_package";
import { withAnnotationFacts } from "./annotation_facts";
import { recordConnectionsAsForTests } from "./connection_type";
import { toApiEntities } from "./entities/to_api";
import { ExtractDeclarationError } from "./extracts/extract_binding";
import { judgeExtractColumns } from "./extracts/extract_types";
import {
   extractFindingOf,
   type ExtractBuildOrder,
   type PlannedExtract,
} from "./materialization/domain/extract_generation";
import {
   ExtractBuildFindingError,
   extractFailureOf,
} from "./materialization/run/extract_build_errors";

type BuildPlan = components["schemas"]["BuildPlan"];
type CompiledModel = components["schemas"]["CompiledModel"];
type Source = components["schemas"]["Source"];

// The package sandbox stands in for a warehouse, as in the other plan specs.
let restoreConnectionTypes: () => void;
beforeAll(() => {
   restoreConnectionTypes = recordConnectionsAsForTests({ duckdb: "postgres" });
});
afterAll(() => restoreConnectionTypes());
usePackageLoadPool();

const ROWS = `duckdb.sql("select * from (values (1, 'east', 10, 7), (2, 'west', 20, 8)) as t(id, region, amount, account_id)")`;
const ACCOUNTS = `duckdb.sql("select * from (values (7, 'acme'), (8, 'globex')) as t(account_id, account_name)")`;

const MODEL = `
source: accounts is ${ACCOUNTS} extend {
   primary_key: account_id
   #(index) refresh="incremental"
   dimension: name is account_name
}

#(materialize)
source: stored is ${ROWS} extend {
   #(index) freshness.window="1d" freshness.fallback="live"
   dimension: reg is region
   join_one: accounts with account_id
   #(rollup) grain=["region"]
   #(rollup) grain=["region", "id"]
   measure: total is amount.sum()
   measure: plain is count()
}

#@ persist
source: legacy is ${ROWS}

source: live is ${ROWS} extend {
   #(index)
   dimension: r2 is region
}
`;

async function loadFacts(): Promise<{
   plan: BuildPlan;
   sources: Source[];
}> {
   const loaded = await loadTempPackage({ "model.malloy": MODEL });
   try {
      const plan = loaded.pkg.getServedBuildPlan();
      const model = await loaded.pkg.getModel("model.malloy")!.getModel();
      return {
         plan,
         sources: withAnnotationFacts(model, plan).sources ?? [],
      };
   } finally {
      await loaded.cleanup();
   }
}

const named = (sources: Source[], name: string): Source => {
   const found = sources.find((s) => s.name === name);
   if (!found) throw new Error(`no source ${name}`);
   return found;
};

describe("annotation facts on a loaded package's compile response", () => {
   let plan: BuildPlan;
   let sources: Source[];
   beforeAll(async () => {
      ({ plan, sources } = await loadFacts());
   }, 120_000);

   it("reports each #(index) dimension's policy, a joined one by its path", () => {
      expect(named(sources, "accounts").annotatedFields).toEqual([
         {
            name: "name",
            kind: "dimension",
            index: { declared: true, policy: { refresh: "incremental" } },
         },
      ]);
      const stored = named(sources, "stored").annotatedFields ?? [];
      expect(stored.filter((f) => f.kind === "dimension")).toEqual([
         {
            name: "reg",
            kind: "dimension",
            index: {
               declared: true,
               policy: { freshness: { window: "1d", fallback: "live" } },
            },
         },
         {
            name: "accounts.name",
            kind: "dimension",
            index: { declared: true, policy: { refresh: "incremental" } },
         },
      ]);
      // A bare `#(index)` declares the index with no policy keys.
      expect(named(sources, "live").annotatedFields).toEqual([
         {
            name: "r2",
            kind: "dimension",
            index: { declared: true, policy: {} },
         },
      ]);
   });

   it("reports #(materialize) and bare #@ persist sources by their plan origin, and nothing on a live source", () => {
      expect(named(sources, "stored").materialization).toEqual({
         origin: "materialize",
         refresh: "full",
      });
      expect(named(sources, "legacy").materialization).toEqual({
         origin: "persist",
         refresh: "full",
      });
      expect(named(sources, "live").materialization).toBeUndefined();
      expect(named(sources, "accounts").materialization).toBeUndefined();
   });

   it("reports each rollup a measure is stored in, one per grain, and none on a measure no rollup stores", () => {
      const measures = (named(sources, "stored").annotatedFields ?? []).filter(
         (f) => f.kind === "measure",
      );
      expect(measures).toEqual([
         {
            name: "total",
            kind: "measure",
            rollups: [{ grain: ["region"] }, { grain: ["id", "region"] }],
         },
      ]);
   });

   it("agrees with the build plan for every source and rollup it stores", () => {
      for (const entry of Object.values(plan.sources ?? {})) {
         if (entry.origin === "rollup") {
            const base = named(sources, entry.preaggregate!.baseSourceName);
            for (const measure of entry.preaggregate!.measures) {
               const field = base.annotatedFields?.find(
                  (f) => f.name === measure,
               );
               expect(field?.rollups).toContainEqual({
                  grain: entry.preaggregate!.grainDimensions,
               });
            }
            continue;
         }
         expect(named(sources, entry.name).materialization).toEqual({
            origin: entry.extract ? "extract" : entry.origin!,
            refresh: entry.refresh === "incremental" ? "incremental" : "full",
         } as Source["materialization"]);
      }
      const stored = sources
         .filter((s) => s.materialization)
         .map((s) => s.name);
      expect(stored.sort()).toEqual(["legacy", "stored"]);
   });
});

describe("materialization read from a plan entry", () => {
   const model: CompiledModel = {
      path: "m.malloy",
      sources: [{ name: "q_src" }, { name: "s" }, { name: "other" }],
      sourceInfos: [],
   };
   const entry = (
      over: Partial<NonNullable<BuildPlan["sources"]>[string]>,
   ): NonNullable<BuildPlan["sources"]>[string] => ({
      name: "q_src",
      sourceID: "q_src@m.malloy",
      connectionName: "pg",
      sourceEntityId: "id",
      sql: "SELECT 1",
      columns: [],
      modelPath: "m.malloy",
      ...over,
   });

   it("reports a query-shaped source's extract as extract, with its refresh", () => {
      const plan: BuildPlan = {
         graphs: [],
         sources: {
            "q_src@m.malloy": entry({
               origin: "persist",
               refresh: "incremental",
               extract: {} as never,
            }),
            // A view's extract, and a persisted view, store no source.
            "s.v@m.malloy": entry({
               name: "s.v",
               origin: "view",
               extract: {} as never,
            }),
            "other_v@m.malloy": entry({ name: "s", origin: "view" }),
         },
         refusedSources: {},
      };
      const [q, s, other] = withAnnotationFacts(model, plan).sources!;
      expect(q.materialization).toEqual({
         origin: "extract",
         refresh: "incremental",
      });
      expect(s.materialization).toBeUndefined();
      expect(other.materialization).toBeUndefined();
   });

   it("reports a stored source refused over an extract's reader as extract, with no refresh, and another refusal as live", () => {
      const refused = (
         name: string,
         reason: NonNullable<BuildPlan["refusedSources"]>[string]["reason"],
      ): NonNullable<BuildPlan["refusedSources"]>[string] => ({
         name,
         sourceID: `${name}@m.malloy`,
         modelPath: "m.malloy",
         tier: "database",
         reason,
         message: "m",
      });
      const plan: BuildPlan = {
         graphs: [],
         sources: {},
         refusedSources: {
            "s@m.malloy": refused("s", "extract_reader_stored"),
            "other@m.malloy": refused("other", "authorize"),
         },
      };
      const [q, s, other] = withAnnotationFacts(model, plan).sources!;
      expect(q.materialization).toBeUndefined();
      expect(s.materialization).toEqual({ origin: "extract" });
      expect(other.materialization).toBeUndefined();
   });

   it("reports nothing for an entry another model declares, or with no plan", () => {
      const plan: BuildPlan = {
         graphs: [],
         sources: {
            "s@n.malloy": entry({
               name: "s",
               origin: "materialize",
               modelPath: "n.malloy",
            }),
         },
         refusedSources: {},
      };
      expect(
         withAnnotationFacts(model, plan).sources!.map(
            (s) => s.materialization,
         ),
      ).toEqual([undefined, undefined, undefined]);
      expect(
         withAnnotationFacts(model, undefined).sources!.map(
            (s) => s.materialization,
         ),
      ).toEqual([undefined, undefined, undefined]);
   });
});

describe("EntityField.indexPolicy", () => {
   it("is present on an #(index) dimension that has no fingerprint", () => {
      const [entities] = toApiEntities([
         {
            compileStatus: "SUCCESS",
            modelFilePath: "m.malloy",
            entities: [
               {
                  name: "region",
                  field_type: "dimension",
                  source: "s",
                  tags: ['#(index) refresh="full" freshness.window="6h"'],
               },
               {
                  name: "amount",
                  field_type: "measure",
                  source: "s",
                  tags: [],
               },
            ],
            sourceMetadataEntries: [],
         } as never,
      ]);
      const [region, amount] = entities.fields!;
      expect(region.indexFingerprint).toBeUndefined();
      expect(region.indexPolicy).toEqual({
         refresh: "full",
         freshness: { window: "6h" },
      });
      expect(amount.indexPolicy).toBeUndefined();
   });
});

describe("ExtractFinding.into", () => {
   const planned = {
      sourceEntityId: "orders__x0123456789abcdef",
      sourceID: "orders_extract@a.malloy",
      target: "lake.Orders",
      connection: "lake",
      table: "Orders",
      address: "orders__x0123456789abcdef",
      queryName: "orders_extract",
      modelPath: "a.malloy",
      line: 0,
      originConnection: "pg",
      originDialect: "postgres",
      sql: "SELECT id FROM orders",
      columns: [{ name: "id", type: "number" }],
      upstreams: [],
      upstreamAddresses: {},
      exactCompare: [],
      refusal: {
         code: "extract-type-unmapped",
         message: "column i has no DuckDB type",
      },
   } as PlannedExtract;

   it("carries the declared target on a plan's refusal and a build's failure", () => {
      expect(extractFindingOf(planned)?.into).toEqual({
         connection: "lake",
         table: "Orders",
      });
      const finding = extractFindingOf(planned)!;
      const failure = extractFailureOf(
         {
            planned,
            generation: 1,
            mode: "full",
            table: "orders__x0123456789abcdef__g1",
            instruction: { materializedTableId: "m" },
         } as unknown as ExtractBuildOrder,
         new ExtractBuildFindingError({ ...finding, into: undefined }),
      );
      expect(failure.extractFinding?.into).toEqual({
         connection: "lake",
         table: "Orders",
      });
   });

   it("rides a load's declaration findings that have a target, and not those that do not", () => {
      const error = new ExtractDeclarationError([
         {
            code: "extract-destination-unconfigured",
            modelPath: "a.malloy",
            line: 2,
            message:
               "lake.Orders: no storage destination builds extracts for lake",
            connection: "lake",
            into: { connection: "lake", table: "Orders" },
         },
         {
            code: "extract-into-invalid",
            modelPath: "a.malloy",
            line: 5,
            message: "#(extract) on q: into= must name …",
         },
      ]);
      expect(error.findings.map((f) => f.into)).toEqual([
         { connection: "lake", table: "Orders" },
         undefined,
      ]);
   });

   it("is absent on a describe's finding, which names no declared target", () => {
      const { findings } = judgeExtractColumns(
         [{ name: "i", type: { kind: "unmapped", origin: "interval" } }],
         { connectionName: "pg", exactCompare: [] },
      );
      expect(findings.length).toBeGreaterThan(0);
      for (const f of findings) expect("into" in f).toBe(false);
   });
});
