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
import { readFileSync } from "fs";
import { resolve } from "path";
import { parse } from "yaml";
import type { components } from "../../../api";
import {
   loadTempPackage,
   usePackageLoadPool,
} from "../../../test_helpers/temp_package";
import {
   withAnnotationFacts,
   type ModelAnnotationFacts,
} from "./annotation_facts";
import { testFileURL } from "../../../test_helpers/test_file_url";
import { recordConnectionsAsForTests } from "../../connections/connection_type";
import { toApiEntities } from "../../entities/to_api";
import { ExtractDeclarationError } from "../../extracts/extract_binding";
import { judgeExtractColumns } from "../../extracts/extract_types";
import {
   extractFindingOf,
   type ExtractBuildOrder,
   type PlannedExtract,
} from "../../materialization/domain/extract_generation";
import {
   ExtractBuildFindingError,
   extractFailureOf,
} from "../../materialization/run/extract_build_errors";

type BuildPlan = components["schemas"]["BuildPlan"];
type CompiledModel = components["schemas"]["CompiledModel"];
type PlanEntry = NonNullable<BuildPlan["sources"]>[string];
type RefusedEntry = NonNullable<BuildPlan["refusedSources"]>[string];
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

const BASE = `
source: accounts is ${ACCOUNTS} extend {
   primary_key: account_id
   #(index) freshness.window="12h"
   dimension: name is account_name
}

#(materialize)
source: stored is ${ROWS} extend {
   #(index)
   dimension: reg is region
   join_one: accounts with account_id
   #(rollup) grain=["region"]
   #(rollup) grain=["region", "id"]
   measure: total is amount.sum()
   measure: plain is count()
}

#(materialize) refresh="incremental" watermark="id"
source: growing is ${ROWS}

#(materialize)
source: legacy is ${ROWS}

source: live is ${ROWS} extend {
   #(index)
   dimension: r2 is region
}
`;

// A file that imports the stored sources and declares one of its own.
const IMPORTER = `
import "base.malloy"

source: mine is ${ROWS}
`;

// A file that imports two of them under other names, and extends one.
const RENAMER = `
import { s2 is stored, l2 is legacy } from "base.malloy"

source: s3 is s2 extend { dimension: x is 1 }

#(materialize)
source: s4 is s2 extend { dimension: y is 2 }
`;

interface Loaded {
   plan: BuildPlan;
   base: Source[];
   importer: Source[];
   renamer: Source[];
   facts: [ModelAnnotationFacts, ModelAnnotationFacts];
}

async function loadFacts(): Promise<Loaded> {
   const loaded = await loadTempPackage({
      "base.malloy": BASE,
      "imp.malloy": IMPORTER,
      "ren.malloy": RENAMER,
   });
   try {
      const plan = loaded.pkg.getBuildPlan();
      const read = async (path: string) => {
         const model = loaded.pkg.getModel(path)!;
         const facts = model.annotationFacts();
         return {
            facts,
            again: model.annotationFacts(),
            sources:
               withAnnotationFacts(await model.getModel(), facts, plan)
                  .sources ?? [],
         };
      };
      const base = await read("base.malloy");
      const importer = await read("imp.malloy");
      const renamer = await read("ren.malloy");
      // Computed once per compile: a second read returns the same facts.
      expect(base.again).toBe(base.facts);
      return {
         plan,
         base: base.sources,
         importer: importer.sources,
         renamer: renamer.sources,
         facts: [base.facts, importer.facts],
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
   let loaded: Loaded;
   beforeAll(async () => {
      loaded = await loadFacts();
   }, 120_000);

   it("reports each #(index) dimension's policy, a joined one by its path", () => {
      const sources = loaded.base;
      expect(named(sources, "accounts").annotatedFields).toEqual([
         {
            name: "name",
            kind: "dimension",
            indexPolicy: { freshness: { window: "12h" } },
         },
      ]);
      const stored = named(sources, "stored").annotatedFields ?? [];
      expect(stored.filter((f) => f.kind === "dimension")).toEqual([
         {
            name: "reg",
            kind: "dimension",
            indexPolicy: {},
         },
         {
            name: "accounts.name",
            kind: "dimension",
            indexPolicy: { freshness: { window: "12h" } },
         },
      ]);
      // A bare `#(index)` declares the index with no policy keys.
      expect(named(sources, "live").annotatedFields).toEqual([
         { name: "r2", kind: "dimension", indexPolicy: {} },
      ]);
   });

   it("reports #(materialize), incremental and bare #(materialize) sources by their plan origin (#(materialize) on a source is #(materialize)), and nothing on a live source", () => {
      const sources = loaded.base;
      expect(named(sources, "stored").materialization).toEqual({
         origin: "materialize",
         refresh: "full",
      });
      expect(named(sources, "growing").materialization).toEqual({
         origin: "materialize",
         refresh: "incremental",
      });
      expect(named(sources, "legacy").materialization).toEqual({
         origin: "materialize",
         refresh: "full",
      });
      expect(named(sources, "live").materialization).toBeUndefined();
      expect(named(sources, "accounts").materialization).toBeUndefined();
   });

   it("reports an imported source as its declaring file's plan entry does", () => {
      const pick = (sources: Source[]) =>
         Object.fromEntries(
            sources
               .filter((s) => s.name !== "mine")
               .map((s) => [s.name, [s.materialization, s.annotatedFields]]),
         );
      expect(loaded.importer.map((s) => s.name).sort()).toEqual(
         [...loaded.base.map((s) => s.name), "mine"].sort(),
      );
      expect(pick(loaded.importer)).toEqual(pick(loaded.base));
      expect(named(loaded.importer, "mine").materialization).toBeUndefined();
   });

   it("reports a source imported under another name as its declaration's entry does, and a source extending it by its own", () => {
      const facts = (sources: Source[], name: string) => {
         const source = named(sources, name);
         return [source.materialization, source.annotatedFields];
      };
      expect(facts(loaded.renamer, "s2")).toEqual(facts(loaded.base, "stored"));
      expect(facts(loaded.renamer, "l2")).toEqual(facts(loaded.base, "legacy"));
      expect(named(loaded.renamer, "s2").materialization).toEqual({
         origin: "materialize",
         refresh: "full",
      });
      // An extension has no plan entry of its own unless it declares one.
      expect(named(loaded.renamer, "s3").materialization).toBeUndefined();
      expect(named(loaded.renamer, "s4").materialization).toEqual({
         origin: "materialize",
         refresh: "full",
      });
   });

   it("reports each rollup a measure is stored in, one per grain, and none on a measure no rollup stores", () => {
      const measures = (
         named(loaded.base, "stored").annotatedFields ?? []
      ).filter((f) => f.kind === "measure");
      expect(measures).toEqual([
         {
            name: "total",
            kind: "measure",
            rollups: [{ grain: ["region"] }, { grain: ["id", "region"] }],
         },
      ]);
   });

   it("agrees with the build plan for every source and rollup it stores, in every model that names it", () => {
      for (const sources of [loaded.base, loaded.importer]) {
         // The entries base.malloy declares, which both models name.
         for (const entry of Object.values(loaded.plan.sources ?? {}).filter(
            (e) => e.modelPath === "base.malloy",
         )) {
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
               refresh:
                  entry.refresh === "incremental" ? "incremental" : "full",
            } as Source["materialization"]);
         }
         const stored = sources
            .filter((s) => s.materialization)
            .map((s) => s.name);
         expect(stored.sort()).toEqual(["growing", "legacy", "stored"]);
      }
   });
});

describe("materialization read from a plan entry", () => {
   const model: CompiledModel = {
      path: "a/m.malloy",
      sources: [{ name: "q_src" }, { name: "s" }, { name: "other" }],
      sourceInfos: [],
   };
   // Every source is declared in a/m.malloy, except `other`, imported from n.malloy.
   const facts: ModelAnnotationFacts = {
      indexed: new Map(),
      declarationOf: (name) => ({
         name,
         url:
            name === "other"
               ? testFileURL("pkg", "n.malloy")
               : testFileURL("pkg", "a", "m.malloy"),
      }),
   };
   const entry = (over: Partial<PlanEntry>): PlanEntry => ({
      name: "q_src",
      sourceID: "q_src@a/m.malloy",
      connectionName: "pg",
      sourceEntityId: "id",
      sql: "SELECT 1",
      columns: [],
      modelPath: "a/m.malloy",
      ...over,
   });
   const refused = (name: string, reason: RefusedEntry["reason"]) =>
      ({
         name,
         sourceID: `${name}@a/m.malloy`,
         modelPath: "a/m.malloy",
         tier: "database",
         reason,
         message: "m",
      }) as RefusedEntry;
   const read = (plan: BuildPlan | undefined) =>
      withAnnotationFacts(model, facts, plan).sources!.map(
         (s) => s.materialization,
      );

   it("reports a query-shaped source's extract as extract, with its refresh, and a view's or a persisted view's entry as nothing", () => {
      expect(
         read({
            graphs: [],
            sources: {
               "q_src@a/m.malloy": entry({
                  origin: "materialize",
                  refresh: "incremental",
                  extract: {} as never,
               }),
               "s.v@a/m.malloy": entry({
                  name: "s.v",
                  origin: "view",
                  extract: {} as never,
               }),
               "v@a/m.malloy": entry({ name: "s", origin: "view" }),
            },
            refusedSources: {},
         }),
      ).toEqual([
         { origin: "extract", refresh: "incremental" },
         undefined,
         undefined,
      ]);
   });

   it("reports an extract refused for a finding, and a stored source over an extract's reader, as extract; another refusal as live", () => {
      expect(
         read({
            graphs: [],
            sources: {},
            refusedSources: {
               a: refused("q_src", "extract_finding"),
               b: refused("s", "extract_reader_stored"),
               c: refused("other", "authorize"),
            },
         }),
      ).toEqual([
         { origin: "extract", refresh: "full" },
         { origin: "extract", refresh: "full" },
         undefined,
      ]);
   });

   it("matches an imported source to its declaring file's entry, by the longest path its location ends with", () => {
      expect(
         read({
            graphs: [],
            sources: {
               // `other` is declared in n.malloy; a/n.malloy's is another source.
               // A `persist` origin reads as `materialize`; its refresh
               // tells it from `y`'s.
               x: entry({
                  name: "other",
                  origin: "materialize",
                  refresh: "incremental",
                  modelPath: "n.malloy",
               }),
               y: entry({
                  name: "other",
                  origin: "materialize",
                  modelPath: "a/n.malloy",
               }),
               // `s` is declared in a/m.malloy, not m.malloy. Both read as
               // `materialize`; z's refresh tells it from w's.
               z: entry({
                  name: "s",
                  origin: "materialize",
                  refresh: "incremental",
                  modelPath: "m.malloy",
               }),
               w: entry({
                  name: "s",
                  origin: "materialize",
                  modelPath: "a/m.malloy",
               }),
            },
            refusedSources: {},
         }),
      ).toEqual([
         undefined,
         { origin: "materialize", refresh: "full" },
         { origin: "materialize", refresh: "incremental" },
      ]);
   });

   it("reports nothing with no plan", () => {
      expect(read(undefined)).toEqual([undefined, undefined, undefined]);
   });
});

describe("the v0 and v1 copies of the annotation-fact schemas", () => {
   const schemas = (file: string) =>
      parse(
         readFileSync(
            resolve(import.meta.dir, "../../../../../..", file),
            "utf8",
         ),
      ).components.schemas as Record<string, Record<string, unknown>>;
   const v0 = schemas("api-doc.yaml");
   const v1 = schemas("api-doc.v1.yaml");
   // The shape of a schema: each copy words its descriptions in its own
   // spec's names (v1 cites `BuildPlanEntry.kind`, v0 the entry's `origin`).
   const flat = (value: unknown) =>
      JSON.parse(
         JSON.stringify(value, (key, v: unknown) =>
            key === "description" ? undefined : v,
         ),
      );

   it("agree in shape, but for v1 naming SourceMaterialization's origin kind", () => {
      for (const name of [
         "IndexPolicy",
         "FieldRollup",
         "AnnotatedField",
         "ExtractInto",
      ]) {
         expect(flat(v1[name])).toEqual(flat(v0[name]));
      }
      const v1Tier = structuredClone(v1.SourceMaterialization) as {
         description: string;
         required: string[];
         properties: Record<string, unknown>;
      };
      const v0Tier = v0.SourceMaterialization as typeof v1Tier;
      expect(v1Tier.required).toEqual(["kind", "refresh"]);
      expect(v0Tier.required).toEqual(["origin", "refresh"]);
      expect(flat(v1Tier.properties.kind)).toEqual(
         flat(v0Tier.properties.origin),
      );
      expect(flat(v1Tier.properties.refresh)).toEqual(
         flat(v0Tier.properties.refresh),
      );
      expect(v1Tier.description).toContain("its `origin`");
      const sourceProps = (spec: typeof v0) =>
         (spec.Source as { properties: Record<string, unknown> }).properties;
      for (const prop of ["materialization", "annotatedFields"]) {
         expect(flat(sourceProps(v1)[prop])).toEqual(
            flat(sourceProps(v0)[prop]),
         );
      }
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
