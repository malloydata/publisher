// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A package's `#(extract)`s on its materialization facade: an extract
 * refused at load warns `extract-refused` on the package (R3-C-03), and a
 * package whose only stored sources are extracts has a materialization
 * summary and previewed serve verdicts (M-15).
 */

import { describe, expect, it } from "bun:test";
import {
   makeBuildPlan,
   makePlanOutcome,
   okWorkerPlan,
} from "../../test_helpers/materialization_test_fixtures";
import type { PlannedExtract } from "./domain/extract_generation";
import { PackageMaterialization } from "./package_materialization";
import {
   plannedExtractGenerationBound,
   type ExtractManifestEntry,
} from "./domain/extract_resolution";

function facade(
   surface?: { modelPath: string; names: string[] }[],
   metadata: Record<string, unknown> = {},
): PackageMaterialization {
   return new PackageMaterialization({
      packageName: () => "pkg",
      versionId: () => undefined,
      metadata: () => metadata as never,
      models: () => new Map(),
      modelPolicy: () => ({ setServingResolvers: () => {} }) as never,
      packagePath: () => "/pkg",
      malloyConfig: () => ({}) as never,
      connection: async () => ({}) as never,
      buildPlanPackage: {} as never,
      publishedSurface: () => surface,
      extractGenerationBound: (entries, planned) =>
         plannedExtractGenerationBound(
            entries as readonly ExtractManifestEntry[],
            planned,
            Date.now(),
         ),
   });
}

const extract = (name: string, refused?: boolean): PlannedExtract =>
   ({
      sourceEntityId: `${name}__x0123456789abcdef`,
      sourceID: `${name}_extract@a.malloy`,
      target: `lake.${name}`,
      connection: "lake",
      table: name,
      address: `${name}__x0123456789abcdef`,
      queryName: `${name}_extract`,
      modelPath: "a.malloy",
      line: 3,
      originConnection: "bq",
      originDialect: "standardsql",
      sql: `SELECT id FROM ${name}`,
      columns: [{ name: "id", type: "number" }],
      upstreams: [],
      upstreamAddresses: {},
      exactCompare: [],
      ...(refused
         ? {
              refusal: {
                 code: "extract-type-unmapped",
                 message:
                    "geo_extract.geo is GEOGRAPHY on bq; no DuckDB type holds it exactly",
              },
           }
         : {}),
   }) as PlannedExtract;

describe("an extract refused at load, on the package's warnings", () => {
   it("R3-C-03: warns extract-refused for each refused extract, and none for one that is not", async () => {
      const m = facade();
      await m.plan.refreshExtractPlan(async () => [
         extract("orders"),
         extract("geo", true),
      ]);
      expect(
         m.warnings([]).filter((w) => w.code === "extract-refused"),
      ).toEqual([
         {
            model: "a.malloy",
            subject: "geo_extract",
            code: "extract-refused",
            reason: "extract_type_unmapped",
            neverLive: true,
            severity: "warn",
            message:
               'a.malloy:4: [extract-refused] geo_extract (into="lake.geo") is refused at load: extract-type-unmapped: geo_extract.geo is GEOGRAPHY on bq; no DuckDB type holds it exactly',
         },
      ]);
   });
});

describe("an extract over a stored table no run can build", () => {
   const warned = async (
      upstreams: { sourceID: string; origin: string }[],
      unbuildable: string[],
   ) => {
      const sources = Object.fromEntries(
         upstreams.map(({ sourceID, origin }) => [
            sourceID,
            {
               name: sourceID.split("@")[0],
               sourceID,
               sourceEntityId: `${sourceID}_address`,
               modelPath: "a.malloy",
               origin,
               ...(origin === "rollup"
                  ? { preaggregate: { baseSourceName: "g" } }
                  : {}),
            },
         ]),
      );
      const m = facade();
      await m.plan.load(
         okWorkerPlan(
            makePlanOutcome({
               plan: makeBuildPlan({ sources: sources as never }),
               annotationFindings: unbuildable.map((plannedSourceID) => ({
                  code: "materialize-not-built",
                  message: "No schema.",
                  plannedSourceID,
               })) as never,
            }),
         ),
      );
      await m.plan.refreshExtractPlan(async () => [
         {
            ...extract("orders"),
            queryExpression: "g -> { group_by: id }",
            reads: [
               { name: "g", modelPath: "a.malloy", text: "source: g is x" },
            ],
         } as PlannedExtract,
         extract("other"),
      ]);
      return m.annotationFindingWarnings().map((w) => w.message);
   };
   const NAMED =
      'No schema. Nor can a run build an extract that reads its table: orders_extract (into="lake.orders").';

   it("is named in that table's warning", async () => {
      const g = { sourceID: "g@a.malloy", origin: "materialize" };
      expect(await warned([g], [g.sourceID])).toEqual([NAMED]);
   });

   it("is named for a rollup only when no rollup of the base can be built", async () => {
      const r1 = { sourceID: "r1@a.malloy", origin: "rollup" };
      const r2 = { sourceID: "r2@a.malloy", origin: "rollup" };
      expect(await warned([r1, r2], [r1.sourceID])).toEqual(["No schema."]);
      expect(await warned([r1, r2], [r1.sourceID, r2.sourceID])).toEqual([
         NAMED,
         NAMED,
      ]);
   });
});

describe("a package whose only stored sources are extracts", () => {
   const planned = async () => {
      const m = facade();
      await m.plan.refreshExtractPlan(async () => [
         extract("orders"),
         extract("geo", true),
      ]);
      return m;
   };

   it("M-15: summarizes each extract: awaiting its build, or refused with its finding", async () => {
      const summary = (await planned()).materializationSummary();
      expect(summary?.counts).toEqual({
         bound: 0,
         awaiting_build: 1,
         not_buildable: 0,
         refused: 1,
         failed: 0,
      });
      expect(summary?.items).toEqual([
         {
            name: "orders_extract",
            kind: "extract",
            queries: ["orders_extract"],
            sourceID: "orders_extract@a.malloy",
            sourceEntityId: "orders__x0123456789abcdef",
            modelPath: "a.malloy",
            tier: "extract",
            destination: "lake",
            mode: "local",
            state: "awaiting_build",
            serves: "after_build",
            message:
               "No generation of lake.orders serves yet: queries on it fail 409 SOURCE_REFUSED (load-table-unbuilt; load-table-expired past its bound) until a build binds one, and are never answered live.",
         },
         {
            name: "geo_extract",
            kind: "extract",
            queries: ["geo_extract"],
            sourceID: "geo_extract@a.malloy",
            modelPath: "a.malloy",
            tier: "extract",
            destination: "lake",
            mode: "local",
            state: "refused",
            serves: "not_judged",
            reason: "extract_finding",
            message:
               "extract-type-unmapped: geo_extract.geo is GEOGRAPHY on bq; no DuckDB type holds it exactly",
         },
      ]);
   });

   it("says of an extract that it may be built where the manifest is unread", async () => {
      const m = await planned();
      const snapshot = {
         ...m.binding.snapshot(),
         manifestUnread: true as const,
      };
      m.binding.snapshot = () => snapshot;
      const item = m.materializationSummary()?.items[0];
      expect(item).toMatchObject({
         state: "awaiting_build",
         reason: "manifest_unread",
         message: expect.stringContaining("503 PACKAGE_MANIFEST_UNAVAILABLE"),
      });
   });

   it("M-15: previews a serve verdict for each extract its load did not refuse", async () => {
      expect(await (await planned()).previewServeVerdicts()).toEqual([
         {
            sourceName: "orders_extract",
            sourceID: "orders_extract@a.malloy",
            modelPath: "a.malloy",
            origin: "extract",
            tier: "extract",
            verdict: "awaiting_build",
            message:
               "No generation of lake.orders serves yet: queries on it fail 409 SOURCE_REFUSED (load-table-unbuilt; load-table-expired past its bound) until a build binds one, and are never answered live.",
         },
      ]);
   });

   it("M-15: reads an extract as bound only when its readers accept the generation bound now: one with no snapshot, or past its freshness.max, awaits its build", async () => {
      const m = facade();
      const destination = { name: "lake_dest", schema: "extracts" };
      await m.plan.refreshExtractPlan(async () => [
         { ...extract("orders"), destination },
         { ...extract("items"), destination },
         // Bound, but past its freshness.max: its readers answer EXTRACT_EXPIRED.
         { ...extract("old"), destination, freshnessMaxSeconds: 60 },
      ]);
      const entry = (name: string, snapshot?: number) => ({
         physicalTableName: `${name}__x0123456789abcdef__g1`,
         destination: "lake_dest",
         dataAsOf: "2026-12-01T00:00:00Z",
         generation: 1,
         extract: {
            target: `lake.${name}`,
            address: `${name}__x0123456789abcdef`,
            ...(snapshot !== undefined ? { snapshot } : {}),
         },
      });
      // The bound generations, as a bind leaves them.
      (
         m as unknown as {
            binding: { extractEntries: Record<string, unknown> };
         }
      ).binding.extractEntries = {
         a: entry("orders", 3),
         b: entry("items"),
         c: entry("old", 4),
      };
      expect(
         m
            .materializationSummary()
            ?.items.map((i) => [i.name, i.state, i.serves]),
      ).toEqual([
         ["orders_extract", "bound", "serves"],
         ["items_extract", "awaiting_build", "after_build"],
         ["old_extract", "awaiting_build", "after_build"],
      ]);
      expect(
         (await m.previewServeVerdicts()).map((v) => [v.sourceName, v.verdict]),
      ).toEqual([
         ["orders_extract", "serves"],
         ["items_extract", "awaiting_build"],
         ["old_extract", "awaiting_build"],
      ]);
   });

   it("reads an extract past its bound as its readers do: twice its window with no max, its declared max, never a host's", async () => {
      const m = facade();
      const destination = { name: "lake_dest", schema: "extracts" };
      // Each generation is a day old.
      const now = Date.now();
      const dayAgo = new Date(now - 86_400_000).toISOString();
      await m.plan.refreshExtractPlan(async () => [
         // A one-hour window and no max: its bound is two hours.
         {
            ...extract("windowed"),
            destination,
            freshnessWindow: "1h",
            freshnessWindowSeconds: 3600,
         },
         // A declared max of a week, which a host's minute does not move.
         { ...extract("hosted"), destination, freshnessMaxSeconds: 604_800 },
         // A week's window: two weeks' bound, so still fresh.
         {
            ...extract("fresh"),
            destination,
            freshnessWindow: "7d",
            freshnessWindowSeconds: 604_800,
         },
      ]);
      const entry = (name: string, hostMax?: number) => ({
         physicalTableName: `${name}__x0123456789abcdef__g1`,
         destination: "lake_dest",
         dataAsOf: dayAgo,
         ...(hostMax !== undefined ? { freshnessMaxSeconds: hostMax } : {}),
         generation: 1,
         extract: {
            target: `lake.${name}`,
            address: `${name}__x0123456789abcdef`,
            snapshot: 1,
         },
      });
      const entries = [
         entry("windowed"),
         entry("hosted", 60),
         entry("fresh"),
      ] as unknown as ExtractManifestEntry[];
      const planned = (name: string, extra: object) => ({
         target: `lake.${name}`,
         address: `${name}__x0123456789abcdef`,
         destination,
         ...extra,
      });
      expect(
         [
            planned("windowed", {
               freshnessWindow: "1h",
               freshnessWindowSeconds: 3600,
            }),
            planned("hosted", { freshnessMaxSeconds: 604_800 }),
            planned("fresh", {
               freshnessWindow: "7d",
               freshnessWindowSeconds: 604_800,
            }),
         ].map((p) => plannedExtractGenerationBound(entries, p, now)),
      ).toEqual([false, true, true]);
      // The summary and the serve verdicts read it so too.
      (
         m as unknown as {
            binding: { extractEntries: Record<string, unknown> };
         }
      ).binding.extractEntries = Object.fromEntries(
         entries.map((e, i) => [String(i), e]),
      );
      expect(
         m
            .materializationSummary()
            ?.items.map((i) => [i.name, i.state, i.serves]),
      ).toEqual([
         ["windowed_extract", "awaiting_build", "after_build"],
         ["hosted_extract", "bound", "serves"],
         ["fresh_extract", "bound", "serves"],
      ]);
      expect(m.serveVerdicts().map((v) => [v.sourceName, v.verdict])).toEqual([
         ["windowed_extract", "awaiting_build"],
         ["hosted_extract", "serves"],
         ["fresh_extract", "serves"],
      ]);
   });

   it("M-15: joins its extracts into the served build plan, with no persist plan", async () => {
      const served = (await planned()).getBuildPlan();
      expect(Object.keys(served.sources ?? {})).toEqual([
         "orders_extract@a.malloy",
      ]);
      expect(Object.keys(served.refusedSources ?? {})).toEqual([
         "geo_extract@a.malloy",
      ]);
   });
});

describe("a package whose extracts could not be planned", () => {
   const down = async (): Promise<never> => {
      throw new Error("connect ECONNREFUSED");
   };

   it("marks its one plan while no planning has landed, and no longer once one lands", async () => {
      const m = facade();
      await m.plan.refreshExtractPlan(down);
      const marked = m.getBuildPlan();
      expect(marked.sources).toEqual({});
      expect(marked.extractsUnplanned).toBe(true);
      await m.plan.refreshExtractPlan(async () => [extract("orders")]);
      const whole = m.getBuildPlan();
      expect(Object.keys(whole.sources)).toEqual(["orders_extract@a.malloy"]);
      expect(whole).not.toHaveProperty("extractsUnplanned");
   });

   it("keeps a plan that landed whole and unmarked when a later planning fails", async () => {
      const m = facade();
      await m.plan.refreshExtractPlan(async () => [extract("orders")]);
      await m.plan.refreshExtractPlan(down);
      const kept = m.getBuildPlan();
      expect(Object.keys(kept.sources)).toEqual(["orders_extract@a.malloy"]);
      expect(kept).not.toHaveProperty("extractsUnplanned");
   });
});

describe("an extract over a stored table the plan refused", () => {
   it("is refused with a generation bound too, and never reads it", async () => {
      const m = facade();
      const refused = {
         name: "g",
         sourceID: "g@a.malloy",
         modelPath: "a.malloy",
         tier: "database",
         reason: "address_unresolved",
         message: "no database gives the column types of its table",
         origin: "materialize",
      };
      await m.plan.load(
         okWorkerPlan(
            makePlanOutcome({
               plan: makeBuildPlan({
                  sources: {},
                  refusedSources: { [refused.sourceID]: refused } as never,
               }),
            }),
         ),
      );
      const destination = { name: "lake_dest", schema: "extracts" };
      await m.plan.refreshExtractPlan(async () => [
         {
            ...extract("orders"),
            destination,
            queryExpression: "g -> { group_by: id }",
            reads: [
               { name: "g", modelPath: "a.malloy", text: "source: g is x" },
            ],
         } as PlannedExtract,
      ]);
      const states = () =>
         m
            .materializationSummary()
            ?.items.filter((i) => i.kind === "extract")
            .map((i) => i.state);
      expect(states()).toEqual(["refused"]);
      (
         m as unknown as {
            binding: { extractEntries: Record<string, unknown> };
         }
      ).binding.extractEntries = {
         a: {
            physicalTableName: "orders__x0123456789abcdef__g1",
            destination: "lake_dest",
            dataAsOf: "2026-12-01T00:00:00Z",
            generation: 1,
            extract: {
               target: "lake.orders",
               address: "orders__x0123456789abcdef",
               snapshot: 1,
            },
         },
      };
      expect(states()).toEqual(["refused"]);
      expect(
         m.warnings([]).find((w) => w.code === "extract-refused")?.message,
      ).toContain("the build plan refused g (address_unresolved)");
   });
});

describe("an extract's recorded build failure", () => {
   const destination = { name: "lake_dest", schema: "extracts" };
   const generation = (g: number) => ({
      physicalTableName: `orders__x0123456789abcdef__g${g}`,
      destination: "lake_dest",
      dataAsOf: "2026-12-01T00:00:00Z",
      generation: g,
      extract: {
         target: "lake.orders",
         address: "orders__x0123456789abcdef",
         snapshot: g,
      },
   });
   /** Bind `entry` as the extract's generation, as a bind leaves it. */
   const bind = (m: PackageMaterialization, entry: unknown) => {
      (
         m as unknown as {
            binding: { extractEntries: Record<string, unknown> };
         }
      ).binding.extractEntries = { a: entry };
   };
   const row = (m: PackageMaterialization) =>
      m.materializationSummary()?.items.find((i) => i.kind === "extract");

   it("is forgotten once a bind accepts a newer generation, and stands over the one bound when it failed", async () => {
      const m = facade();
      await m.plan.refreshExtractPlan(async () => [
         { ...extract("orders"), destination },
      ]);
      bind(m, generation(1));
      m.noteRunOutcome([], {
         orders__x0123456789abcdef: { reason: "boom" },
      });
      // Generation 1 was bound when the build failed: the failure stands.
      expect(row(m)).toMatchObject({ state: "failed", serves: "serves" });
      expect(m.materializationDigest()?.counts.failed).toBe(1);
      // A bind (a host's manifest, another replica's build) accepts
      // generation 2: newer than the failed build.
      bind(m, generation(2));
      expect(row(m)).toMatchObject({ state: "bound", serves: "serves" });
      expect(m.materializationDigest()?.counts.failed).toBe(0);
   });

   it("is forgotten once a first generation is bound after a build with none failed", async () => {
      const m = facade();
      await m.plan.refreshExtractPlan(async () => [
         { ...extract("orders"), destination },
      ]);
      m.noteRunOutcome([], {
         orders__x0123456789abcdef: { reason: "boom" },
      });
      expect(row(m)?.state).toBe("failed");
      bind(m, generation(1));
      expect(row(m)?.state).toBe("bound");
   });

   it("stands when a manifest also holds an older address's entry, which its readers refuse as a whole", async () => {
      const m = facade();
      await m.plan.refreshExtractPlan(async () => [
         { ...extract("orders"), destination },
      ]);
      bind(m, generation(1));
      m.noteRunOutcome([], {
         orders__x0123456789abcdef: { reason: "boom" },
      });
      const olderAddress = {
         ...generation(1),
         physicalTableName: "orders__xfeedfacefeedface__g1",
         extract: {
            ...generation(1).extract,
            address: "orders__xfeedfacefeedface",
         },
      };
      (
         m as unknown as {
            binding: { extractEntries: Record<string, unknown> };
         }
      ).binding.extractEntries = { a: olderAddress, b: generation(2) };
      expect(row(m)?.state).toBe("failed");
      expect(m.materializationDigest()?.counts.failed).toBe(1);
   });

   it("stands when a bind goes back to an older generation than the one bound when it failed", async () => {
      const m = facade();
      await m.plan.refreshExtractPlan(async () => [
         { ...extract("orders"), destination },
      ]);
      bind(m, generation(2));
      m.noteRunOutcome([], {
         orders__x0123456789abcdef: { reason: "boom" },
      });
      bind(m, generation(1));
      expect(row(m)).toMatchObject({ state: "failed", serves: "serves" });
      expect(m.materializationDigest()?.counts.failed).toBe(1);
   });
});

describe("an extract-refused warning's message", () => {
   it("names no place the server keeps files: the package's own package-relative, any other path hidden", async () => {
      const m = facade();
      const planned = extract("geo", true);
      await m.plan.refreshExtractPlan(async () => [
         {
            ...planned,
            refusal: {
               code: "extract-origin-incompatible",
               message:
                  "duckdb could not describe geo_extract: IO Error: No files found that match the pattern /pkg/data/geo.parquet or /srv/secret/x.parquet",
            },
         },
      ]);
      const [w] = m.warnings([]).filter((x) => x.code === "extract-refused");
      expect(w.message).toContain("data/geo.parquet");
      expect(w.message).not.toContain("/pkg/");
      expect(w.message).not.toContain("/srv/secret");
   });
});

describe("an extract on a curated surface", () => {
   it("names a view extract on /status when its source is exported", async () => {
      const m = facade([{ modelPath: "a.malloy", names: ["orders"] }]);
      await m.plan.refreshExtractPlan(async () => [
         {
            ...extract("ov"),
            queryName: "orders.v",
            targetKind: "view",
            sourceName: "orders",
            viewName: "v",
         } as PlannedExtract,
      ]);
      const summary = m.servingSummary([]);
      expect(summary?.hiddenItems).toBe(0);
      expect(summary?.items.map((i) => [i.name, i.source])).toEqual([
         ["orders.v", "orders"],
      ]);
   });
});

describe("one plan, one status (materialization-architecture divergences 1 and 7)", () => {
   it("the one build plan holds every kind; the stored form, an explicit skip, holds none of the extracts", async () => {
      const m = facade();
      await m.plan.refreshExtractPlan(async () => [
         extract("orders"),
         extract("geo", true),
      ]);
      const plan = m.getBuildPlan();
      // Each extract at the address its planner gave it, refused or not.
      expect(
         Object.values(plan.sources).map((s) => [
            s.sourceEntityId,
            s.extract?.address,
            s.neverLive,
         ]),
      ).toEqual([
         ["orders__x0123456789abcdef", "orders__x0123456789abcdef", true],
      ]);
      expect(Object.keys(plan.refusedSources ?? {})).toEqual([
         "geo_extract@a.malloy",
      ]);
      // The package declares no stored table.
      expect(m.getBuildPlan({ mechanism: "stored" })).toBeNull();
   });

   it("the live serveVerdicts has a row for each extract its load did not refuse, as the preview and the summary do", async () => {
      const m = facade();
      await m.plan.refreshExtractPlan(async () => [
         extract("orders"),
         extract("geo", true),
      ]);
      const live = m.serveVerdicts();
      expect(
         live.map((v) => [v.sourceName, v.origin, v.tier, v.verdict]),
      ).toEqual([["orders_extract", "extract", "extract", "awaiting_build"]]);
      expect(live).toEqual(await m.previewServeVerdicts());
      // The summary judges over the same rows, never twice.
      expect(
         m.materializationSummary(undefined, live)?.items.map((i) => i.name),
      ).toEqual(["orders_extract", "geo_extract"]);
   });
});

describe("an extract's freshness.max under the package schedule", () => {
   it("warns freshness-max-below-schedule-gap as a stored table's does, once the extracts are planned", async () => {
      const m = facade(undefined, {
         materialization: { scope: "version", schedule: "0 0 * * 0" },
      });
      const gaps = () =>
         m
            .freshnessCheckFindings()
            .filter((f) => f.code === "freshness-max-below-schedule-gap");
      // Not planned yet: nothing to check.
      expect(gaps()).toEqual([]);
      await m.plan.refreshExtractPlan(async () => [
         { ...extract("orders"), freshnessMaxSeconds: 86_400 },
      ]);
      // A 1d max under a weekly schedule: the extract expires between runs.
      const [finding] = gaps();
      expect(finding?.subject).toBe("orders_extract");
      expect(finding?.message).toContain('freshness.max="1d"');
      expect(finding?.message).toContain("1w");
   });
});

describe("a policy PATCH judges an extract's own freshness.max under the window it proposes", () => {
   // #2785: the extract scan holds a freshness.max to the package default
   // window from publisher.json on disk, and a PATCH does not re-run it.
   const takesPackageWindow = (name: string): PlannedExtract =>
      ({
         ...extract(name),
         freshnessWindow: "1h",
         freshnessWindowSeconds: 3600,
         freshnessMaxSeconds: 3 * 3600,
         packageWindowMax: {
            subject: `#(extract) on ${name}_extract`,
            max: "3h",
         },
      }) as PlannedExtract;
   const ownWindow = (name: string): PlannedExtract =>
      ({
         ...extract(name),
         freshnessWindow: "2h",
         freshnessWindowSeconds: 2 * 3600,
         freshnessMaxSeconds: 3 * 3600,
      }) as PlannedExtract;

   it("refuses a package window raised above an extract's max, and not one whose own window holds", async () => {
      const metadata = {
         materialization: { freshness: { window: "1h" } },
      };
      const m = facade(undefined, metadata);
      await m.plan.refreshExtractPlan(async () => [
         takesPackageWindow("orders"),
         ownWindow("geo"),
      ]);
      expect(m.formatFreshnessGateText()).toBe("");
      // The PATCH's metadata, which the plan was not derived under.
      metadata.materialization = { freshness: { window: "6h" } };
      expect(m.formatFreshnessGateText().split("\n")).toEqual([
         'a.malloy: #(extract) on orders_extract: freshness.max="3h" is shorter than the package default window (freshness.window="6h") in publisher.json it takes: the extract would fail before it is ever stale. Raise its freshness.max to at least 6h. [freshness-max-below-window]',
      ]);
      // A window at or under the max, or none, is accepted.
      metadata.materialization = { freshness: { window: "3h" } };
      expect(m.formatFreshnessGateText()).toBe("");
      metadata.materialization = {} as never;
      expect(m.formatFreshnessGateText()).toBe("");
   });
});
