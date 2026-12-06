// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Which stored tables an extract's query reads (extract_stored_upstreams.ts),
 * and the refusal of one whose stored upstream the build plan refused.
 */

import { describe, expect, it } from "bun:test";
import type { BuildPlan } from "../materialization/domain/types";
import type { PlannedExtract } from "../materialization/domain/extract_generation";
import {
   EXTRACT_UPSTREAM_REFUSED,
   storedUpstreamsOf,
   withStoredUpstreams,
} from "./extract_stored_upstreams";

type Source = NonNullable<BuildPlan["sources"]>[string];
type Refused = NonNullable<BuildPlan["refusedSources"]>[string];

const source = (over: Partial<Source> & { name: string }): Source => ({
   sourceID: `${over.name}@m.malloy`,
   connectionName: "pg",
   sourceEntityId: `${over.name}_address`,
   sql: "SELECT 1",
   columns: [],
   modelPath: "m.malloy",
   origin: "materialize",
   ...over,
});

const refused = (over: Partial<Refused> & { name: string }): Refused => ({
   sourceID: `${over.name}@m.malloy`,
   modelPath: "m.malloy",
   tier: "database",
   reason: "reads_given",
   message: "refused",
   origin: "materialize",
   ...over,
});

const extract = (
   reads: { name: string; text?: string; modelPath?: string }[],
   queryExpression = "",
) => ({
   target: "credible.e",
   queryExpression,
   reads: reads.map((r) => ({
      name: r.name,
      modelPath: r.modelPath ?? "m.malloy",
      text: r.text ?? "",
   })),
});

const plan = (sources: Source[], refusedSources: Refused[] = []) => ({
   sources: Object.fromEntries(sources.map((s) => [s.sourceID, s])),
   refusedSources: Object.fromEntries(
      refusedSources.map((r) => [r.sourceID, r]),
   ),
});

describe("an extract's stored upstreams", () => {
   it("reads a #(materialize) or #@ persist source it names, in its declaring file", () => {
      const p = plan([
         source({ name: "m" }),
         source({ name: "old", origin: "persist" }),
         source({ name: "other", modelPath: "n.malloy" }),
      ]);
      expect(
         storedUpstreamsOf(
            extract([{ name: "m" }, { name: "old" }, { name: "other" }]),
            p,
         ).upstreams.map((u) => [u.label, u.origin]),
      ).toEqual([
         ["m", "materialize"],
         ["old", "persist"],
      ]);
   });

   it("reads every rollup of a base it names", () => {
      const p = plan([
         source({
            name: "r__rollup__id__1",
            origin: "rollup",
            preaggregate: {
               baseSourceName: "r",
               grainDimensions: ["id"],
               measures: ["total"],
            },
         }),
      ]);
      expect(storedUpstreamsOf(extract([{ name: "r" }]), p).upstreams).toEqual([
         {
            sourceEntityId: "r__rollup__id__1_address",
            sourceID: "r__rollup__id__1@m.malloy",
            label: "the rollups of r",
            origin: "rollup",
         },
      ]);
   });

   it("reads a persisted query it names, and a persisted view only when it calls it", () => {
      const p = plan([
         source({ name: "pq__query", origin: "query" }),
         source({ name: "v__by_id__view", origin: "view" }),
      ]);
      expect(
         storedUpstreamsOf(extract([{ name: "pq" }]), p).upstreams.map(
            (u) => u.label,
         ),
      ).toEqual(["pq"]);
      // Naming the source alone reads the source, not its view's table.
      const viewDef = "source: v is pg.table('t') extend { view: by_id is {} }";
      expect(
         storedUpstreamsOf(
            extract([{ name: "v", text: viewDef }], "v -> { select: * }"),
            p,
         ).upstreams,
      ).toEqual([]);
      expect(
         storedUpstreamsOf(
            extract([{ name: "v", text: viewDef }], "v -> by_id"),
            p,
         ).upstreams.map((u) => u.label),
      ).toEqual(["v.by_id"]);
      // A query it reads that calls the view reads its table too.
      expect(
         storedUpstreamsOf(
            extract(
               [
                  { name: "v", text: viewDef },
                  { name: "q", text: "query: q is v -> by_id" },
               ],
               "q -> { select: * }",
            ),
            p,
         ).upstreams.map((u) => u.label),
      ).toEqual(["v.by_id"]);
   });

   it("refuses an extract whose stored upstream the plan refused, naming it", () => {
      const found = storedUpstreamsOf(
         extract([{ name: "m" }]),
         plan([], [refused({ name: "m" })]),
      );
      expect(found.refused?.code).toBe(EXTRACT_UPSTREAM_REFUSED);
      expect(found.refused?.message).toContain("reads m, a stored source");
      expect(found.refused?.message).toContain("(reads_given)");
   });

   it("refuses an extract over a rollup base only when no rollup of that base is planned", () => {
      const refusedRollup = refused({
         name: "r.total",
         sourceID: "r.total[id]@m.malloy.preaggregate.malloy",
         origin: "rollup",
      });
      expect(
         storedUpstreamsOf(extract([{ name: "r" }]), plan([], [refusedRollup]))
            .refused?.message,
      ).toContain("reads the rollups of r, a stored rollup");
      const planned = source({
         name: "r__rollup__id__1",
         origin: "rollup",
         preaggregate: {
            baseSourceName: "r",
            grainDimensions: ["id"],
            measures: ["n"],
         },
      });
      expect(
         storedUpstreamsOf(
            extract([{ name: "r" }]),
            plan([planned], [refusedRollup]),
         ).refused,
      ).toBeUndefined();
   });

   it("leaves an extract that reads no stored table as it was, and keeps an earlier refusal", () => {
      const base = {
         target: "credible.e",
         reads: [{ name: "m", modelPath: "m.malloy", text: "" }],
      } as unknown as PlannedExtract;
      expect(withStoredUpstreams([base], plan([]))).toEqual([base]);
      const earlier = {
         ...base,
         refusal: { code: "extract-caller-dependent", message: "x" },
      } as PlannedExtract;
      const [out] = withStoredUpstreams(
         [earlier],
         plan([], [refused({ name: "m" })]),
      );
      expect(out.refusal?.code).toBe("extract-caller-dependent");
   });
});
