// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * At most 50 unproven stored answers are kept per wiring of the package's
 * models for the `materialization-answer-unproven` warning. The ones past
 * the cap are not dropped silently: the first is logged, and the next wiring
 * logs how many were dropped.
 */

import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import * as sinon from "sinon";
import { logger } from "../../logger";
import type { UnprovenAnswerReport } from "./domain/leg_decline";
import { PackageMaterialization } from "./package_materialization";

type Report = (
   modelPath: string,
   report: UnprovenAnswerReport,
   from: object,
) => void;

function facade(models: Map<string, object> = new Map()): {
   m: PackageMaterialization;
   report: () => Report;
} {
   let report: Report | undefined;
   const m = new PackageMaterialization({
      packageName: () => "pkg",
      versionId: () => undefined,
      metadata: () => ({}) as never,
      models: () => models as never,
      modelPolicy: () =>
         ({
            setServingResolvers: (r: { reportUnprovenAnswer: Report }) => {
               report = r.reportUnprovenAnswer;
            },
         }) as never,
      packagePath: () => "/pkg",
      malloyConfig: () => ({}) as never,
      connection: async () => ({}) as never,
      buildPlanPackage: {} as never,
      publishedSurface: () => undefined,
   });
   return { m, report: () => report! };
}

describe("the unproven-answer cap", () => {
   let warn: sinon.SinonStub;
   beforeEach(() => {
      warn = sinon.stub(logger, "warn");
   });
   afterEach(() => {
      warn.restore();
   });
   const capLines = () =>
      warn
         .getCalls()
         .filter((c) => String(c.args[0]).includes("per-reload cap"))
         .map((c) => c.args[1] as Record<string, unknown>);

   it("logs the first report past the cap, and the count dropped at the next wiring", () => {
      const model = {};
      const { m, report } = facade(new Map([["m.malloy", model]]));
      m.wireServingResolvers();
      for (let i = 0; i < 53; i++) {
         report()("m.malloy", { leg: "rollup", sourceName: `s${i}` }, model);
      }
      // A repeat of a kept one is not a drop.
      report()("m.malloy", { leg: "rollup", sourceName: "s0" }, model);
      expect(capLines()).toEqual([{ packageName: "pkg", cap: 50 }]);
      m.wireServingResolvers();
      expect(capLines()).toEqual([
         { packageName: "pkg", cap: 50 },
         { packageName: "pkg", cap: 50, dropped: 3 },
      ]);
      // The count starts again.
      m.wireServingResolvers();
      expect(capLines()).toHaveLength(2);
   });

   it("keeps no report from a model a reload replaced, and keeps one from a model it kept", () => {
      const replaced = {};
      const kept = {};
      const models = new Map<string, object>([
         ["a.malloy", replaced],
         ["b.malloy", kept],
      ]);
      const { m, report } = facade(models);
      m.wireServingResolvers();
      // A reload installs a new `a.malloy` and keeps `b.malloy`, then wires
      // the new set; the old policy forwards to the new resolvers.
      models.set("a.malloy", {});
      m.wireServingResolvers();
      // Queries begun on the models before the reload finish after it.
      report()("a.malloy", { leg: "rollup", sourceName: "s" }, replaced);
      report()("b.malloy", { leg: "rollup", sourceName: "t" }, kept);
      const held = [
         ...(
            m as unknown as { unprovenAnswers: Map<string, unknown> }
         ).unprovenAnswers.values(),
      ];
      expect(held).toEqual([
         { modelPath: "b.malloy", leg: "rollup", sourceName: "t" },
      ]);
   });

   it("moves its status revision when a report is kept or cleared, and not otherwise", () => {
      const model = {};
      const { m, report } = facade(new Map([["m.malloy", model]]));
      m.wireServingResolvers();
      const start = m.statusRevision();
      report()("m.malloy", { leg: "rollup", sourceName: "s" }, model);
      const kept = m.statusRevision();
      expect(kept).not.toBe(start);
      // A repeat, or a report from a model not in service, changes nothing.
      report()("m.malloy", { leg: "rollup", sourceName: "s" }, model);
      report()("m.malloy", { leg: "rollup", sourceName: "t" }, {});
      expect(m.statusRevision()).toBe(kept);
      // A wiring that clears kept reports changes it; one with none does not.
      m.wireServingResolvers();
      const cleared = m.statusRevision();
      expect(cleared).not.toBe(kept);
      m.wireServingResolvers();
      expect(m.statusRevision()).toBe(cleared);
   });
});
