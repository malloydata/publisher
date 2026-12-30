// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Which plan tells a reader that an extract's copy is withheld: the last that
 * landed, also while a later one is made, and before the first the extract's
 * text alone.
 */
import { describe, expect, it } from "bun:test";
import { BuildPlanRefreshingError } from "../../errors";
import { registerExtractRerooter } from "../extracts/extract_rerooter";
import type { PlannedExtract } from "../materialization/domain/extract_generation";
import { Package } from "./package";

const refused = (undecided?: "read" | "build") =>
   ({
      target: "credible.t",
      address: "t__x1",
      refusal: {
         code: "extract-invalid",
         message: "the finding",
         ...(undecided ? { undecided } : {}),
      },
   }) as PlannedExtract;

/** A package over a binder and a plan that say this. */
function packageOver(said: {
   byText?: PlannedExtract[];
   last?: PlannedExtract[];
   planUndecided?: boolean;
   failed?: boolean;
}) {
   const config = {};
   let replanned = 0;
   registerExtractRerooter(config, {
      planByText: () => said.byText,
      planUndecided: said.planUndecided ?? false,
   } as never);
   const pkg = Object.create(Package.prototype) as Package;
   Object.assign(pkg, {
      malloyConfig: config,
      allMaterialization: {
         plan: {
            lastExtractPlan: said.last,
            extractPlan: said.last ?? [],
            extractPlanFailed: said.failed ?? false,
            joinedExtracts: (planned: PlannedExtract[]) => planned,
            replanExtracts: (isUndecided: boolean) => {
               if (isUndecided || said.failed) replanned++;
            },
         },
         // As PackageMaterialization joins them: a planning that failed
         // leaves no extract to join.
         getBuildPlan: (only?: { mechanism: "stored" }) =>
            only
               ? null
               : { graphs: [], sources: {}, extracts: said.last ?? [] },
      },
   });
   return { pkg, replanned: () => replanned };
}

describe("why a package withholds an extract's copy", () => {
   it("is the last landed plan's reason, decided or not", () => {
      for (const undecided of [undefined, "read"] as const) {
         const { pkg } = packageOver({
            last: [refused(undecided)],
            byText: [],
         });
         expect(pkg.storedUpstreamRefusal("credible.t")).toEqual(
            refused(undecided).refusal,
         );
      }
      const { pkg } = packageOver({
         last: [refused("build")],
         byText: [refused("read")],
      });
      // Not built, and its copy still read.
      expect(pkg.storedUpstreamRefusal("credible.t")).toBeUndefined();
   });

   it("is read from the text before a first plan lands, or when it failed: undecided, unless found before", () => {
      const waits = packageOver({ byText: [refused("read")], failed: true });
      expect(waits.pkg.storedUpstreamRefusal("credible.t")?.undecided).toBe(
         "read",
      );
      expect(waits.replanned()).toBe(1);
      const found = packageOver({ byText: [refused()] });
      expect(found.pkg.storedUpstreamRefusal("credible.t")).toEqual(
         refused().refusal,
      );
      const other = packageOver({ byText: [refused("read")] });
      expect(other.pkg.storedUpstreamRefusal("credible.u")).toBeUndefined();
   });

   it("is no empty plan where none could be made: a run would drop each copy", () => {
      const { pkg, replanned } = packageOver({ failed: true });
      expect(() => pkg.getExtractPlan()).toThrow(BuildPlanRefreshingError);
      expect(replanned()).toBe(1);
   });

   it("is no build plan without its extracts, for a reader of the whole plan, where none could be planned, and is planned again", () => {
      const { pkg, replanned } = packageOver({ failed: true });
      expect(() => pkg.getBuildPlanWithExtracts()).toThrow(
         BuildPlanRefreshingError,
      );
      expect(replanned()).toBe(1);
      // A standalone run's read, and the stored entries alone, are as the
      // load left them: the run plans its own extracts.
      expect(pkg.getBuildPlan()).toEqual({
         graphs: [],
         sources: {},
         extracts: [],
      } as never);
      expect(pkg.getBuildPlan({ mechanism: "stored" })).toBeNull();
      expect(replanned()).toBe(1);
   });

   it("is the build plan as it stands once a planning landed", () => {
      const { pkg, replanned } = packageOver({ last: [] });
      expect(pkg.getBuildPlanWithExtracts()).toEqual({
         graphs: [],
         sources: {},
         extracts: [],
      } as never);
      expect(replanned()).toBe(0);
   });

   it("plans again only while an extract is undecided and the package is in use", () => {
      const settled = packageOver({ last: [] });
      settled.pkg.getExtractPlan();
      expect(settled.replanned()).toBe(0);
      const undecided = packageOver({ last: [], planUndecided: true });
      undecided.pkg.getExtractPlan();
      expect(undecided.replanned()).toBe(1);
      Object.assign(undecided.pkg, { released: true });
      undecided.pkg.getExtractPlan();
      expect(undecided.replanned()).toBe(1);
   });
});
