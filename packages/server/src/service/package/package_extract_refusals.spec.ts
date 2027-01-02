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
   /** Its text is not scanned yet, and a table name of it leads elsewhere. */
   isUnscanned?: boolean;
}) {
   const config = {};
   let replanned = 0;
   registerExtractRerooter(config, {
      planByText: () => said.byText,
      planUndecided: said.planUndecided ?? false,
      tablesAskedFor: () => (said.isUnscanned ? undefined : []),
   } as never);
   const pkg = Object.create(Package.prototype) as Package;
   Object.assign(pkg, {
      malloyConfig: config,
      fit: {
         askedFor: (table?: object) =>
            said.isUnscanned && !table ? { now: "q.d.t" } : undefined,
      },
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
         expect(pkg.storedUpstreamRefusals()("credible.t")).toEqual(
            refused(undecided).refusal,
         );
      }
      const { pkg } = packageOver({
         last: [refused("build")],
         byText: [refused("read")],
      });
      // Not built, and its copy still read.
      expect(pkg.storedUpstreamRefusals()("credible.t")).toBeUndefined();
   });

   it("is read from the text before a first plan lands, or when it failed: undecided, unless found before", () => {
      const waits = packageOver({ byText: [refused("read")], failed: true });
      expect(waits.pkg.storedUpstreamRefusals()("credible.t")?.undecided).toBe(
         "read",
      );
      expect(waits.replanned()).toBe(1);
      const found = packageOver({ byText: [refused()] });
      expect(found.pkg.storedUpstreamRefusals()("credible.t")).toEqual(
         refused().refusal,
      );
      const other = packageOver({ byText: [refused("read")] });
      expect(other.pkg.storedUpstreamRefusals()("credible.u")).toBeUndefined();
   });

   it("is, before a scan too, that a table name leads elsewhere", () => {
      const { pkg } = packageOver({ isUnscanned: true });
      expect(pkg.storedUpstreamRefusals()("credible.t")).toMatchObject({
         code: "load-table-resolves-elsewhere",
      });
      expect(
         packageOver({}).pkg.storedUpstreamRefusals()("credible.t"),
      ).toBeUndefined();
   });

   it("is no empty plan where none could be made: a run would drop each copy", () => {
      const { pkg, replanned } = packageOver({ failed: true });
      expect(() => pkg.getExtractPlan()).toThrow(BuildPlanRefreshingError);
      expect(replanned()).toBe(1);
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
