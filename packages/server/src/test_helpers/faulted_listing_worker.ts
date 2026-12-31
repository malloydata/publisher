// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The package-load worker, as production runs it, but a listing takes the
 * faults a spec wrote with `setListingFaults` (`listing_faults.ts`): it never
 * answers, a report's manifest cannot be built, a model gives no report facts,
 * or the lint of the given tags, the `.malloynb` cell check or the curation
 * warnings throw, or the load gates' async step waits until the spec lets it
 * go on or fail. For a spec that needs the fault inside
 * the real worker, where its own spies do not reach. With no fault written, it
 * is the worker unchanged.
 */
import { plugin } from "bun";

const MANIFEST = "export function buildReportManifest(";
const LINT = "export function lintGivenTags(";

/** Appended to `report_manifest.ts`: the two functions, each behind its fault. */
const FAULTED = `
import { readFileSync as __readFaults } from "node:fs";
import { tmpdir as __tmpdir } from "node:os";
import { join as __join } from "node:path";
function __faults(): { manifestThrowsFor?: string; lintThrows?: true } {
   try {
      return JSON.parse(
         __readFaults(
            __join(__tmpdir(), "publisher-listing-faults-" + process.pid + ".json"),
            "utf8",
         ),
      );
   } catch {
      return {};
   }
}
export function buildReportManifest(
   ...args: Parameters<typeof __buildReportManifest>
): ReturnType<typeof __buildReportManifest> {
   if (args[0].modelPath === __faults().manifestThrowsFor) {
      throw new Error("simulated manifest failure");
   }
   return __buildReportManifest(...args);
}
export function lintGivenTags(
   ...args: Parameters<typeof __lintGivenTags>
): ReturnType<typeof __lintGivenTags> {
   if (__faults().lintThrows) throw new Error("simulated lint failure");
   return __lintGivenTags(...args);
}
`;

plugin({
   name: "faulted-listing",
   setup(build) {
      build.onLoad(
         { filter: /reports[\\/]report_manifest\.ts$/ },
         async (args) => {
            const text = await Bun.file(args.path).text();
            if (!text.includes(MANIFEST) || !text.includes(LINT)) {
               throw new Error(
                  "buildReportManifest or lintGivenTags moved: update this worker",
               );
            }
            return {
               loader: "ts",
               contents:
                  text
                     .replace(MANIFEST, "function __buildReportManifest(")
                     .replace(LINT, "function __lintGivenTags(") + FAULTED,
            };
         },
      );
   },
});

const fs = await import("node:fs");
const os = await import("node:os");
const path = await import("node:path");
const faults = (): {
   hold?: true;
   noFactsFor?: string;
   cellCheckThrows?: true;
   curationThrows?: true;
   gates?: "hold" | "pass" | "throw";
} => {
   try {
      return JSON.parse(
         fs.readFileSync(
            path.join(
               os.tmpdir(),
               `publisher-listing-faults-${process.pid}.json`,
            ),
            "utf8",
         ),
      );
   } catch {
      return {};
   }
};

const { Model } = await import("../service/package/model");
const facts = Model.prototype.getCompiledReportModelFacts;
Model.prototype.getCompiledReportModelFacts = function (
   this: InstanceType<typeof Model>,
) {
   if (this.getPath() === faults().noFactsFor)
      return Promise.resolve(undefined);
   return facts.call(this);
};

const faultsFile = path.join(
   os.tmpdir(),
   `publisher-listing-faults-${process.pid}.json`,
);
const prepared = Model.prototype.preparedCellQueries;
Model.prototype.preparedCellQueries = async function (
   this: InstanceType<typeof Model>,
) {
   if (faults().gates === "hold") {
      fs.writeFileSync(`${faultsFile}.entered`, "");
      while (faults().gates === "hold") {
         await new Promise((turn) => setTimeout(turn, 5));
      }
   }
   if (faults().gates === "throw") throw new Error("boom");
   return prepared.call(this);
};

const cells = Model.prototype.malloynbCellRefusals;
Model.prototype.malloynbCellRefusals = function (
   this: InstanceType<typeof Model>,
   ...args: Parameters<typeof cells>
) {
   if (faults().cellCheckThrows) {
      return Promise.reject(new Error("cell check failed"));
   }
   return cells.apply(this, args);
};

const { Package } = await import("../service/package/package");
const methods = Package.prototype as unknown as Record<
   string,
   (...args: unknown[]) => unknown
>;
const curation = methods.curationWarnings!;
methods.curationWarnings = function (this: unknown, ...args: unknown[]) {
   if (faults().curationThrows) throw new Error("curation failed");
   return curation.apply(this, args);
};
const listVersion = Package.listVersion;
Package.listVersion = ((...args: Parameters<typeof listVersion>) =>
   faults().hold
      ? new Promise<never>(() => {})
      : listVersion.apply(Package, args)) as typeof listVersion;

await import("../boot/package_load_worker");
