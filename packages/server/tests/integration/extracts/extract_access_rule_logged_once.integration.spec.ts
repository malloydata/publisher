// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The log of the warnings of access rules where the extract plan outlasts the
 * load: a version loaded again logs nothing it has logged, and a plan that
 * lands after its package was deleted logs nothing, so the next publish does.
 *
 * Opt-in: set PUBLISHER_TEST_POSTGRES_URL.
 */

import { afterAll, beforeAll, describe, expect, it, spyOn } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import { logger } from "../../../src/logger";
import { ExtractBinder } from "../../../src/service/extracts/extract_binding";
import {
   type ExtractEnvironment,
   openExtractEnvironment,
} from "../../../src/test_helpers/conformance/extract_runner";
import { linesMentioning } from "../../../src/test_helpers/log_lines";
import { writePackageFiles } from "../../../src/test_helpers/temp_package";

const URL = process.env.PUBLISHER_TEST_POSTGRES_URL;
const OF_TABLE = "given-may-be-access-rule away";
const OF_EXTRACT = "access-rule-over-extract computed_there";

const model = (copy: string) => `##! experimental.givens
#(secure)
given: ORG :: string
given: ONE :: string
source: raw is pg.table('public.once_orders') extend {
  dimension: org_text is lower(org)
}
#(extract) into="credible.${copy}"
query: copied is raw -> {
  select: id, org
    #(column) compare="exact"
    org_text
}
#(access_filter) org_text = $ORG
source: computed_there is credible.table('${copy}')
source: t is pg.table('public.once_orders')
#(materialize)
source: away is t extend {
  dimension: o is concat(org, '')
  where: o = $ONE
  measure: c is count()
}
`;

describe.skipIf(!URL)(
   "the log of the warnings of access rules, where the extract plan outlasts the load",
   () => {
      let x: ExtractEnvironment;
      // Set in `beforeAll`: a skipped suite runs this body and no `afterAll`, and a
      // spy left on the shared logger counts for every spec after it in the process.
      let warned: ReturnType<typeof spyOn<typeof logger, "warn">>;
      const settle = () => new Promise((resolve) => setTimeout(resolve, 1500));
      /** What was logged of `pkg` since the last call: code and source. */
      const logged = async (pkg: string) => {
         await settle();
         const lines = linesMentioning(warned, pkg)
            .filter(([m]) => m === "A warning of an access rule of a package")
            .map(([, fields]) => {
               const { code, subject } = fields as Record<string, string>;
               return `${code} ${subject}`;
            });
         warned.mockClear();
         return lines.sort();
      };
      const versions = () => x.environment.getVersionService()!;
      const publish = (pkg: string) => {
         const location = path.join(x.dataPath, "..", "sources", pkg);
         writePackageFiles(
            location,
            { "m.malloy": model(`${pkg}_copied`) },
            {
               manifest: {
                  name: pkg,
                  version: "1.0.0",
                  materialization: { scope: "package" },
               },
            },
         );
         return versions().publish(
            pkg,
            (staging) => fs.promises.cp(location, staging, { recursive: true }),
            { sourceLocation: location, promotion: "on-publish" },
         );
      };
      /** Holds every extract plan that is made from here on until `release`. */
      const holdPlans = () => {
         const plan = ExtractBinder.prototype.planExtracts;
         let release = () => {};
         const held = new Promise<void>((resolve) => (release = resolve));
         const planning = spyOn(
            ExtractBinder.prototype,
            "planExtracts",
         ).mockImplementation(async function (this: ExtractBinder) {
            const made = await plan.call(this);
            await held;
            return made;
         });
         return {
            release,
            end: () => {
               release();
               planning.mockRestore();
            },
         };
      };

      beforeAll(async () => {
         warned = spyOn(logger, "warn");
         x = await openExtractEnvironment({
            postgresUrl: URL!,
            postgresOrigin: true,
         });
         await x.origin(
            "CREATE TABLE public.once_orders (id bigint, org text)",
            "INSERT INTO public.once_orders VALUES (1, 'a'), (2, 'b')",
         );
         x.environment.bindVersions(x.repository, "env-1", {
            downloaderFor: (_name, location) => (staging) =>
               fs.promises.cp(location, staging, { recursive: true }),
         });
      }, 120_000);
      afterAll(async () => {
         warned?.mockRestore();
         await x?.close();
      });

      it("a version that is loaded again logs nothing that it has logged", async () => {
         await publish("once_again");
         expect(await logged("once_again")).toEqual([OF_EXTRACT, OF_TABLE]);
         const plans = holdPlans();
         try {
            versions().cache.evictAll();
            await versions().getLoaded("once_again", "1.0.0");
            expect(await logged("once_again")).toEqual([]);
            plans.release();
            expect(await logged("once_again")).toEqual([]);
         } finally {
            plans.end();
         }
      }, 180_000);

      it("a plan that lands after the package was deleted logs nothing, and the next publish does", async () => {
         const plans = holdPlans();
         try {
            await publish("once_gone");
            expect(await logged("once_gone")).toEqual([OF_TABLE]);
            await x.environment.deletePackage("once_gone");
            plans.release();
            expect(await logged("once_gone")).toEqual([]);
         } finally {
            plans.end();
         }
         await publish("once_gone");
         expect(await logged("once_gone")).toEqual([OF_EXTRACT, OF_TABLE]);
      }, 180_000);
   },
);
